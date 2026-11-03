"""Build and dependency provenance for a running gateway deployment."""

from __future__ import annotations

import hashlib
import os
import time
from typing import Any, Dict, Tuple

from gateway.environment import gateway_env


def startup_build_identity() -> Tuple[str, str]:
    """Return the deployed commit and deterministic source-tree identity."""
    import subprocess

    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    commit = (gateway_env("BUILD_COMMIT", "") or "").strip()
    if not commit:
        try:
            commit = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=root,
                check=True, capture_output=True, text=True, timeout=2,
            ).stdout.strip()
        except Exception:
            commit = "unknown"
    digest = hashlib.sha256()
    source_paths = [os.path.join(root, "locus_gateway.py"),
                    os.path.join(root, "fi_gateway.py")]
    gateway_root = os.path.join(root, "gateway")
    for current, _dirs, files in os.walk(gateway_root):
        for filename in files:
            if filename.endswith(".py"):
                source_paths.append(os.path.join(current, filename))
    for path in sorted(source_paths):
        relative = os.path.relpath(path, root).replace(os.sep, "/")
        try:
            with open(path, "rb") as source_file:
                content = source_file.read()
        except OSError:
            content = b"<unreadable>"
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        digest.update(content)
        digest.update(b"\0")
    return commit, digest.hexdigest()


def dependency_revision() -> str:
    """Best-effort pinned guard dependency revision (no credentials)."""
    try:
        from importlib.metadata import version
        for name in ("runaway-guard", "runaway_guard"):
            try:
                return str(version(name))
            except Exception:
                continue
    except Exception:
        pass
    try:
        import runaway_guard as rg  # type: ignore
        version_text = str(getattr(rg, "__version__", "") or "").strip()
        if version_text:
            return version_text
    except Exception:
        pass
    return "unavailable"


def runtime_credential_provenance(configuration_generation: int) -> Dict[str, Any]:
    """Describe the selected Jev credential without exposing its value."""
    from gateway.security.secrets import credential_fingerprint

    secret = (os.environ.get("LOCUS_JEV_API_KEY", "") or "").strip()
    if not secret:
        return {
            "environment": "jev",
            "source_label": "unavailable",
            "credential_fingerprint": "",
            "configuration_generation": int(configuration_generation),
            "source_fingerprint_matches": False,
        }
    actual = credential_fingerprint(secret)
    declared = os.environ.get(
        "LOCUS_JEV_CREDENTIAL_FINGERPRINT", "").strip()
    matches = bool(declared and declared == actual)
    source = os.environ.get(
        "LOCUS_JEV_CREDENTIAL_SOURCE_LABEL", "").strip()
    return {
        "environment": "jev",
        "source_label": source if matches and source else "unverified",
        "credential_fingerprint": actual,
        "configuration_generation": int(configuration_generation),
        "source_fingerprint_matches": matches,
    }


def operational_views_capability(
        *, requested: bool, active: bool) -> Dict[str, Any]:
    """Report the operational-monitoring capability in four dimensions.

    ``requested`` is the resolved configuration ask, ``accepted`` is the
    ask the generation honored without conflict (reaching this point means
    no conflicting setting aborted construction), ``active`` is whether
    the capability objects are live, and ``unavailable`` names requested
    capabilities that are not live.
    """
    return {
        "requested": bool(requested),
        "accepted": bool(requested),
        "active": bool(active),
        "unavailable": ["operational_views"] if requested and not active else [],
    }


def build_deployment_receipt(
    *,
    commit: str,
    code_identity: str,
    config_fingerprint: str,
    release_id: str = "",
    guard_source: str = "",
    guard_digest: str | None = None,
) -> Dict[str, Any]:
    """Create the startup receipt pinning the running artifact."""
    rid = (release_id or gateway_env("RELEASE_ID", "") or "").strip()
    if not rid:
        rid = (commit or "")[:12] if commit and commit != "unknown" else "unknown"
    return {
        "deployed_commit": commit,
        "release_id": rid,
        "code_identity": code_identity,
        "config_fingerprint": config_fingerprint,
        "dependency_revision": dependency_revision(),
        "guard_source": guard_source,
        "guard_digest": guard_digest,
        "pid": os.getpid(),
        "startup_time": time.time(),
    }

