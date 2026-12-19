"""Build and dependency provenance for a running gateway deployment."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, Mapping, Tuple

from gateway.environment import gateway_env


#: The DEPLOYED assets of a release: the files that are installed and
#: executed. A staged tree also carries tests, docs and the source
#: archive; those are not deployed, so they are not part of the release
#: identity.
DEPLOYED_ASSET_ROOTS = ("gateway", "ops")
DEPLOYED_ASSET_FILES = ("locus_gateway.py", "fi_gateway.py")
#: The Go sidecar executable, when the bundle carries one.
DEPLOYED_ASSET_EXECUTABLES = ("bin/concurrencyd",)
#: Directories that never hold deployed assets.
NON_DEPLOYED_DIRS = frozenset({
    ".git", ".qualification", "__pycache__", ".venv", "build", "dist", "venv",
})
#: The manifest describes the release; it is not part of it.
RELEASE_MANIFEST_NAME = "release_manifest.json"
#: The version tag of the deployed-artifact identity algorithm. A change
#: of the algorithm changes every digest, so an identity computed by an
#: older algorithm can never be mistaken for a current one.
ARTIFACT_IDENTITY_ALGORITHM = "locus-deployed-artifacts-v1"
#: The bound on the release manifest's size. The manifest carries the
#: deployed-artifact inventory, so it is larger than the first version of
#: this contract allowed; the read stays bounded.
MAX_RELEASE_MANIFEST_BYTES = 1024 * 1024
#: The bound on the problems one verification reports. A tampered
#: release can disagree with its manifest in many ways; the report names
#: a bounded number of them.
MAX_ARTIFACT_PROBLEMS = 16


def _file_digest(path: Path) -> str:
    """The sha256 of one file, or an empty string when it cannot be read."""
    digest = hashlib.sha256()
    try:
        with open(path, "rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError:
        return ""
    return digest.hexdigest()


def deployed_artifacts(root: str | os.PathLike[str]) -> Dict[str, str]:
    """The deployed-asset inventory of one release root: path -> sha256.

    The inventory is what the release IS: the gateway package (its Python
    AND its dashboard JavaScript, CSS and HTML), the operator tooling and
    the unit definitions, the entry scripts, and the Go sidecar
    executable when the bundle carries one.

    The Python code digest is a DIAGNOSTIC of one part of this; it is not
    the release identity, because it never covered the dashboard assets,
    the units or the executable.
    """
    base = Path(root)
    inventory: Dict[str, str] = {}

    def _record(relative: str) -> None:
        path = base / relative
        if path.is_symlink() or not path.is_file():
            return
        digest = _file_digest(path)
        if digest:
            inventory[relative] = digest

    for relative in DEPLOYED_ASSET_FILES:
        _record(relative)
    for directory in DEPLOYED_ASSET_ROOTS:
        base_dir = base / directory
        if not base_dir.is_dir():
            continue
        for current, dirs, files in os.walk(base_dir):
            dirs[:] = sorted(name for name in dirs
                             if name not in NON_DEPLOYED_DIRS)
            for name in sorted(files):
                path = Path(current) / name
                if path.is_symlink() or not path.is_file():
                    continue
                if path.suffix in (".pyc", ".pyo"):
                    continue
                _record(path.relative_to(base).as_posix())
    for relative in DEPLOYED_ASSET_EXECUTABLES:
        _record(relative)
    return inventory


def artifact_digest(inventory: Mapping[str, str], *,
                    source_commit: str = "") -> str:
    """One digest over a deployed-asset inventory, bound to its commit.

    The commit is an INPUT, not a comment: a manifest whose subject
    commit was edited recomputes to a different identity, so the
    tampering is caught by the same comparison that catches a changed
    file.
    """
    digest = hashlib.sha256()
    digest.update(ARTIFACT_IDENTITY_ALGORITHM.encode("utf-8"))
    digest.update(b"\0")
    digest.update(str(source_commit or "").encode("utf-8"))
    digest.update(b"\0")
    for path in sorted(inventory):
        digest.update(path.encode("utf-8"))
        digest.update(b"\0")
        digest.update(str(inventory[path]).encode("ascii", "replace"))
        digest.update(b"\0")
    return digest.hexdigest()


def artifact_identity(root: str | os.PathLike[str], *,
                      source_commit: str = "") -> str:
    """The deployed-artifact identity of one release root."""
    return artifact_digest(deployed_artifacts(root),
                            source_commit=source_commit)


def _read_release_manifest(root: Path) -> dict:
    """The release manifest of one root, read safely, or an empty dict.

    The manifest is a plain file in the release directory, so it is read
    with the same care every other operator-supplied file gets: no
    symlink, a bounded size, and a JSON object or nothing.
    """
    try:
        manifest_path = root / RELEASE_MANIFEST_NAME
        info = manifest_path.lstat()
        if (manifest_path.is_symlink() or not manifest_path.is_file()
                or info.st_size > MAX_RELEASE_MANIFEST_BYTES):
            return {}
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        return manifest if isinstance(manifest, dict) else {}
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return {}


def verified_release_manifest(release_root: str | os.PathLike[str]) -> dict:
    """Read staged identity only from a verified release root."""
    try:
        root = Path(release_root).resolve(strict=True)
    except OSError:
        return {}
    manifest = _read_release_manifest(root)
    if not manifest:
        return {}
    release_id = manifest.get("release_id")
    scripts = manifest.get("console_scripts")
    if (manifest.get("console_scripts_verified") is not True
            or not isinstance(scripts, list)
            or not {"locus", "locus-dashboard"}.issubset(set(scripts))
            or not isinstance(release_id, str)
            or not release_id.strip() or len(release_id) > 128
            or not isinstance(manifest.get("source_commit"), str)
            or not isinstance(manifest.get("code_identity"), str)
            or not isinstance(manifest.get("source_identity"), str)):
        return {}
    return manifest


def deployed_release_root() -> str:
    """The release root this process runs from, when it can be found.

    A staged release keeps its venv INSIDE the release directory, so the
    release root is the venv's parent. A checkout has no such layout, so
    it reports an empty root and the caller treats the verification as
    UNAVAILABLE rather than as a failure: a checkout is not a release and
    must not be judged as one.
    """
    try:
        prefix = Path(sys.prefix).resolve()
    except OSError:
        return ""
    if prefix.name != "venv":
        return ""
    return str(prefix.parent)


def verified_release_artifacts(release_root: str | os.PathLike[str]) -> Dict[str, Any]:
    """Verify the deployed assets against the staged manifest.

    A structurally valid manifest is not proof that the files it
    describes are intact. This recomputes every artifact's digest from
    the release itself and compares it with the manifest, then recomputes
    the artifact identity over the manifest's own inventory and compares
    it with the recorded identity.

    The result names the STATE, not a boolean alone:

    - ``verified``: the manifest declares an inventory, every artifact is
      present with the recorded digest, and the recomputed identity
      matches.
    - ``failed``: the inventory exists and does not verify. A missing
      artifact, a changed artifact, a rewritten digest and a rewritten
      subject commit all land here.
    - ``unverified``: the manifest declares no inventory, so there is
      nothing to check. This is an ABSENCE of proof, never proof.

    The problems are content-free: they name paths and reasons, never
    file contents.
    """
    problems: list[str] = []
    try:
        root = Path(release_root).resolve(strict=True)
    except OSError:
        return {"state": "failed", "verified": False,
                "artifact_identity": "", "problems": ["the release root is unreadable"]}
    manifest = _read_release_manifest(root)
    if not manifest:
        return {"state": "failed", "verified": False, "artifact_identity": "",
                "problems": ["the release manifest is missing or invalid"]}
    entries = manifest.get("files")
    if not isinstance(entries, list) or not entries:
        return {"state": "unverified", "verified": False, "artifact_identity": "",
                "problems": ["the manifest declares no deployed-artifact inventory"]}
    recorded_identity = manifest.get("artifact_identity")
    if not isinstance(recorded_identity, str) or not recorded_identity.strip():
        return {"state": "unverified", "verified": False, "artifact_identity": "",
                "problems": ["the manifest records no deployed-artifact identity"]}
    source_commit = str(manifest.get("source_commit") or "")
    inventory: Dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            problems.append("a manifest artifact entry is not an object")
            continue
        relative = str(entry.get("path") or "")
        expected = str(entry.get("sha256") or "")
        if not relative or not expected:
            problems.append("a manifest artifact entry is incomplete")
            continue
        path = root / relative
        if path.is_symlink() or not path.is_file():
            problems.append("a deployed artifact is missing: %s" % relative)
            continue
        actual = _file_digest(path)
        if actual != expected:
            problems.append("a deployed artifact does not match the manifest: %s"
                            % relative)
            continue
        inventory[relative] = actual
    recomputed = artifact_digest(inventory, source_commit=source_commit)
    if recomputed != recorded_identity:
        problems.append("the deployed-artifact identity does not match the "
                        "manifest")
    if problems:
        return {"state": "failed", "verified": False,
                "artifact_identity": recomputed,
                "problems": problems[:MAX_ARTIFACT_PROBLEMS]}
    return {"state": "verified", "verified": True,
            "artifact_identity": recomputed, "problems": []}


def verified_release_identity(release_root: str | os.PathLike[str]) -> dict:
    """The release manifest, but only when its deployed artifacts verify.

    The identity is WITHHELD when the artifacts do not verify. A caller
    that receives an empty dict must report "unknown": a release that
    cannot prove its own contents must never assert a name for itself,
    and an operator-supplied commit string is not a substitute.
    """
    manifest = verified_release_manifest(release_root)
    if not manifest:
        return {}
    result = verified_release_artifacts(release_root)
    if result.get("state") != "verified":
        return {}
    return manifest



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

