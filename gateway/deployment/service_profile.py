"""Validation for the private-gateway, authenticated-ingress service profile,
configuration-aware provider credential declarations (LOC-D14), and exclusive
application-instance activation (LOC-D13)."""
from __future__ import annotations

import os
from pathlib import Path
import re
import stat
from typing import Any, Iterable, Mapping
from urllib.parse import urlsplit


INFERENCE_ROUTE_FAMILIES = frozenset({"/v1/*", "/anthropic/*"})

#: Canonical route/environment name -> systemd LoadCredential name.
PROVIDER_CREDENTIAL_NAMES: Mapping[str, str] = {
    "freeinference": "freeinference-production-api-key",
    "staging": "freeinference-staging-api-key",
    "jev": "jev-api-key",
    "openrouter": "openrouter-api-key",
    "nvidia-nim": "nvidia-nim-api-key",
    "freetheai": "freetheai-api-key",
    "meta": "meta-api-key",
    "opencode-go": "opencode-go-api-key",
    "opencode-zen": "opencode-zen-api-key",
}

_SAFE_CRED_NAME = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")


def required_provider_credentials(
    configured_routes: Iterable[str],
    *,
    credential_dir: str | os.PathLike[str] = "/etc/locus/credentials",
    extra_credentials: Mapping[str, str] | None = None,
) -> list[tuple[str, str]]:
    """Derive required systemd LoadCredential pairs from enabled routes (LOC-D14).

    Unconfigured or disabled providers are omitted so missing optional
    credentials never cause unexplained startup failures.
    """
    base = Path(credential_dir)
    if not base.is_absolute():
        raise ValueError("credential_dir must be an absolute path")
    mapping = dict(PROVIDER_CREDENTIAL_NAMES)
    if extra_credentials:
        for route, cred in extra_credentials.items():
            if not _SAFE_CRED_NAME.fullmatch(cred):
                raise ValueError(f"invalid credential name: {cred!r}")
            mapping[str(route)] = str(cred)
    pairs: dict[str, str] = {}
    for route in configured_routes:
        key = str(route).strip()
        if not key:
            continue
        cred_name = mapping.get(key)
        if cred_name is None:
            raise ValueError(f"no credential mapping declared for configured route {key!r}")
        pairs[cred_name] = str(base / cred_name)
    return sorted(pairs.items())


def render_provider_credentials_dropin(
    configured_routes: Iterable[str],
    *,
    credential_dir: str | os.PathLike[str] = "/etc/locus/credentials",
    extra_credentials: Mapping[str, str] | None = None,
) -> str:
    """Render a systemd drop-in declaring only the configured provider credentials."""
    pairs = required_provider_credentials(
        configured_routes,
        credential_dir=credential_dir,
        extra_credentials=extra_credentials,
    )
    lines = [
        "# Generated from approved effective provider configuration (LOC-D14).",
        "[Service]",
    ]
    for cred_name, cred_path in pairs:
        lines.append(f"LoadCredential={cred_name}:{cred_path}")
    return "\n".join(lines) + "\n"


def validate_provider_credentials(
    configured_routes: Iterable[str],
    *,
    credential_dir: str | os.PathLike[str] = "/etc/locus/credentials",
    check_files: bool = True,
    broker_unit_text: str | None = None,
    extra_credentials: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Validate provider credential readiness and broker isolation (LOC-D14)."""
    pairs = required_provider_credentials(
        configured_routes,
        credential_dir=credential_dir,
        extra_credentials=extra_credentials,
    )
    missing: list[str] = []
    unsafe: list[str] = []
    if check_files:
        for cred_name, cred_path in pairs:
            path = Path(cred_path)
            try:
                info = path.lstat()
            except OSError:
                missing.append(cred_name)
                continue
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
                unsafe.append(f"{cred_name}:not_regular_file")
                continue
            if stat.S_IMODE(info.st_mode) & 0o077:
                unsafe.append(f"{cred_name}:overly_permissive")

    if broker_unit_text is not None:
        all_provider_creds = set(PROVIDER_CREDENTIAL_NAMES.values())
        if extra_credentials:
            all_provider_creds.update(extra_credentials.values())
        for line in broker_unit_text.splitlines():
            stripped = line.strip()
            if stripped.startswith("LoadCredential="):
                spec = stripped.split("=", 1)[1]
                cred_name = spec.split(":", 1)[0].strip()
                if cred_name in all_provider_creds or "api-key" in cred_name:
                    raise ValueError(
                        f"operator broker must never inherit provider credential {cred_name!r}"
                    )

    if missing:
        raise ValueError(
            "required provider credentials missing: " + ", ".join(sorted(missing))
        )
    if unsafe:
        raise ValueError(
            "required provider credentials have unsafe file attributes: "
            + ", ".join(sorted(unsafe))
        )
    return {
        "ready": True,
        "required_credentials": [name for name, _ in pairs],
        "credential_count": len(pairs),
        "broker_isolated": broker_unit_text is not None,
    }


def check_exclusive_instance_activation(
    target_unit: str,
    active_units: Iterable[str],
) -> None:
    """Refuse concurrent activation of multiple gateway or dashboard instances (LOC-D13)."""
    target = str(target_unit).strip()
    if target.startswith("locus-gateway@") and target.endswith(".service"):
        conflict_prefixes = ("locus-gateway@",)
        conflict_exact = {"fi-gateway.service"}
    elif target.startswith("locus-dashboard@") and target.endswith(".service"):
        conflict_prefixes = ("locus-dashboard@",)
        conflict_exact = {"locus-dashboard.service"}
    else:
        raise ValueError(f"unsupported template unit for exclusivity check: {target!r}")

    conflicts: list[str] = []
    for unit in active_units:
        name = str(unit).strip()
        if not name or name == target:
            continue
        if name in conflict_exact or any(name.startswith(p) for p in conflict_prefixes):
            conflicts.append(name)
    if conflicts:
        raise ValueError(
            f"cannot activate {target} while conflicting instance(s) are active: "
            + ", ".join(sorted(conflicts))
            + "; fence, quiesce, and stop the serving instance first"
        )


def verify_shared_log_permissions(
    log_dir: str | os.PathLike[str],
    log_file: str | os.PathLike[str] | None,
    private_state_dir: str | os.PathLike[str],
) -> dict[str, Any]:
    """Verify dashboard log readability without exposing private gateway state (LOC-D13)."""
    ldir = Path(log_dir)
    sdir = Path(private_state_dir)
    ldir_info = ldir.lstat()
    sdir_info = sdir.lstat()
    if stat.S_ISLNK(ldir_info.st_mode) or not stat.S_ISDIR(ldir_info.st_mode):
        raise ValueError("log directory must be a real directory")
    if stat.S_ISLNK(sdir_info.st_mode) or not stat.S_ISDIR(sdir_info.st_mode):
        raise ValueError("private state directory must be a real directory")
    ldir_mode = stat.S_IMODE(ldir_info.st_mode)
    sdir_mode = stat.S_IMODE(sdir_info.st_mode)
    if (ldir_mode & 0o007) != 0 or (ldir_mode & 0o020) != 0 or (ldir_mode & 0o050) != 0o050:
        raise ValueError(
            f"log directory mode {oct(ldir_mode)} must allow group read/traverse (0o750) without group/world write"
        )
    if (sdir_mode & 0o077) != 0:
        raise ValueError(
            f"private state directory mode {oct(sdir_mode)} must not grant group or world access (expected 0o700)"
        )
    file_mode_str = None
    if log_file is not None:
        lfile = Path(log_file)
        if lfile.exists() or lfile.is_symlink():
            lf_info = lfile.lstat()
            if stat.S_ISLNK(lf_info.st_mode) or not stat.S_ISREG(lf_info.st_mode):
                raise ValueError("request log must be a regular file")
            lf_mode = stat.S_IMODE(lf_info.st_mode)
            if (lf_mode & 0o027) != 0 or (lf_mode & 0o040) != 0o040:
                raise ValueError(
                    f"request log mode {oct(lf_mode)} must be group-readable (0o640) without group/world write"
                )
            file_mode_str = oct(lf_mode)
    return {
        "log_dir_mode": oct(ldir_mode),
        "log_file_mode": file_mode_str,
        "private_state_dir_mode": oct(sdir_mode),
        "isolated": True,
    }


def validate_service_profile(config: Any) -> None:
    """Require an explicit private gateway and separately authenticated TLS ingress."""
    if getattr(config, "deployment_profile", "local") != "service":
        return
    if getattr(config, "bind", None) not in {"127.0.0.1", "::1", "localhost"}:
        raise ValueError("service profile requires a loopback gateway bind")
    if getattr(config, "security_profile", None) != "hardened":
        raise ValueError("service profile requires LOCUS_SECURITY_PROFILE=hardened")
    if getattr(config, "client_identity_mode", None) != "authenticated":
        raise ValueError("service profile requires authenticated client identity")
    if not getattr(config, "client_key_store_path", ""):
        raise ValueError("service profile requires LOCUS_CLIENT_KEY_STORE")
    if not getattr(config, "status_api_key", ""):
        raise ValueError("service profile requires LOCUS_STATUS_API_KEY")
    if not getattr(config, "trusted_proxy_cidrs", ()):
        raise ValueError(
            "service profile requires explicit trusted proxy CIDRs for ingress attribution")
    url = str(getattr(config, "external_ingress_url", "") or "")
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
        raise ValueError("service profile requires an HTTPS external ingress URL")
    authentication = str(
        getattr(config, "external_ingress_authentication", "") or "").strip()
    if not re.fullmatch(r"[a-z][a-z0-9_.-]{0,31}", authentication):
        raise ValueError("service profile requires authenticated external ingress")
    routes = tuple(getattr(config, "external_ingress_public_routes", ()) or ())
    if not routes or len(set(routes)) != len(routes):
        raise ValueError("service profile requires a unique public inference route list")
    if any(route not in INFERENCE_ROUTE_FAMILIES for route in routes):
        raise ValueError(
            "external ingress may expose only /v1/* and /anthropic/* inference routes")


__all__ = [
    "INFERENCE_ROUTE_FAMILIES",
    "PROVIDER_CREDENTIAL_NAMES",
    "validate_service_profile",
    "required_provider_credentials",
    "render_provider_credentials_dropin",
    "validate_provider_credentials",
    "check_exclusive_instance_activation",
    "verify_shared_log_permissions",
]
