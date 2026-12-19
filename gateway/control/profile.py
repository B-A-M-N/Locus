"""Canonical operator deployment-profile resolver (LOC-R19-01).

Resolves one coherent control execution profile (deployment mode, transport,
endpoint, expected service UID, release identity, and credential source)
rather than independently guessing socket, state directory, and credentials.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import os
from pathlib import Path
import socket
import stat
from typing import Mapping, Optional

from gateway.control.active_release import (
    ActiveReleaseDescriptor,
    DEFAULT_ACTIVE_RELEASE_DESCRIPTOR,
    DEFAULT_OPERATOR_CONTROL_SOCKET,
    read_active_release_descriptor,
)
from gateway.environment import gateway_env
from gateway.state_paths import locus_state_paths, state_dir_is_configured


@dataclass(frozen=True)
class OperatorDiscoveryContext:
    """Explicitly injectable operator discovery dependencies (LOC-R21-02)."""

    home: Path
    descriptor_path: Path
    system_operator_socket: Path
    environment: Mapping[str, str]

    @classmethod
    def from_host(
        cls,
        *,
        home: str | os.PathLike[str] | None = None,
        descriptor_path: str | os.PathLike[str] | None = None,
    ) -> "OperatorDiscoveryContext":
        env = os.environ
        resolved_home = Path(os.path.expanduser("~") if home is None else home).expanduser()
        desc_override = (env.get("LOCUS_ACTIVE_RELEASE_DESCRIPTOR") or "").strip()
        resolved_desc = (
            Path(descriptor_path)
            if descriptor_path is not None
            else (Path(desc_override) if desc_override else DEFAULT_ACTIVE_RELEASE_DESCRIPTOR)
        )
        sock_override = (env.get("LOCUS_SYSTEM_OPERATOR_SOCKET") or "").strip()
        resolved_sys_sock = Path(sock_override) if sock_override else DEFAULT_OPERATOR_CONTROL_SOCKET
        return cls(
            home=resolved_home,
            descriptor_path=resolved_desc,
            system_operator_socket=resolved_sys_sock,
            environment=env,
        )


class DeploymentMode(str, Enum):
    USER_SERVICE = "user_service"
    SYSTEM_SERVICE = "system_service"
    EXPLICIT_REMOTE = "explicit_remote"
    ISOLATED_QUALIFICATION = "isolated_qualification"
    UNCONFIGURED = "unconfigured"


class ControlTransport(str, Enum):
    UNIX_TOKEN_SOCKET = "unix_token_socket"
    UNIX_PEERCRED_SOCKET = "unix_peercred_socket"
    REMOTE_HTTP = "remote_http"
    NONE = "none"


class CredentialSource(str, Enum):
    ENV_STATUS_KEY = "env_status_key"
    STATE_DIR_STATUS_SECRET = "state_dir_status_secret"
    LEGACY_STATUS_SECRET = "legacy_status_secret"
    UNIX_PEERCRED = "unix_peercred"
    NONE = "none"


@dataclass(frozen=True)
class OperatorConnectionProfile:
    """Coherent control-plane connection profile for the operator CLI."""

    deployment_mode: DeploymentMode
    transport: ControlTransport
    endpoint: Path
    expected_service_uid: Optional[int]
    release_id: Optional[str]
    credential_source: CredentialSource
    state_dir: Optional[Path] = None
    descriptor_path: Optional[Path] = None
    configuration_error: Optional[str] = None


def _probe_unix_socket(path: Path, timeout: float = 0.25) -> bool:
    """Return True if a Unix domain socket at ``path`` accepts connections."""
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        client.settimeout(timeout)
        client.connect(str(path))
        return True
    except OSError:
        return False
    finally:
        client.close()


def _is_accessible_socket_file(path: Path) -> bool:
    try:
        info = path.stat()
    except OSError:
        return False
    return stat.S_ISSOCK(info.st_mode) and os.access(path, os.R_OK | os.W_OK)


def _readable_status_secret(directory: Path) -> bool:
    path = directory / "status_secret"
    try:
        if path.is_symlink():
            return False
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) & 0o077:
            return False
        return bool(path.read_text(encoding="utf-8").strip())
    except OSError:
        return False


def _system_operator_socket_path(descriptor: ActiveReleaseDescriptor | None) -> Path:
    override = (os.environ.get("LOCUS_SYSTEM_OPERATOR_SOCKET") or "").strip()
    if override:
        return Path(override)
    if descriptor is not None:
        return descriptor.operator_control_socket
    return DEFAULT_OPERATOR_CONTROL_SOCKET


def _env_lookup(env: Mapping[str, str], suffix: str) -> str:
    for prefix in ("LOCUS_", "FI_GW_", "FI_GATEWAY_"):
        val = (env.get(f"{prefix}{suffix}") or "").strip()
        if val:
            return val
    return ""


def resolve_operator_connection_profile(
    *,
    home: str | os.PathLike[str] | None = None,
    descriptor_path: str | os.PathLike[str] | None = None,
    context: OperatorDiscoveryContext | None = None,
) -> OperatorConnectionProfile:
    """Resolve the coherent operator control profile for the current invocation.

    Precedence:
    1. Explicit environment overrides (``LOCUS_CONTROL_URL``, ``LOCUS_CONTROL_SOCKET``,
       ``LOCUS_STATE_DIR``, ``LOCUS_RUNTIME_DIR``).
    2. System-service installation (active-release descriptor with trusted
       ``gateway_service_uid`` and ``SO_PEERCRED`` auth).
    3. User-service installation (``~/.local/state/locus`` or legacy ``~/.fi-gateway``).
    4. Unconfigured.
    """
    ctx = context or OperatorDiscoveryContext.from_host(
        home=home, descriptor_path=descriptor_path
    )
    env = ctx.environment
    has_env_key = bool(_env_lookup(env, "STATUS_API_KEY"))
    qual_mode = (env.get("LOCUS_QUALIFICATION_MODE") or "").strip().lower() in {
        "1", "true", "yes", "on",
    }
    auth_mode = (env.get("LOCUS_OPERATOR_AUTH_MODE") or "").strip().lower()

    # 1a. Explicit remote control URL.
    remote_url = _env_lookup(env, "CONTROL_URL")
    if remote_url:
        return OperatorConnectionProfile(
            deployment_mode=DeploymentMode.EXPLICIT_REMOTE,
            transport=ControlTransport.REMOTE_HTTP,
            endpoint=Path(remote_url),
            expected_service_uid=None,
            release_id=None,
            credential_source=(
                CredentialSource.ENV_STATUS_KEY if has_env_key else CredentialSource.NONE
            ),
        )

    # 1b. Explicit control socket override.
    explicit_socket = _env_lookup(env, "CONTROL_SOCKET")
    if explicit_socket:
        sock_path = Path(explicit_socket)
        mode = (
            DeploymentMode.ISOLATED_QUALIFICATION
            if qual_mode
            else DeploymentMode.USER_SERVICE
        )
        if auth_mode == "peercred":
            return OperatorConnectionProfile(
                deployment_mode=(
                    DeploymentMode.ISOLATED_QUALIFICATION
                    if qual_mode
                    else DeploymentMode.SYSTEM_SERVICE
                ),
                transport=ControlTransport.UNIX_PEERCRED_SOCKET,
                endpoint=sock_path,
                expected_service_uid=None,
                release_id=None,
                credential_source=CredentialSource.UNIX_PEERCRED,
            )
        paths = locus_state_paths(home=ctx.home)
        cred_src = (
            CredentialSource.ENV_STATUS_KEY
            if has_env_key
            else (
                CredentialSource.STATE_DIR_STATUS_SECRET
                if _readable_status_secret(paths.state_dir)
                else (
                    CredentialSource.STATE_DIR_STATUS_SECRET
                    if _readable_status_secret(sock_path.parent)
                    else CredentialSource.NONE
                )
            )
        )
        return OperatorConnectionProfile(
            deployment_mode=mode,
            transport=ControlTransport.UNIX_TOKEN_SOCKET,
            endpoint=sock_path,
            expected_service_uid=None,
            release_id=None,
            credential_source=cred_src,
            state_dir=paths.state_dir,
        )

    # 1c. Explicit STATE_DIR or RUNTIME_DIR (used by system service itself and isolated tests).
    runtime_configured = bool(_env_lookup(env, "RUNTIME_DIR"))
    state_configured = bool(_env_lookup(env, "STATE_DIR")) or (context is None and state_dir_is_configured())
    if state_configured or runtime_configured:
        paths = locus_state_paths(home=ctx.home)
        sock_path = paths.runtime_dir / "control.sock"
        mode = (
            DeploymentMode.ISOLATED_QUALIFICATION
            if qual_mode
            else (
                DeploymentMode.SYSTEM_SERVICE
                if str(paths.state_dir).startswith("/var/lib/locus-")
                or str(paths.runtime_dir).startswith("/run/locus-")
                else DeploymentMode.USER_SERVICE
            )
        )
        cred_src = (
            CredentialSource.ENV_STATUS_KEY
            if has_env_key
            else (
                CredentialSource.STATE_DIR_STATUS_SECRET
                if _readable_status_secret(paths.state_dir)
                else CredentialSource.NONE
            )
        )
        return OperatorConnectionProfile(
            deployment_mode=mode,
            transport=ControlTransport.UNIX_TOKEN_SOCKET,
            endpoint=sock_path,
            expected_service_uid=None,
            release_id=None,
            credential_source=cred_src,
            state_dir=paths.state_dir,
        )

    # 2. System-service discovery (no shell env vars required; LOC-R20-10: NEVER weaken
    #    trusted identity binding when the active-release descriptor is absent or invalid!).
    descriptor, desc_reason = read_active_release_descriptor(ctx.descriptor_path)
    sys_sock_override = (env.get("LOCUS_SYSTEM_OPERATOR_SOCKET") or "").strip()
    if sys_sock_override:
        sys_op_socket = Path(sys_sock_override)
    elif descriptor is not None:
        sys_op_socket = descriptor.operator_control_socket
    else:
        sys_op_socket = ctx.system_operator_socket
    if descriptor is not None:
        if (
            descriptor.deployment_mode == "system_service"
            and descriptor.gateway_service_uid is None
        ):
            return OperatorConnectionProfile(
                deployment_mode=DeploymentMode.UNCONFIGURED,
                transport=ControlTransport.NONE,
                endpoint=sys_op_socket,
                expected_service_uid=None,
                release_id=descriptor.release_id,
                credential_source=CredentialSource.NONE,
                descriptor_path=descriptor.descriptor_path,
                configuration_error="active_release_descriptor_missing_gateway_service_uid",
            )
        # Active system release is declared: prefer the dedicated human-operator
        # peercred socket; if running as the service UID itself with readable
        # private socket + status secret, allow the direct token socket.
        sys_private_sock = Path("/run/locus-gateway/control.sock")
        sys_private_state = Path("/var/lib/locus-gateway")
        if (
            descriptor.gateway_service_uid is not None
            and os.geteuid() == descriptor.gateway_service_uid
            and _is_accessible_socket_file(sys_private_sock)
            and (_readable_status_secret(sys_private_state) or has_env_key)
        ):
            return OperatorConnectionProfile(
                deployment_mode=DeploymentMode.SYSTEM_SERVICE,
                transport=ControlTransport.UNIX_TOKEN_SOCKET,
                endpoint=sys_private_sock,
                expected_service_uid=descriptor.gateway_service_uid,
                release_id=descriptor.release_id,
                credential_source=(
                    CredentialSource.ENV_STATUS_KEY
                    if has_env_key
                    else CredentialSource.STATE_DIR_STATUS_SECRET
                ),
                state_dir=sys_private_state,
                descriptor_path=descriptor.descriptor_path,
            )
        return OperatorConnectionProfile(
            deployment_mode=(
                DeploymentMode.ISOLATED_QUALIFICATION
                if descriptor.deployment_mode == "isolated_qualification"
                else DeploymentMode.SYSTEM_SERVICE
            ),
            transport=ControlTransport.UNIX_PEERCRED_SOCKET,
            endpoint=sys_op_socket,
            expected_service_uid=descriptor.gateway_service_uid,
            release_id=descriptor.release_id,
            credential_source=CredentialSource.UNIX_PEERCRED,
            descriptor_path=descriptor.descriptor_path,
        )

    # LOC-R20-10: If a system-service operator socket exists (or descriptor is corrupt/untrusted),
    # treat absent/invalid system descriptors as an explicit configuration failure rather than
    # connecting with expected_service_uid=None!
    if desc_reason not in {"", "missing"} or _is_accessible_socket_file(sys_op_socket) or _probe_unix_socket(sys_op_socket):
        err_reason = (
            f"invalid_active_release_descriptor:{desc_reason}"
            if desc_reason not in {"", "missing"}
            else "system_operator_socket_without_trusted_active_release_descriptor"
        )
        return OperatorConnectionProfile(
            deployment_mode=DeploymentMode.UNCONFIGURED,
            transport=ControlTransport.NONE,
            endpoint=sys_op_socket,
            expected_service_uid=None,
            release_id=None,
            credential_source=CredentialSource.NONE,
            configuration_error=err_reason,
        )

    # 3. User-service discovery (local ~/.local/state/locus or legacy ~/.fi-gateway).
    home_path = ctx.home
    paths = locus_state_paths(home=home_path)
    locus_sock = paths.runtime_dir / "control.sock"
    legacy_dir = home_path / ".fi-gateway"
    legacy_sock = legacy_dir / "control.sock"

    for sock_path, state_dir, default_cred in (
        (locus_sock, paths.state_dir, CredentialSource.STATE_DIR_STATUS_SECRET),
        (legacy_sock, legacy_dir, CredentialSource.LEGACY_STATUS_SECRET),
    ):
        if _probe_unix_socket(sock_path):
            cred_src = (
                CredentialSource.ENV_STATUS_KEY
                if has_env_key
                else (default_cred if _readable_status_secret(state_dir) else CredentialSource.NONE)
            )
            return OperatorConnectionProfile(
                deployment_mode=DeploymentMode.USER_SERVICE,
                transport=ControlTransport.UNIX_TOKEN_SOCKET,
                endpoint=sock_path,
                expected_service_uid=os.geteuid(),
                release_id=None,
                credential_source=cred_src,
                state_dir=state_dir,
            )

    if locus_sock.parent.is_dir():
        cred_src = (
            CredentialSource.ENV_STATUS_KEY
            if has_env_key
            else (
                CredentialSource.STATE_DIR_STATUS_SECRET
                if _readable_status_secret(paths.state_dir)
                else CredentialSource.NONE
            )
        )
        return OperatorConnectionProfile(
            deployment_mode=DeploymentMode.USER_SERVICE,
            transport=ControlTransport.UNIX_TOKEN_SOCKET,
            endpoint=locus_sock,
            expected_service_uid=os.geteuid(),
            release_id=None,
            credential_source=cred_src,
            state_dir=paths.state_dir,
        )

    if legacy_dir.is_dir():
        cred_src = (
            CredentialSource.ENV_STATUS_KEY
            if has_env_key
            else (
                CredentialSource.LEGACY_STATUS_SECRET
                if _readable_status_secret(legacy_dir)
                else CredentialSource.NONE
            )
        )
        return OperatorConnectionProfile(
            deployment_mode=DeploymentMode.USER_SERVICE,
            transport=ControlTransport.UNIX_TOKEN_SOCKET,
            endpoint=legacy_sock,
            expected_service_uid=os.geteuid(),
            release_id=None,
            credential_source=cred_src,
            state_dir=legacy_dir,
        )

    # 4. Unconfigured.
    return OperatorConnectionProfile(
        deployment_mode=DeploymentMode.UNCONFIGURED,
        transport=ControlTransport.NONE,
        endpoint=locus_sock,
        expected_service_uid=None,
        release_id=None,
        credential_source=CredentialSource.NONE,
        state_dir=paths.state_dir,
    )


__all__ = [
    "ControlTransport",
    "CredentialSource",
    "DeploymentMode",
    "OperatorConnectionProfile",
    "OperatorDiscoveryContext",
    "resolve_operator_connection_profile",
]
