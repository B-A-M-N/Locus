"""Root-controlled active-application descriptor and CLI PATH hygiene (LOC-R19-02).

This module is standard-library only so it can be imported by the gateway,
the operator CLI, the canonical installed CLI launcher, and the privileged
deployment executor without third-party dependencies.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import time
from typing import Any, Mapping, Sequence

DEFAULT_ACTIVE_RELEASE_DESCRIPTOR = Path("/usr/local/share/locus/active-release.json")
DEFAULT_CANONICAL_CLI_PATH = Path("/usr/local/bin/locus")
DEFAULT_APPLICATIONS_ROOT = Path("/usr/local/share/locus/applications")
DEFAULT_OPERATOR_CONTROL_SOCKET = Path("/run/locus-operator/control.sock")

CLI_PROTOCOL_VERSION = 2
SUPPORTED_CLI_PROTOCOL_VERSIONS = (1, 2)
MAX_DESCRIPTOR_BYTES = 64 * 1024

_RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class ActiveReleaseDescriptor:
    """Verified root-controlled descriptor naming the active system release."""

    schema_version: int
    deployment_mode: str
    release_id: str
    application_root: Path
    source_commit: str
    artifact_identity: str
    cli_protocol_version: int
    operator_control_socket: Path
    gateway_service_uid: int | None
    updated_unix: int
    descriptor_path: Path

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "deployment_mode": self.deployment_mode,
            "release_id": self.release_id,
            "application_root": str(self.application_root),
            "source_commit": self.source_commit,
            "artifact_identity": self.artifact_identity,
            "cli_protocol_version": self.cli_protocol_version,
            "operator_control_socket": str(self.operator_control_socket),
            "gateway_service_uid": self.gateway_service_uid,
            "updated_unix": self.updated_unix,
        }


def active_release_descriptor_path() -> Path:
    """Resolve the active-release descriptor path, honoring test overrides."""
    override = (os.environ.get("LOCUS_ACTIVE_RELEASE_DESCRIPTOR") or "").strip()
    if override:
        return Path(override)
    return DEFAULT_ACTIVE_RELEASE_DESCRIPTOR


def read_active_release_descriptor(
    path: str | os.PathLike[str] | None = None,
    *,
    require_root_owned: bool = False,
) -> tuple[ActiveReleaseDescriptor | None, str]:
    """Safely read and validate the active-application descriptor.

    Returns ``(descriptor, "")`` on success or ``(None, reason_code)`` when
    missing, unreadable, symlinked, world-writable, or malformed.
    """
    target = Path(path) if path is not None else active_release_descriptor_path()
    try:
        info = target.lstat()
    except FileNotFoundError:
        return None, "missing"
    except PermissionError:
        return None, "unreadable"
    except OSError:
        return None, "stat_failed"

    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        return None, "unsafe_file_type"
    if info.st_size <= 0 or info.st_size > MAX_DESCRIPTOR_BYTES:
        return None, "invalid_size"
    if stat.S_IMODE(info.st_mode) & 0o022:
        return None, "unsafe_permissions"
    if require_root_owned and info.st_uid != 0:
        return None, "untrusted_owner"

    try:
        raw = target.read_bytes()
    except PermissionError:
        return None, "unreadable"
    except OSError:
        return None, "read_failed"

    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, "malformed_json"
    if not isinstance(data, dict):
        return None, "malformed_payload"

    schema_version = data.get("schema_version")
    if type(schema_version) is not int or schema_version != 1:
        return None, "unsupported_schema"

    deployment_mode = str(data.get("deployment_mode") or "").strip()
    if deployment_mode not in {"system_service", "isolated_qualification"}:
        return None, "invalid_deployment_mode"

    release_id = str(data.get("release_id") or "").strip()
    if not _RELEASE_ID_RE.fullmatch(release_id) or release_id in {".", ".."}:
        return None, "invalid_release_id"

    app_root_raw = str(data.get("application_root") or "").strip()
    if not app_root_raw:
        return None, "missing_application_root"
    app_root = Path(app_root_raw)
    if not app_root.is_absolute():
        return None, "relative_application_root"

    source_commit = str(data.get("source_commit") or "").strip()
    artifact_identity = str(data.get("artifact_identity") or "").strip().lower()
    if artifact_identity and not _HEX64_RE.fullmatch(artifact_identity):
        return None, "invalid_artifact_identity"

    proto = data.get("cli_protocol_version", 1)
    if type(proto) is not int or proto < 1:
        return None, "invalid_cli_protocol_version"

    op_sock_raw = str(
        data.get("operator_control_socket") or DEFAULT_OPERATOR_CONTROL_SOCKET
    ).strip()
    op_sock = Path(op_sock_raw)
    if not op_sock.is_absolute():
        return None, "relative_operator_control_socket"

    gw_uid = data.get("gateway_service_uid")
    if gw_uid is not None and (type(gw_uid) is not int or gw_uid < 0):
        return None, "invalid_gateway_service_uid"

    updated_unix = data.get("updated_unix", 0)
    if type(updated_unix) is not int or updated_unix < 0:
        updated_unix = 0

    return ActiveReleaseDescriptor(
        schema_version=schema_version,
        deployment_mode=deployment_mode,
        release_id=release_id,
        application_root=app_root,
        source_commit=source_commit,
        artifact_identity=artifact_identity,
        cli_protocol_version=proto,
        operator_control_socket=op_sock,
        gateway_service_uid=gw_uid,
        updated_unix=updated_unix,
        descriptor_path=target,
    ), ""


def write_active_release_descriptor(
    path: str | os.PathLike[str],
    *,
    release_id: str,
    application_root: str | os.PathLike[str],
    source_commit: str,
    artifact_identity: str,
    operator_control_socket: str | os.PathLike[str] = DEFAULT_OPERATOR_CONTROL_SOCKET,
    gateway_service_uid: int | None = None,
    deployment_mode: str = "system_service",
    cli_protocol_version: int = CLI_PROTOCOL_VERSION,
) -> Path:
    """Atomically write the active-application descriptor with mode 0644."""
    target = Path(path)
    if not _RELEASE_ID_RE.fullmatch(release_id) or release_id in {".", ".."}:
        raise ValueError(f"invalid release_id: {release_id!r}")
    app_root = Path(application_root)
    if not app_root.is_absolute():
        raise ValueError("application_root must be absolute")
    op_sock = Path(operator_control_socket)
    if not op_sock.is_absolute():
        raise ValueError("operator_control_socket must be absolute")

    payload = {
        "schema_version": 1,
        "deployment_mode": deployment_mode,
        "release_id": release_id,
        "application_root": str(app_root),
        "source_commit": str(source_commit or ""),
        "artifact_identity": str(artifact_identity or "").lower(),
        "cli_protocol_version": int(cli_protocol_version),
        "operator_control_socket": str(op_sock),
        "gateway_service_uid": gateway_service_uid,
        "updated_unix": int(time.time()),
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".active-release.", dir=str(target.parent)
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, target)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return target


def cli_protocol_compatible(
    cli_version: int,
    *,
    supported_versions: Sequence[int] = SUPPORTED_CLI_PROTOCOL_VERSIONS,
) -> bool:
    """Return True iff the CLI protocol version is supported by this release."""
    return type(cli_version) is int and cli_version in set(supported_versions)


def _is_under_home(path: Path, home: Path) -> bool:
    try:
        path.resolve().relative_to(home.resolve())
        return True
    except (OSError, ValueError):
        try:
            path.relative_to(home)
            return True
        except ValueError:
            return False


def inspect_cli_path_shadowing(
    *,
    active_descriptor: ActiveReleaseDescriptor | None = None,
    path_env: str | None = None,
    current_executable: str | os.PathLike[str] | None = None,
    canonical_cli_path: Path = DEFAULT_CANONICAL_CLI_PATH,
    home_dir: Path | None = None,
) -> dict[str, Any]:
    """Inspect PATH for the selected ``locus`` executable and stale shadowing.

    Detects when a user-local executable (such as ``~/.local/bin/locus``
    pointing into an older user-local release) shadows the canonical system
    launcher (``/usr/local/bin/locus``).
    """
    if active_descriptor is None:
        active_descriptor, _ = read_active_release_descriptor()
    raw_path = os.environ.get("PATH", "") if path_env is None else path_env
    home = Path(home_dir) if home_dir is not None else Path.home()

    discovered: list[dict[str, Any]] = []
    seen_dirs: set[str] = set()
    for entry in raw_path.split(os.pathsep):
        if not entry or entry in seen_dirs:
            continue
        seen_dirs.add(entry)
        candidate = Path(entry) / "locus"
        try:
            if not candidate.exists() or candidate.is_dir():
                continue
            if not os.access(candidate, os.X_OK):
                continue
            resolved = candidate.resolve(strict=True)
        except OSError:
            continue
        discovered.append({
            "entry": str(candidate),
            "resolved": str(resolved),
            "is_user_local": _is_under_home(candidate, home) or _is_under_home(resolved, home),
            "is_canonical": candidate == canonical_cli_path or resolved == canonical_cli_path,
        })

    selected = discovered[0] if discovered else None
    canonical_present = any(item["is_canonical"] for item in discovered) or (
        canonical_cli_path.is_file() and os.access(canonical_cli_path, os.X_OK)
    )
    shadowed_by_user_local = False
    stale_executables: list[str] = []
    warnings: list[str] = []

    active_release_id = active_descriptor.release_id if active_descriptor else None
    active_root_str = str(active_descriptor.application_root) if active_descriptor else None

    if selected is not None and active_descriptor is not None:
        if selected["is_user_local"] and not selected["is_canonical"]:
            shadowed_by_user_local = True
            stale_executables.append(selected["entry"])
            warnings.append(
                f"PATH resolves 'locus' to user-local executable {selected['entry']} "
                f"(-> {selected['resolved']}), shadowing system release {active_release_id}."
            )
        elif (
            active_root_str
            and not selected["is_canonical"]
            and active_root_str not in selected["resolved"]
        ):
            stale_executables.append(selected["entry"])
            warnings.append(
                f"PATH resolves 'locus' to {selected['entry']} (-> {selected['resolved']}), "
                f"which does not match active release {active_release_id}."
            )

    current_exe_str = str(Path(current_executable).resolve()) if current_executable else None
    protocol_compatible: bool | None = None
    if active_descriptor is not None:
        protocol_compatible = cli_protocol_compatible(active_descriptor.cli_protocol_version)
        if not protocol_compatible:
            warnings.append(
                f"Active release CLI protocol version {active_descriptor.cli_protocol_version} "
                f"is incompatible with supported versions {SUPPORTED_CLI_PROTOCOL_VERSIONS}."
            )

    return {
        "selected_executable": selected["entry"] if selected else None,
        "resolved_target": selected["resolved"] if selected else None,
        "current_executable": current_exe_str,
        "canonical_executable": str(canonical_cli_path),
        "canonical_present": canonical_present,
        "shadowed_by_user_local": shadowed_by_user_local,
        "stale_executables": stale_executables,
        "active_release_id": active_release_id,
        "protocol_compatible": protocol_compatible,
        "discovered": discovered,
        "warnings": warnings,
    }


def transition_shadowing_user_cli(
    *,
    user_cli_path: Path | None = None,
    canonical_cli_path: Path = DEFAULT_CANONICAL_CLI_PATH,
    backup_suffix: str = ".pre-system-migration.bak",
    path_env: str | None = None,
) -> dict[str, Any]:
    """Safely transition a stale user-local ``~/.local/bin/locus`` shadowing the canonical launcher (LOC-R20-11).

    Preserves the old executable/symlink reference by renaming it rather than
    deleting it, verifies the canonical launcher is executable, and reports
    the post-transition PATH resolution.
    """
    target = user_cli_path or (Path.home() / ".local" / "bin" / "locus")
    if not (canonical_cli_path.is_file() and os.access(canonical_cli_path, os.X_OK)):
        raise RuntimeError(
            f"Refusing to transition {target}: canonical launcher {canonical_cli_path} is not installed or executable."
        )
    if not (target.exists() or target.is_symlink()):
        return {
            "transitioned": False,
            "action": "already_absent",
            "user_cli_path": str(target),
            "canonical_cli_path": str(canonical_cli_path),
            "preserved_backup_path": None,
        }
    try:
        if target.resolve() == canonical_cli_path.resolve():
            return {
                "transitioned": False,
                "action": "already_canonical",
                "user_cli_path": str(target),
                "canonical_cli_path": str(canonical_cli_path),
                "preserved_backup_path": None,
            }
    except OSError:
        pass

    backup_path = target.with_name(target.name + backup_suffix)
    if backup_path.exists() or backup_path.is_symlink():
        backup_path = target.with_name(f"{target.name}{backup_suffix}.{int(time.time())}")
    os.replace(target, backup_path)
    post_inspection = inspect_cli_path_shadowing(
        path_env=path_env,
        canonical_cli_path=canonical_cli_path,
        home_dir=target.parent.parent.parent if len(target.parents) >= 3 else Path.home(),
    )
    return {
        "transitioned": True,
        "action": "renamed_to_backup",
        "user_cli_path": str(target),
        "canonical_cli_path": str(canonical_cli_path),
        "preserved_backup_path": str(backup_path),
        "post_transition_selected": post_inspection.get("selected_executable"),
        "shadowed_by_user_local": post_inspection.get("shadowed_by_user_local"),
    }


__all__ = [
    "ActiveReleaseDescriptor",
    "CLI_PROTOCOL_VERSION",
    "DEFAULT_ACTIVE_RELEASE_DESCRIPTOR",
    "DEFAULT_APPLICATIONS_ROOT",
    "DEFAULT_CANONICAL_CLI_PATH",
    "DEFAULT_OPERATOR_CONTROL_SOCKET",
    "SUPPORTED_CLI_PROTOCOL_VERSIONS",
    "active_release_descriptor_path",
    "cli_protocol_compatible",
    "inspect_cli_path_shadowing",
    "read_active_release_descriptor",
    "transition_shadowing_user_cli",
    "write_active_release_descriptor",
]
