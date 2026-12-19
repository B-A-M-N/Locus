#!/usr/bin/python3
"""Canonical installed Locus operator CLI launcher (LOC-R19-02, LOC-R20-11).

Installed at ``/usr/local/bin/locus``. Uses a fixed trusted system interpreter
(``/usr/bin/python3``), enforces root-owned descriptor and application trust in
production, verifies artifact digest and supported CLI protocol version, and
execs that release's ``venv/bin/locus`` console script without leaking or
modifying privileges.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import stat
import sys
from typing import Sequence

DEFAULT_DESCRIPTOR = Path("/usr/local/share/locus/active-release.json")
DEFAULT_APPLICATIONS_ROOT = Path("/usr/local/share/locus/applications")
SUPPORTED_CLI_PROTOCOL_VERSIONS = (1, 2)
MAX_DESCRIPTOR_BYTES = 64 * 1024
_RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _verify_trusted_path_component(
    path: Path,
    *,
    require_root_owned: bool,
    allow_symlink: bool = False,
    label: str,
) -> os.stat_result:
    try:
        info = path.lstat()
    except OSError as exc:
        raise RuntimeError(f"{label} is unavailable at {path}.") from exc
    if not allow_symlink and stat.S_ISLNK(info.st_mode):
        raise RuntimeError(f"{label} {path} must not be a symlink.")
    if stat.S_IMODE(info.st_mode) & 0o022:
        raise RuntimeError(f"{label} {path} has unsafe group/world writable permissions.")
    if require_root_owned and info.st_uid != 0:
        raise RuntimeError(f"{label} {path} is not owned by root.")
    return info


def resolve_active_cli_executable(
    *,
    descriptor_path: Path | None = None,
    applications_root: Path = DEFAULT_APPLICATIONS_ROOT,
    require_root_owned: bool = True,
) -> tuple[Path, dict]:
    """Resolve and verify the active release's ``locus`` executable."""
    target = descriptor_path or Path(
        (os.environ.get("LOCUS_ACTIVE_RELEASE_DESCRIPTOR") or "").strip()
        or str(DEFAULT_DESCRIPTOR)
    )
    info = _verify_trusted_path_component(
        target, require_root_owned=require_root_owned, label="Active Locus release descriptor"
    )
    if not stat.S_ISREG(info.st_mode):
        raise RuntimeError(f"Active Locus release descriptor {target} is not a regular file.")
    if info.st_size <= 0 or info.st_size > MAX_DESCRIPTOR_BYTES:
        raise RuntimeError(f"Active Locus release descriptor {target} has an invalid size.")

    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"Active Locus release descriptor {target} is unreadable or invalid JSON.") from exc
    if not isinstance(data, dict) or data.get("schema_version") != 1:
        raise RuntimeError("Active Locus release descriptor has unsupported schema.")

    release_id = str(data.get("release_id") or "").strip()
    if not _RELEASE_ID_RE.fullmatch(release_id) or release_id in {".", ".."}:
        raise RuntimeError(f"Active Locus release descriptor has invalid release_id: {release_id!r}")

    # LOC-R20-11: Require supported CLI protocol version rather than accepting absence.
    cli_proto = data.get("cli_protocol_version")
    if type(cli_proto) is not int or cli_proto not in SUPPORTED_CLI_PROTOCOL_VERSIONS:
        raise RuntimeError(
            f"Active Locus release descriptor has missing or unsupported cli_protocol_version: {cli_proto!r}"
        )

    # LOC-R20-11: Require valid 64-hex artifact_identity rather than accepting absence.
    expected_digest = str(data.get("artifact_identity") or "").strip().lower()
    if not _HEX64_RE.fullmatch(expected_digest):
        raise RuntimeError("Active Locus release descriptor is missing a valid 64-hex artifact_identity.")

    app_root_raw = str(data.get("application_root") or "").strip()
    if not app_root_raw:
        raise RuntimeError("Active Locus release descriptor is missing application_root.")
    app_root = Path(app_root_raw)
    if not app_root.is_absolute():
        raise RuntimeError("Active Locus release descriptor application_root must be absolute.")
    try:
        resolved_root = app_root.resolve(strict=True)
    except OSError as exc:
        raise RuntimeError(
            f"Active Locus release root {app_root} does not exist or is unreadable."
        ) from exc
    resolved_parent = applications_root.resolve()
    try:
        resolved_root.relative_to(resolved_parent)
    except ValueError as exc:
        raise RuntimeError(
            f"Active Locus release root {resolved_root} is outside trusted applications directory {resolved_parent}."
        ) from exc

    # LOC-R20-11: Comprehensively verify ownership & non-writability of application path components.
    for path_comp, lbl in (
        (resolved_parent, "Trusted applications root"),
        (resolved_root, "Active release directory"),
        (resolved_root / "venv", "Active release venv"),
        (resolved_root / "venv" / "bin", "Active release venv/bin"),
    ):
        comp_info = _verify_trusted_path_component(
            path_comp, require_root_owned=require_root_owned, label=lbl
        )
        if not stat.S_ISDIR(comp_info.st_mode):
            raise RuntimeError(f"{lbl} {path_comp} is not a directory.")

    manifest_path = resolved_root / "release_manifest.json"
    m_info = _verify_trusted_path_component(
        manifest_path, require_root_owned=require_root_owned, label="Active release manifest"
    )
    if not stat.S_ISREG(m_info.st_mode):
        raise RuntimeError("Active release manifest is not a regular file.")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"Active release manifest is unreadable at {manifest_path}.") from exc

    if manifest.get("release_id") != release_id:
        raise RuntimeError("Active release manifest release_id disagrees with descriptor.")
    if str(manifest.get("artifact_identity") or "").strip().lower() != expected_digest:
        raise RuntimeError("Active release manifest artifact_identity disagrees with descriptor.")

    cli_path = resolved_root / "venv" / "bin" / "locus"
    cli_info = _verify_trusted_path_component(
        cli_path, require_root_owned=require_root_owned, label="Active release CLI executable"
    )
    if not stat.S_ISREG(cli_info.st_mode) or not os.access(cli_path, os.X_OK):
        raise RuntimeError(f"Active release CLI executable is missing or not executable: {cli_path}")

    return cli_path, data


def main(
    argv: Sequence[str] | None = None,
    *,
    descriptor_path: Path = DEFAULT_DESCRIPTOR,
    applications_root: Path = DEFAULT_APPLICATIONS_ROOT,
    require_root_owned: bool = True,
) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    try:
        cli_path, _desc = resolve_active_cli_executable(
            descriptor_path=descriptor_path,
            applications_root=applications_root,
            require_root_owned=require_root_owned,
        )
    except RuntimeError as exc:
        print(f"locus launcher error: {exc}", file=sys.stderr)
        return 1
    try:
        os.execv(str(cli_path), [str(cli_path), *args])
    except OSError as exc:
        print(
            f"locus launcher exec failed for {cli_path}: {exc}. "
            "If a release transition is in progress, retry once complete.",
            file=sys.stderr,
        )
        return 126
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
