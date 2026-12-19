"""Isolated development CLI entry point (``locus-dev``) (LOC-R23).

Runs Locus commands (``locus-dev``, ``locus-dev status``, ``locus-dev doctor``,
``locus-dev pause``, ``locus-dev resume``, etc.) against an isolated per-user
development state directory, control socket, and loopback port so editable
development can never accidentally discover or mutate the installed production
system service.
"""
from __future__ import annotations

import os
from pathlib import Path
import sys
from typing import Mapping, Sequence

from gateway.runtime import entrypoint as _entrypoint

DEFAULT_DEV_PORT = 18869
_PRODUCTION_PATH_PREFIXES = (
    "/run/locus-operator",
    "/var/lib/locus",
    "/usr/local/share/locus",
    "/etc/locus",
)


def _is_production_path(raw_path: str) -> bool:
    """Return True if *raw_path* targets a protected production system path."""
    if not raw_path:
        return False
    normalized = os.path.normpath(os.path.abspath(os.path.expanduser(raw_path)))
    for prefix in _PRODUCTION_PATH_PREFIXES:
        if (
            normalized == prefix
            or normalized.startswith(prefix + os.sep)
            or normalized.startswith(prefix + "-")
        ):
            return True
    return False


def _validate_dev_path(label: str, raw_path: str) -> str:
    if _is_production_path(raw_path):
        raise ValueError(
            f"locus-dev refuses to target production path for {label}: {raw_path!r}. "
            "Use the canonical 'locus' command to operate installed production."
        )
    return str(Path(raw_path).expanduser().resolve())


def default_dev_state_dir(env: Mapping[str, str] | None = None) -> Path:
    source = os.environ if env is None else env
    configured = (source.get("LOCUS_DEV_STATE_DIR") or "").strip()
    if configured:
        return Path(_validate_dev_path("LOCUS_DEV_STATE_DIR", configured))
    xdg_state = (source.get("XDG_STATE_HOME") or "").strip()
    if xdg_state:
        base = Path(xdg_state).expanduser()
    else:
        home = (source.get("HOME") or "").strip()
        base = (Path(home) if home else Path.home()) / ".local" / "state"
    return (base / "locus-dev").resolve()


def build_dev_environment(
    base_env: Mapping[str, str] | None = None,
    *,
    state_dir: str | Path | None = None,
    port: int | None = None,
) -> dict[str, str]:
    """Construct an isolated development environment that cannot discover production."""
    env = dict(os.environ if base_env is None else base_env)

    # Fail closed if caller explicitly pointed dev execution at production paths.
    for var_name in ("LOCUS_DEV_STATE_DIR", "LOCUS_STATE_DIR", "LOCUS_CONTROL_SOCKET"):
        val = (env.get(var_name) or "").strip()
        if val:
            _validate_dev_path(var_name, val)

    if state_dir is not None:
        resolved_state = Path(_validate_dev_path("state_dir", str(state_dir)))
    else:
        resolved_state = default_dev_state_dir(env)

    if port is not None:
        dev_port = int(port)
    else:
        raw_port = (env.get("LOCUS_DEV_PORT") or "").strip()
        dev_port = int(raw_port) if raw_port else DEFAULT_DEV_PORT

    # Always pin active-release descriptor and system operator socket to non-existent
    # paths inside the dev state dir so production auto-discovery is impossible.
    env["LOCUS_ACTIVE_RELEASE_DESCRIPTOR"] = str(resolved_state / "no-active-release.json")
    env["LOCUS_SYSTEM_OPERATOR_SOCKET"] = str(resolved_state / "no-system-operator.sock")
    env["LOCUS_STATE_DIR"] = str(resolved_state)
    env["LOCUS_CONTROL_SOCKET"] = str(resolved_state / "control.sock")
    env["LOCUS_PORT"] = str(dev_port)
    return env


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for the ``locus-dev`` console script."""
    try:
        dev_env = build_dev_environment()
    except ValueError as exc:
        print(f"locus-dev: {exc}", file=sys.stderr)
        return 2

    saved: dict[str, str | None] = {}
    managed_keys = (
        "LOCUS_ACTIVE_RELEASE_DESCRIPTOR",
        "LOCUS_SYSTEM_OPERATOR_SOCKET",
        "LOCUS_STATE_DIR",
        "LOCUS_CONTROL_SOCKET",
        "LOCUS_PORT",
    )
    for key in managed_keys:
        saved[key] = os.environ.get(key)
        os.environ[key] = dev_env[key]
    try:
        return int(_entrypoint.main(list(argv) if argv is not None else None) or 0)
    finally:
        for key, prev in saved.items():
            if prev is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = prev


if __name__ == "__main__":
    raise SystemExit(main())
