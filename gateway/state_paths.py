"""Canonical filesystem locations for Locus-owned state.

This module resolves paths only. The database, credential and control
owners remain responsible for their own persistence and permissions.
"""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path

from gateway.environment import gateway_env


def _configured_path(name: str) -> Path | None:
    value = (gateway_env(name, "") or "").strip()
    if not value:
        return None
    raw_path = Path(value)
    if not raw_path.is_absolute():
        raise ValueError(f"LOCUS_{name} must be an absolute path")
    return Path(os.path.expanduser(value))


def state_dir_is_configured() -> bool:
    return _configured_path("STATE_DIR") is not None


def launcher_state_dir(*, home: str | os.PathLike[str] | None = None) -> Path:
    """Resolve the launcher-owned state root without creating it.

    An explicit service root wins. For legacy interactive installs, preserve
    the launcher's existing preference for an already-created default state
    directory, then an existing ``.fi-gateway`` directory. The final path is
    returned even when it does not exist so callers can decide whether their
    operation is allowed to create it.
    """
    paths = locus_state_paths(home=home)
    if state_dir_is_configured() or paths.state_dir.is_dir():
        return paths.state_dir
    home_path = Path(os.path.expanduser("~") if home is None else home).expanduser()
    legacy = home_path / ".fi-gateway"
    return legacy if legacy.is_dir() else paths.state_dir


@dataclass(frozen=True)
class LocusStatePaths:
    """Resolved application state, configuration and runtime directories."""

    state_dir: Path
    config_dir: Path
    runtime_dir: Path


def locus_state_paths(*, home: str | os.PathLike[str] | None = None,
                      use_xdg_state: bool = False) -> LocusStatePaths:
    """Resolve Locus paths without creating directories or changing modes.

    ``LOCUS_STATE_DIR`` is the service-level state root. Existing per-store
    settings remain higher priority at their owners. ``use_xdg_state`` is
    opt-in for owners that already honored ``XDG_STATE_HOME``; other owners
    keep their historical home-based default.
    """
    home_path = Path(os.path.expanduser("~") if home is None else home).expanduser()

    state = _configured_path("STATE_DIR")
    if state is None:
        xdg_state = (os.environ.get("XDG_STATE_HOME", "").strip()
                     if use_xdg_state else "")
        state_base = Path(os.path.expanduser(xdg_state)) if xdg_state else home_path / ".local" / "state"
        if not state_base.is_absolute():
            state_base = home_path / ".local" / "state"
        state = state_base / "locus"

    config = _configured_path("CONFIG_DIR")
    if config is None:
        xdg_config = os.environ.get("XDG_CONFIG_HOME", "").strip()
        config_base = Path(os.path.expanduser(xdg_config)) if xdg_config else home_path / ".config"
        if not config_base.is_absolute():
            config_base = home_path / ".config"
        config = config_base / "locus"

    runtime = _configured_path("RUNTIME_DIR") or state

    return LocusStatePaths(state, config, runtime)


__all__ = [
    "LocusStatePaths", "locus_state_paths", "state_dir_is_configured",
    "launcher_state_dir",
]
