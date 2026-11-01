"""Durable credential-manager construction shared by gateway and receiver."""

from __future__ import annotations

import os
import stat
from pathlib import Path

from gateway.credentials.manager import CredentialManager
from gateway.credentials.store import open_credential_store
from gateway.environment import gateway_env


ENABLE_ENV = "LOCUS_CREDENTIAL_MANAGER"
STORE_DIR_ENV = "LOCUS_CREDENTIAL_STORE_DIR"
SECRET_BACKEND_ENV = "LOCUS_CREDENTIAL_SECRET_BACKEND"
MASTER_KEY_ENV = "LOCUS_CREDENTIALS_MASTER_KEY"


def _enabled(value: str) -> bool:
    return value.strip().lower() in ("1", "true", "yes", "on")


def _default_store_directory() -> Path:
    """Use Locus state by default, preserving an existing FI store in place."""
    legacy = Path.home() / ".local" / "state" / "fi-gateway" / "credentials"
    if legacy.exists():
        return legacy
    return Path.home() / ".local" / "state" / "locus" / "credentials"


def _configured_settings_key() -> tuple | None:
    """Effective durable-manager settings, or None when disabled.

    C2-03: the settings that select WHICH manager runs -- enablement,
    store directory, secret backend, and master-key presence. A reload
    whose settings differ from the running manager's stamped key must
    construct a fresh manager instead of reusing a stale one; an
    explicit disable retires the manager (pinned generations keep
    their own reference until they drain).
    """
    if not _enabled(gateway_env(ENABLE_ENV, "") or ""):
        return None
    configured = (gateway_env(STORE_DIR_ENV, "") or "").strip()
    directory = str(Path(configured).expanduser() if configured else _default_store_directory())
    backend = (gateway_env(SECRET_BACKEND_ENV, "auto") or "auto").strip().lower() or "auto"
    master_key = bool(gateway_env(MASTER_KEY_ENV, ""))
    return ("v1", directory, backend, master_key)


def credential_manager_from_env(previous: CredentialManager | None = None):
    """Reuse the running manager or construct the configured durable manager.

    The manager is deliberately opt-in to preserve deployments that still
    resolve upstream keys from environment variables. Plaintext storage is
    never selected here.

    C2-03: reuse requires identical effective settings. Enabling,
    disabling, or changing the store directory, backend, or master-key
    presence builds (or retires) the manager under the validated
    lifecycle below instead of silently keeping a stale one.
    """
    key = _configured_settings_key()
    if key is None:
        return None
    if previous is not None and getattr(
            previous, "gateway_settings_key", None) == key:
        return previous

    configured = (gateway_env(STORE_DIR_ENV, "") or "").strip()
    directory = Path(configured).expanduser() if configured else _default_store_directory()
    if not directory.is_absolute():
        raise ValueError(f"{STORE_DIR_ENV} must be an absolute path")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        directory_info = directory.lstat()
    except OSError as exc:
        raise ValueError("credential store directory is unavailable") from exc
    if (not stat.S_ISDIR(directory_info.st_mode)
            or directory_info.st_uid != os.geteuid()):
        raise ValueError("credential store directory must be a real directory")
    os.chmod(directory, 0o700)

    backend = (gateway_env(SECRET_BACKEND_ENV, "auto") or "auto").strip().lower() or "auto"
    if backend in ("plaintext-file", "memory"):
        raise ValueError("the gateway runtime requires a durable, non-plaintext credential backend")

    metadata_path = directory / "credentials.sqlite3"
    try:
        metadata_info = metadata_path.lstat()
    except FileNotFoundError:
        metadata_info = None
    if metadata_info is not None:
        if (not stat.S_ISREG(metadata_info.st_mode)
                or metadata_info.st_uid != os.geteuid()):
            raise ValueError("credential metadata database must be a recipient-owned regular file")
        os.chmod(metadata_path, 0o600)

    # No os.umask() here: the process umask is global and mutating it
    # races every other thread. Permissions are enforced explicitly with
    # os.chmod after creation instead (residual note: files are briefly
    # created under the ambient umask, so run with a restrictive umask
    # such as 077 in production).
    store, _backend_name = open_credential_store(
        directory,
        secret_backend=backend,
        master_key=os.environ.get(MASTER_KEY_ENV) or None,
    )
    if metadata_path.exists():
        os.chmod(metadata_path, 0o600)
    manager = CredentialManager(store)
    # Stamp the effective settings so a later reload can tell a stale
    # manager from a current one (C2-03).
    manager.gateway_settings_key = _configured_settings_key()
    return manager
