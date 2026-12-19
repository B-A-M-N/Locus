"""Encrypted and explicitly opted-in plaintext file secret stores."""
from __future__ import annotations

import errno
import fcntl
import json
import logging
import os
import secrets
import stat
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, Iterator

from gateway.credentials.store import (
    CredentialUnavailable, PlaintextStoreRefused, SecretStore, SecretStoreError,
    SecretStoreUnavailable, SecretValue,
)
from gateway.environment import gateway_env

_logger = logging.getLogger("gateway.credentials.store")


class _AtomicFileStore:
    """Shared process-safe file and replacement plumbing for file stores."""

    def _initialize_file(self, directory: str | os.PathLike[str], name: str) -> None:
        self._directory = Path(
            os.path.abspath(os.fspath(Path(directory).expanduser()))
        )
        self._path = self._directory / name
        self._lock = threading.RLock()
        self._directory.mkdir(parents=True, exist_ok=True)
        self._lock_name = f".{name}.lock"
        with self._exclusive():
            try:
                fd = self._open_store_fd(os.O_RDONLY)
            except FileNotFoundError:
                return
            else:
                try:
                    os.fchmod(fd, 0o600)
                finally:
                    os.close(fd)

    @contextmanager
    def _exclusive(self) -> Iterator[None]:
        """Serialize read/modify/write transactions across threads and processes."""
        with self._lock:
            try:
                directory_fd = os.open(
                    self._directory,
                    os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                    | getattr(os, "O_NOFOLLOW", 0),
                )
            except OSError:
                raise SecretStoreError(
                    "credential secret-store directory is unavailable"
                ) from None
            self._directory_fd = directory_fd
            lock_fd = None
            try:
                try:
                    lock_fd = os.open(
                        self._lock_name,
                        os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
                        0o600,
                        dir_fd=self._directory_fd,
                    )
                except OSError:
                    raise SecretStoreError(
                        "credential secret-store lock is unavailable"
                    ) from None
                if not stat.S_ISREG(os.fstat(lock_fd).st_mode):
                    raise SecretStoreError(
                        "credential secret-store lock is not a regular file"
                    )
                if os.fstat(lock_fd).st_nlink != 1:
                    raise SecretStoreError(
                        "credential secret-store lock has unsafe hard links"
                    )
                os.fchmod(lock_fd, 0o600)
                fcntl.flock(lock_fd, fcntl.LOCK_EX)
                yield
            finally:
                if lock_fd is not None:
                    try:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    finally:
                        os.close(lock_fd)
                self._directory_fd = None
                os.close(directory_fd)

    def _open_store_fd(self, flags: int) -> int:
        try:
            before = os.stat(
                self._path.name,
                dir_fd=self._directory_fd,
                follow_symlinks=False,
            )
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                raise FileNotFoundError from None
            raise SecretStoreError(
                "credential secret-store path is unavailable"
            ) from None
        if not stat.S_ISREG(before.st_mode):
            raise SecretStoreError(
                "credential secret-store path is not a regular file or is a symlink"
            )
        if before.st_nlink != 1:
            raise SecretStoreError(
                "credential secret-store path has unsafe hard links"
            )
        try:
            fd = os.open(
                self._path.name,
                flags | getattr(os, "O_NOFOLLOW", 0)
                | getattr(os, "O_NONBLOCK", 0),
                dir_fd=self._directory_fd,
            )
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                raise FileNotFoundError from None
            raise SecretStoreError(
                "credential secret-store path is unavailable or is a symlink"
            ) from None
        opened = os.fstat(fd)
        if (not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1
                or (opened.st_dev, opened.st_ino)
                != (before.st_dev, before.st_ino)):
            os.close(fd)
            raise SecretStoreError(
                "credential secret-store path changed or is not a regular file"
            )
        return fd

    def _read_file(self) -> bytes | None:
        try:
            fd = self._open_store_fd(os.O_RDONLY)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as handle:
            return handle.read()

    def _atomic_write(self, payload: bytes) -> None:
        temp_name = f".{self._path.name}.{secrets.token_hex(12)}.tmp"
        try:
            fd = os.open(
                temp_name,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY
                | getattr(os, "O_NOFOLLOW", 0),
                0o600,
                dir_fd=self._directory_fd,
            )
        except OSError:
            raise SecretStoreError(
                "credential secret store cannot be updated"
            ) from None
        replaced = False
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            # Re-open the destination without following its final component:
            # an existing symlink is a configuration error, not a target to
            # overwrite or chmod.
            try:
                current_fd = self._open_store_fd(os.O_RDONLY)
            except FileNotFoundError:
                pass
            else:
                os.close(current_fd)
            os.replace(
                temp_name, self._path.name,
                src_dir_fd=self._directory_fd,
                dst_dir_fd=self._directory_fd,
            )
            replaced = True
            os.fsync(self._directory_fd)
        except OSError:
            if replaced:
                raise SecretStoreError(
                    "credential secret-store replacement is visible but its "
                    "directory durability is uncertain; reconcile before retry"
                ) from None
            raise SecretStoreError(
                "credential secret store could not be durably updated"
            ) from None
        finally:
            try:
                os.unlink(temp_name, dir_fd=self._directory_fd)
            except FileNotFoundError:
                pass


def _import_keyring() -> object | None:
    """Use the shared injectable keyring loader from the store boundary."""
    from gateway.credentials.store import _import_keyring as import_keyring
    return import_keyring()

MASTER_KEY_ENV_VAR = "LOCUS_CREDENTIALS_MASTER_KEY"


MASTER_KEY_SERVICE = "locus-credentials"
LEGACY_MASTER_KEY_SERVICE = "fi-gateway-credentials"


MASTER_KEY_USER = "master-key"


class EncryptedFileSecretStore(_AtomicFileStore, SecretStore):
    """Local file encrypted at rest with `cryptography.fernet.Fernet`.

    Master-key resolution order (never hard-coded, never logged):
      1. explicit `master_key` argument;
      2. the environment variable `master_key_env`
         (default LOCUS_CREDENTIALS_MASTER_KEY; legacy names remain aliases);
      3. the OS keyring (`keyring_service`/`keyring_user`);
      4. generate a fresh Fernet key and PERSIST it to the keyring — if
         the keyring is unavailable there is no durable place for a
         master key, so initialization fails with a clear error rather
         than inventing an unrecoverable key.
    """

    name = "encrypted-file"

    def __init__(
        self,
        directory: str | os.PathLike[str],
        *,
        master_key: str | bytes | None = None,
        master_key_env: str = MASTER_KEY_ENV_VAR,
        keyring_service: str = MASTER_KEY_SERVICE,
        keyring_user: str = MASTER_KEY_USER,
        keyring_module: object | None = None,
    ) -> None:
        self._keyring_module = (
            keyring_module if keyring_module is not None else _import_keyring()
        )
        resolved = self._resolve_master_key(
            master_key=master_key,
            master_key_env=master_key_env,
            keyring_service=keyring_service,
            keyring_user=keyring_user,
        )
        from cryptography.fernet import Fernet, InvalidToken

        self._fernet_cls = Fernet
        self._invalid_token_exc = InvalidToken
        try:
            self._fernet = Fernet(resolved)
        except Exception as exc:
            # Never echo the key value into the error message.
            raise SecretStoreError(
                "the encrypted-file master key is not a valid Fernet key "
                f"(source: {self._key_source}); refusing to start with a "
                "broken key"
            ) from exc
        self._initialize_file(directory, "secrets.enc")
        self._entries: Dict[str, str] = {}
        with self._exclusive():
            loaded = self._load_unlocked()
            if loaded is None:
                self._entries = {}
                self._persist_unlocked({})
            else:
                self._entries = loaded

    # -- key resolution --------------------------------------------------

    _key_source: str = "unknown"

    def _resolve_master_key(
        self,
        *,
        master_key: str | bytes | None,
        master_key_env: str,
        keyring_service: str,
        keyring_user: str,
    ) -> bytes:
        if master_key is not None:
            self._key_source = "argument"
            return master_key if isinstance(master_key, bytes) else (
                master_key.encode("utf-8")
            )
        env_value = (
            gateway_env(master_key_env)
            if master_key_env.startswith(("LOCUS_", "FI_GW_", "FI_GATEWAY_"))
            else os.environ.get(master_key_env))
        if env_value:
            self._key_source = f"env:{master_key_env}"
            return env_value.encode("utf-8")
        if self._keyring_module is not None:
            try:
                stored = self._keyring_module.get_password(
                    keyring_service, keyring_user
                )
                source_service = keyring_service
                if not stored and keyring_service == MASTER_KEY_SERVICE:
                    stored = self._keyring_module.get_password(
                        LEGACY_MASTER_KEY_SERVICE, keyring_user)
                    if stored:
                        source_service = LEGACY_MASTER_KEY_SERVICE
            except Exception:
                stored = None
            if stored:
                self._key_source = f"keyring:{source_service}/{keyring_user}"
                return stored.encode("utf-8")
            # No key anywhere: generate one and persist it to the keyring
            # so subsequent runs reuse it. If that is impossible, fail
            # loudly instead of inventing an unrecoverable key.
            from cryptography.fernet import Fernet

            generated = Fernet.generate_key()
            try:
                self._keyring_module.set_password(
                    keyring_service, keyring_user, generated.decode("ascii")
                )
            except Exception as exc:
                raise SecretStoreUnavailable(
                    "no master key was found in the environment variable "
                    f"{master_key_env!r} or the OS keyring, and a freshly "
                    "generated key could not be persisted to the keyring "
                    f"({type(exc).__name__}); refusing to start with an "
                    "unrecoverable master key"
                ) from exc
            self._key_source = f"keyring:{keyring_service}/{keyring_user} (generated)"
            return generated
        raise SecretStoreUnavailable(
            "no master key source is available for the encrypted-file "
            f"secret store: set the {master_key_env!r} environment "
            "variable or make the OS keyring available"
        )

    # -- file plumbing ----------------------------------------------------

    def _load_unlocked(self) -> Dict[str, str] | None:
        blob = self._read_file()
        if blob is None:
            return None
        if not blob:
            raise SecretStoreError(
                "the encrypted-file secret store is unreadable: empty file"
            )
        from cryptography.fernet import InvalidToken

        try:
            plain = self._fernet.decrypt(blob)
            data = json.loads(plain.decode("utf-8"))
        except self._invalid_token_exc as exc:
            raise SecretStoreError(
                "the encrypted-file secret store could not be decrypted "
                "with the configured master key (wrong key or corrupted "
                "file); refusing to start"
            ) from exc
        except Exception as exc:
            raise SecretStoreError(
                "the encrypted-file secret store is unreadable: "
                f"{type(exc).__name__}"
            ) from exc
        if not isinstance(data, dict):
            raise SecretStoreError(
                "the encrypted-file secret store has an unexpected format"
            )
        return {str(k): str(v) for k, v in data.items()}

    def _persist_unlocked(self, entries: Dict[str, str]) -> None:
        from cryptography.fernet import InvalidToken  # noqa: F401 - consistency

        blob = self._fernet.encrypt(
            json.dumps(entries, sort_keys=True).encode("utf-8")
        )
        self._atomic_write(blob)

    # -- SecretStore interface --------------------------------------------

    def put(self, ref: str, secret: SecretValue) -> None:
        token = self._fernet.encrypt(secret.reveal().encode("utf-8")).decode(
            "ascii"
        )
        with self._exclusive():
            entries = dict(self._load_unlocked() or {})
            entries[ref] = token
            self._persist_unlocked(entries)
            self._entries = entries

    def get(self, ref: str) -> SecretValue:
        with self._exclusive():
            entries = self._load_unlocked() or {}
        if ref not in entries:
            raise CredentialUnavailable(f"secret {ref!r} is not available")
        plain = self._fernet.decrypt(entries[ref].encode("ascii"))
        return SecretValue(plain.decode("utf-8"))

    def delete(self, ref: str) -> None:
        with self._exclusive():
            entries = dict(self._load_unlocked() or {})
            entries.pop(ref, None)
            self._persist_unlocked(entries)
            self._entries = entries


_PLAINTEXT_OPT_IN_ENV = "LOCUS_ALLOW_PLAINTEXT_SECRETS"


_PLAINTEXT_OPT_IN_VALUES = frozenset({"1", "true", "yes", "on"})


def _plaintext_opted_in(allow_plaintext: bool) -> bool:
    """Explicit operator opt-in for the last-resort plaintext store."""
    return allow_plaintext or (
        (gateway_env(_PLAINTEXT_OPT_IN_ENV, "") or "").strip().lower()
        in _PLAINTEXT_OPT_IN_VALUES
    )


class PlaintextFileSecretStore(_AtomicFileStore, SecretStore):
    """LAST-RESORT local plaintext store (0600), never a silent default.

    Refuses to initialise unless the operator explicitly opts in via
    `allow_plaintext=True` or the LOCUS_ALLOW_PLAINTEXT_SECRETS
    environment variable, and logs a loud warning when it does run.
    """

    name = "plaintext-file"

    def __init__(
        self,
        directory: str | os.PathLike[str],
        *,
        allow_plaintext: bool = False,
    ) -> None:
        if not _plaintext_opted_in(allow_plaintext):
            raise PlaintextStoreRefused(
                "the plaintext secret store was refused: storing provider "
                "keys unencrypted is a last resort and requires an explicit "
                "operator opt-in (allow_plaintext=True or the "
                f"{_PLAINTEXT_OPT_IN_ENV} environment variable)"
            )
        _logger.warning(
            "PLAINTEXT credential storage is ENABLED (directory=%s): "
            "provider keys are stored unencrypted at rest with file "
            "permissions 0600. Move to the OS keyring or the encrypted "
            "file store as soon as possible.",
            str(directory),
        )
        self._initialize_file(directory, "secrets.json")
        with self._exclusive():
            if self._load_unlocked() is None:
                self._persist_unlocked({})

    def _load_unlocked(self) -> Dict[str, str] | None:
        payload = self._read_file()
        if payload is None:
            return None
        if not payload:
            raise SecretStoreError(
                "the plaintext secret store is unreadable: empty file"
            )
        try:
            data = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SecretStoreError("the plaintext secret store is unreadable") from exc
        if not isinstance(data, dict):
            raise SecretStoreError(
                "the plaintext secret store has an unexpected format"
            )
        return {str(k): str(v) for k, v in data.items()}

    def _persist_unlocked(self, entries: Dict[str, str]) -> None:
        self._atomic_write(json.dumps(entries, sort_keys=True).encode("utf-8"))

    def put(self, ref: str, secret: SecretValue) -> None:
        with self._exclusive():
            entries = self._load_unlocked() or {}
            entries[ref] = secret.reveal()
            self._persist_unlocked(entries)

    def get(self, ref: str) -> SecretValue:
        with self._exclusive():
            entries = self._load_unlocked() or {}
        if ref not in entries:
            raise CredentialUnavailable(f"secret {ref!r} is not available")
        return SecretValue(entries[ref])

    def delete(self, ref: str) -> None:
        with self._exclusive():
            entries = self._load_unlocked() or {}
            entries.pop(ref, None)
            self._persist_unlocked(entries)
