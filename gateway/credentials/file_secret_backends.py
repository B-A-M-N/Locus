"""Encrypted and explicitly opted-in plaintext file secret stores."""
from __future__ import annotations

import json
import logging
import os
import threading
from pathlib import Path
from typing import Dict

from gateway.credentials.store import (
    CredentialUnavailable, PlaintextStoreRefused, SecretStore, SecretStoreError,
    SecretStoreUnavailable, SecretValue,
)
from gateway.environment import gateway_env

_logger = logging.getLogger("gateway.credentials.store")


def _import_keyring() -> object | None:
    """Use the shared injectable keyring loader from the store boundary."""
    from gateway.credentials.store import _import_keyring as import_keyring
    return import_keyring()

MASTER_KEY_ENV_VAR = "LOCUS_CREDENTIALS_MASTER_KEY"


MASTER_KEY_SERVICE = "locus-credentials"
LEGACY_MASTER_KEY_SERVICE = "fi-gateway-credentials"


MASTER_KEY_USER = "master-key"


class EncryptedFileSecretStore(SecretStore):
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
        self._directory = Path(directory)
        self._path = self._directory / "secrets.enc"
        self._lock = threading.Lock()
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
        self._directory.mkdir(parents=True, exist_ok=True)
        self._entries: Dict[str, str] = {}
        if self._path.exists():
            self._entries = self._load()
        else:
            self._persist({})
        self._harden_permissions(self._path)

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

    def _load(self) -> Dict[str, str]:
        try:
            blob = self._path.read_bytes()
        except FileNotFoundError:
            return {}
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

    def _persist(self, entries: Dict[str, str]) -> None:
        from cryptography.fernet import InvalidToken  # noqa: F401 - consistency

        blob = self._fernet.encrypt(
            json.dumps(entries, sort_keys=True).encode("utf-8")
        )
        tmp = self._path.with_suffix(".tmp")
        tmp.write_bytes(blob)
        os.replace(tmp, self._path)
        self._harden_permissions(self._path)

    @staticmethod
    def _harden_permissions(path: Path) -> None:
        try:
            os.chmod(path, 0o600)
        except OSError:  # pragma: no cover - platform-dependent
            pass

    # -- SecretStore interface --------------------------------------------

    def put(self, ref: str, secret: SecretValue) -> None:
        token = self._fernet.encrypt(secret.reveal().encode("utf-8")).decode(
            "ascii"
        )
        with self._lock:
            entries = dict(self._load())
            entries[ref] = token
            self._entries = entries
            self._persist(entries)

    def get(self, ref: str) -> SecretValue:
        with self._lock:
            entries = self._load()
        if ref not in entries:
            raise CredentialUnavailable(f"secret {ref!r} is not available")
        plain = self._fernet.decrypt(entries[ref].encode("ascii"))
        return SecretValue(plain.decode("utf-8"))

    def delete(self, ref: str) -> None:
        with self._lock:
            entries = dict(self._load())
            entries.pop(ref, None)
            self._entries = entries
            self._persist(entries)


_PLAINTEXT_OPT_IN_ENV = "LOCUS_ALLOW_PLAINTEXT_SECRETS"


_PLAINTEXT_OPT_IN_VALUES = frozenset({"1", "true", "yes", "on"})


def _plaintext_opted_in(allow_plaintext: bool) -> bool:
    """Explicit operator opt-in for the last-resort plaintext store."""
    return allow_plaintext or (
        (gateway_env(_PLAINTEXT_OPT_IN_ENV, "") or "").strip().lower()
        in _PLAINTEXT_OPT_IN_VALUES
    )


class PlaintextFileSecretStore(SecretStore):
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
        self._directory = Path(directory)
        self._path = self._directory / "secrets.json"
        self._lock = threading.Lock()
        self._directory.mkdir(parents=True, exist_ok=True)
        if not self._path.exists():
            self._persist({})
        EncryptedFileSecretStore._harden_permissions(self._path)

    def _load(self) -> Dict[str, str]:
        try:
            data = json.loads(self._path.read_text("utf-8"))
        except FileNotFoundError:
            return {}
        if not isinstance(data, dict):
            raise SecretStoreError(
                "the plaintext secret store has an unexpected format"
            )
        return {str(k): str(v) for k, v in data.items()}

    def _persist(self, entries: Dict[str, str]) -> None:
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(json.dumps(entries, sort_keys=True), "utf-8")
        os.replace(tmp, self._path)
        EncryptedFileSecretStore._harden_permissions(self._path)

    def put(self, ref: str, secret: SecretValue) -> None:
        with self._lock:
            entries = self._load()
            entries[ref] = secret.reveal()
            self._persist(entries)

    def get(self, ref: str) -> SecretValue:
        with self._lock:
            entries = self._load()
        if ref not in entries:
            raise CredentialUnavailable(f"secret {ref!r} is not available")
        return SecretValue(entries[ref])

    def delete(self, ref: str) -> None:
        with self._lock:
            entries = self._load()
            entries.pop(ref, None)
            self._persist(entries)
