"""Memory, keyring, and file-backed credential secret stores."""
from __future__ import annotations

import json
import logging
import os
import threading
from pathlib import Path
from typing import Dict, List, Tuple

from gateway.credentials.store import (
    CredentialUnavailable, PlaintextStoreRefused, SecretStore, SecretStoreError,
    SecretStoreUnavailable, SecretValue,
)
from gateway.credentials.file_secret_backends import (
    MASTER_KEY_ENV_VAR, MASTER_KEY_SERVICE, MASTER_KEY_USER,
    LEGACY_MASTER_KEY_SERVICE,
    EncryptedFileSecretStore, PlaintextFileSecretStore,
    _PLAINTEXT_OPT_IN_ENV, _PLAINTEXT_OPT_IN_VALUES, _plaintext_opted_in,
)

_logger = logging.getLogger("gateway.credentials.store")


class MemorySecretStore(SecretStore):
    """In-memory secret store for tests and ephemeral use."""

    name = "memory"

    def __init__(self) -> None:
        self._secrets: Dict[str, SecretValue] = {}
        self._lock = threading.Lock()

    def put(self, ref: str, secret: SecretValue) -> None:
        with self._lock:
            self._secrets[ref] = SecretValue.wrap(secret)

    def get(self, ref: str) -> SecretValue:
        with self._lock:
            try:
                return self._secrets[ref]
            except KeyError:
                raise CredentialUnavailable(
                    f"secret {ref!r} is not available"
                ) from None

    def delete(self, ref: str) -> None:
        with self._lock:
            self._secrets.pop(ref, None)


class KeyringSecretStore(SecretStore):
    """OS keyring backend via the `keyring` module.

    The module is imported lazily (and injectable for tests) so a missing
    or broken keyring degrades to `SecretStoreUnavailable` rather than
    breaking the import of this package.
    """

    name = "keyring"

    def __init__(
        self,
        *,
        service: str = MASTER_KEY_SERVICE,
        keyring_module: object | None = None,
    ) -> None:
        self._service = service
        self._legacy_service = (
            LEGACY_MASTER_KEY_SERVICE if service == MASTER_KEY_SERVICE else "")
        if keyring_module is None:
            # Preserve the stable store-module injection seam used by tests
            # and embedders while the implementation lives in this module.
            from gateway.credentials.store import _import_keyring
            keyring_module = _import_keyring()
        self._keyring = keyring_module
        if self._keyring is None:
            raise SecretStoreUnavailable(
                "the OS keyring backend is not available: the 'keyring' "
                "module could not be imported"
            )

    def put(self, ref: str, secret: SecretValue) -> None:
        try:
            self._keyring.set_password(self._service, ref, secret.reveal())
        except Exception as exc:  # keyring backends raise all sorts
            raise SecretStoreError(
                f"keyring set_password failed for ref {ref!r}: "
                f"{type(exc).__name__}"
            ) from exc

    def get(self, ref: str) -> SecretValue:
        try:
            value = self._keyring.get_password(self._service, ref)
            if value is None and self._legacy_service:
                value = self._keyring.get_password(self._legacy_service, ref)
        except Exception as exc:
            raise SecretStoreError(
                f"keyring get_password failed for ref {ref!r}: "
                f"{type(exc).__name__}"
            ) from exc
        if value is None:
            raise CredentialUnavailable(f"secret {ref!r} is not available")
        return SecretValue(value)

    def delete(self, ref: str) -> None:
        try:
            # Deleting a missing password raises on some backends; treat
            # idempotent deletion as success either way.
            password_delete = getattr(self._keyring, "delete_password", None)
            if password_delete is not None:
                for service in (self._service, self._legacy_service):
                    if not service:
                        continue
                    try:
                        password_delete(service, ref)
                    except Exception:
                        if self._keyring.get_password(service, ref) is not None:
                            raise
        except Exception as exc:
            raise SecretStoreError(
                f"keyring delete_password failed for ref {ref!r}: "
                f"{type(exc).__name__}"
            ) from exc


def _import_keyring() -> object | None:
    """Import the `keyring` module, or None when unavailable.

    Module-level so tests can patch it to simulate an environment without
    a working keyring.
    """
    try:
        import keyring  # noqa: PLC0415 - lazy by design

        return keyring
    except Exception:
        return None


#: Default environment variable consulted for the encrypted-file master key.

#: Default keyring coordinates for the encrypted-file master key.










# ===========================================================================
# Backend selection
# ===========================================================================

#: Explicit, ordered backend preference for AUTOMATIC selection. The
#: plaintext store is deliberately absent: it is never auto-selected.
DEFAULT_BACKEND_ORDER: Tuple[str, ...] = ("keyring", "encrypted-file")

_KNOWN_BACKENDS: Tuple[str, ...] = (
    "keyring",
    "encrypted-file",
    "plaintext-file",
    "memory",
)


def select_secret_backend(
    preferred: str | None = None,
    *,
    directory: str | os.PathLike[str],
    allow_plaintext: bool = False,
    master_key: str | bytes | None = None,
    keyring_module: object | None = None,
) -> Tuple[str, SecretStore]:
    """Select and build a secret backend.

    With `preferred` set, ONLY that backend is attempted — an explicit
    choice must never be silently second-guessed. With `preferred=None`
    the deterministic order is `DEFAULT_BACKEND_ORDER`: OS keyring first,
    then the encrypted file store. If every attempted backend fails,
    `SecretStoreUnavailable` is raised listing each attempt — the caller
    sees exactly why nothing works. The plaintext store is never part of
    the automatic order.
    """
    attempts: List[Tuple[str, str]] = []

    def _try(name: str) -> SecretStore | None:
        try:
            if name == "keyring":
                return KeyringSecretStore(keyring_module=keyring_module)
            if name == "encrypted-file":
                return EncryptedFileSecretStore(
                    directory,
                    master_key=master_key,
                    keyring_module=keyring_module,
                )
            if name == "plaintext-file":
                return PlaintextFileSecretStore(
                    directory, allow_plaintext=allow_plaintext
                )
            if name == "memory":
                return MemorySecretStore()
        except SecretStoreError as exc:
            attempts.append((name, str(exc)))
            return None
        raise SecretStoreError(f"unknown secret backend {name!r}")  # pragma: no cover

    if preferred is not None:
        if preferred not in _KNOWN_BACKENDS:
            raise SecretStoreError(f"unknown secret backend {preferred!r}")
        if preferred == "plaintext-file" and not _plaintext_opted_in(allow_plaintext):
            raise PlaintextStoreRefused(
                "plaintext secret storage requested without an explicit "
                "operator opt-in (allow_plaintext=True or the "
                f"{_PLAINTEXT_OPT_IN_ENV} environment variable)"
            )
        store = _try(preferred)
        if store is None:
            reason = attempts[0][1] if attempts else "initialisation failed"
            raise SecretStoreUnavailable(
                f"the explicitly requested secret backend {preferred!r} "
                f"is not available: {reason}"
            )
        return preferred, store

    for name in DEFAULT_BACKEND_ORDER:
        store = _try(name)
        if store is not None:
            return name, store
    detail = "; ".join(f"{name}: {reason}" for name, reason in attempts)
    raise SecretStoreUnavailable(
        "no secret backend is available (tried "
        f"{', '.join(DEFAULT_BACKEND_ORDER)}): {detail}"
    )


# ===========================================================================
# Metadata stores
# ===========================================================================
