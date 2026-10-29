"""Credential storage: secret wrapping, secret backends and metadata stores.

Why this package exists: the gateway historically resolved upstream keys
per logical request from environment variables. That is provider-specific
and cannot support controlled rotation. This package replaces that with an
explicit credential store: metadata (which keys exist, their versions and
statuses) is separated from secret material (which lives in a dedicated
backend), so metadata can be audited, listed and exported freely while
secrets stay behind a narrow put/get/delete interface.

Secret handling rules enforced here:

- `SecretValue` is the ONLY way secret material travels through this
  package. It is a small frozen wrapper that redacts in `str`/`repr`, so
  an accidental f-string, log call or exception message cannot leak it.
  Content access is explicit via `reveal()`.
- `SecretValue` uses dataclass `eq=False`: `sv1 == sv2` is identity
  equality only. Content comparison MUST go through `secret_equals()`,
  which is constant-time (`hmac.compare_digest`).
- The SQLite metadata store contains NO secret values. Records carry an
  opaque `secret_ref` handle instead.
- Backend selection is explicit and ordered (keyring, then encrypted
  file). The plaintext file store is a clearly-labelled last resort that
  REFUSES to run without an explicit operator opt-in and logs a loud
  warning. It is never a silent default.

This package is dependency-light: it may import `gateway.security`
(composition with the Phase 1 principal work) but must NEVER import
`gateway.config` — config.py may depend on this package later, not the
reverse.
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import sqlite3
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from gateway.security.secrets import REDACTED, credential_fingerprint

_logger = logging.getLogger(__name__)


# ===========================================================================
# Errors
# ===========================================================================


class CredentialError(Exception):
    """Base error for credential-store and manager failures."""


class SecretStoreError(CredentialError):
    """A secret backend operation failed."""


class SecretStoreUnavailable(SecretStoreError):
    """No secret backend could be initialised.

    The message lists every backend that was attempted and why it failed,
    so the operator sees exactly what is missing. It NEVER contains secret
    material (a master key's VALUE is never echoed — at most its source).
    """


class PlaintextStoreRefused(SecretStoreError):
    """The plaintext last-resort store was requested without an explicit
    operator opt-in. This refusal is deliberate and must stay loud."""


class CredentialNotFound(CredentialError):
    """No credential record exists for the requested id/version."""


class CredentialUnavailable(CredentialError):
    """The credential exists but its secret is no longer available
    (revoked/emergency-deleted or purged)."""


class CredentialImmutableError(CredentialError):
    """An attempt was made to mutate an immutable credential field
    (identity, provider, account, version, lineage, creation time or
    fingerprint). IDs and versions are immutable by contract."""


class ConflictingOperationError(CredentialError):
    """An operation id was reused with a different destination or payload.

    The recorded operation (provider, account, credential fingerprint) does
    not match the incoming request. This is never resolved by overwriting:
    the caller must use a fresh operation id for a different rotation.
    The message carries only the operation id and slot identity, never
    secret material."""


# ===========================================================================
# Secret wrapping
# ===========================================================================


@dataclass(frozen=True, eq=False)
class SecretValue:
    """A wrapper that refuses to reveal itself except through `reveal()`.

    `str()` and `repr()` return the REDACTED marker, so an f-string, log
    line, exception message or debug dump cannot leak the value by
    accident. Equality is identity-only (`eq=False`); content comparison
    must use `secret_equals()` (constant-time).
    """

    _value: str

    @classmethod
    def wrap(cls, value: "SecretValue | str") -> "SecretValue":
        """Return `value` unchanged if wrapped, else wrap a plain str."""
        if isinstance(value, SecretValue):
            return value
        if not isinstance(value, str):
            raise TypeError(
                f"secret must be a string, got {type(value).__name__}"
            )
        return cls(value)

    def reveal(self) -> str:
        """Return the plaintext secret. The ONLY content access path."""
        return self._value

    def fingerprint(self) -> str:
        """Non-reversible, version-scoped identifier for audit/status use.

        Reuses `gateway.security.secrets.credential_fingerprint`
        (truncated SHA-256) so credential fingerprints match the Phase 1
        convention.
        """
        return credential_fingerprint(self._value)

    def __str__(self) -> str:  # noqa: D105 - redaction is the point
        return REDACTED

    def __repr__(self) -> str:  # noqa: D105 - redaction is the point
        return f"SecretValue({REDACTED})"

    def __bool__(self) -> bool:
        return bool(self._value)


def secret_equals(a: SecretValue | str, b: SecretValue | str) -> bool:
    """Constant-time secret comparison via `hmac.compare_digest`."""
    return hmac.compare_digest(
        SecretValue.wrap(a).reveal().encode("utf-8"),
        SecretValue.wrap(b).reveal().encode("utf-8"),
    )


# ===========================================================================
# Credential records (metadata; never secret values)
# ===========================================================================

STATUS_ACTIVE = "active"
STATUS_INACTIVE = "inactive"
STATUS_REVOKED = "revoked"
STATUS_QUARANTINED = "quarantined"
STATUS_EXPIRED = "expired"

ALL_STATUSES: Tuple[str, ...] = (
    STATUS_ACTIVE,
    STATUS_INACTIVE,
    STATUS_REVOKED,
    STATUS_QUARANTINED,
    STATUS_EXPIRED,
)

#: The only status from which a credential may be assigned to a request.
#: Selection returns records in this status and nothing else — revocation,
#: quarantine and expiry therefore stop new assignments immediately, with
#: no drain delay on the assignment path.
ASSIGNABLE_STATUSES: Tuple[str, ...] = (STATUS_ACTIVE,)

#: Fields that may never change once a record version exists. Credential
#: IDs and versions are immutable; so is everything that defines WHICH key
#: a version is (provider, account, lineage, fingerprint, secret ref).
_IMMUTABLE_FIELDS = (
    "credential_id",
    "provider",
    "account",
    "version",
    "created_at",
    "fingerprint",
    "parent_version",
    "secret_ref",
)


@dataclass(frozen=True)
class CredentialRecord:
    """Immutable metadata for one version of one logical credential.

    One `credential_id` is one logical credential (one permitted identity
    for one provider/account); `version` is a key generation within it and
    `parent_version` links a rotation candidate to the generation it
    replaces. The secret itself is never stored here — only the opaque
    `secret_ref` handle into the secret backend.
    """

    credential_id: str
    provider: str
    account: str
    version: int
    status: str
    created_at: float
    expires_at: Optional[float] = None
    fingerprint: str = ""
    parent_version: Optional[int] = None
    secret_ref: str = ""

    def is_expired(self, now: float) -> bool:
        """True when a known expiration time has passed."""
        return self.expires_at is not None and self.expires_at <= now

    def as_dict(self, *, include_secret_ref: bool = False) -> Dict[str, object]:
        """Export metadata. Never contains a secret VALUE; `secret_ref`
        (an opaque handle, not a secret) is included only on request."""
        out: Dict[str, object] = {
            "credential_id": self.credential_id,
            "provider": self.provider,
            "account": self.account,
            "version": self.version,
            "status": self.status,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "fingerprint": self.fingerprint,
            "parent_version": self.parent_version,
        }
        if include_secret_ref:
            out["secret_ref"] = self.secret_ref
        return out


def _check_immutable_fields(existing: CredentialRecord, new: CredentialRecord) -> None:
    """Raise `CredentialImmutableError` if a write mutates a locked field."""
    for name in _IMMUTABLE_FIELDS:
        if getattr(existing, name) != getattr(new, name):
            raise CredentialImmutableError(
                f"credential field {name!r} is immutable "
                f"(credential_id={existing.credential_id!r}, "
                f"version={existing.version})"
            )


def _require_identifier(name: str, value: str) -> str:
    """Reject empty provider/account identifiers — a caller bug, never a
    grant (same philosophy as the permission scopes in gateway.security)."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} identifier must be a non-empty string")
    return value


def new_credential_id() -> str:
    """Generate a fresh immutable credential id."""
    return f"crd-{uuid.uuid4().hex[:12]}"


def new_secret_ref() -> str:
    """Generate a fresh opaque secret handle (never the secret itself)."""
    return f"secret/{uuid.uuid4().hex}"


# ===========================================================================
# Secret backends
# ===========================================================================


class SecretStore:
    """Abstract interface for putting/getting/deleting secret values.

    Implementations are keyed by opaque string references (`ref`). A ref
    is an opaque handle — never a secret — so it is safe in metadata,
    logs and audit records.
    """

    name = "abstract"

    def put(self, ref: str, secret: SecretValue) -> None:
        raise NotImplementedError

    def get(self, ref: str) -> SecretValue:
        raise NotImplementedError

    def delete(self, ref: str) -> None:
        raise NotImplementedError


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
        service: str = "fi-gateway-credentials",
        keyring_module: object | None = None,
    ) -> None:
        self._service = service
        self._keyring = (
            keyring_module if keyring_module is not None else _import_keyring()
        )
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
                try:
                    password_delete(self._service, ref)
                except Exception:
                    if self._keyring.get_password(self._service, ref) is not None:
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
MASTER_KEY_ENV_VAR = "FI_GATEWAY_CREDENTIALS_MASTER_KEY"

#: Default keyring coordinates for the encrypted-file master key.
MASTER_KEY_SERVICE = "fi-gateway-credentials"
MASTER_KEY_USER = "master-key"


class EncryptedFileSecretStore(SecretStore):
    """Local file encrypted at rest with `cryptography.fernet.Fernet`.

    Master-key resolution order (never hard-coded, never logged):
      1. explicit `master_key` argument;
      2. the environment variable `master_key_env`
         (default FI_GATEWAY_CREDENTIALS_MASTER_KEY);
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
        env_value = os.environ.get(master_key_env)
        if env_value:
            self._key_source = f"env:{master_key_env}"
            return env_value.encode("utf-8")
        if self._keyring_module is not None:
            try:
                stored = self._keyring_module.get_password(
                    keyring_service, keyring_user
                )
            except Exception:
                stored = None
            if stored:
                self._key_source = f"keyring:{keyring_service}/{keyring_user}"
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


_PLAINTEXT_OPT_IN_ENV = "FI_GATEWAY_ALLOW_PLAINTEXT_SECRETS"
_PLAINTEXT_OPT_IN_VALUES = frozenset({"1", "true", "yes", "on"})


def _plaintext_opted_in(allow_plaintext: bool) -> bool:
    """Explicit operator opt-in for the last-resort plaintext store."""
    return allow_plaintext or (
        os.environ.get(_PLAINTEXT_OPT_IN_ENV, "").strip().lower()
        in _PLAINTEXT_OPT_IN_VALUES
    )


class PlaintextFileSecretStore(SecretStore):
    """LAST-RESORT local plaintext store (0600), never a silent default.

    Refuses to initialise unless the operator explicitly opts in via
    `allow_plaintext=True` or the FI_GATEWAY_ALLOW_PLAINTEXT_SECRETS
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


class MetadataStore:
    """Abstract interface for credential-record metadata and audit rows.

    NO implementation of this interface may store secret VALUES.
    """

    def put_record(self, record: CredentialRecord) -> None:
        raise NotImplementedError

    def get_record(
        self, credential_id: str, version: int
    ) -> CredentialRecord | None:
        raise NotImplementedError

    def put_operation(self, operation: Dict[str, Any]) -> None:
        """Persist a credential-install operation record (idempotent log).

        The record maps ``operation_id`` to its target provider/account,
        credential fingerprint, status and result. It never carries secret
        material. The default implementation raises; durable backends
        override this.
        """
        raise NotImplementedError

    def get_operation(self, operation_id: str) -> Dict[str, Any] | None:
        """Return the recorded operation for ``operation_id``, if any."""
        raise NotImplementedError

    def list_records(self) -> List[CredentialRecord]:
        raise NotImplementedError

    def append_audit(self, event: "object") -> None:
        raise NotImplementedError

    def read_audit(self, limit: int) -> List[dict]:
        raise NotImplementedError


class MemoryMetadataStore(MetadataStore):
    """In-memory metadata store for tests and ephemeral use."""

    def __init__(self) -> None:
        self._records: Dict[Tuple[str, int], CredentialRecord] = {}
        self._operations: Dict[str, Dict[str, Any]] = {}
        self._audit: List[dict] = []
        self._lock = threading.Lock()

    def put_record(self, record: CredentialRecord) -> None:
        key = (record.credential_id, record.version)
        with self._lock:
            existing = self._records.get(key)
            if existing is not None:
                _check_immutable_fields(existing, record)
            self._records[key] = record

    def get_record(
        self, credential_id: str, version: int
    ) -> CredentialRecord | None:
        with self._lock:
            return self._records.get((credential_id, version))

    def list_records(self) -> List[CredentialRecord]:
        with self._lock:
            return list(self._records.values())

    def put_operation(self, operation: Dict[str, Any]) -> None:
        with self._lock:
            self._operations[str(operation["operation_id"])] = dict(operation)

    def get_operation(self, operation_id: str) -> Dict[str, Any] | None:
        with self._lock:
            found = self._operations.get(operation_id)
            return dict(found) if found is not None else None

    def append_audit(self, event: dict) -> None:
        with self._lock:
            self._audit.append(dict(event))

    def read_audit(self, limit: int) -> List[dict]:
        with self._lock:
            return [dict(e) for e in self._audit[-limit:]]


class SqliteMetadataStore(MetadataStore):
    """SQLite-backed metadata, versions and audit rows.

    Suitable for METADATA ONLY: credential records, versions, references
    and audit rows. Secret VALUES are never written to these tables —
    records carry opaque `secret_ref` handles into the secret backend.
    Writes are serialised with a lock (SQLite connections are not safe
    for concurrent use from threads).
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = str(path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._path, check_same_thread=False)
        with self._lock:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS credential_records (
                    credential_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    provider TEXT NOT NULL,
                    account TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    fingerprint TEXT NOT NULL DEFAULT '',
                    parent_version INTEGER,
                    secret_ref TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY (credential_id, version)
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS credential_audit (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    action TEXT NOT NULL,
                    credential_id TEXT NOT NULL DEFAULT '',
                    version INTEGER,
                    provider TEXT NOT NULL DEFAULT '',
                    account TEXT NOT NULL DEFAULT '',
                    actor TEXT NOT NULL DEFAULT '',
                    detail TEXT NOT NULL DEFAULT ''
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS credential_operations (
                    operation_id TEXT PRIMARY KEY,
                    provider TEXT NOT NULL,
                    account TEXT NOT NULL,
                    fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    credential_id TEXT NOT NULL DEFAULT '',
                    version INTEGER,
                    actor TEXT NOT NULL DEFAULT ''
                )
                """
            )
            self._conn.commit()

    def put_operation(self, operation: Dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO credential_operations
                    (operation_id, provider, account, fingerprint, status,
                     created_at, credential_id, version, actor)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    operation["operation_id"],
                    operation.get("provider", ""),
                    operation.get("account", ""),
                    operation.get("fingerprint", ""),
                    operation.get("status", ""),
                    operation.get("created_at", 0.0),
                    operation.get("credential_id", ""),
                    operation.get("version"),
                    operation.get("actor", ""),
                ),
            )
            self._conn.commit()

    def get_operation(self, operation_id: str) -> Dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT operation_id, provider, account, fingerprint, status,
                       created_at, credential_id, version, actor
                FROM credential_operations WHERE operation_id=?
                """,
                (operation_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "operation_id": row[0],
            "provider": row[1],
            "account": row[2],
            "fingerprint": row[3],
            "status": row[4],
            "created_at": row[5],
            "credential_id": row[6],
            "version": row[7],
            "actor": row[8],
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def put_record(self, record: CredentialRecord) -> None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM credential_records WHERE credential_id=? AND version=?",
                (record.credential_id, record.version),
            ).fetchone()
            if row is not None:
                existing = self._row_to_record(row)
                _check_immutable_fields(existing, record)
            self._conn.execute(
                """
                INSERT OR REPLACE INTO credential_records
                    (credential_id, version, provider, account, status,
                     created_at, expires_at, fingerprint, parent_version,
                     secret_ref)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.credential_id,
                    record.version,
                    record.provider,
                    record.account,
                    record.status,
                    record.created_at,
                    record.expires_at,
                    record.fingerprint,
                    record.parent_version,
                    record.secret_ref,
                ),
            )
            self._conn.commit()

    @staticmethod
    def _row_to_record(row: Sequence[object]) -> CredentialRecord:
        return CredentialRecord(
            credential_id=row[0],  # type: ignore[arg-type]
            version=row[1],  # type: ignore[arg-type]
            provider=row[2],  # type: ignore[arg-type]
            account=row[3],  # type: ignore[arg-type]
            status=row[4],  # type: ignore[arg-type]
            created_at=row[5],  # type: ignore[arg-type]
            expires_at=row[6],  # type: ignore[assignment]
            fingerprint=row[7],  # type: ignore[arg-type]
            parent_version=row[8],  # type: ignore[assignment]
            secret_ref=row[9],  # type: ignore[arg-type]
        )

    def get_record(
        self, credential_id: str, version: int
    ) -> CredentialRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM credential_records WHERE credential_id=? AND version=?",
                (credential_id, version),
            ).fetchone()
        return self._row_to_record(row) if row else None

    def list_records(self) -> List[CredentialRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM credential_records ORDER BY created_at, credential_id, version"
            ).fetchall()
        return [self._row_to_record(row) for row in rows]

    def append_audit(self, event: dict) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO credential_audit
                    (ts, action, credential_id, version, provider, account,
                     actor, detail)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event["ts"],
                    event["action"],
                    event.get("credential_id", ""),
                    event.get("version"),
                    event.get("provider", ""),
                    event.get("account", ""),
                    event.get("actor", ""),
                    event.get("detail", ""),
                ),
            )
            self._conn.commit()

    def read_audit(self, limit: int) -> List[dict]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT ts, action, credential_id, version, provider,
                       account, actor, detail
                FROM credential_audit ORDER BY seq DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
        out = [
            {
                "ts": r[0],
                "action": r[1],
                "credential_id": r[2],
                "version": r[3],
                "provider": r[4],
                "account": r[5],
                "actor": r[6],
                "detail": r[7],
            }
            for r in reversed(rows)
        ]
        return out


# ===========================================================================
# Composite credential store
# ===========================================================================


class CredentialStore:
    """Abstract facade combining secret storage with metadata + audit."""

    def put_secret(self, ref: str, secret: SecretValue) -> None:
        raise NotImplementedError

    def get_secret(self, ref: str) -> SecretValue:
        raise NotImplementedError

    def delete_secret(self, ref: str) -> None:
        raise NotImplementedError

    def put_record(self, record: CredentialRecord) -> None:
        raise NotImplementedError

    def get_record(
        self, credential_id: str, version: int
    ) -> CredentialRecord | None:
        raise NotImplementedError

    def put_operation(self, operation: Dict[str, Any]) -> None:
        raise NotImplementedError

    def get_operation(self, operation_id: str) -> Dict[str, Any] | None:
        raise NotImplementedError

    def list_records(self) -> List[CredentialRecord]:
        raise NotImplementedError

    def append_audit(self, event: dict) -> None:
        raise NotImplementedError

    def read_audit(self, limit: int) -> List[dict]:
        raise NotImplementedError

    def describe(self) -> Dict[str, object]:
        """Backend description for status exports (no secrets)."""
        return {}


class CompositeCredentialStore(CredentialStore):
    """Pairs any `SecretStore` with any `MetadataStore`."""

    def __init__(self, secrets: SecretStore, metadata: MetadataStore) -> None:
        self.secrets = secrets
        self.metadata = metadata

    def put_secret(self, ref: str, secret: SecretValue) -> None:
        self.secrets.put(ref, secret)

    def get_secret(self, ref: str) -> SecretValue:
        return self.secrets.get(ref)

    def delete_secret(self, ref: str) -> None:
        self.secrets.delete(ref)

    def put_record(self, record: CredentialRecord) -> None:
        self.metadata.put_record(record)

    def get_record(self, credential_id: str, version: int) -> CredentialRecord | None:
        return self.metadata.get_record(credential_id, version)

    def put_operation(self, operation: Dict[str, Any]) -> None:
        self.metadata.put_operation(operation)

    def get_operation(self, operation_id: str) -> Dict[str, Any] | None:
        return self.metadata.get_operation(operation_id)

    def list_records(self) -> List[CredentialRecord]:
        return self.metadata.list_records()

    def append_audit(self, event: dict) -> None:
        self.metadata.append_audit(event)

    def read_audit(self, limit: int) -> List[dict]:
        return self.metadata.read_audit(limit)

    def describe(self) -> Dict[str, object]:
        return {
            "secret_backend": getattr(self.secrets, "name", "unknown"),
            "metadata_backend": type(self.metadata).__name__,
        }

    def close(self) -> None:
        """Close underlying durable handles when a backend owns any."""
        for backend in (self.metadata, self.secrets):
            close = getattr(backend, "close", None)
            if callable(close):
                close()


class MemoryCredentialStore(CompositeCredentialStore):
    """All-in-memory store: the manager default, and the test workhorse."""

    def __init__(self) -> None:
        super().__init__(MemorySecretStore(), MemoryMetadataStore())


def open_credential_store(
    directory: str | os.PathLike[str],
    *,
    secret_backend: str | None = "auto",
    allow_plaintext: bool = False,
    master_key: str | bytes | None = None,
    keyring_module: object | None = None,
) -> Tuple[CredentialStore, str]:
    """Open a durable credential store: SQLite metadata + a secret backend.

    `secret_backend="auto"` walks `DEFAULT_BACKEND_ORDER`; a specific name
    pins the backend (and fails loudly if unavailable). Returns the store
    and the backend name actually used (for status exports).
    """
    kwargs = dict(
        directory=directory,
        allow_plaintext=allow_plaintext,
        master_key=master_key,
        keyring_module=keyring_module,
    )
    if secret_backend == "auto" or secret_backend is None:
        backend_name, secrets = select_secret_backend(None, **kwargs)
    else:
        backend_name, secrets = select_secret_backend(secret_backend, **kwargs)
    metadata = SqliteMetadataStore(Path(directory) / "credentials.sqlite3")
    return CompositeCredentialStore(secrets, metadata), backend_name
