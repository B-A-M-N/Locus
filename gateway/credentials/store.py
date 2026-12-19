"""Credential records, secret wrappers, and the composite storage facade.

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

Secret backends live in :mod:`gateway.credentials.secret_backends`; metadata
implementations live in :mod:`gateway.credentials.metadata_store`.
"""

from __future__ import annotations

import hmac
import os
import stat
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from gateway.security.secrets import REDACTED, credential_fingerprint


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


class CredentialIdentityCollision(CredentialError):
    """One secret value was assigned to unrelated provider/account keys."""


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


class CredentialValidationRequired(CredentialError):
    """A credential change was refused because policy requires validation."""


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
    retention_until: Optional[float] = None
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
            "retention_until": self.retention_until,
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


from gateway.credentials.secret_backends import (
    DEFAULT_BACKEND_ORDER, MASTER_KEY_ENV_VAR, MASTER_KEY_SERVICE,
    MASTER_KEY_USER, MemorySecretStore, KeyringSecretStore,
    EncryptedFileSecretStore, PlaintextFileSecretStore,
    _KNOWN_BACKENDS, _PLAINTEXT_OPT_IN_ENV, _plaintext_opted_in,
    _import_keyring, select_secret_backend,
)


from gateway.credentials.metadata_store import (
    MemoryMetadataStore, MetadataStore, SqliteMetadataStore,
)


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

    def list_operations(self) -> List[Dict[str, Any]]:
        raise NotImplementedError

    def transition_operation(
        self, operation_id: str, *, expected_status: str, status: str,
        updated_at: float, detail: str,
    ) -> Dict[str, Any] | None:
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

    def list_operations(self) -> List[Dict[str, Any]]:
        return self.metadata.list_operations()

    def transition_operation(
        self, operation_id: str, *, expected_status: str, status: str,
        updated_at: float, detail: str,
    ) -> Dict[str, Any] | None:
        return self.metadata.transition_operation(
            operation_id, expected_status=expected_status, status=status,
            updated_at=updated_at, detail=detail,
        )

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


def _require_recipient_owned_metadata(path: Path) -> None:
    """Refuse a credential metadata database this user does not own.

    The metadata file holds credential identities, versions and
    fingerprints, so it must be a regular file owned by the user opening
    it. A file owned by someone else is refused rather than trusted, and
    an existing file is tightened to 0600.
    """
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    except OSError as exc:
        raise ValueError(
            "credential metadata database is unavailable") from exc
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
        raise ValueError(
            "credential metadata database must be a recipient-owned "
            "regular file")
    os.chmod(path, 0o600)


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

    The metadata database is the credential store's own file, so this
    function owns its ownership rule: an existing file must be a regular
    file owned by the calling user, and it is tightened to 0600. The rule
    lives here, at the point the file is opened, so every path that opens
    the store gets it -- a caller cannot bypass it by constructing the
    metadata store itself.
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
    metadata_path = Path(directory) / "credentials.sqlite3"
    _require_recipient_owned_metadata(metadata_path)
    metadata = SqliteMetadataStore(metadata_path)
    return CompositeCredentialStore(secrets, metadata), backend_name
