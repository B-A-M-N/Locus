"""gateway.credentials — provider-agnostic credential management.

This package replaces per-request environment-variable credential lookup
with an explicit credential store supporting multiple keys per
provider/account, immutable credential ids and versions, rotation with
in-flight safety, immediate revocation, quarantine and expiry, strict
provider/account isolation, durable audit — and never leaking secret
values through repr, status exports, audit records or exception messages.

Modules:

- `store` — `SecretValue` wrapping, secret backends (keyring, encrypted
  file, opt-in plaintext, memory), metadata stores (memory, SQLite, no
  secret values), `CredentialRecord` and backend selection.
- `audit` — `AuditEvent`/`AuditTrail`: durable audit records for every
  credential action; refuses secret material by construction.
- `providers` — the honest provider capability interface
  (supports_create/revoke/validate) whose default reports "unsupported"
  rather than pretending.
- `manager` — `CredentialManager`: selection, versioning, promotion,
  revocation, quarantine, expiry, in-flight tracking.
- `rotation` — the rotation transaction and `RotationOutcome`.

Composition and dependency rules: this package composes with
`gateway.security` (a `Principal`'s `credential_id` resolves to a record)
and must NEVER import `gateway.config` — config.py may depend on this
package later, not the reverse.

There is deliberately NO rate-limit-driven credential cycling anywhere in
this package: multiple credentials represent genuinely separate permitted
identities or redundancy, never a way to bypass a shared account's limits.
"""

from gateway.credentials.audit import (
    ACTION_DISABLED,
    ACTION_EXPIRED,
    ACTION_PROMOTED,
    ACTION_PURGED,
    ACTION_QUARANTINED,
    ACTION_REGISTERED,
    ACTION_REVOKED,
    ACTION_ROTATED,
    ACTION_ROTATE_FAILED,
    ACTION_SELECTED,
    AuditEvent,
    AuditTrail,
)
from gateway.credentials.manager import CredentialLease, CredentialManager
from gateway.credentials.resolution import (
    resolve_managed_credential,
    resolve_upstream_credential,
    route_account_identity,
)
from gateway.credentials.providers import (
    ProviderCredentialAdapter,
    ProviderOperationOutcome,
    ProviderRegistry,
    UnsupportedProviderAdapter,
    ValidationOutcome,
)
from gateway.credentials.rotation import (
    PHASE_ABORTED,
    PHASE_ALREADY_ACTIVE,
    PHASE_CANDIDATE_RESUMED,
    PHASE_CANDIDATE_STAGED,
    PHASE_COMPLETED,
    PHASE_DRAINING,
    PHASE_PROMOTED,
    PHASE_PROVIDER_REVOKED,
    PHASE_VALIDATED,
    PHASE_VALIDATION_UNAVAILABLE,
    RotationOutcome,
    RotationTransaction,
)
from gateway.credentials.store import (
    DEFAULT_BACKEND_ORDER,
    MASTER_KEY_ENV_VAR,
    STATUS_ACTIVE,
    STATUS_EXPIRED,
    STATUS_INACTIVE,
    STATUS_QUARANTINED,
    STATUS_REVOKED,
    CompositeCredentialStore,
    CredentialError,
    CredentialIdentityCollision,
    CredentialImmutableError,
    CredentialNotFound,
    CredentialRecord,
    CredentialStore,
    CredentialUnavailable,
    CredentialValidationRequired,
    EncryptedFileSecretStore,
    KeyringSecretStore,
    MemoryCredentialStore,
    MemoryMetadataStore,
    MemorySecretStore,
    MetadataStore,
    PlaintextFileSecretStore,
    PlaintextStoreRefused,
    SecretStore,
    SecretStoreError,
    SecretStoreUnavailable,
    SecretValue,
    SqliteMetadataStore,
    new_credential_id,
    new_secret_ref,
    open_credential_store,
    secret_equals,
    select_secret_backend,
)

__all__ = [
    # store
    "DEFAULT_BACKEND_ORDER",
    "MASTER_KEY_ENV_VAR",
    "STATUS_ACTIVE",
    "STATUS_EXPIRED",
    "STATUS_INACTIVE",
    "STATUS_QUARANTINED",
    "STATUS_REVOKED",
    "CompositeCredentialStore",
    "CredentialError",
    "CredentialIdentityCollision",
    "CredentialImmutableError",
    "CredentialNotFound",
    "CredentialRecord",
    "CredentialStore",
    "CredentialUnavailable",
    "CredentialValidationRequired",
    "EncryptedFileSecretStore",
    "KeyringSecretStore",
    "MemoryCredentialStore",
    "MemoryMetadataStore",
    "MemorySecretStore",
    "MetadataStore",
    "PlaintextFileSecretStore",
    "PlaintextStoreRefused",
    "SecretStore",
    "SecretStoreError",
    "SecretStoreUnavailable",
    "SecretValue",
    "SqliteMetadataStore",
    "new_credential_id",
    "new_secret_ref",
    "open_credential_store",
    "secret_equals",
    "select_secret_backend",
    # audit
    "ACTION_DISABLED",
    "ACTION_EXPIRED",
    "ACTION_PROMOTED",
    "ACTION_PURGED",
    "ACTION_QUARANTINED",
    "ACTION_REGISTERED",
    "ACTION_REVOKED",
    "ACTION_ROTATED",
    "ACTION_ROTATE_FAILED",
    "ACTION_SELECTED",
    "AuditEvent",
    "AuditTrail",
    # providers
    "ProviderCredentialAdapter",
    "ProviderOperationOutcome",
    "ProviderRegistry",
    "UnsupportedProviderAdapter",
    "ValidationOutcome",
    # manager
    "CredentialLease",
    "CredentialManager",
    # resolution
    "resolve_managed_credential",
    "resolve_upstream_credential",
    "route_account_identity",
    # rotation
    "PHASE_ABORTED",
    "PHASE_ALREADY_ACTIVE",
    "PHASE_CANDIDATE_RESUMED",
    "PHASE_CANDIDATE_STAGED",
    "PHASE_COMPLETED",
    "PHASE_DRAINING",
    "PHASE_PROMOTED",
    "PHASE_PROVIDER_REVOKED",
    "PHASE_VALIDATED",
    "PHASE_VALIDATION_UNAVAILABLE",
    "RotationOutcome",
    "RotationTransaction",
]
