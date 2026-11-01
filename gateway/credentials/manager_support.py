"""Shared credential manager dependencies and lineage policy."""

from __future__ import annotations

import threading
import time
from dataclasses import replace
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from gateway.credentials.audit import (
    ACTION_DISABLED,
    ACTION_EXPIRED,
    ACTION_PROMOTED,
    ACTION_PURGED,
    ACTION_QUARANTINED,
    ACTION_REGISTERED,
    ACTION_REVOKED,
    ACTION_SELECTED,
    AuditTrail,
)
from gateway.credentials.providers import (
    ProviderCredentialAdapter,
    ProviderRegistry,
    ProviderOperationOutcome,
    ValidationOutcome,
)
from gateway.credentials.store import (
    ASSIGNABLE_STATUSES,
    STATUS_ACTIVE,
    STATUS_EXPIRED,
    STATUS_INACTIVE,
    STATUS_QUARANTINED,
    STATUS_REVOKED,
    ConflictingOperationError,
    CredentialValidationRequired,
    CredentialNotFound,
    CredentialRecord,
    CredentialIdentityCollision,
    CredentialStore,
    CredentialUnavailable,
    MemoryCredentialStore,
    SecretValue,
    secret_equals,
    new_credential_id,
    new_secret_ref,
    _require_identifier,
)
from gateway.security.principal import Principal

#: Statuses that still mark a live credential LINEAGE: rotating such a
#: lineage reuses its id so the new generation replaces it. Revoked
#: lineages are dead — rotation for their (provider, account) starts a
#: fresh credential id instead.
_LINEAGE_LIVE_STATUSES = (
    STATUS_ACTIVE,
    STATUS_INACTIVE,
    STATUS_QUARANTINED,
    STATUS_EXPIRED,
)
