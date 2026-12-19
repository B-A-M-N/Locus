"""Stable CredentialManager API composed from focused responsibility modules."""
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
    CredentialNotFound,
    CredentialRecord,
    CredentialStore,
    CredentialUnavailable,
    MemoryCredentialStore,
    SecretValue,
    secret_equals,
    new_credential_id,
    new_secret_ref,
    _require_identifier,
)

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

from gateway.credentials.lease import CredentialLease
from gateway.credentials.credential_operations import CredentialOperationsMixin
from gateway.credentials.credential_selection import CredentialSelectionMixin
from gateway.credentials.credential_lifecycle import CredentialLifecycleMixin
from gateway.credentials.credential_status import CredentialStatusMixin

class CredentialManager(
    CredentialOperationsMixin, CredentialSelectionMixin,
    CredentialLifecycleMixin, CredentialStatusMixin,
):
    def __init__(
        self,
        store: CredentialStore | None = None,
        providers: ProviderRegistry | None = None,
        *,
        now: Callable[[], float] | None = None,
        audit_limit: int = 512,
    ) -> None:
        self._store = store if store is not None else MemoryCredentialStore()
        self._providers = providers if providers is not None else ProviderRegistry()
        self._now: Callable[[], float] = now if now is not None else time.time
        self._audit = AuditTrail(self._store)
        self._audit_limit = audit_limit
        self._lock = threading.RLock()
        # credential_id -> {version: record}; rebuilt from the durable
        # store so a restarted manager resumes with its records intact.
        self._records: Dict[str, Dict[int, CredentialRecord]] = {}
        for record in self._store.list_records():
            self._records.setdefault(record.credential_id, {})[record.version] = record
        # In-flight reference counts per (credential_id, version): a
        # promoted-over version keeps its secret until drained and purged.
        self._inflight: Dict[Tuple[str, int], int] = {}
        # A persisted provider-call intent left in `revoking` belongs to a
        # process that did not record a terminal result. Convert it to an
        # operator-reconciliation state on manager startup; live calls never
        # expose reconciliation controls while their process is running.
        for operation in self._store.list_operations():
            if (operation.get("kind") == "rotation_revocation"
                    and operation.get("status") in {"revoking", "pending"}):
                self._store.transition_operation(
                    operation["operation_id"],
                    expected_status=operation["status"],
                    status="reconciliation_required",
                    updated_at=self._now(),
                    detail=("provider revocation may have been sent before "
                            "the previous process stopped; automatic replay "
                            "is prohibited"),
                )
        # Updated only when a validated runtime generation is published.
        # Runtime managed-key writes check against these environment keys.
        self._external_identity_credentials: dict = {}
        # Validate durable live identities before exposing this manager to
        # runtime generation construction. A legacy store may predate the
        # registration-time check. Retired, drained history is out of scope.
        self._validate_identity_isolation()
