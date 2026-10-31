"""The CredentialManager: selection, versioning, rotation, revocation.

Responsibilities (one place for each decision):

- SELECTION: `select()` returns the newest ACTIVE credential record for an
  EXACT (provider, account) pair. It honours revocation, quarantine and
  known expiry, and it NEVER falls back across providers or accounts — a
  request for (provider=A, account=X) must not receive a credential
  belonging to provider B or account Y. That is a hard invariant.
- VERSIONING: credential ids are immutable; a rotation adds a new VERSION
  (key generation) under the same id with `parent_version` linking it to
  the generation it replaces.
- PROMOTION: `activate()` swaps the active version under the manager lock,
  so a concurrent reader sees the old version or the new one — never a
  half-applied state.
- IN-FLIGHT SAFETY: a version already handed to a request keeps working
  after a newer version is promoted (its secret is retained; use
  `acquire()`/`release()` to track in-flight use and `purge()` to remove
  retired secrets once drained).
- REVOCATION: emergency by default — stops new assignments IMMEDIATELY and
  deletes secrets (cancelling in-flight use). `emergency=False` keeps
  secrets so in-flight requests can finish (drain), while still never
  being selected again.
- QUARANTINE: removes a credential from service on confirmed auth failure,
  keeping the secret for later forensics/re-rotation.
- RATE LIMITS: there is deliberately NO method that rotates or switches a
  credential because a rate limit was hit. Multiple credentials represent
  genuinely separate permitted identities or redundancy, never a way to
  bypass a shared account's limits.

The manager composes with the Phase 1 principal work: a `Principal`'s
`credential_id` resolves to a record via `resolve_for_principal()` /
`get_record()`. This package must NOT import `gateway/config.py` — config
may depend on this package later, not the reverse.

All state transitions happen under a single `threading.RLock` (re-entrant
so the rotation transaction can compose manager primitives); the lock is
held only around metadata bookkeeping, never across provider I/O.
"""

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


class CredentialLease:
    """A scoped, single-release lease on one credential version.

    Entering the lease acquires the in-flight count; leaving it releases the
    count EXACTLY once. It is a context manager, so the release is bound to
    the scope of a ``with`` block rather than to a particular error branch:

        with manager.lease(record):
            ...  # every return and every exception releases the lease

    The lease is idempotent on exit: closing it twice releases once. That
    makes it safe for a caller that releases in a ``finally`` AND lets the
    scope exit do it too.

    ``secret()`` resolves the secret through the acquired lease, so the
    normal managed execution path never handles an unleased secret.
    """

    __slots__ = ("_manager", "_record", "_released", "_secret")

    def __init__(self, manager: "CredentialManager",
                 record: CredentialRecord) -> None:
        self._manager = manager
        self._record = record
        self._released = False
        self._secret: SecretValue | None = None
        # Acquiring here (rather than in a separate manager method) keeps
        # the manager's PUBLIC API surface unchanged: the lease is the only
        # new object, and the manager still exposes exactly acquire() /
        # release() for in-flight accounting.
        manager.acquire(record)

    def secret(self) -> SecretValue:
        """The secret for the leased version.

        A lease created by ``lease_for_target`` carries the secret resolved
        atomically with the lease itself; otherwise it is read from the
        store on first use (emergency revocation or purging may raise
        :class:`CredentialUnavailable` here, which the caller must treat
        as a gateway-side failure, never as a fallback to another key).
        """
        cached = self._secret
        if cached is not None:
            return cached
        return self._manager.secret_for(self._record)

    @property
    def record(self) -> CredentialRecord:
        """The leased credential record."""
        return self._record

    @property
    def released(self) -> bool:
        """True once the lease has released its in-flight count."""
        return self._released

    def release(self) -> None:
        """Release the lease. Idempotent: a second call does nothing."""
        if self._released:
            return
        self._released = True
        self._manager.release(self._record)

    # Context-manager protocol: the scope exit releases the lease.
    def __enter__(self) -> "CredentialLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.release()
        return False


class CredentialManager:
    """Owns credential records, their secrets' references and the audit
    trail. Thread-safe: all metadata transitions are serialized."""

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

    def close(self) -> None:
        """Close durable store handles during gateway shutdown, if supported."""
        close = getattr(self._store, "close", None)
        if callable(close):
            close()

    # -- registration -----------------------------------------------------

    def register(
        self,
        provider: str,
        account: str,
        secret: SecretValue | str,
        *,
        expires_at: float | None = None,
        actor: str = "",
    ) -> CredentialRecord:
        """Register a NEW logical credential (version 1) in ACTIVE status.

        Multiple credentials per provider/account are allowed — they
        represent genuinely separate permitted identities or redundancy,
        not a rate-limit evasion mechanism (there is no rate-limit-driven
        behaviour anywhere in this package).
        """
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        wrapped = SecretValue.wrap(secret)
        if not wrapped:
            raise ValueError("a credential secret must be non-empty")
        now = self._now()
        with self._lock:
            record = CredentialRecord(
                credential_id=new_credential_id(),
                provider=provider,
                account=account,
                version=1,
                status=STATUS_ACTIVE,
                created_at=now,
                expires_at=expires_at,
                fingerprint=wrapped.fingerprint(),
                parent_version=None,
                secret_ref=new_secret_ref(),
            )
            self._store.put_secret(record.secret_ref, wrapped)
            self._store.put_record(record)
            self._records.setdefault(record.credential_id, {})[record.version] = record
            self._audit.append(
                ts=now,
                action=ACTION_REGISTERED,
                credential_id=record.credential_id,
                version=record.version,
                provider=provider,
                account=account,
                actor=actor,
                detail=f"credential registered (fingerprint={record.fingerprint})",
            )
            return record

    def install_active(
        self,
        provider: str,
        account: str,
        secret: SecretValue | str,
        *,
        actor: str = "seqpass-recipient",
    ) -> Tuple[CredentialRecord, bool]:
        """Install or rotate the active key for one exact provider/account.

        The operation is serialized under the manager lock. Re-delivery of
        the already-active value is a no-op; an interrupted staged version
        with the same fingerprint is promoted instead of duplicated. The
        returned boolean says whether a new version became active.
        """
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        wrapped = SecretValue.wrap(secret)
        if not wrapped:
            raise ValueError("a credential secret must be non-empty")
        with self._lock:
            current = self._select_locked(provider, account, self._now())
            if current is not None:
                existing = self.secret_for(current)
                if secret_equals(existing, wrapped):
                    return current, False

            # Recover a prior stage if a process stopped after persisting the
            # candidate but before promoting it. Fingerprints are one-way
            # metadata; comparisons of secret contents still use HMAC.
            candidates = [
                record
                for by_version in self._records.values()
                for record in by_version.values()
                if record.provider == provider
                and record.account == account
                and record.status == STATUS_INACTIVE
                and record.fingerprint == wrapped.fingerprint()
                and (current is None or record.credential_id == current.credential_id)
                and record.version == max(self._records[record.credential_id])
            ]
            if candidates:
                candidate = max(candidates, key=lambda record: (record.version, record.created_at))
                staged = self.secret_for(candidate)
                if not secret_equals(staged, wrapped):
                    candidates = []
            if not candidates:
                candidate = self.stage_candidate(
                    provider, account, wrapped,
                    lineage_id=current.credential_id if current is not None else None,
                    actor=actor,
                )
            promoted, _retired = self.activate(
                candidate.credential_id, candidate.version, actor=actor
            )
            return promoted, True

    def active_matches(
        self, provider: str, account: str, secret: SecretValue | str,
    ) -> Tuple[CredentialRecord | None, bool]:
        """Read the exact active slot and compare it without exposing it."""
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        expected = SecretValue.wrap(secret)
        with self._lock:
            current = self._select_locked(provider, account, self._now())
            if current is None:
                return None, False
            stored = self.secret_for(current)
            return current, secret_equals(stored, expected)

    @staticmethod
    def _require_operation_id(operation_id: str) -> str:
        """Reject an empty/missing operation id — a caller bug, never a grant."""
        if not isinstance(operation_id, str) or not operation_id.strip():
            raise ValueError("operation_id must be a non-empty string")
        return operation_id

    def reconcile_operation(
        self,
        operation_id: str,
        provider: str,
        account: str,
        secret: SecretValue | str,
    ) -> Tuple[CredentialRecord | None, bool, bool]:
        """Return the durable outcome for ``operation_id`` without mutation.

        Returns ``(record, applied, replayed)`` where ``record`` is the
        CURRENT slot record (or None when the slot is empty), ``applied``
        says whether the slot currently holds this operation's value, and
        ``replayed`` says the operation id was seen before. An unknown
        operation id falls back to a read-only slot comparison (never a
        write). A known id with a different destination or payload raises
        :class:`ConflictingOperationError` instead of mutating anything.
        """
        operation_id = self._require_operation_id(operation_id)
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        expected = SecretValue.wrap(secret)
        with self._lock:
            recorded = self._store.get_operation(operation_id)
            current = self._select_locked(provider, account, self._now())
            if recorded is None:
                if current is None:
                    return None, False, False
                stored = self.secret_for(current)
                return current, secret_equals(stored, expected), False
            # Replay path: compare fingerprints from metadata only. The
            # recorded fingerprint proves this exact payload was applied,
            # and the current record's fingerprint says whether the slot
            # still holds it — no secret-backend read, so a restart that
            # restored durable metadata (but not an ephemeral secret
            # backend) still replays correctly.
            if (
                recorded.get("provider") != provider
                or recorded.get("account") != account
                or recorded.get("fingerprint") != expected.fingerprint()
            ):
                raise ConflictingOperationError(
                    f"operation {operation_id!r} was recorded for "
                    f"({recorded.get('provider')!r}, "
                    f"{recorded.get('account')!r}) and cannot be reconciled "
                    f"against ({provider!r}, {account!r})"
                )
            if current is None:
                return None, False, True
            return current, current.fingerprint == expected.fingerprint(), True

    def install_active_idempotent(
        self,
        operation_id: str,
        provider: str,
        account: str,
        secret: SecretValue | str,
        *,
        actor: str = "seqpass-recipient",
    ) -> Tuple[CredentialRecord | None, bool, bool, bool]:
        """Install or rotate the active key, idempotent on ``operation_id``.

        The whole check-then-act runs under the manager lock, so concurrent
        operations on the same slot serialize: exactly one payload wins and
        every conflicting retry is rejected. A retry carrying the identical
        destination and payload is a replay — it returns the current slot
        record without creating a version. A retry with a different
        destination or payload raises :class:`ConflictingOperationError`
        and changes nothing.

        Returns ``(record, applied, changed, replayed)``. A crash between
        secret persistence, promotion, operation recording and
        acknowledgement converges on retry: :meth:`install_active` itself
        recovers staged candidates and treats the already-active value as
        a no-op, so the retry applies at most one version and then records
        the operation.
        """
        operation_id = self._require_operation_id(operation_id)
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        wrapped = SecretValue.wrap(secret)
        if not wrapped:
            raise ValueError("a credential secret must be non-empty")
        fingerprint = wrapped.fingerprint()
        with self._lock:
            recorded = self._store.get_operation(operation_id)
            if recorded is not None:
                if (
                    recorded.get("provider") != provider
                    or recorded.get("account") != account
                    or recorded.get("fingerprint") != fingerprint
                ):
                    raise ConflictingOperationError(
                        f"operation {operation_id!r} was recorded for "
                        f"({recorded.get('provider')!r}, "
                        f"{recorded.get('account')!r}) and cannot install "
                        f"({provider!r}, {account!r})"
                    )
                current = self._select_locked(provider, account, self._now())
                if current is None:
                    return None, False, False, True
                # The slot may have moved on under a later operation: the
                # retry is still a replay (no version created), but it is
                # only "applied" when the slot still holds this value.
                return (
                    current,
                    current.fingerprint == fingerprint,
                    False,
                    True,
                )
            record, changed = self.install_active(
                provider, account, wrapped, actor=actor
            )
            # Record AFTER promotion: a failure here (or a crash before it)
            # leaves no operation row, so the retry re-enters install_active
            # — which no-ops on the already-active value or promotes the
            # staged candidate — and applies at most one version.
            self._store.put_operation(
                {
                    "operation_id": operation_id,
                    "provider": provider,
                    "account": account,
                    "fingerprint": fingerprint,
                    "status": "applied",
                    "created_at": self._now(),
                    "credential_id": record.credential_id,
                    "version": record.version,
                    "actor": actor,
                }
            )
            return record, True, changed, False

    # -- selection ----------------------------------------------------------

    def select(
        self,
        provider: str,
        account: str,
        *,
        now: float | None = None,
    ) -> CredentialRecord | None:
        """Select the newest ACTIVE credential for the EXACT provider and
        account, or None.

        Hard invariants (all enforced under the manager lock):

        - never crosses providers or accounts: only records whose
          `provider` AND `account` match exactly are considered;
        - never returns a revoked, quarantined or expired record — the
          status filter applies at selection time, so revocation stops new
          assignments immediately, with no drain delay;
        - never returns a record whose known `expires_at` has passed; the
          first observation of an expired active record marks it expired
          and audits the transition.
        """
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        now = self._now() if now is None else now
        with self._lock:
            return self._select_locked(provider, account, now)

    def _select_locked(
        self, provider: str, account: str, now: float
    ) -> CredentialRecord | None:
        """Newest assignable record for the EXACT identity; lock held.

        Shared by :meth:`select` and :meth:`lease_for_target` so both see
        the same selection semantics (exact identity, expiry demotion,
        assignable-status filter, newest-wins).
        """
        candidates: List[CredentialRecord] = []
        for by_version in self._records.values():
            for record in by_version.values():
                if record.provider == provider and record.account == account:
                    candidates.append(record)
        # Detect known expiration: an active record past its known
        # expires_at is demoted to expired status (once) and audited.
        newly_expired = [
            r
            for r in candidates
            if r.status == STATUS_ACTIVE and r.is_expired(now)
        ]
        for record in newly_expired:
            self._apply_status_locked(
                record, STATUS_EXPIRED,
                detail=f"known expiration at {record.expires_at} detected",
                actor="gateway:expiry",
                audit_action=ACTION_EXPIRED,
            )
        eligible = [
            r
            for r in candidates
            if r.status in ASSIGNABLE_STATUSES and not r.is_expired(now)
        ]
        if not eligible:
            return None
        best = max(
            eligible, key=lambda r: (r.version, r.created_at, r.credential_id)
        )
        self._audit.append(
            ts=now,
            action=ACTION_SELECTED,
            credential_id=best.credential_id,
            version=best.version,
            provider=best.provider,
            account=best.account,
            actor="gateway:selection",
            detail=f"selected for ({provider}, {account})",
        )
        return best

    def lease_for_target(
        self,
        provider: str,
        account: str,
        *,
        now: float | None = None,
    ) -> CredentialLease | None:
        """Atomically select, pin and open a lease for one target identity.

        Selection, in-flight registration AND the secret read happen under
        ONE lock hold, so rotation, revocation or purging cannot intervene
        between choosing a version and acquiring it: the returned lease
        always owns a live in-flight reference to the version whose secret
        it carries. Returns None when no assignable version exists (the
        caller decides between passthrough and a typed failure).

        A store failure while reading the secret rolls the in-flight
        registration back and re-raises; no lease escapes without its
        secret, and no count leaks without a lease.
        """
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        now = self._now() if now is None else now
        with self._lock:
            record = self._select_locked(provider, account, now)
            if record is None:
                return None
            lease = CredentialLease(self, record)
            try:
                secret = self._store.get_secret(record.secret_ref)
            except Exception:
                lease.release()
                raise
            lease._secret = secret
            return lease

    def _lease_for_selection(
        self, selected: CredentialRecord, *, now: float | None = None,
    ) -> CredentialLease | None:
        """Lease exactly the previously selected credential generation.

        The caller may queue between selection and lease acquisition, so
        this revalidates that the same logical credential and version are
        still the current assignable choice. It never silently substitutes a
        newly rotated key after admission was charged to the old identity.
        """
        now = self._now() if now is None else now
        with self._lock:
            current = self._select_locked(selected.provider, selected.account, now)
            if current is None or (
                current.credential_id != selected.credential_id
                or current.version != selected.version
            ):
                return None
            lease = CredentialLease(self, current)
            try:
                secret = self._store.get_secret(current.secret_ref)
            except Exception:
                lease.release()
                raise
            lease._secret = secret
            return lease

    # -- record access (Principal composition) -------------------------------

    def get_record(
        self, credential_id: str, version: int | None = None
    ) -> CredentialRecord:
        """Resolve a credential id (optionally a specific version) to its
        record. This is how a `Principal.credential_id` maps back to a
        credential record."""
        with self._lock:
            by_version = self._records.get(credential_id)
            if not by_version:
                raise CredentialNotFound(
                    f"no credential record exists for id {credential_id!r}"
                )
            if version is None:
                record = max(by_version.values(), key=lambda r: r.version)
            else:
                record = by_version.get(version)
            if record is None:
                raise CredentialNotFound(
                    f"no credential record exists for id {credential_id!r} "
                    f"version {version}"
                )
            return record

    def resolve_for_principal(self, principal: Principal) -> CredentialRecord | None:
        """Resolve a `Principal`'s `credential_id` to its record.

        Returns None (never raises, never substitutes another credential)
        when the id is unknown or the record is not currently assignable
        (revoked/quarantined/expired/inactive) — a principal whose
        credential has been revoked must not keep working.
        """
        credential_id = principal.credential_id
        if not credential_id:
            return None
        try:
            record = self.get_record(credential_id)
        except CredentialNotFound:
            return None
        if record.status not in ASSIGNABLE_STATUSES:
            return None
        if record.is_expired(self._now()):
            return None
        return record

    # -- secret access -----------------------------------------------------

    def secret_for(self, record: CredentialRecord) -> SecretValue:
        """Fetch the secret for a SPECIFIC record version.

        In-flight requests keep their assigned version working by holding
        the record and calling this — even after a newer version is
        promoted, as long as the old secret was not emergency-revoked or
        purged.
        """
        try:
            return self._store.get_secret(record.secret_ref)
        except CredentialUnavailable:
            raise CredentialUnavailable(
                f"the secret for credential {record.credential_id} version "
                f"{record.version} is no longer available (revoked or purged)"
            ) from None

    def acquire(self, record: CredentialRecord) -> CredentialRecord:
        """Register in-flight use of a specific record version."""
        with self._lock:
            key = (record.credential_id, record.version)
            self._inflight[key] = self._inflight.get(key, 0) + 1
        return record

    def release(self, record: CredentialRecord) -> None:
        """Release in-flight use of a specific record version."""
        with self._lock:
            key = (record.credential_id, record.version)
            count = self._inflight.get(key, 0)
            if count <= 1:
                self._inflight.pop(key, None)
            else:
                self._inflight[key] = count - 1


    def inflight_count(self, credential_id: str, version: int) -> int:
        with self._lock:
            return self._inflight.get((credential_id, version), 0)

    # -- versioning / promotion ----------------------------------------------

    def stage_candidate(
        self,
        provider: str,
        account: str,
        secret: SecretValue | str,
        *,
        lineage_id: str | None = None,
        actor: str = "",
    ) -> CredentialRecord:
        """Store a replacement secret as a NEW version, initially INACTIVE.

        Step 1 of the rotation transaction: the candidate exists and is
        resolvable, but is never assignable until promoted. With
        `lineage_id` the candidate continues an existing credential's
        version history; without one a fresh credential id is created.
        """
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        wrapped = SecretValue.wrap(secret)
        if not wrapped:
            raise ValueError("a credential secret must be non-empty")
        now = self._now()
        with self._lock:
            if lineage_id is not None:
                by_version = self._records.get(lineage_id)
                if not by_version:
                    raise CredentialNotFound(
                        f"cannot stage a candidate for unknown credential "
                        f"id {lineage_id!r}"
                )
                any_record = next(iter(by_version.values()))
                if (
                    any_record.provider != provider
                    or any_record.account != account
                ):
                    raise ValueError(
                        "candidate (provider, account) does not match the "
                        "credential lineage: no cross-provider or "
                        "cross-account versioning"
                    )
                credential_id = lineage_id
                version = max(by_version) + 1
                parent_version = max(by_version)
            else:
                credential_id = new_credential_id()
                version = 1
                parent_version = None
            record = CredentialRecord(
                credential_id=credential_id,
                provider=provider,
                account=account,
                version=version,
                status=STATUS_INACTIVE,
                created_at=now,
                fingerprint=wrapped.fingerprint(),
                parent_version=parent_version,
                secret_ref=new_secret_ref(),
            )
            self._store.put_secret(record.secret_ref, wrapped)
            self._store.put_record(record)
            self._records.setdefault(credential_id, {})[version] = record
            self._audit.append(
                ts=now,
                action=ACTION_REGISTERED,
                credential_id=credential_id,
                version=version,
                provider=provider,
                account=account,
                actor=actor,
                detail=(
                    f"candidate version staged (inactive, parent_version="
                    f"{parent_version}, fingerprint={record.fingerprint})"
                ),
            )
            return record

    def promote(
        self, credential_id: str, version: int, *, actor: str = ""
    ) -> CredentialRecord:
        """Atomically promote a staged version to ACTIVE, demoting the
        currently active version of the SAME credential id. Readers see
        the old version or the new one — never a half-applied state."""
        promoted, _retired = self.activate(credential_id, version, actor=actor)
        return promoted

    def activate(
        self, credential_id: str, version: int, *, actor: str = ""
    ) -> Tuple[CredentialRecord, Optional[CredentialRecord]]:
        """Atomic promote; returns (promoted, demoted-or-None).

        Only versions of the SAME credential id are demoted: separate
        credential records for the same provider/account are independent
        identities and are never demoted by each other.
        """
        with self._lock:
            by_version = self._records.get(credential_id)
            if not by_version or version not in by_version:
                raise CredentialNotFound(
                    f"cannot promote unknown credential {credential_id!r} "
                    f"version {version}"
                )
            candidate = by_version[version]
            retired: Optional[CredentialRecord] = None
            for record in by_version.values():
                if record.version != version and record.status == STATUS_ACTIVE:
                    retired = record
                    break
            now = self._now()
            promoted = self._apply_status_locked(
                candidate, STATUS_ACTIVE,
                detail=f"promoted by {actor or 'unspecified'}",
                actor=actor or "unspecified",
                audit_action=ACTION_PROMOTED,
            )
            if retired is not None:
                self._apply_status_locked(
                    retired, STATUS_INACTIVE,
                    detail=f"superseded by version {version} of the same "
                           "credential; in-flight requests may finish",
                    actor=actor or "unspecified",
                    audit_action=ACTION_DISABLED,
                )
            return promoted, retired

    # -- revocation / quarantine / expiry -------------------------------------

    def revoke(
        self,
        credential_id: str,
        *,
        actor: str = "",
        emergency: bool = True,
    ) -> None:
        """Revoke ALL versions of the credential.

        Emergency (default): bypasses draining — stops new assignments
        immediately AND deletes the secrets, cancelling in-flight use.
        Non-emergency: stops new assignments immediately but KEEPS the
        secrets so in-flight requests can finish (drain); the provider
        side is not touched in drain mode.

        The provider-side revocation is attempted only when the provider's
        adapter supports it, and the outcome — performed or honestly NOT
        performed, with the reason — is recorded in the audit trail.

        LOCK DISCIPLINE: revocation runs in three phases. Phase 1 takes the
        manager lock, transitions every version to REVOKED (so selection
        stops immediately), snapshots the secrets needed for provider-side
        revocation, and deletes the local secrets for emergency revocation.
        Phase 2 runs LOCK-FREE: the provider-side revocation network I/O
        executes with the lock released, so a slow or hanging provider
        cannot stall selection, promotion or any other manager operation.
        Phase 3 re-acquires the lock and audits each provider-side outcome.
        The lock is NEVER held across provider I/O.
        """
        with self._lock:
            by_version = self._records.get(credential_id)
            if not by_version:
                raise CredentialNotFound(
                    f"cannot revoke unknown credential id {credential_id!r}"
                )
            pending: List[
                Tuple[CredentialRecord, str, Optional[SecretValue]]
            ] = []
            for record in sorted(by_version.values(), key=lambda r: r.version):
                if record.status == STATUS_REVOKED:
                    continue
                updated = self._apply_status_locked(
                    record, STATUS_REVOKED,
                    detail=(
                        "emergency revocation (immediate, drains nothing)"
                        if emergency
                        else "revocation (new assignments stopped; draining)"
                    ),
                    actor=actor or "unspecified",
                    audit_action=ACTION_REVOKED,
                )
                if not emergency:
                    continue
                # Emergency: cancel in-flight use. Snapshot the secret now
                # (a cheap local store read under the lock) so the
                # provider-side call in phase 2 needs no shared state, then
                # delete the local secret immediately.
                try:
                    snapshot = self._store.get_secret(updated.secret_ref)
                except CredentialUnavailable:
                    snapshot = None
                self._store.delete_secret(updated.secret_ref)
                # The adapter belongs to the record's OWN provider.  A
                # credential id that holds versions from more than one
                # provider must never have one provider's key revoked at
                # another provider, so the adapter is resolved per
                # record rather than once for the whole credential id.
                # Resolution itself is lock-free (phase 2); only the
                # provider NAME is captured here.
                pending.append((updated, updated.provider, snapshot))
        # Phase 2 (lock released): provider-side network I/O. The manager
        # lock is never held across this loop.
        outcomes: List[Tuple[CredentialRecord, ProviderOperationOutcome]] = []
        for record, provider, snapshot in pending:
            adapter = self.provider_adapter(provider)
            outcomes.append(
                (record, self._revoke_at_provider(record, adapter, snapshot))
            )
        # Phase 3 (lock re-acquired): finalize by auditing every outcome.
        with self._lock:
            for record, outcome in outcomes:
                self._audit_provider_revocation(record, outcome, actor)

    def quarantine(
        self, credential_id: str, *, reason: str, actor: str = ""
    ) -> None:
        """Remove ALL versions from service after a CONFIRMED auth failure.

        Quarantine is a local removal: secrets are kept (the credential
        may later be recovered by rotation with a new secret), but no
        version is ever selected again.
        """
        now = self._now()
        with self._lock:
            by_version = self._records.get(credential_id)
            if not by_version:
                raise CredentialNotFound(
                    f"cannot quarantine unknown credential id {credential_id!r}"
                )
            for record in sorted(by_version.values(), key=lambda r: r.version):
                if record.status == STATUS_QUARANTINED:
                    continue
                self._apply_status_locked(
                    record, STATUS_QUARANTINED,
                    detail=f"quarantined after confirmed auth failure: {reason}",
                    actor=actor or "unspecified",
                    audit_action=ACTION_QUARANTINED,
                )

    def expire(self, credential_id: str, *, at: float) -> None:
        """Schedule a known expiration for ALL versions of the credential.

        Once `at` has passed, `select()` never returns the credential;
        selection also marks the record expired on first observation.
        """
        now = self._now()
        with self._lock:
            by_version = self._records.get(credential_id)
            if not by_version:
                raise CredentialNotFound(
                    f"cannot expire unknown credential id {credential_id!r}"
                )
            for record in sorted(by_version.values(), key=lambda r: r.version):
                updated = replace(record, expires_at=at)
                self._store.put_record(updated)
                self._records[credential_id][record.version] = updated
            self._audit.append(
                ts=now,
                action=ACTION_EXPIRED,
                credential_id=credential_id,
                version=None,
                provider=next(iter(by_version.values())).provider,
                account=next(iter(by_version.values())).account,
                actor="gateway:expiry",
                detail=f"expiration scheduled at {at}",
            )

    # -- retirement hygiene ----------------------------------------------------

    def purge(
        self, credential_id: str, *, version: int | None = None, actor: str = ""
    ) -> int:
        """Delete secrets of RETIRED versions (inactive/revoked/expired)
        that have no in-flight use. Returns the number of secrets purged.
        Active versions are never purged."""
        now = self._now()
        purged = 0
        with self._lock:
            by_version = self._records.get(credential_id)
            if not by_version:
                raise CredentialNotFound(
                    f"cannot purge unknown credential id {credential_id!r}"
                )
            for record in sorted(by_version.values(), key=lambda r: r.version):
                if version is not None and record.version != version:
                    continue
                if record.status == STATUS_ACTIVE:
                    continue
                if self._inflight.get((credential_id, record.version), 0) > 0:
                    continue
                self._store.delete_secret(record.secret_ref)
                purged += 1
                self._audit.append(
                    ts=now,
                    action=ACTION_PURGED,
                    credential_id=credential_id,
                    version=record.version,
                    provider=record.provider,
                    account=record.account,
                    actor=actor or "unspecified",
                    detail="retired secret purged (drain complete)",
                )
        return purged

    # -- rotation --------------------------------------------------------------

    def rotate(
        self,
        provider: str,
        account: str,
        new_secret: SecretValue | str,
        *,
        actor: str = "",
    ) -> "RotationOutcome":
        """Rotate the credential for (provider, account) via the rotation
        transaction in `gateway.credentials.rotation`.

        NOTE: there is deliberately no rate-limit-driven entry point to
        rotation; rotation happens only because an operator or a validity
        event (expiry, auth failure) called it.
        """
        from gateway.credentials.rotation import RotationTransaction

        return RotationTransaction(
            self, provider, account, new_secret, actor=actor
        ).run()

    def provider_adapter(self, provider: str) -> ProviderCredentialAdapter:
        """The provider's credential adapter (exact id match; the default
        adapter honestly reports unsupported capabilities)."""
        return self._providers.adapter_for(provider)

    # -- status / audit exports --------------------------------------------------

    def status(self) -> dict:
        """Status summary. Contains NO secret values and NO secret refs —
        only metadata, fingerprints and counters."""
        now = self._now()
        with self._lock:
            rows: List[dict] = []
            by_status: Dict[str, int] = {}
            ids = set()
            providers: Dict[str, Dict[str, Dict[str, int]]] = {}
            for credential_id in sorted(self._records):
                for version in sorted(self._records[credential_id]):
                    record = self._records[credential_id][version]
                    expired_now = record.status == STATUS_ACTIVE and record.is_expired(now)
                    by_status[record.status] = by_status.get(record.status, 0) + 1
                    ids.add(credential_id)
                    account_entry = providers.setdefault(
                        record.provider, {}
                    ).setdefault(record.account, {"credentials": 0, "active": 0})
                    if record.version == max(self._records[credential_id]):
                        account_entry["credentials"] += 1
                    if record.status == STATUS_ACTIVE and not expired_now:
                        account_entry["active"] += 1
                    rows.append(
                        {
                            **record.as_dict(),
                            "expired_now": expired_now,
                            "inflight": self._inflight.get(
                                (credential_id, record.version), 0
                            ),
                        }
                    )
            return {
                "generated_at": now,
                "store": self._store.describe(),
                "totals": {
                    "credentials": len(ids),
                    "versions": len(rows),
                    "by_status": dict(sorted(by_status.items())),
                },
                "providers": providers,
                "credentials": rows,
            }

    def audit_log(self, limit: int | None = None) -> List[dict]:
        """The audit trail as plain dicts. NEVER contains secret values."""
        return self._audit.read(limit or self._audit_limit)

    # -- internals ---------------------------------------------------------------

    def _apply_status_locked(
        self,
        record: CredentialRecord,
        status: str,
        *,
        detail: str,
        actor: str,
        audit_action: str,
    ) -> CredentialRecord:
        """Transition one record's status (manager lock MUST be held),
        write it through durably and audit the transition."""
        updated = replace(record, status=status)
        self._store.put_record(updated)
        self._records[record.credential_id][record.version] = updated
        self._audit.append(
            ts=self._now(),
            action=audit_action,
            credential_id=record.credential_id,
            version=record.version,
            provider=record.provider,
            account=record.account,
            actor=actor,
            detail=detail,
        )
        return updated

    def _revoke_at_provider(
        self,
        record: CredentialRecord,
        adapter: ProviderCredentialAdapter,
        secret: Optional[SecretValue],
    ) -> ProviderOperationOutcome:
        """Attempt provider-side revocation and return the honest outcome.

        LOCK-FREE: this performs provider network I/O and must be called
        WITHOUT the manager lock held (phase 2 of :meth:`revoke`). The
        secret is passed in as a snapshot — this method never touches the
        store — and the outcome is returned for the caller to audit under
        the lock in phase 3.
        """
        if not adapter.supports_revoke():
            return ProviderOperationOutcome(
                performed=False,
                detail=(
                    "provider does not expose a supported "
                    "credential-revocation API; the key was NOT revoked "
                    "at the provider"
                ),
            )
        try:
            return adapter.revoke(record, secret)
        except Exception as exc:
            return ProviderOperationOutcome(
                performed=False,
                detail=(
                    "provider-side revocation attempt failed: "
                    f"{type(exc).__name__}"
                ),
            )

    def _audit_provider_revocation(
        self,
        record: CredentialRecord,
        outcome: ProviderOperationOutcome,
        actor: str,
    ) -> None:
        """Audit one provider-side revocation outcome.

        Manager lock MUST be held (phase 3 of :meth:`revoke`); pure
        bookkeeping, never I/O.
        """
        if outcome.performed:
            self._audit.append(
                ts=self._now(),
                action=ACTION_REVOKED,
                credential_id=record.credential_id,
                version=record.version,
                provider=record.provider,
                account=record.account,
                actor=actor or "unspecified",
                detail=f"provider-side revocation performed: {outcome.detail}",
            )
        else:
            self._audit.append(
                ts=self._now(),
                action=ACTION_REVOKED,
                credential_id=record.credential_id,
                version=record.version,
                provider=record.provider,
                account=record.account,
                actor=actor or "unspecified",
                detail=(
                    "LOCAL revocation only; provider-side revocation NOT "
                    f"performed: {outcome.detail}"
                ),
            )

    def _current_lineage(
        self, provider: str, account: str
    ) -> Tuple[str | None, Optional[CredentialRecord]]:
        """The credential lineage a rotation for (provider, account)
        should extend: the newest record in a live status. Revoked
        lineages are skipped (dead identities stay dead)."""
        with self._lock:
            best: Optional[CredentialRecord] = None
            for by_version in self._records.values():
                for record in by_version.values():
                    if record.provider != provider or record.account != account:
                        continue
                    if record.status not in _LINEAGE_LIVE_STATUSES:
                        continue
                    key = (record.version, record.created_at, record.credential_id)
                    if best is None or key > (
                        best.version, best.created_at, best.credential_id
                    ):
                        best = record
            if best is None:
                return None, None
            return best.credential_id, best
