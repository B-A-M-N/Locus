from __future__ import annotations

from gateway.credentials.manager_support import *
from gateway.credentials.manager_support import (
    _LINEAGE_LIVE_STATUSES, _require_identifier,
)
from gateway.credentials.lease import CredentialLease

class CredentialSelectionMixin:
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


