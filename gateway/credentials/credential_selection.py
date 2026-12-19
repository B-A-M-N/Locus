from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover - typing only
    # The principal type is an annotation, never a runtime dependency:
    # the credentials package must not import the security package at
    # run time (the security package verifies credentials).
    from gateway.security.principal import Principal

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
        credential_id: str = "",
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
          and audits the transition;
        - when ``credential_id`` is declared (an executable binding from a
          model or route target, not merely diagnostic metadata), only that
          logical credential is assignable. Selection returns that lineage's
          newest ACTIVE version or None — it never substitutes a different
          credential for the same provider/account, and never falls back to
          an unbound lineage.
        """
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        now = self._now() if now is None else now
        with self._lock:
            return self._select_locked(
                provider, account, now, credential_id=credential_id)


    def credential_eligible(
        self,
        provider: str,
        account: str,
        *,
        credential_id: str = "",
        now: float | None = None,
    ) -> bool:
        """Whether a NEW dispatch for this target could select a credential.

        Read-only, nonsecret, and lock-brief: it answers the catalog's
        eligibility question WITHOUT opening a lease, reading a secret,
        or recording any audit entry. It applies exactly the selection
        semantics dispatch will apply — exact provider/account, the
        declared logical credential when one is bound, the assignable-
        status filter, and known expiry — so discovery and dispatch
        agree on whether a credential exists for this target.

        It is a projection, not authorization: the live lease at dispatch
        remains the authority, and a True result never guarantees that the
        same version will still be assignable when the request executes.

        A target with NO declared credential reference is eligible when
        any lineage for the exact provider/account is assignable (the
        historical unbound resolution). A target WITH a declared
        reference is eligible only when that lineage is assignable.
        """
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        now = self._now() if now is None else now
        with self._lock:
            for by_version in self._records.values():
                for record in by_version.values():
                    if record.provider != provider or record.account != account:
                        continue
                    if credential_id and record.credential_id != credential_id:
                        continue
                    if record.status in ASSIGNABLE_STATUSES and not record.is_expired(now):
                        return True
            return False

    def _select_locked(
        self, provider: str, account: str, now: float,
        *, credential_id: str = "",
    ) -> CredentialRecord | None:
        """Newest assignable record for the EXACT identity; lock held.

        Shared by :meth:`select` and :meth:`lease_for_target` so both see
        the same selection semantics (exact identity, expiry demotion,
        assignable-status filter, newest-wins). When ``credential_id`` is
        declared, selection is bound to that logical credential: it names
        the only assignable lineage, and other lineages for the same
        provider/account are never substituted.
        """
        candidates: List[CredentialRecord] = []
        for by_version in self._records.values():
            for record in by_version.values():
                if record.provider == provider and record.account == account:
                    if credential_id and (
                            record.credential_id != credential_id):
                        continue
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
        credential_id: str = "",
    ) -> CredentialLease | None:
        """Atomically select, pin and open a lease for one target identity.

        Selection, in-flight registration AND the secret read happen under
        ONE lock hold, so rotation, revocation or purging cannot intervene
        between choosing a version and acquiring it: the returned lease
        always owns a live in-flight reference to the version whose secret
        it carries. Returns None when no assignable version exists (the
        caller decides between passthrough and a typed failure).

        When ``credential_id`` is declared, the lease is bound to that
        exact logical credential: selection considers only that lineage,
        so a declared reference can never resolve to a different
        credential for the same provider/account.

        A store failure while reading the secret rolls the in-flight
        registration back and re-raises; no lease escapes without its
        secret, and no count leaks without a lease.
        """
        provider = _require_identifier("provider", provider)
        account = _require_identifier("account", account)
        now = self._now() if now is None else now
        with self._lock:
            record = self._select_locked(
                provider, account, now, credential_id=credential_id)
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
        """Lease the selected credential generation, tolerating same-lineage
        rotation.

        The caller may queue between selection and lease acquisition. When
        the SAME logical credential has been rotated to a NEWER version in
        the interim, the queued request leases the current version instead
        of failing: admission was charged to the logical credential id,
        which rotation within the lineage does not change, so the
        accounting scope stays valid and the lease carries the exact
        version whose secret is sent.

        It NEVER substitutes a DIFFERENT logical credential: a replacement
        whose lineage (credential_id) differs returns None and the caller
        fails closed -- admission charged to the old identity is not
        transferable across lineages, and silently re-keying a transport
        is exactly the substitution the binding forbids.
        """
        now = self._now() if now is None else now
        with self._lock:
            current = self._select_locked(
                selected.provider, selected.account, now,
                credential_id=selected.credential_id)
            if current is None or (
                current.credential_id != selected.credential_id
            ):
                return None
            if current.version < selected.version:
                # The selection is NEWER than the manager's current active
                # version: the lineage was demoted or the selection came
                # from a different authority. Re-leasing an older version
                # would silently regress the key -- refuse.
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


