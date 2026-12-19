from __future__ import annotations

from gateway.credentials.manager_support import *
from gateway.credentials.manager_support import (
    _LINEAGE_LIVE_STATUSES, _require_identifier,
)
from gateway.credentials.lease import CredentialLease


class StaleCredentialCandidate(ValueError):
    """An older staged version cannot replace a newer active version."""


class CredentialLifecycleMixin:
    def reconcile_provider_revocation(
        self, operation_id: str, outcome: str, *, actor: str = "operator",
    ) -> dict:
        """Record an authenticated operator's external revocation check.

        This changes metadata only. It never retries or calls the provider.
        Only an interrupted provider call can be reconciled. A live call is
        `revoking` and cannot expose an operator action; a concurrent
        reconciliation can win only once through the durable compare-and-set.
        """
        if not isinstance(operation_id, str) or not operation_id.strip():
            raise ValueError("operation_id must be a non-empty string")
        if len(operation_id) > 512:
            raise ValueError("operation_id exceeds its size limit")
        if outcome not in {"verified", "failed"}:
            raise ValueError("outcome must be verified or failed")
        with self._lock:
            operation = self._store.get_operation(operation_id)
            if (operation is None
                    or operation.get("kind") != "rotation_revocation"):
                raise CredentialNotFound(
                    "provider revocation operation was not found")
            if operation.get("status") != "reconciliation_required":
                raise ValueError(
                    "provider revocation operation is not awaiting reconciliation")
            detail = (
                "operator confirmed provider-side revocation after external "
                "verification"
                if outcome == "verified" else
                "operator confirmed provider-side revocation did not occur "
                "after external verification"
            )
            updated = self._store.transition_operation(
                operation_id, expected_status="reconciliation_required", status=outcome,
                updated_at=self._now(), detail=detail,
            )
            if updated is None:
                raise ValueError(
                    "provider revocation operation changed; refresh status")
            self._audit.append(
                ts=self._now(), action="revocation_reconciled",
                credential_id=operation.get("credential_id", ""),
                version=operation.get("version"),
                provider=operation.get("provider", ""),
                account=operation.get("account", ""),
                actor=actor or "operator",
                detail=f"operator reconciled provider revocation as {outcome}",
            )
            return {
                "operation_id": operation_id,
                "status": outcome,
                "provider": operation.get("provider", ""),
                "account": operation.get("account", ""),
                "credential_id": operation.get("credential_id", ""),
                "version": operation.get("version"),
                "related_credential_id": operation.get(
                    "related_credential_id", ""),
                "related_version": operation.get("related_version"),
                "actor": actor or "operator",
                "updated_at": updated["updated_at"],
            }

    def stage_candidate(
        self,
        provider: str,
        account: str,
        secret: SecretValue | str,
        *,
        lineage_id: str | None = None,
        actor: str = "",
        expires_at: float | None = None,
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
            self._validate_secret_identity_locked(provider, account, wrapped)
            record = CredentialRecord(
                credential_id=credential_id,
                provider=provider,
                account=account,
                version=version,
                status=STATUS_INACTIVE,
                created_at=now,
                expires_at=expires_at,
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
        self, credential_id: str, version: int, *, actor: str = "",
        retired_secret_retention_seconds: int = 0,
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
            if candidate.status == STATUS_ACTIVE:
                return candidate, None
            if candidate.status != STATUS_INACTIVE:
                raise ValueError(
                    "only an inactive credential candidate can be promoted"
                )
            candidate_secret = self._store.get_secret(candidate.secret_ref)
            self._validate_secret_identity_locked(
                candidate.provider, candidate.account, candidate_secret)
            retired: Optional[CredentialRecord] = None
            for record in by_version.values():
                if record.version != version and record.status == STATUS_ACTIVE:
                    if record.version > version:
                        raise StaleCredentialCandidate(
                            "stale credential candidate cannot replace a newer "
                            "active version"
                        )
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
                retired = self._apply_status_locked(
                    retired, STATUS_INACTIVE,
                    detail=f"superseded by version {version} of the same "
                           "credential; in-flight requests may finish",
                    actor=actor or "unspecified",
                    audit_action=ACTION_DISABLED,
                    retention_seconds=retired_secret_retention_seconds,
                )
            return promoted, retired


    def _activate_rotation_candidate(
        self, credential_id: str, version: int, *, actor: str = "",
        retired_secret_retention_seconds: int = 0,
    ) -> Tuple[CredentialRecord, Optional[CredentialRecord], bool]:
        """Promote once and distinguish a concurrent idempotent replay.

        Rotation validation deliberately runs outside the manager lock. Two
        transactions may therefore validate the same resumed candidate. This
        helper makes the final check and promotion atomic so the losing
        transaction avoids duplicate drain, provider revocation, and audit.
        """
        with self._lock:
            by_version = self._records.get(credential_id)
            if not by_version or version not in by_version:
                raise CredentialNotFound(
                    f"cannot promote unknown credential {credential_id!r} "
                    f"version {version}"
                )
            candidate = by_version[version]
            if candidate.status == STATUS_ACTIVE:
                return candidate, None, False
            promoted, retired = self.activate(
                credential_id, version, actor=actor,
                retired_secret_retention_seconds=(
                    retired_secret_retention_seconds))
            return promoted, retired, True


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
                if (record.retention_until is not None
                        and now < record.retention_until):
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


    def rotate(
        self,
        provider: str,
        account: str,
        new_secret: SecretValue | str,
        *,
        actor: str = "",
        require_provider_validation: bool = False,
        validation_timeout_s: float | None = None,
        drain_timeout_s: float | None = None,
        require_provider_revocation: bool = False,
        max_age_seconds: int | None = None,
        retired_secret_retention_seconds: int = 0,
    ) -> "RotationOutcome":
        """Rotate the credential for (provider, account) via the rotation
        transaction in `gateway.credentials.rotation`.

        Provider validation is bounded to ten seconds by default and can be
        lowered or raised up to sixty seconds for a specific operation. A
        timeout leaves the staged candidate inactive.

        NOTE: there is deliberately no rate-limit-driven entry point to
        rotation; rotation happens only because an operator or a validity
        event (expiry, auth failure) called it.
        """
        from gateway.credentials.rotation import RotationTransaction

        options = {}
        if validation_timeout_s is not None:
            options["validation_timeout_s"] = validation_timeout_s
        if drain_timeout_s is not None:
            options["drain_timeout_s"] = drain_timeout_s
        options["require_provider_revocation"] = require_provider_revocation
        options["max_age_seconds"] = max_age_seconds
        options["retired_secret_retention_seconds"] = (
            retired_secret_retention_seconds)
        return RotationTransaction(
            self, provider, account, new_secret, actor=actor,
            require_provider_validation=require_provider_validation,
            **options,
        ).run()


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


