from __future__ import annotations

from gateway.credentials.manager_support import *
from gateway.credentials.manager_support import (
    _LINEAGE_LIVE_STATUSES, _require_identifier,
)
from gateway.credentials.lease import CredentialLease

class CredentialOperationsMixin:
    def _identity_isolation_records_locked(self):
        """Yield records whose key can still be selected or is leased."""
        for by_version in self._records.values():
            latest_version = max(by_version, default=0)
            for record in by_version.values():
                in_flight = self._inflight.get(
                    (record.credential_id, record.version), 0) > 0
                if (record.status == STATUS_ACTIVE or in_flight
                        or (record.status == STATUS_INACTIVE
                            and record.version == latest_version)):
                    yield record

    def _validate_identity_isolation(
            self, external_credentials: dict | None = None) -> None:
        """Revalidate persisted/live managed key identities against policy.

        Generation construction calls this on startup and reload. Keep the
        same eligibility rules as registration so retired, drained history
        does not block an otherwise valid candidate.
        """
        from gateway.credentials.credential_isolation import (
            SHARED_CREDENTIAL_POLICY_ENV, managed_credential_identity,
            parse_shared_credential_policy,
        )
        from gateway.environment import gateway_env

        allowed = parse_shared_credential_policy(
            gateway_env(SHARED_CREDENTIAL_POLICY_ENV, "") or "")
        external = (self._external_identity_credentials
                    if external_credentials is None else external_credentials)
        with self._lock:
            for record in self._identity_isolation_records_locked():
                try:
                    secret = self._store.get_secret(record.secret_ref)
                except CredentialUnavailable:
                    # Revoked or emergency-deleted material cannot be used.
                    continue
                self._validate_external_identity_secret_locked(
                    record.provider, record.account, secret, external,
                    allowed, SHARED_CREDENTIAL_POLICY_ENV,
                    managed_credential_identity)
                self._validate_secret_identity_locked(
                    record.provider, record.account, secret,
                    check_external=False)

    def _validate_external_identity_secret_locked(
            self, provider: str, account: str, secret: SecretValue,
            external_credentials: dict, allowed: frozenset,
            policy_name: str, identity_builder) -> None:
        current_identity = identity_builder(provider, account)
        fingerprint = secret.fingerprint()
        for external_identity, raw_external_secret in (
                (external_credentials or {}).items()):
            external_secret = SecretValue.wrap(raw_external_secret)
            if (fingerprint != external_secret.fingerprint()
                    or not secret_equals(secret, external_secret)):
                continue
            pair = (current_identity, external_identity)
            if pair in allowed or pair[::-1] in allowed:
                continue
            raise CredentialIdentityCollision(
                "credential aliasing: managed identity %r and %r resolve "
                "to the same upstream key; use distinct keys or explicitly "
                "allow this pair in %s" % (
                    current_identity, external_identity, policy_name)
            )

    def _set_external_identity_credentials(self, credentials: dict) -> None:
        """Install the active generation's environment credential identities."""
        with self._lock:
            self._validate_identity_isolation(credentials)
            self._external_identity_credentials = dict(credentials)

    def _validate_secret_identity_locked(self, provider: str, account: str,
                                         secret: SecretValue, *,
                                         check_external: bool = True) -> None:
        """Reject a secret already assigned to another managed identity.

        Caller holds the manager lock. Same-identity versions are permitted;
        sharing across provider/account identities requires an exact pair in
        LOCUS_SHARED_CREDENTIAL_POLICY. Secret values never enter errors or
        audit records. Active records, staged latest candidates, and any
        version still held by an in-flight lease remain in scope.
        """
        from gateway.credentials.credential_isolation import (
            SHARED_CREDENTIAL_POLICY_ENV, managed_credential_identity,
            parse_shared_credential_policy,
        )
        from gateway.environment import gateway_env

        candidate_identity = managed_credential_identity(provider, account)
        allowed = parse_shared_credential_policy(
            gateway_env(SHARED_CREDENTIAL_POLICY_ENV, "") or "")
        fingerprint = secret.fingerprint()
        if check_external:
            self._validate_external_identity_secret_locked(
                provider, account, secret,
                self._external_identity_credentials, allowed,
                SHARED_CREDENTIAL_POLICY_ENV, managed_credential_identity)
        for by_version in self._records.values():
            for record in by_version.values():
                if (record.provider == provider and record.account == account):
                    continue
                in_flight = self._inflight.get(
                    (record.credential_id, record.version), 0) > 0
                if (record.status != STATUS_ACTIVE and not in_flight
                        and not (record.status == STATUS_INACTIVE
                                 and record.version == max(by_version))):
                    continue
                # The stored fingerprint is only a prefilter. Confirm an
                # actual value match with constant-time comparison before
                # refusing the candidate.
                if record.fingerprint != fingerprint:
                    continue
                try:
                    previous = self._store.get_secret(record.secret_ref)
                except CredentialUnavailable:
                    # Purged/emergency-deleted values cannot be assigned by
                    # this manager, so they do not collide with a live key.
                    continue
                if not secret_equals(previous, secret):
                    continue
                previous_identity = managed_credential_identity(
                    record.provider, record.account)
                pair = (previous_identity, candidate_identity)
                if pair in allowed or pair[::-1] in allowed:
                    continue
                raise CredentialIdentityCollision(
                    "credential aliasing: managed identity %r and %r resolve "
                    "to the same upstream key; use distinct keys or explicitly "
                    "allow this pair in %s" % (
                        previous_identity, candidate_identity,
                        SHARED_CREDENTIAL_POLICY_ENV)
                )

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
            self._validate_secret_identity_locked(provider, account, wrapped)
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
        require_provider_validation: bool = False,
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
        the operation. When ``require_provider_validation`` is true, this
        non-validating install path permits only an idempotent acknowledgement
        of the exact active value; validated changes belong to
        :class:`RotationTransaction`.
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
            if require_provider_validation:
                current = self._select_locked(provider, account, self._now())
                if current is None or not secret_equals(
                    self.secret_for(current), wrapped
                ):
                    # This install path has no provider-validation phase.
                    # The only safe mutation under a validate-required policy
                    # is an idempotent acknowledgement of the already-active
                    # exact value. RotationTransaction owns validated changes.
                    raise CredentialValidationRequired(
                        "provider validation is required before changing the "
                        "active credential"
                    )
                record, changed = current, False
            else:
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


