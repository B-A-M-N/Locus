from __future__ import annotations

from gateway.credentials.manager_support import *
from gateway.credentials.manager_support import (
    _LINEAGE_LIVE_STATUSES, _require_identifier,
)
from gateway.credentials.lease import CredentialLease

class CredentialStatusMixin:
    def close(self) -> None:
        """Close durable store handles during gateway shutdown, if supported."""
        close = getattr(self._store, "close", None)
        if callable(close):
            close()


    def provider_adapter(self, provider: str) -> ProviderCredentialAdapter:
        """The provider's credential adapter (exact id match; the default
        adapter honestly reports unsupported capabilities)."""
        return self._providers.adapter_for(provider)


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
            operations = [
                {
                    "operation_id": operation.get("operation_id", ""),
                    "kind": operation.get("kind", ""),
                    "status": operation.get("status", ""),
                    "provider": operation.get("provider", ""),
                    "account": operation.get("account", ""),
                    "credential_id": operation.get("credential_id", ""),
                    "version": operation.get("version"),
                    "related_credential_id": operation.get(
                        "related_credential_id", ""),
                    "related_version": operation.get("related_version"),
                    "actor": operation.get("actor", ""),
                    "created_at": operation.get("created_at", 0.0),
                    "updated_at": operation.get("updated_at", 0.0),
                }
                for operation in self._store.list_operations()
                if operation.get("kind") == "rotation_revocation"
            ]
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
                "operations": operations,
            }


    def audit_log(self, limit: int | None = None) -> List[dict]:
        """The audit trail as plain dicts. NEVER contains secret values."""
        return self._audit.read(limit or self._audit_limit)


    def _apply_status_locked(
        self,
        record: CredentialRecord,
        status: str,
        *,
        detail: str,
        actor: str,
        audit_action: str,
        retention_seconds: int = 0,
    ) -> CredentialRecord:
        """Transition one record's status (manager lock MUST be held),
        write it through durably and audit the transition."""
        retention_until = record.retention_until
        if (record.status == STATUS_ACTIVE and status != STATUS_ACTIVE
                and retention_seconds):
            retention_until = self._now() + retention_seconds
        updated = replace(record, status=status,
                          retention_until=retention_until)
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


