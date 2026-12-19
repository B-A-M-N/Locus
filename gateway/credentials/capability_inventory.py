"""Provider/account credential capabilities for operator read models.

Provider management APIs and Locus's local credential lifecycle are separate
authorities. This projection joins their declared capabilities with bounded,
secret-free evidence from the active credential manager status snapshot.
"""
from __future__ import annotations


_UNRESOLVED_OPERATION_STATES = frozenset({
    "promotion_pending", "draining", "deferred", "revoking",
    "reconciliation_required",
})


def project_credential_capabilities(manager, raw_status, config=None, *,
                                    environments=()):
    """Return one capability/evidence record per known provider/account pair.

    ``raw_status`` must be the manager's own status snapshot. Environment and
    model declarations add configured pairs even before a managed key exists;
    provider API support is never inferred from inference protocol support.
    """
    credentials = [row for row in raw_status.get("credentials", ())
                   if isinstance(row, dict)]
    operations = [row for row in raw_status.get("operations", ())
                  if isinstance(row, dict)]
    pairs = set()
    for provider, accounts in (raw_status.get("providers", {}) or {}).items():
        if isinstance(provider, str) and isinstance(accounts, dict):
            pairs.update((provider, account) for account in accounts
                         if isinstance(account, str) and account)
    for row in (*credentials, *operations):
        provider, account = row.get("provider"), row.get("account")
        if isinstance(provider, str) and provider and isinstance(account, str) and account:
            pairs.add((provider, account))

    for environment, provider in (getattr(config, "environment_providers", {})
                                  or {}).items():
        if (isinstance(environment, str) and environment
                and isinstance(provider, str) and provider):
            pairs.add((provider, environment))
    primary_provider = str(getattr(config, "provider_id", "") or "")
    for environment in environments or ():
        if isinstance(environment, str) and environment:
            provider = ((getattr(config, "environment_providers", {}) or {}).get(
                environment) or primary_provider)
            if provider:
                pairs.add((str(provider), environment))
    try:
        from gateway.config import declared_model_specs
        for spec in declared_model_specs(config) if config is not None else ():
            provider, account = spec.get("provider"), spec.get("account")
            if (isinstance(provider, str) and provider
                    and isinstance(account, str) and account):
                pairs.add((provider, account))
    except (TypeError, ValueError):
        # Capability status must remain available if an optional catalog
        # projection cannot be read. Existing manager/environment evidence is
        # still exact and safe to report.
        pass

    reconciliation_supported = callable(
        getattr(manager, "reconcile_provider_revocation", None))
    result = []
    for provider, account in sorted(pairs):
        adapter = manager.provider_adapter(provider)
        validate = bool(adapter.can_validate())
        create = bool(adapter.can_create())
        upstream_revoke = bool(adapter.can_revoke())
        account_credentials = [row for row in credentials
                               if row.get("provider") == provider
                               and row.get("account") == account]
        account_operations = [row for row in operations
                              if row.get("provider") == provider
                              and row.get("account") == account]
        versions = []
        for row in account_credentials:
            credential_id = row.get("credential_id")
            version = row.get("version")
            if (not isinstance(credential_id, str)
                    or isinstance(version, bool)
                    or not isinstance(version, int)):
                continue
            versions.append({
                "credential_id": credential_id,
                "version": version,
                "status": row.get("status", "unknown"),
                "active": (row.get("status") == "active"
                           and row.get("expired_now") is not True),
                "inflight": (row.get("inflight")
                             if isinstance(row.get("inflight"), int)
                             and not isinstance(row.get("inflight"), bool)
                             else 0),
            })
        result.append({
            "provider": provider,
            "account": account,
            "capabilities": {
                "validate": {
                    "supported": validate,
                    "authority": "provider_api" if validate else "unsupported",
                    "scope": "minimal_authorized_check",
                },
                "create": {"supported": create,
                           "authority": "provider_api" if create else "manual"},
                "activate": {"supported": True, "authority": "locus_local",
                             "exact_version": True},
                "drain": {"supported": True, "authority": "locus_local",
                          "waits_for_leases": True},
                "revoke_locally": {"supported": True,
                                   "authority": "locus_local",
                                   "prevents_new_selection": True},
                "revoke_upstream": {
                    "supported": upstream_revoke,
                    "authority": "provider_api" if upstream_revoke else "unsupported",
                },
                "reconcile": {"supported": reconciliation_supported,
                              "authority": "locus_local"},
            },
            "evidence": {
                "managed_versions": versions,
                "inflight_leases": sum(item["inflight"] for item in versions),
                "unresolved_operations": sum(
                    row.get("status") in _UNRESOLVED_OPERATION_STATES
                    for row in account_operations),
                "operator_reconciliation_required": any(
                    row.get("status") == "reconciliation_required"
                    for row in account_operations),
            },
        })
    return result


__all__ = ["project_credential_capabilities"]
