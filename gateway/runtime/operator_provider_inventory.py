"""Safe provider inventory assembled for the operator CLI.

This projection reports configured identities and already-available
credential capability evidence. It does not contact provider APIs.
"""
from __future__ import annotations


_ACCOUNT_CAPABILITY_FIELDS = (
    "validate", "create", "activate", "drain", "revoke_locally",
    "revoke_upstream", "reconcile",
)
_CAPABILITY_AUTHORITIES = frozenset({
    "provider_api", "manual", "locus_local", "unsupported",
})


def _safe_account_capabilities(value):
    """Keep the nested capability payload within a typed allowlist."""
    if not isinstance(value, dict):
        return {}
    safe = {}
    for name in _ACCOUNT_CAPABILITY_FIELDS:
        item = value.get(name)
        if not isinstance(item, dict):
            continue
        projected = {}
        supported = item.get("supported")
        if isinstance(supported, bool):
            projected["supported"] = supported
        authority = item.get("authority")
        if (isinstance(authority, str)
                and authority in _CAPABILITY_AUTHORITIES):
            projected["authority"] = authority
        for field in ("exact_version", "waits_for_leases",
                      "prevents_new_selection"):
            flag = item.get(field)
            if isinstance(flag, bool):
                projected[field] = flag
        if item.get("scope") == "minimal_authorized_check":
            projected["scope"] = "minimal_authorized_check"
        safe[name] = projected
    return safe


def project_provider_inventory(status, credential_status=None):
    """Return an allowlisted inventory from authenticated status snapshots."""
    status = status if isinstance(status, dict) else {}
    settings = status.get("settings")
    settings = settings if isinstance(settings, dict) else {}
    entries = {}

    def add(provider, source):
        if not isinstance(provider, str) or not provider.strip():
            return None
        provider = provider.strip()
        item = entries.setdefault(provider, {
            "provider": provider,
            "sources": set(),
            "environments": set(),
            "models": {},
            "accounts": set(),
        })
        item["sources"].add(source)
        return item

    add(settings.get("provider_id"), "primary_config")
    for environment, provider in (settings.get("environment_providers") or {}).items():
        item = add(provider, "environment_binding")
        if item is not None and isinstance(environment, str) and environment:
            item["environments"].add(environment)
            # Route environment is the exact managed credential account
            # identity in Locus's route-account contract.
            item["accounts"].add(environment)

    for declared in settings.get("declared_providers") or ():
        if isinstance(declared, dict):
            add(declared.get("name"), "provider_catalog")

    for model in settings.get("declared_models") or ():
        if not isinstance(model, dict):
            continue
        item = add(model.get("provider"), "model_catalog")
        if item is None:
            continue
        model_id = model.get("id")
        if isinstance(model_id, str) and model_id:
            account = model.get("account")
            item["models"][model_id] = (
                account if isinstance(account, str) and account else "")
            if isinstance(account, str) and account:
                item["accounts"].add(account)

    for provider in (settings.get("provider_limits") or {}):
        add(provider, "provider_limit")

    route_rows = status.get("environments") or ()
    if isinstance(route_rows, dict):
        route_rows = list(route_rows.values())
    if isinstance(route_rows, (list, tuple)):
        for route in route_rows:
            if not isinstance(route, dict):
                continue
            environment = route.get("environment")
            provider_ids = route.get("provider_ids") or (
                route.get("provider_id"),)
            for provider in provider_ids:
                item = add(provider, "active_route")
                if item is not None and isinstance(environment, str) and environment:
                    item["environments"].add(environment)
                    item["accounts"].add(environment)

    credential_status = (credential_status
                         if isinstance(credential_status, dict) else {})
    account_capabilities = {}
    for row in credential_status.get("credential_capability_inventory") or ():
        if (isinstance(row, dict) and isinstance(row.get("provider"), str)
                and isinstance(row.get("account"), str)):
            account_capabilities[(row["provider"], row["account"])] = row
            item = add(row["provider"], "managed_credential_inventory")
            if item is not None:
                item["accounts"].add(row["account"])
    provider_capabilities = credential_status.get("provider_capabilities")
    provider_capabilities = (provider_capabilities
                             if isinstance(provider_capabilities, dict) else {})
    for provider in provider_capabilities:
        add(provider, "credential_capability_status")

    result = []
    for provider, item in sorted(entries.items()):
        accounts = []
        for account in sorted(item["accounts"]):
            inventory = account_capabilities.get((provider, account))
            if inventory is None:
                accounts.append({"account": account,
                                 "managed_key_state": "unknown"})
                continue
            evidence = inventory.get("evidence") or {}
            versions = evidence.get("managed_versions") or ()
            active = [version for version in versions
                      if isinstance(version, dict) and version.get("active") is True]
            accounts.append({
                "account": account,
                "managed_key_state": "active" if active else "no_active_key",
                "active_versions": [
                    {"credential_id": version.get("credential_id"),
                     "version": version.get("version")}
                    for version in active
                ],
                "capabilities": _safe_account_capabilities(
                    inventory.get("capabilities")),
                "evidence": {
                    "inflight_leases": evidence.get("inflight_leases", 0),
                    "unresolved_operations": evidence.get(
                        "unresolved_operations", 0),
                    "operator_reconciliation_required": (
                        evidence.get("operator_reconciliation_required") is True),
                },
            })
        capabilities = provider_capabilities.get(provider)
        if isinstance(capabilities, dict):
            capabilities = {
                name: capabilities.get(name)
                for name in ("can_validate", "can_create", "can_revoke",
                             "validation_supported", "revocation_supported",
                             "protocols", "profile")
                if name in capabilities
            }
        else:
            capabilities = {}
        result.append({
            "provider": provider,
            "sources": sorted(item["sources"]),
            "environments": sorted(item["environments"]),
            "models": [
                {"model": model, "account": item["models"][model]}
                for model in sorted(item["models"])
            ],
            "accounts": accounts,
            "provider_capabilities": capabilities,
        })
    return result


__all__ = ["project_provider_inventory"]
