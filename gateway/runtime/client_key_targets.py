"""Configured executable targets offered by the application-key UI."""
from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Dict


_MAX_SCOPE_OPTIONS = 256


def client_key_scope_options(generation: Any,
                             production_environments: Iterable[str]
                             ) -> Dict[str, Any]:
    """Project selectable target names from one active generation.

    Options are informational; key issuance still validates each requested
    restriction against current principal grants. Only targets the generation's
    router resolves and its managed credential policy permits are offered.
    """
    router = getattr(generation, "model_router", None)
    if router is None:
        return {"available": False, "providers": [], "accounts": [],
                "models": []}
    try:
        environments = {
            value for value in production_environments
            if isinstance(value, str) and value
        }
    except TypeError:
        return {"available": False, "providers": [], "accounts": [],
                "models": []}
    credential_manager = getattr(generation, "credential_manager", None)
    credential_eligible = getattr(
        credential_manager, "credential_eligible", None)
    providers, accounts, models = set(), set(), set()
    target_count = 0
    try:
        specs = router.catalog()
    except Exception:
        return {"available": False, "providers": [], "accounts": [],
                "models": []}
    if not isinstance(specs, (list, tuple)):
        return {"available": False, "providers": [], "accounts": [],
                "models": []}

    for spec in specs:
        model_ids = (getattr(spec, "model_id", ""), *(
            getattr(spec, "aliases", ()) or ()))
        for model_id in model_ids:
            if not isinstance(model_id, str) or not model_id:
                continue
            try:
                decision = router.resolve(model_id, permissions=None)
                target = decision.target
            except Exception:
                continue
            environment = getattr(target, "environment", "")
            provider = getattr(target, "provider", "")
            account = getattr(target, "account", "")
            if (not isinstance(environment, str)
                    or environment not in environments
                    or not isinstance(provider, str) or not provider
                    or not isinstance(account, str)):
                continue
            if callable(credential_eligible):
                credential_id = str(
                    getattr(target, "credential_id", "") or "")
                try:
                    if not credential_eligible(
                            provider, account,
                            credential_id=credential_id):
                        continue
                except Exception:
                    continue
            models.add(model_id)
            providers.add(provider)
            if account:
                accounts.add(account)
            # Authorization treats the configured environment as an account
            # alias, so expose it as a valid restrictive scope value too.
            accounts.add(environment)
            target_count += 1

    truncated = any(len(values) > _MAX_SCOPE_OPTIONS
                    for values in (providers, accounts, models))
    return {
        "available": True,
        "target_count": target_count,
        "truncated": truncated,
        "providers": sorted(providers)[:_MAX_SCOPE_OPTIONS],
        "accounts": sorted(accounts)[:_MAX_SCOPE_OPTIONS],
        "models": sorted(models)[:_MAX_SCOPE_OPTIONS],
    }
