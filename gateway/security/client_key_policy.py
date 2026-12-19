"""Authorization requirements for dashboard-issued application keys.

The resulting principal still uses ``PrincipalResolver`` for current grants
and quotas. This module makes issuance fail closed when that shared policy
would otherwise fall back to the compatibility default.
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Iterable

from gateway.config_routes import resolve_environments
from gateway.config import route_provider


def provider_isolated_key_restrictions(config, environments: Iterable[str],
                                       providers: Iterable[str] = (),
                                       accounts: Iterable[str] = ()):
    """Bind a provider-isolated key to the providers/accounts it was issued for.

    The principal may hold a broader multi-provider grant set so different
    application keys can select different providers. Each key carries the
    one-provider and assigned-account ceiling itself.
    """
    if getattr(config, "client_key_mode", "hybrid") != "provider_isolated":
        return providers, accounts
    scope = tuple(environments)
    routes = resolve_environments(config)
    assigned_providers = tuple(sorted({
        route_provider(config, environment) for environment in scope
        if environment in routes
    }))
    return (tuple(providers or assigned_providers),
            tuple(accounts or scope))


def application_key_grant_error(config, name: str,
                                environments: Iterable[str],
                                applications: Iterable[str] = (),
                                models: Iterable[str] = (),
                                providers: Iterable[str] = (),
                                accounts: Iterable[str] = ()) -> str:
    """Return a safe reason when an app key lacks explicit scoped grants.

    ``applications`` is descriptive metadata for a SHARED credential. The
    shared principal under ``name`` owns the credential's grants and quota;
    application labels do not select or widen identity. Effective access is
    still the intersection of this principal's grants, key restrictions, and
    the bound route target.
    """
    permissions = getattr(config, "client_permissions", {}) or {}
    raw_grants = permissions.get(name)
    if not raw_grants:
        return "application keys require explicit client permissions"
    grants = set(raw_grants)
    if "traffic:use" not in grants:
        return "application keys require traffic:use"
    if any(token == "*" or token in {
            "diagnostics:read", "credentials:manage", "admin:reload"}
           for token in grants):
        return "application keys cannot carry administrative or broad permissions"
    allowed_prefixes = ("provider:", "account:", "model:")
    if any(not (token == "traffic:use"
                or any(token.startswith(prefix) for prefix in allowed_prefixes))
           for token in grants):
        return "application keys accept only traffic and scoped inference permissions"
    if any(token.endswith("*") for token in grants):
        return "application key scope grants must name exact destinations and models"

    routes = resolve_environments(config)
    scope = tuple(environments)
    if not scope or any(environment not in routes or environment.lower() == "staging"
                        for environment in scope):
        return "application key scope must name configured production environments"
    granted_accounts = {token[len("account:"):] for token in grants
                        if token.startswith("account:")}
    granted_providers = {token[len("provider:"):] for token in grants
                         if token.startswith("provider:")}
    granted_models = {token[len("model:"):] for token in grants
                      if token.startswith("model:")}
    if not granted_models:
        return "application keys require at least one exact model grant"
    for environment in scope:
        try:
            provider = route_provider(config, environment)
        except Exception:
            return "application key scope contains an unavailable route"
        if environment not in granted_accounts or provider not in granted_providers:
            return "configured client grants do not cover every assigned environment"
    key_mode = getattr(config, "client_key_mode", "hybrid")
    if key_mode != "provider_isolated":
        if not granted_accounts.issubset(set(scope)):
            return "application key account grants must match its assigned environments"
        if not granted_providers.issubset(
                {route_provider(config, env) for env in scope} | set(scope)):
            return "application key provider grants exceed its assigned environments"
    if key_mode == "unified" and any((models, providers, accounts)):
        return ("unified mode keys inherit the client's full explicit grants; "
                "use hybrid mode for narrower application keys")
    if key_mode == "provider_isolated":
        # Isolation is defined over actual provider identities, not route
        # aliases. Several accounts belonging to one provider remain valid.
        assigned_providers = {route_provider(config, environment)
                              for environment in scope}
        if len(assigned_providers) != 1:
            return ("provider-isolated mode requires each application key to "
                    "name routes for exactly one provider")
        restricted_providers = {
            route_provider(config, value) if value in routes else value
            for value in providers
        }
        if len(restricted_providers) > 1 or (
                restricted_providers != assigned_providers):
            return ("provider-isolated mode requires each application key to "
                    "remain within one assigned provider")
        if not accounts or not set(accounts).issubset(set(scope)):
            return ("provider-isolated mode requires each application key to "
                    "remain within its assigned accounts")

    key_models = set(models or ())
    if key_models and not key_models.issubset(granted_models):
        return "application key model restriction exceeds client's configured model grants"
    key_providers = set(providers or ())
    if key_providers and not key_providers.issubset(granted_providers | granted_accounts):
        return "application key provider restriction exceeds client's configured provider grants"
    key_accounts = set(accounts or ())
    if key_accounts and not key_accounts.issubset(granted_accounts):
        return "application key account restriction exceeds client's configured account grants"

    quotas = getattr(config, "client_quotas", {}) or {}
    client_quotas = quotas.get(name)
    if not isinstance(client_quotas, Mapping) or not client_quotas:
        return "application keys require an explicit client quota"
    bounded = False
    for value in client_quotas.values():
        if isinstance(value, bool):
            continue
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(number) and number > 0:
            bounded = True
            break
    if not bounded:
        return "application keys require at least one nonzero client quota"

    return ""


def application_key_prerequisite_plan(
        config, name: str, environments: Iterable[str],
        applications: Iterable[str] = (), models: Iterable[str] = (),
        providers: Iterable[str] = (), accounts: Iterable[str] = ()) -> dict:
    """Describe existing grant/quota prerequisites without mutating policy.

    This report uses the canonical validator for readiness and adds exact
    route-scope grant gaps that an operator can resolve through the existing
    configuration publisher. It deliberately does not create grants, keys,
    or persistence state.
    """
    scope = tuple(environments)
    app_scope = tuple(applications or ())
    principal = str(name)
    permissions = getattr(config, "client_permissions", {}) or {}
    quotas = getattr(config, "client_quotas", {}) or {}
    principal_grants = set(permissions.get(principal, ()) or ())
    routes = resolve_environments(config)
    required = {"traffic:use"}
    for environment in scope:
        if environment not in routes:
            continue
        try:
            provider = route_provider(config, environment)
        except Exception:
            continue
        required.add("account:" + environment)
        required.add("provider:" + provider)
    missing = sorted(required - principal_grants)
    model_grants = sorted({
        token[len("model:"):]
        for token in principal_grants if token.startswith("model:")
    })
    requested_models = set(models or ())
    missing_models = sorted(requested_models - set(model_grants))

    # Application labels are descriptive; only the credential principal owns
    # authorization and quota requirements.
    quota_principals = [principal]
    missing_quotas = []
    for quota_principal in quota_principals:
        value = quotas.get(quota_principal)
        if not isinstance(value, Mapping) or not value:
            missing_quotas.append(quota_principal)
            continue
        if quota_principal == principal:
            bounded = False
            for limit in value.values():
                if isinstance(limit, bool):
                    continue
                try:
                    number = float(limit)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(number) and number > 0:
                    bounded = True
                    break
            if not bounded:
                missing_quotas.append(quota_principal)

    blocking_reason = application_key_grant_error(
        config, principal, scope, app_scope, models=models,
        providers=providers, accounts=accounts)
    return {
        "schema_version": 1,
        "ready": not bool(blocking_reason),
        "principal_id": principal,
        "applications": list(app_scope or (principal,)),
        "environments": list(scope),
        "required_permissions": sorted(required),
        "missing_permissions": missing,
        "model_grants": model_grants,
        "missing_model_grants": missing_models,
        "requires_at_least_one_model_grant": not bool(model_grants),
        "applications_missing_explicit_permissions": [],
        "missing_quota_principals": missing_quotas,
        "blocking_reason": blocking_reason or None,
    }
