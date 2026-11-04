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


def application_key_grant_error(config, name: str,
                                environments: Iterable[str],
                                applications: Iterable[str] = ()) -> str:
    """Return a safe reason when an app key lacks explicit scoped grants.

    ``applications`` names the applications a SHARED credential fronts. A
    shared credential owns ONE shared principal and ONE shared quota bucket
    under its own ``name``, so it needs its own explicit grants, and every
    application it fronts must itself be a configured client with explicit
    grants: a shared secret must never become a way to reach an application
    that has no grants of its own.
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
    accounts = {token[len("account:"):] for token in grants
                if token.startswith("account:")}
    providers = {token[len("provider:"):] for token in grants
                 if token.startswith("provider:")}
    models = {token[len("model:"):] for token in grants
              if token.startswith("model:")}
    if not models:
        return "application keys require at least one exact model grant"
    for environment in scope:
        try:
            provider = route_provider(config, environment)
        except Exception:
            return "application key scope contains an unavailable route"
        if environment not in accounts or provider not in providers:
            return "configured client grants do not cover every assigned environment"
    if not accounts.issubset(set(scope)):
        return "application key account grants must match its assigned environments"
    if not providers.issubset(
            {route_provider(config, env) for env in scope} | set(scope)):
        return "application key provider grants exceed its assigned environments"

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

    # A shared credential fronts real applications. Each one must be a
    # configured client with its own explicit grants and quota, so sharing a
    # secret can never widen an application's access beyond what that
    # application already holds. An APPLICATION credential names only itself
    # and is not subject to this check.
    served = tuple(application for application in tuple(applications or ())
                   if application != name)
    for application in served:
        if not permissions.get(application):
            return ("shared credentials require every served application to "
                    "have explicit client permissions")
        application_quotas = quotas.get(application)
        if not isinstance(application_quotas, Mapping) or not application_quotas:
            return ("shared credentials require every served application to "
                    "have an explicit client quota")
    return ""
