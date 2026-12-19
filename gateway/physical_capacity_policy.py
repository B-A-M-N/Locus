"""Canonical compiler for physical admission limits shared by Python and Go.

The compiler owns only physical concurrency policy. Request authorization,
RPM/spend quotas, model routing and adaptive decisions remain in their
existing Python owners.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any, Dict


@dataclass(frozen=True)
class EffectivePhysicalCapacityPolicy:
    """Immutable result used by the Python budget and Go policy publisher."""

    config: Any
    provider_caps: Dict[str, int]
    account_caps: Dict[str, int]
    client_caps: Dict[str, int]


def _scope_key(*parts: str) -> str:
    from gateway.runtime.go_protocol import scope_key

    return scope_key(*parts)


def account_capacity_limit(config: Any, provider: str, account: str) -> int:
    """Resolve the shared operator ceiling for one exact provider/account.

    Explicit account limits are composite provider/account records. The
    historical client-quota account entry remains an additional ceiling for
    compatibility. No entry means unknown/unconfigured, represented as zero
    (tracked-only) to the physical admission owner.
    """
    limits = []
    for record in getattr(config, "account_capacity_limits", ()) or ():
        if (not isinstance(record, Mapping)
                or record.get("provider") != provider
                or record.get("account") != account):
            continue
        try:
            value = int(record.get("max_concurrent_requests", 0))
        except (TypeError, ValueError):
            continue
        if value > 0:
            limits.append(value)
    legacy = (getattr(config, "client_quotas", {}) or {}).get(account) or {}
    try:
        legacy_limit = int(legacy.get("max_concurrent_requests") or 0)
    except (TypeError, ValueError):
        legacy_limit = 0
    if legacy_limit > 0:
        limits.append(legacy_limit)
    return min(limits) if limits else 0


def compile_physical_capacity_policy(config: Any) -> EffectivePhysicalCapacityPolicy:
    """Compile configured and environment-scoped physical concurrency caps.

    Provider fairness and client overrides are the same transformations used
    by the shared Python admission budget. Composite account keys match the Go
    sidecar wire protocol exactly.
    """
    from gateway.config import environment_overrides, resolve_environments

    try:
        environments = resolve_environments(config)
    except AttributeError:
        # Keep the snapshot-builder seam usable by minimal policy objects in
        # unit tests and operator tools; production GatewayConfig is complete.
        environments = {}
    effective_client = int(getattr(config, "max_concurrent_per_client", 0) or 0)
    for environment in environments:
        scoped = environment_overrides(environment, config)
        effective_client = max(
            effective_client,
            int(scoped.get("max_concurrent_per_client", effective_client)),
        )

    provider_by_environment = {
        environment: str(
            (getattr(config, "environment_providers", {}) or {}).get(
                environment, config.provider_id) or environment)
        for environment in environments
    }
    providers = set(provider_by_environment.values())
    provider_caps = {
        str(name): int(value)
        for name, value in dict(getattr(config, "provider_limits", {}) or {}).items()
        if str(name) and int(value) > 0
    }
    if len(providers) > 1:
        global_limit = max(1, int(getattr(config, "max_concurrent_global", 1)))
        fair_limit = max(1, global_limit - (len(providers) - 1))
        for provider in providers:
            aliases = [
                environment for environment, resolved in provider_by_environment.items()
                if resolved == provider
            ]
            explicit = [
                int(provider_caps[name])
                for name in (provider, *aliases)
                if name in provider_caps and int(provider_caps[name]) > 0
            ]
            provider_caps[provider] = min([fair_limit, *explicit]) if explicit else fair_limit

    quotas = dict(getattr(config, "client_quotas", {}) or {})
    client_caps: Dict[str, int] = {}
    for name, values in quotas.items():
        override = int((values or {}).get("max_concurrent_requests") or 0)
        if override > 0:
            effective = min(effective_client, override) if effective_client > 0 else override
            client_caps[str(name)] = effective

    account_scopes = {
        (provider, str(environment))
        for environment, provider in provider_by_environment.items()
    }
    for model in getattr(config, "declared_models", ()) or ():
        if not isinstance(model, Mapping):
            continue
        provider = str(model.get("provider") or "")
        account = str(model.get("account") or model.get("environment") or "")
        if provider and account:
            account_scopes.add((provider, account))
    for record in getattr(config, "account_capacity_limits", ()) or ():
        if not isinstance(record, Mapping):
            continue
        provider = str(record.get("provider") or "")
        account = str(record.get("account") or "")
        if provider and account:
            account_scopes.add((provider, account))
    account_caps: Dict[str, int] = {}
    for provider, account in account_scopes:
        cap = account_capacity_limit(config, provider, account)
        if cap > 0:
            account_caps[_scope_key(provider, account)] = cap

    effective_config = config
    if (effective_client != int(getattr(config, "max_concurrent_per_client", 0) or 0)
            or provider_caps != dict(getattr(config, "provider_limits", {}) or {})):
        effective_config = replace(
            config,
            max_concurrent_per_client=effective_client,
            provider_limits=provider_caps,
        )
    return EffectivePhysicalCapacityPolicy(
        config=effective_config,
        provider_caps=provider_caps,
        account_caps=account_caps,
        client_caps=client_caps,
    )
