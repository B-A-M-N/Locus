"""Compile policy, routing, provider, and accounting generation components."""
from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any, Dict

from gateway.runtime.generation_accounting import (
    SUPPORTED_RESERVATION_AUTHORITIES,
    _accounting_mode,
    _accounting_policy_signature,
    _budget_mode,
    _build_accounting_service,
    _check_multiprocess_envelope,
    _compile_spend_limits,
)


def _build_principal_resolver(config: Any) -> Any:
    from gateway.security import PrincipalResolver

    return PrincipalResolver(
        permissions_by_client=getattr(config, "client_permissions", {}),
        quotas_by_client=getattr(config, "client_quotas", {}),
    )


def _shared_admission_requested(config: Any = None) -> bool:
    """Use one gateway budget whenever a generation serves multiple routes.

    The environment switch remains an opt-in for a single-route deployment.
    Multi-route generations always share the configured global ceiling; a
    per-environment copy silently multiplies the advertised gateway limit.
    """
    if os.environ.get("FI_GW_SHARED_ADMISSION", "").strip().lower() in (
        "1", "true", "yes", "on",
    ):
        return True
    if config is not None:
        try:
            from gateway.config import resolve_environments
            return len(resolve_environments(config)) > 1
        except Exception:
            # Candidate validation reports malformed route configuration;
            # do not invent a multi-route topology here.
            return False
    return False


def _operational_views_requested() -> bool:
    return os.environ.get("FI_GW_OPERATIONAL_VIEWS", "").strip().lower() in (
        "1", "true", "yes", "on",
    )




def _compile_declared_provider_bindings(config: Any) -> Dict[str, Any]:
    """Validate file-declared ``[[providers]]`` and install adapters.

    Every declared provider must resolve through the adapter registry;
    an unregistered name fails generation construction loudly unless
    the explicit legacy-passthrough opt-in
    (``FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH=1``) is set --
    the same rule as the environment binding table, so a typo'd
    provider can never sit silently inert in configuration. Bindings
    are built fresh from the candidate every time and never inherited,
    so removing a provider removes its adapter. Returns
    ``{provider_name: adapter}`` (empty when nothing is declared).
    """
    from gateway.providers import UnknownProviderError
    from gateway.providers.registry import get

    declared = getattr(config, "declared_providers", None) or ()
    bindings: Dict[str, Any] = {}
    if not declared:
        return bindings
    passthrough = os.environ.get(
        "FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH", "",
    ).strip().lower() in ("1", "true", "yes", "on")
    for entry in declared:
        name = (entry.get("name", "") if isinstance(entry, Mapping)
                else "")
        if not name:
            continue
        try:
            bindings[name] = get(name)
        except UnknownProviderError:
            if passthrough:
                continue
            raise
    return bindings


def _validate_declared_spec_references(config: Any,
                                       environments: Any) -> None:
    """Fail closed on dangling model spec references.

    A declared model naming an account that is neither a declared
    ``[[accounts]]`` entry nor a known route, or an environment that is
    not a known environment, can never execute: the credential lookup
    and the route selection would both miss. Reject the candidate at
    generation construction instead of routing half-configured.
    """
    from gateway.config import declared_model_specs

    declared = getattr(config, "declared_accounts", None) or ()
    account_names = {
        entry.get("name", "") for entry in declared
        if isinstance(entry, Mapping)
    }
    known_accounts = set(account_names) | set(environments or {})
    known_envs = set(environments or {})
    for spec in declared_model_specs(config):
        account = spec.get("account", "")
        if account and account not in known_accounts:
            raise ValueError(
                f"declared model {spec.get('model_id', '')!r} references "
                f"unknown account {account!r}")
        environment = spec.get("environment", "")
        if environment and environment not in known_envs:
            raise ValueError(
                f"declared model {spec.get('model_id', '')!r} references "
                f"unknown environment {environment!r}")


def _build_model_router(config: Any) -> Any:
    """Compile declared ``[[models]]`` into a fresh Router per generation.

    Declarative routing state is rebuilt from the candidate every time:
    the previous generation's router is never inherited, so removing a
    model from the configuration removes it from routing instead of
    leaving a stale executable target behind. No declarations means no
    router (None) -- legacy model resolution is unchanged and stays
    opt-in. A duplicate or misshapen declaration raises instead of
    partially installing.
    """
    from gateway.config import declared_model_specs
    from gateway.models.registry import ModelRegistry
    from gateway.router.policy import RoutingPolicy
    from gateway.router.resolver import Router

    specs = declared_model_specs(config)
    if not specs:
        return None
    return Router(ModelRegistry(specs), RoutingPolicy())
