"""Compile policy, routing, provider, and accounting generation components."""
from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any, Dict

from gateway.environment import gateway_env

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
    if (gateway_env("SHARED_ADMISSION", "") or "").strip().lower() in (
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


_TRUTHY_SETTING_VALUES = ("1", "true", "yes", "on")


def _is_truthy_setting(value: str) -> bool:
    return value.strip().lower() in _TRUTHY_SETTING_VALUES


def _operational_views_requested() -> bool:
    """Resolve LOCUS_OPERATIONAL_VIEWS with the FI_GW_ alias.

    The canonical spelling wins when only one is set; the legacy alias
    keeps older deployments working. When both spellings are present
    with different meanings the configuration is ambiguous, so resolve
    loudly instead of applying silent precedence.
    """
    from gateway.environment import superseded_legacy_raw_value

    canonical_present = "LOCUS_OPERATIONAL_VIEWS" in os.environ
    legacy_present = "FI_GW_OPERATIONAL_VIEWS" in os.environ
    if canonical_present and legacy_present:
        legacy_raw = superseded_legacy_raw_value("LOCUS_OPERATIONAL_VIEWS")
        if legacy_raw is None:
            legacy_raw = os.environ["FI_GW_OPERATIONAL_VIEWS"]
        if _is_truthy_setting(
                os.environ["LOCUS_OPERATIONAL_VIEWS"]
        ) != _is_truthy_setting(legacy_raw):
            raise RuntimeError(
                "LOCUS_OPERATIONAL_VIEWS conflicts with its deprecated "
                "FI_GW_OPERATIONAL_VIEWS alias; set one spelling only")
    raw = os.environ.get("LOCUS_OPERATIONAL_VIEWS")
    if raw is None:
        raw = gateway_env("OPERATIONAL_VIEWS", "") or ""
    return _is_truthy_setting(raw)




def _compile_declared_provider_bindings(config: Any) -> Dict[str, Any]:
    """Validate file-declared ``[[providers]]`` and install adapters.

    Every declared provider must resolve through the adapter registry;
    an unregistered name fails generation construction loudly unless
    the explicit legacy-passthrough opt-in
    (``LOCUS_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH=1``) is set --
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
    passthrough = (gateway_env(
        "ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH", "") or ""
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
                                       environments: Any,
                                       credential_manager: Any = None) -> None:
    """Fail closed on dangling model spec references.

    A declared model naming an account that is neither a declared
    ``[[accounts]]`` entry nor a known route, or an environment that is
    not a known environment, can never execute: the credential lookup
    and the route selection would both miss. Reject the candidate at
    generation construction instead of routing half-configured.

    A declared ``credential_id`` is an executable binding: when a
    credential manager is configured and the reference names NO known
    lineage at all, dispatch could never honor it, so the candidate is
    rejected here. A lineage that exists but is revoked/quarantined is
    operational state, not a dangling reference: it still validates, and
    dispatch and the catalog projection fail closed on it at runtime.
    """
    from gateway.config import declared_model_specs

    declared = getattr(config, "declared_accounts", None) or ()
    account_names = {
        entry.get("name", "") for entry in declared
        if isinstance(entry, Mapping)
    }
    known_accounts = set(account_names) | set(environments or {})
    known_envs = set(environments or {})
    get_record = getattr(credential_manager, "get_record", None) if (
        credential_manager is not None) else None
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
        declared_credential = str(spec.get("credential_id", "") or "")
        if declared_credential and callable(get_record):
            try:
                get_record(declared_credential)
            except Exception:
                raise ValueError(
                    f"declared model {spec.get('model_id', '')!r} references "
                    f"credential {declared_credential!r} that does not exist "
                    f"in the credential manager")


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
    registry = ModelRegistry(specs)
    # Model aliases may name several executable targets. Keep credential
    # health in the same eligibility pass so an exhausted/auth-failed key is
    # skipped before admission and credential leasing. Health is queried at
    # resolution time because cooldowns expire without a config reload.
    from gateway.credentials.health import default_registry
    credential_health = default_registry()

    def target_healthy(model_id: str) -> bool:
        spec = registry.get_or_none(model_id)
        if spec is None or not spec.credential_id:
            return True
        try:
            return bool(credential_health.dispatchable(
                spec.credential_id)[0])
        except Exception:
            # A health lookup failure must fail closed for a target whose
            # credential identity is explicitly declared.
            return False

    policy_config = dict(getattr(config, "routing_policy", {}) or {})
    policy_config["health"] = target_healthy
    policy = RoutingPolicy.from_dict(policy_config)
    # Explicit routing mode rides the frozen generation config into the
    # router; it is never inferred from whether the registry is populated.
    direct_mode = getattr(config, "direct_model_mode", "strict") or "strict"
    return Router(registry, policy, direct_model_mode=direct_mode)
