"""Resolve the executable model and credential scope for one batch job."""
from __future__ import annotations

from typing import Any, Dict


def resolve_batch_capacity_scope(*, model: str, provider: str, account: str,
                                 environment: str,
                                 generation: Any) -> Dict[str, Any]:
    """Return the complete opaque capacity identity from one pinned generation.

    Routing and credential selection remain owned by their existing services.
    This function only projects their result for the batch authority; it never
    returns secret material.
    """
    from gateway.router.execution import resolve_executable_target

    scope: Dict[str, Any] = {
        "model": model,
        "target_id": "",
        "endpoint": "",
        "credential_scope": "",
        "runtime_generation": 0,
    }
    router = getattr(generation, "model_router", None) if generation else None
    target = None
    if router is not None:
        try:
            decision = resolve_executable_target(
                router=router, requested_model=model, permissions=None,
                inbound_environment=environment,
                routing_mode=getattr(
                    getattr(generation, "config", None), "routing_mode",
                    "provider_routes"))
            target = getattr(decision, "target", None)
        except Exception:
            target = None
    if target is not None:
        scope["model"] = str(getattr(target, "model_id", "") or "") or model
        scope["target_id"] = str(
            getattr(target, "credential_id", "") or "")
        scope["endpoint"] = str(
            getattr(target, "upstream_root", "") or "")

    try:
        manager = (getattr(generation, "credential_manager", None)
                   if generation else None)
        if manager is not None:
            from gateway.credentials.resolution import resolve_credential_binding
            binding = resolve_credential_binding(
                manager, provider, account or environment,
                environment, provider, allow_passthrough=False)
            scope["credential_scope"] = str(
                getattr(binding, "credential_health_identity", "") or "")
    except Exception:
        scope["credential_scope"] = ""
    try:
        scope["runtime_generation"] = int(
            getattr(generation, "generation", 0) or 0)
    except (TypeError, ValueError):
        scope["runtime_generation"] = 0
    return scope


def resolve_batch_execution_context(
        item, *, principal: Any, environment: str, generation: Any,
        permissions: Any, selected_provider: str = "",
        selected_account: str = "", fallback_config: Any = None,
        fallback_environments: Any = None,
        fallback_provider_id: str = ""):
    """Resolve adapter, target, and credential for one batch item."""
    return resolve_batch_execution_context_with_scope(
        item, principal=principal, environment=environment,
        generation=generation, permissions=permissions,
        selected_provider=selected_provider,
        selected_account=selected_account,
        fallback_config=fallback_config,
        fallback_environments=fallback_environments,
        fallback_provider_id=fallback_provider_id)[:3]


def resolve_batch_execution_context_with_scope(
        item, *, principal: Any, environment: str, generation: Any,
        permissions: Any, selected_provider: str = "",
        selected_account: str = "", fallback_config: Any = None,
        fallback_environments: Any = None,
        fallback_provider_id: str = ""):
    """Resolve the bound adapter, target, and credential for one batch item.

    The pinned runtime generation is authoritative. Explicit fallback values
    support legacy direct-handler fixtures only; the resolver never reads
    mutable handler state from its background execution thread.
    """
    from gateway.providers.types import ProviderCredential, ProviderTarget
    from gateway.router.execution import resolve_executable_target

    model = str(item.get("model") or "")
    config = getattr(generation, "config", None) if generation else None
    config = config or fallback_config
    environments = (getattr(generation, "environments", None)
                    if generation else None)
    environments = environments or fallback_environments or {}
    router = getattr(generation, "model_router", None) if generation else None
    target = None
    if router is not None:
        affinity_hint = None
        try:
            from gateway.router.affinity import (
                default_store, extract_client_session_id,
            )
            session_id = extract_client_session_id(item, {})
            if session_id:
                # Reconcile canonical sync/batch affinity namespace (LOC-R29-B01):
                # synchronous publication writes under provider="", account=""
                # so check canonical namespace first, then provider/account-scoped.
                target_affinity = default_store().recall_for_route(
                    principal_name=str(getattr(principal, "name", "") or ""),
                    provider="",
                    account="",
                    model_key=model,
                    client_session_id=session_id,
                )
                if target_affinity is None and selected_provider:
                    target_affinity = default_store().recall_for_route(
                        principal_name=str(getattr(principal, "name", "") or ""),
                        provider=selected_provider,
                        account=selected_account or environment,
                        model_key=model,
                        client_session_id=session_id,
                    )
                if target_affinity is not None:
                    affinity_hint = (
                        target_affinity.provider,
                        target_affinity.account,
                        target_affinity.registry_model or target_affinity.model_id,
                    )
        except Exception:
            affinity_hint = None
        decision = resolve_executable_target(
            router=router, requested_model=model,
            permissions=permissions, inbound_environment=environment,
            routing_mode=getattr(config, "routing_mode", "provider_routes"),
            affinity_hint=affinity_hint)
        target = decision.target
    if target is None:
        provider = str(
            selected_provider or getattr(config, "provider_id", "")
            or fallback_provider_id or environment)
        upstream = (environments.get(environment, "")
                    or getattr(config, "upstream", ""))
        target = ProviderTarget(
            base_url=upstream, provider=provider,
            account=str(selected_account
                        or getattr(principal, "name", "") or ""))
    capacity_target = target
    if (selected_provider
            and str(getattr(target, "provider", "") or "")
            != selected_provider):
        raise ValueError(
            "batch execution binding mismatch: resolved provider "
            f"{getattr(target, 'provider', '')!r} differs from submitted "
            f"provider {selected_provider!r}")
    if selected_account:
        target_account = str(getattr(target, "account", "") or "")
        if target_account and target_account != selected_account:
            raise ValueError(
                "batch execution binding mismatch: resolved account "
                f"{target_account!r} differs from submitted account "
                f"{selected_account!r}")
        if not target_account:
            target = ProviderTarget(
                base_url=getattr(target, "base_url", ""),
                extra_headers=getattr(target, "extra_headers", {}),
                provider=getattr(target, "provider", ""),
                account=selected_account)
    from gateway.router.adapter_selection import select_adapter_for_target
    adapter = select_adapter_for_target(
        generation, target.provider, environment)
    if adapter is None:
        raise RuntimeError(
            "no adapter is bound for provider %r in environment %r"
            % (target.provider, environment))
    manager = (getattr(generation, "credential_manager", None)
               if generation else None)
    from gateway.credentials.resolution import resolve_credential_binding
    binding = resolve_credential_binding(
        manager, target.provider, target.account or environment,
        environment, target.provider, allow_passthrough=False)
    credential = ProviderCredential(
        secret=binding.secret, provider=target.provider,
        account=target.account or "",
        managed_route=bool(getattr(binding, "lease", None) is not None))
    capacity_scope = {
        "model": str(getattr(capacity_target, "model_id", "") or "")
                  or model,
        "target_id": str(
            getattr(capacity_target, "credential_id", "") or ""),
        "endpoint": str(
            getattr(capacity_target, "upstream_root", "") or
            getattr(capacity_target, "base_url", "") or ""),
        "credential_scope": str(
            getattr(binding, "credential_health_identity", "") or ""),
        "runtime_generation": int(
            getattr(generation, "generation", 0) or 0),
    }
    return adapter, target, credential, capacity_scope
