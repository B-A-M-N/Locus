"""Compose pinned runtime context for one gateway-managed batch launch.

HTTP parsing stays at the handler boundary. This coordinator selects the
admission controller from the serving generation and binds that context to
the existing background dispatcher and per-item execution-context resolver.
"""
from __future__ import annotations

from typing import Any, Callable, Mapping, Optional, Sequence

from gateway.batch.job import BatchJobState
from gateway.batch.dispatch import dispatch_gateway_managed_job


def dispatch_generation_bound_job(
        job_id: str, requests: Sequence[Mapping[str, Any]], *,
        service: Any, principal: Any, environment: str, generation: Any,
        runtime: Any, policy: Mapping[str, Any],
        selected_provider: str = "", selected_account: str = "",
        legacy_admission_controller: Any = None,
        fallback_config: Any = None, fallback_environments: Any = None,
        fallback_provider_id: str = "", execution_resolver_override: Any = None,
        dispatch: Optional[Callable[..., Any]] = None) -> bool:
    """Bind a batch job to one serving generation and launch it.

    Returns ``False`` only when a published generation has no admission
    controller for the selected environment. That pending job is failed with
    a compare-and-set transition so a racing terminal state is preserved.
    """
    controllers = getattr(generation, "controllers", None) or {}
    if generation is not None:
        admission_controller = controllers.get(environment)
        if admission_controller is None:
            service.store.transition_if(
                job_id, (BatchJobState.PENDING,), BatchJobState.FAILED)
            return False
    else:
        admission_controller = legacy_admission_controller

    permissions = getattr(principal, "permissions", None)
    config = (getattr(generation, "config", None) if generation
              else None) or fallback_config
    environments = (getattr(generation, "environments", None)
                    if generation else None)
    environments = dict(environments or fallback_environments or {})
    provider_id = (getattr(config, "provider_id", "")
                   or fallback_provider_id)

    def resolve(index: int, item: Mapping[str, Any]):
        if execution_resolver_override is not None:
            return execution_resolver_override(index, item)
        from gateway.batch.execution_context import (
            resolve_batch_execution_context_with_scope,
        )
        return resolve_batch_execution_context_with_scope(
            item, principal=principal, environment=environment,
            generation=generation, permissions=permissions,
            selected_provider=selected_provider,
            selected_account=selected_account,
            fallback_config=config,
            fallback_environments=environments,
            fallback_provider_id=provider_id)

    from gateway.batch.native_executor_factory import serving_capacity_mode
    capacity_mode = serving_capacity_mode(generation, selected_provider)
    go_authority = (getattr(runtime, "go_capacity_client", None)
                    if capacity_mode == "go" else None)
    policy_generation = 0
    if go_authority is not None:
        receipt = getattr(runtime, "_go_policy_receipt", None)
        try:
            policy_generation = int(
                (receipt or {}).get("policy_revision", 0) or 0)
        except (AttributeError, TypeError, ValueError):
            policy_generation = 0
        if not policy_generation:
            policy_generation = int(
                getattr(go_authority, "_policy_revision", 0) or 0)

    (dispatch or dispatch_gateway_managed_job)(
        job_id, requests, service=service,
        execution_resolver=resolve,
        admission_controller=admission_controller,
        priority=int(policy.get("scheduling_priority", 2)),
        client=str(getattr(principal, "name", "") or ""),
        provider=selected_provider,
        provider_profile=(policy.get("provider_profiles", {}) or {}).get(
            selected_provider),
        capacity_mode=capacity_mode, go_authority=go_authority,
        environment=environment,
        runtime_generation=int(getattr(generation, "generation", 0) or 0),
        policy_generation=policy_generation)
    return True
