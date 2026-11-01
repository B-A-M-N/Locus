"""Build the validated, budgeted inputs for one HTTP coordinator execution."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class HTTPExecutionPreparation:
    """Inputs produced before request-local delivery state is constructed."""

    environment: str
    shape: Any
    credential: Any
    credential_id: str
    credential_version: str
    credential_mode: str
    timeout: float
    max_attempts: int
    budget: Any


def prepare_http_execution(
    *, handler: Any, coordinator: Any, plan: Any, binding: Any,
    method: str, body: bytes, route_model: str,
    route_model_resolved: str, client: str, est_tokens: int,
    predicted_input_tokens: int | None = None,
    request_id: str, resources: Any, size_bucket: str, log_entry: Any = None,
) -> HTTPExecutionPreparation:
    """Resolve wire shape, credential identity, and budget in legacy order.

    Budget preflight remains before session construction and any downstream
    wire effects. Credential identity is derived only from the binding/lease.
    """
    from gateway.credentials.resolution import MANAGED_ONLY_ENVIRONMENTS
    from gateway.providers import ProviderCredential
    from gateway.retries import max_retries_for_size
    from gateway.runtime.http_budget import (
        apply_output_cap_policy, prepare_http_budget,
    )
    from gateway.runtime.http_request_setup import build_http_request_shape

    generation = plan.generation
    route = getattr(plan, "route", None)
    environment = getattr(route, "environment", "") or ""
    target = getattr(plan, "target", None)
    shape = build_http_request_shape(
        handler=handler, generation=generation, route=route, target=target,
        method=method, body=body, route_model=route_model,
        route_model_resolved=route_model_resolved,
    )

    profile = getattr(
        handler.config, "stream_response_profile", "long_running")
    configured_output_default = (
        getattr(handler.config, "default_max_output_tokens", 0) or None)
    prefer_default_cap = profile == "interactive"
    if prefer_default_cap:
        configured_output_default = (
            configured_output_default
            or getattr(handler.config,
                       "interactive_default_max_output_tokens", 1024))
    # Provider/model limits and operator defaults become part of the actual
    # canonical request before budget-service availability is considered.
    # Interactive mode prefers its modest configured default, bounded further
    # by a lower adapter-declared model limit. Valid client caps are preserved.
    apply_output_cap_policy(
        payload=shape.payload, adapter=shape.adapter, intent=shape.intent,
        verbatim=shape.verbatim,
        default_max_output_tokens=configured_output_default,
        prefer_default=prefer_default_cap,
    )

    # Bind the exact executable provider/account identity. Managed-only
    # routes never fall back to forwarding the caller's gateway credential.
    credential = ProviderCredential(
        secret=binding.secret,
        provider=shape.target_provider,
        account=getattr(target, "account", "") or "",
        managed_route=environment in MANAGED_ONLY_ENVIRONMENTS,
    )
    identity = str(getattr(binding, "credential_health_identity", "") or "")
    lease = getattr(binding, "lease", None)
    record = getattr(lease, "record", None) if lease is not None else None
    if identity:
        credential_id = identity
        credential_version = str(getattr(record, "version", "")) if record is not None else ""
    elif record is not None:
        credential_id = getattr(record, "credential_id", "")
        credential_version = str(getattr(record, "version", ""))
    else:
        credential_id = credential_version = ""
    spend_credential_id = credential_id or getattr(
        getattr(plan, "principal", None), "credential_id", "")

    timeout = min(
        handler.config.connect_timeout,
        handler.config.response_header_timeout,
        handler.config.upstream_timeout,
    )
    max_attempts = max(
        1, max_retries_for_size(size_bucket, handler.config) + 1)
    budget = prepare_http_budget(
        generation=generation,
        adapter=shape.adapter,
        payload=shape.payload,
        verbatim=shape.verbatim,
        intent=shape.intent,
        target_provider=shape.target_provider,
        target=target,
        model=shape.model,
        env=environment,
        client=client,
        spend_credential_id=spend_credential_id,
        credential_version=credential_version,
        est_tokens=est_tokens,
        predicted_input_tokens=predicted_input_tokens,
        coordinator=coordinator,
        plan=plan,
        request_id=request_id,
        resources=resources,
        default_max_output_tokens=(
            configured_output_default),
    )
    estimated_cost = getattr(budget, "estimated_cost", None)
    if log_entry is not None and estimated_cost is not None:
        try:
            numeric_cost = float(estimated_cost)
        except (TypeError, ValueError, OverflowError):
            numeric_cost = None
        if numeric_cost is not None:
            log_entry.estimated_request_cost_usd = numeric_cost
            log_entry.request_cost_provenance = "estimated"
            threshold = float(getattr(
                handler.config, "request_cost_warn_usd", 0) or 0)
            log_entry.request_cost_warning = bool(
                threshold > 0 and numeric_cost >= threshold)
    return HTTPExecutionPreparation(
        environment=environment, shape=shape, credential=credential,
        credential_id=credential_id, credential_version=credential_version,
        credential_mode=str(getattr(binding, "mode", "unknown") or "unknown"),
        timeout=timeout,
        max_attempts=max_attempts, budget=budget,
    )
