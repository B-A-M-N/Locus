"""Post-admission credential, execution, and cleanup ownership."""

from __future__ import annotations

from gateway.runtime.request_scope import RequestScope
from typing import Any

from gateway.credentials.resolution import ManagedCredentialUnavailable
from gateway.runtime import http as _runtime_http_mod


def execute_admitted_proxy_request(
    handler: Any,
    coordinator: Any,
    plan: Any,
    *,
    selected_credential: Any,
    method: str,
    body: bytes,
    route_model: str,
    route_model_resolved: str,
    log_entry: Any,
    request_id: str,
    client: str,
    est_tokens: int,
    size_bucket: str,
    admission_holder: Any,
    new_guard_bridge: Any,
) -> None:
    """Acquire request resources, execute, and settle the admitted request.

    This helper starts only after route/model checks and admission have
    succeeded and the admission holder owns the ticket. It owns the
    credential scope and invokes settlement on every normal or exceptional
    exit, preserving the handler's existing response mapping and propagation.
    """
    request_resources = None
    try:
        request_resources = coordinator.reserve_resources(plan)
        generation_config = getattr(
            getattr(plan, "generation", None), "config", None)
        # Production plans carry their immutable generation. Keep the handler
        # config fallback only for legacy direct fixtures without one.
        credential_config = (
            generation_config if generation_config is not None
            else getattr(handler, "config", None))
        if getattr(credential_config,
                   "allow_legacy_credential_passthrough", False):
            credential_policy = True
        else:
            credential_policy = None
        try:
            credential_binding = coordinator.acquire_credential(
                plan, request_resources,
                allow_passthrough=credential_policy,
                selected_credential=selected_credential,
            )
        except ManagedCredentialUnavailable as exc:
            # Typed local failure: record the gateway error, send it, then
            # settle (release holder, close scope, complete log) without
            # dispatching upstream.
            log_entry.http_status = exc.status
            log_entry.downstream_status = exc.status
            log_entry.gateway_error_code = exc.code
            log_entry.error = str(exc)
            log_entry.failure_category = "gateway_identity"
            log_entry.final_gateway_outcome = exc.code
            handler._send_client_error(exc.status, exc.code, str(exc))
            coordinator.settle_delegation(
                admission_holder, request_resources, log_entry)
            return

        upstream_api_key = credential_binding.secret
        # A value sent upstream must not reappear downstream. Include the
        # selected upstream secret, pass-through client credentials, and
        # configured gateway secrets in downstream-only redaction.
        downstream_secrets = handler._collect_downstream_secrets(
            upstream_api_key, config=credential_config,
        )
        # One shared-guard bridge per logical request: retries share state.
        new_guard_bridge()

        # The HTTP executor owns attempts, delivery and terminal accounting;
        # this scope owns the request resources until it returns.
        _runtime_http_mod.execute_coordinator_request(handler,
coordinator,
plan,
request_resources,
credential_binding,
scope=RequestScope(
        method=method,
        body=body,
        route_model=route_model,
        route_model_resolved=route_model_resolved,
        downstream_secrets=downstream_secrets,
        log_entry=log_entry,
        request_id=request_id,
        client=client,
        est_tokens=est_tokens,
        size_bucket=size_bucket,
    ),
admission_holder=admission_holder)
    except Exception:
        coordinator.settle_delegation(
            admission_holder, request_resources, log_entry)
        raise
    coordinator.settle_delegation(
        admission_holder, request_resources, log_entry)
