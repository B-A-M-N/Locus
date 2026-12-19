"""Coordinator invocation and transport-boundary effects for HTTP requests."""

from __future__ import annotations

from typing import Any, Callable


def execute_http_lifecycle(
    *,
    handler: Any,
    coordinator: Any,
    plan: Any,
    generation: Any,
    resources: Any,
    request: Any,
    credential: Any,
    adapter: Any,
    target: Any,
    base_url: str,
    target_provider: str,
    reservation: Any,
    budget_ownership: Any,
    credential_id: str,
    credential_version: str,
    max_attempts: int,
    timeout: float,
    cancel_check: Callable[[], bool],
    execute: Callable[..., Any],
    retry_wait: Callable[..., Any],
    deliver: Callable[..., Any],
    admission: Any,
    log_entry: Any,
    state: dict,
    idempotent: bool,
    downstream_may_emit_status: Callable[[dict], bool],
    max_body_bytes: Any = None,
    retry_wait_observed: Callable[..., Any] = None,
) -> Any:
    """Run coordinator retries under one pinned transport policy.

    This boundary owns only coordinator invocation, the transport-policy
    snapshot spanning its physical attempts, and the unexpected-exception
    HTTP/log response. Attempt execution, delivery, admission and settlement
    remain with their respective owners.
    """
    from gateway.providers import ProviderTarget
    from gateway.runtime.coordinator import downstream_output_committed

    # Pin the generation-owned transport policy for the entire physical
    # attempt sequence. An in-flight request must not observe an unrelated
    # environment change between retries.
    request_generation = getattr(plan, "generation", None)
    if request_generation is None:
        request_generation = generation
    generation_config = getattr(request_generation, "config", None)
    if generation_config is None:
        generation_config = getattr(handler, "config", None)
    transport_pin_token = None
    try:
        from gateway.providers.base import (
            TransportPolicySnapshot,
            pin_transport_policy,
        )

        allow_loopback = bool(getattr(
            generation, "transport_allow_loopback_plaintext", False))
        allow_insecure = bool(getattr(
            generation, "transport_allow_insecure_auth", False))
        allow_reuse = bool(getattr(
            generation, "transport_allow_connection_reuse", False))
        reuse_providers = tuple(getattr(
            generation, "transport_connection_reuse_providers", ()) or ())
        has_generation_policy = (
            hasattr(generation, "transport_allow_loopback_plaintext")
            or hasattr(generation, "transport_allow_insecure_auth")
            or hasattr(generation, "transport_allow_connection_reuse")
            or hasattr(generation, "transport_connection_reuse_providers"))
        if has_generation_policy:
            transport_pin_token = pin_transport_policy(
                TransportPolicySnapshot(
                    allow_loopback_plaintext=allow_loopback,
                    allow_insecure_upstream_auth=allow_insecure,
                    allow_upstream_connection_reuse=allow_reuse,
                    upstream_connection_reuse_providers=reuse_providers,
                ))
        else:
            transport_pin_token = pin_transport_policy()
        outcome = coordinator.execute_logical_request(
            plan,
            resources,
            request=request,
            credential=credential,
            adapter=adapter,
            target=ProviderTarget(
                base_url=base_url,
                provider=target_provider,
                account=(getattr(target, "account", "") or getattr(credential, "account", "") or ""),
            ),
            reservation=reservation,
            budget_ownership=budget_ownership,
            # Carry the identity resolved with the credential binding so
            # health failure recording targets the exact upstream key.
            credential_id=credential_id,
            credential_version=credential_version,
            max_attempts=max_attempts,
            timeout=timeout,
            max_body_bytes=max_body_bytes,
            cancel_check=cancel_check,
            policy="default",
            idempotent=bool(idempotent),
            # Adapter retry support is an explicit provider contract, not a
            # gateway-wide assumption. Proven non-dispatch remains retryable
            # in lifecycle policy without this capability.
            provider_supports_retry=bool(
                getattr(adapter, "supports_retry", False)),
            execute=execute,
            retry_wait=retry_wait,
            retry_wait_observed=retry_wait_observed,
            deliver=deliver,
            # Wire state is the commitment authority; coordinator decisions
            # must reflect bytes actually committed downstream.
            output_committed=lambda: downstream_output_committed(state),
            admission=admission,
            retry_total_seconds=float(
                getattr(generation_config, "retry_total_seconds", 0) or 0),
            log_entry=log_entry,
            adapter_terminal_detection=bool(getattr(
                generation, "adapter_terminal_detection",
                getattr(handler, "adapter_terminal_detection", False))),
            lifecycle_v2=bool(getattr(
                generation, "lifecycle_v2",
                getattr(handler, "lifecycle_v2", True))),
            guard_fuse_enabled=bool(
                getattr(generation_config, "fuse_enabled", True)),
            stub_retry_budget=max(
                0, int(getattr(
                    generation_config, "stub_retry_budget", 2) or 0)),
        )
    except Exception:
        try:
            from gateway.providers.base import unpin_transport_policy

            if transport_pin_token is not None:
                unpin_transport_policy(transport_pin_token)
                transport_pin_token = None
        except Exception:
            pass

        # Match the legacy guard: synthesize a 502 only before downstream
        # status commitment; after commitment the caller closes the stream.
        if downstream_may_emit_status(state):
            handler.send_error(502)
        log_entry.http_status = (
            502 if downstream_may_emit_status(state) else (
                state["headers_status"] or 502))
        log_entry.downstream_status = log_entry.http_status
        log_entry.logical_status = log_entry.http_status
        log_entry.upstream_status = state["headers_status"]
        log_entry.error = "coordinator failure"
        log_entry.failure_category = "gateway_error"
        log_entry.downstream_bytes = state["bytes_relayed"]
        log_entry.upstream_bytes = state["upstream_bytes"]
        log_entry.final_gateway_outcome = "gateway_error"
        raise

    try:
        from gateway.providers.base import unpin_transport_policy

        if transport_pin_token is not None:
            unpin_transport_policy(transport_pin_token)
            transport_pin_token = None
    except Exception:
        pass
    return outcome
