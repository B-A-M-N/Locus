"""gateway.runtime.http — HTTP translation for control and proxy endpoints.

Translates HTTP input into coordinator requests and serializes results.
Owns no model router, spend ledger, or admission policy.
"""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, Optional, Tuple

from gateway.security.secrets import (
    StreamingRedactor,
    credential_fingerprint,
    redact_header_values,
)
from gateway.runtime.http_delivery import (
    AttemptDeliverySession, deliver_attempt_response,
)
from gateway.runtime.http_streaming import (
    StreamChunkContext, relay_stream_chunk,
)
from gateway.runtime.http_observability import HTTPAttemptObserver
from gateway.runtime.http_wire_delivery import (
    HTTPWireContext, HTTPWireWriter, UPSTREAM_STREAM_INTERRUPTED_EVENT,
)
from gateway.runtime.http_accounting import (
    UsageRecordContext, record_request_views,
)
from gateway.runtime.http_precommit import (
    PRECOMMIT_HOLD_GRACE_S, PRECOMMIT_WINDOW_BYTES, PrecommitPolicy,
    PrecommitGate, PrecommitWatchdog, PrecommitController, PrecommitContext,
    _precommit_best_effort_enabled, downstream_may_emit_status,
)

from gateway.runtime.http_control import (
    CONTROL_BODY_MAX_BYTES, ControlBodyError, _has_content_length,
    read_control_body, parse_reload_envelope, parse_reload_body,
    liveness_payload, readiness_payload, error_payload,
)

# -- coordinator-executed proxy path (FI_GW_COORDINATOR_EXECUTE) --------




from gateway.runtime.http_guards import (
    _gateway_shutdown_set,
    _observe,
    _terminal_event_present,
    _upstream_body_finished,
)


from gateway.runtime.http_budget import (
    _output_cap_with_provenance, _output_exposure_tokens,
)


def execute_coordinator_request(
    handler: Any,
    coordinator: Any,
    plan: Any,
    resources: Any,
    binding: Any,
    *,
    scope: "RequestScope",
    admission_holder: Any = None,
    idempotent: bool = False,
) -> Any:
    """Run one logical request through the coordinator (HTTP effects here).

    Owns the coordinator-driven attempt loop's HTTP side: adapter-bound
    attempt construction, budget preflight/denial, per-attempt telemetry
    (headers phase at header time, exactly one terminal report after
    the body is consumed), incremental redacted relay, controller
    reports, terminal error serialization, and request-log fields.

    Returns ``True`` when the request was fully handled. Requests
    outside the adapter-owned endpoint set (unmapped path, empty
    body, unparseable payload, no bound adapter) run verbatim
    through the passthrough adapter -- never forced through an
    adapter that cannot preserve them, and never declined. P0-08:
    the verbatim selection preserves the route's TLS/destination
    policy anyway -- the destination is join-validated, the isolated
    transport enforces the adapter policy plus the
    credential-plaintext opt-in, and serialization checks origin and
    credential binding -- so the fallback cannot weaken them.

    Relay rule: only 2xx bodies relay during the loop (incrementally
    for streams); a relayed 2xx is always terminal-success in the
    coordinator, so no second status can follow. Non-2xx bodies relay
    post-loop from the terminal result; when downstream headers were
    already committed (truncated 2xx) the connection closes instead.
    The coordinator owns attempts/decisions/settlement; this function
    never implements routing, credential, pricing, or retry policy.

    Passthrough (P0-4): every non-translatable shape runs verbatim
    through :class:`gateway.providers.passthrough.PassthroughAdapter`
    instead of falling back to the legacy loop:

    1. unmapped endpoint/method (``intent_for`` is None, e.g. POST
       ``/v1/embeddings``).
    2. empty body (GET ``/v1/models``, bodiless POST).
    3. unparsable payload (bad JSON/encoding).
    4. non-dict JSON payload (a bare array).
    5. no bound adapter for the environment/target.

    P0-08: this selection preserves TLS/destination policy -- the
    URL is join-validated, ``send`` enforces the transport policy
    plus the credential-plaintext opt-in, and ``build_request``
    checks origin and credential binding -- so an unavailable
    adapter never weakens them even though the shape stays
    verbatim.

    URL construction, header hygiene, credential selection, retry,
    admission re-entry, telemetry, accounting and the request log are
    identical to translated traffic; only serialization is verbatim.
    One deliberate transport difference: the shared isolated opener
    never inherits proxy handling from the process environment (the
    legacy opener did).
    """
    from gateway.providers.execution import response_is_sse
    # F07: the per-request identity travels as ONE immutable
    # RequestScope; unpack to the same local names so the attempt
    # bodies are unchanged.
    method = scope.method
    body = scope.body
    route_model = scope.route_model
    route_model_resolved = scope.route_model_resolved
    downstream_secrets = scope.downstream_secrets
    log_entry = scope.log_entry
    request_id = scope.request_id
    client = scope.client
    est_tokens = scope.est_tokens
    size_bucket = scope.size_bucket

    H = handler
    from gateway.runtime.request_scope import RequestScope
    from gateway.runtime.http_execution_preparation import (
        prepare_http_execution,
    )
    from gateway.runtime.http_request_setup import SessionIsolationError
    try:
        prepared = prepare_http_execution(
            handler=H, coordinator=coordinator, plan=plan, binding=binding,
            method=method, body=body, route_model=route_model,
            route_model_resolved=route_model_resolved, client=client,
            est_tokens=est_tokens, request_id=request_id, resources=resources,
            predicted_input_tokens=(
                getattr(log_entry, "estimated_actual_input_tokens", None)),
            size_bucket=size_bucket,
            log_entry=log_entry,
        )
    except SessionIsolationError:
        # Typed pre-dispatch failure: nothing was sent upstream.
        message = "session isolation could not be established"
        log_entry.http_status = 500
        log_entry.downstream_status = 500
        log_entry.logical_status = 500
        log_entry.gateway_error_code = "SESSION_ISOLATION_UNAVAILABLE"
        log_entry.error = message
        log_entry.failure_category = "gateway_internal"
        log_entry.final_gateway_outcome = "session_isolation_unavailable"
        H._send_client_error(
            500, "SESSION_ISOLATION_UNAVAILABLE", message)
        return True
    generation = plan.generation
    target = getattr(plan, "target", None)
    env = prepared.environment
    shape = prepared.shape
    intent = shape.intent
    target_provider = shape.target_provider
    base_url = shape.base_url
    model = shape.model
    wants_stream = shape.wants_stream
    adapter = shape.adapter
    canonical = shape.canonical
    credential = prepared.credential
    credential_id = prepared.credential_id
    credential_version = prepared.credential_version
    timeout = prepared.timeout
    max_attempts = prepared.max_attempts
    budget = prepared.budget
    log_entry.effective_path = shape.effective_path
    if budget.denial is not None:
        exc = budget.denial
        message = str(exc) or "budget exceeded"
        from gateway.accounting.budgets import AccountingDegradedError
        from gateway.accounting.service import (
            UnboundedOutputDenied,
            UnpricedEstimateDenied,
        )

        diag = getattr(exc, "diagnostic_reason", "")
        if isinstance(exc, AccountingDegradedError) or diag == "accounting_degraded":
            status = 503
            code = "ACCOUNTING_DEGRADED"
            category = "gateway_capacity"
            outcome = "accounting_degraded"
        elif diag == "metadata_classification_mismatch":
            status = 422
            code = "METADATA_CLASSIFICATION_MISMATCH"
            category = "invalid_request"
            outcome = "metadata_classification_mismatch"
        elif isinstance(exc, UnboundedOutputDenied) or diag == "unbounded_output":
            status = 422
            code = "UNBOUNDED_OUTPUT_DENIED"
            category = "invalid_request"
            outcome = "unbounded_output_denied"
        elif isinstance(exc, UnpricedEstimateDenied) or diag in ("unpriced_model", "invalid_usage_estimate"):
            status = 422
            code = (diag.upper() + "_DENIED") if diag else "UNPRICED_MODEL_DENIED"
            category = "invalid_request"
            outcome = "unpriced_model_denied"
        else:
            status = 429
            code = "GATEWAY_BUDGET_EXCEEDED"
            category = "gateway_capacity"
            outcome = "budget_exceeded"

        log_entry.http_status = status
        log_entry.downstream_status = status
        log_entry.logical_status = status
        log_entry.gateway_error_code = code
        log_entry.error = message
        log_entry.failure_category = category
        log_entry.final_gateway_outcome = outcome
        H._send_client_error(status, code, message)
        return True
    from gateway.observability.logentry import opaque_credential_reference
    log_entry.upstream_credential_mode = prepared.credential_mode
    log_entry.upstream_credential_reference = opaque_credential_reference(
        credential_id)
    log_entry.upstream_credential_version_reference = (
        opaque_credential_reference(credential_id, credential_version)
        if credential_version else "")
    log_entry.upstream_credential_fingerprint = (
        credential_fingerprint(credential.secret)
        if credential.secret else "")
    reservation = budget.reservation
    budget_ownership = budget.budget_ownership

    from gateway.runtime.http_attempt_session import HTTPAttemptSession

    generation_config = getattr(generation, "config", None)
    if generation_config is None:
        generation_config = handler.config
    generation_controller = None
    if getattr(coordinator, "application", None) is not None:
        generation_controller = (
            coordinator.admission_controller_for_plan(plan))
    else:
        # Standalone execution fixtures may pair a coordinator with a
        # separate handler object. Preserve their handler-local response
        # projection without asking the coordinator's legacy fixture shell.
        legacy_controller = getattr(handler, "_ctl", None)
        if callable(legacy_controller):
            generation_controller = legacy_controller()
    pinned_view_options = {}
    if getattr(coordinator, "application", None) is not None:
        pinned_view_options["operational_views"] = getattr(
            generation, "operational_views", None)
        route_adapter = generation.route_adapter(env)
        terminal_policy = (
            bool(getattr(generation, "adapter_terminal_detection", False)),
            route_adapter,
        )
        route_adapter_pinned = True
    else:
        # Direct execution fixtures retain the handler-based streaming
        # classifier until their bindings move to an application.
        terminal_policy = None
        route_adapter = None
        route_adapter_pinned = False
    session = HTTPAttemptSession(
        H,
        body=body,
        intent=intent,
        route_model=route_model,
        downstream_secrets=downstream_secrets,
        request_id=request_id,
        client=client,
        environment=env,
        log_entry=log_entry,
        wants_stream=wants_stream,
        hold_grace_seconds=PRECOMMIT_HOLD_GRACE_S,
        window_bytes=PRECOMMIT_WINDOW_BYTES,
        max_uncommitted_seconds=(
            generation_config.interactive_max_uncommitted_seconds
            if getattr(generation_config, "stream_response_profile", "long_running")
            == "interactive" else None),
        config=generation_config,
        controller=generation_controller,
        terminal_policy=terminal_policy,
        route_adapter=route_adapter,
        route_adapter_pinned=route_adapter_pinned,
        **pinned_view_options,
    )
    state = session.state
    _wire_writer = session.wire_writer

    from gateway.runtime.http_execution import execute_http_lifecycle
    outcome = execute_http_lifecycle(
        handler=H,
        coordinator=coordinator,
        plan=plan,
        generation=generation,
        resources=resources,
        request=canonical,
        credential=credential,
        adapter=adapter,
        target=target,
        base_url=base_url,
        target_provider=target_provider,
        reservation=reservation,
        budget_ownership=budget_ownership,
        credential_id=credential_id,
        credential_version=credential_version,
        max_attempts=max_attempts,
        timeout=timeout,
        cancel_check=session.cancel_check,
        execute=session.execute,
        retry_wait=session.retry_wait,
        retry_wait_observed=session.retry_wait_observed,
        deliver=session.deliver,
        admission=admission_holder,
        log_entry=log_entry,
        state=state,
        idempotent=idempotent,
        downstream_may_emit_status=downstream_may_emit_status,
        max_body_bytes=generation_config.max_body_size,
    )
    from gateway.runtime.http_response import (
        HTTPResponseContext, finalize_coordinator_response,
    )
    return finalize_coordinator_response(HTTPResponseContext(
        handler=H,
        wire_writer=_wire_writer,
        outcome=outcome,
        route_model=route_model,
        state=state,
        log_entry=log_entry,
        record_request_views=session.record_request_views,
        relay_buffered=session.relay_buffered,
        wants_stream=wants_stream,
        response_is_sse=response_is_sse,
        downstream_may_emit_status=downstream_may_emit_status,
        controller=session.controller,
    ))
