"""gateway.runtime.http — HTTP translation for control and proxy endpoints.

Translates HTTP input into coordinator requests and serializes results.
Owns no model router, spend ledger, or admission policy.
"""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, Optional, Tuple

from gateway.runtime.http_delivery import (
    DeliveryContext, deliver_attempt_response,
)
from gateway.runtime.http_streaming import (
    StreamChunkContext, relay_stream_chunk,
)
from gateway.runtime.http_observability import HTTPAttemptObserver
from gateway.runtime.http_wire_delivery import (
    HTTPWireContext, UPSTREAM_STREAM_INTERRUPTED_EVENT,
    relay_buffered_response,
)
from gateway.runtime.http_response import _ERROR_BODY_RELAY_CAP
from gateway.runtime.http_accounting import (
    UsageRecordContext, usage_provenance_fields,
    apply_usage_to_log_entry, record_request_views,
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




def _terminal_event_present(result: Any) -> bool:
    """Whether an adapter reported a real provider terminal frame.

    ``terminal_incomplete`` describes inference success, not whether a
    terminal frame was present. Responses ``response.incomplete`` is a
    present terminal with an unsuccessful inference outcome.
    """
    for event in getattr(result, "events", None) or ():
        if (getattr(getattr(event, "kind", None), "name", "") == "TERMINAL"
                and bool(getattr(event, "terminal_kind", ""))):
            return True
    return False


def _upstream_body_finished(result: Any) -> bool:
    """Whether the upstream body reached EOF or an explicit terminal frame."""
    if not int(getattr(result, "status", 0) or 0):
        return False
    return (not bool(getattr(result, "terminal_incomplete", False))
            or _terminal_event_present(result))


def _observe(report: Any, *args: Any, **kwargs: Any) -> None:
    """Emit one telemetry observation, best-effort.

    An observation failure (a views/health sink raising) must never
    fail the request it observes: telemetry is lossy by design,
    delivery is not.
    """
    try:
        report(*args, **kwargs)
    except Exception:
        pass


from gateway.runtime.http_budget import (
    _output_cap_with_provenance, _output_exposure_tokens,
)


def _gateway_shutdown_set(handler: Any) -> bool:
    """True when the installed runtime carries a set shutdown signal.

    The operator stop transaction sets this event; request
    retry/backoff waits observe it so parked waits abort promptly.
    Only a real ``threading.Event`` counts: mock/fake runtimes in
    tests (whose attributes auto-materialize) must never read as a
    shutdown in progress. Never raises.
    """
    try:
        runtime = getattr(handler, "runtime", None)
        signal = getattr(runtime, "shutdown_signal", None)
    except Exception:
        return False
    return (isinstance(signal, threading.Event)
            and signal.is_set())


def execute_coordinator_request(
    handler: Any,
    coordinator: Any,
    plan: Any,
    resources: Any,
    binding: Any,
    *,
    method: str,
    body: bytes,
    route_model: str,
    route_model_resolved: str,
    downstream_secrets: Any,
    log_entry: Any,
    request_id: str,
    client: str,
    est_tokens: int,
    size_bucket: str,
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
    from gateway.providers import (
        ProviderCredential,
        ProviderTarget,
    )
    from gateway.providers.execution import execute_attempt, response_is_sse
    from gateway.retries import max_retries_for_size
    from gateway.router.execution import request_requirements
    from gateway.runtime.coordinator import (
        downstream_output_committed, physical_attempt_id)
    from gateway.security.secrets import (
        StreamingRedactor,
        redact_header_values,
    )

    H = handler
    generation = plan.generation
    route = getattr(plan, "route", None)
    env = getattr(route, "environment", "") or ""
    target = getattr(plan, "target", None)

    from gateway.runtime.http_request_setup import build_http_request_shape
    shape = build_http_request_shape(
        handler=H,
        generation=generation,
        route=route,
        target=target,
        method=method,
        body=body,
        route_model=route_model,
        route_model_resolved=route_model_resolved,
    )
    effective_path = shape.effective_path
    intent = shape.intent
    target_provider = shape.target_provider
    upstream_root = shape.upstream_root
    base_url = shape.base_url
    model = shape.model
    wants_stream = shape.wants_stream
    provider_headers = shape.provider_headers
    verbatim = shape.verbatim
    adapter = shape.adapter
    payload = shape.payload
    canonical = shape.canonical
    # P0-08: the credential is bound to the validated executable
    # identity so serialization refuses a secret selected for another
    # provider/account. An empty secret stays unbound pass-through.
    # Managed-only environments (Jev) additionally forbid
    # client-credential passthrough at the header boundary, so an
    # absent managed credential can never forward the caller's
    # gateway credential upstream.
    try:
        from gateway.credentials.resolution import MANAGED_ONLY_ENVIRONMENTS
        _managed_route = env in MANAGED_ONLY_ENVIRONMENTS
    except Exception:
        _managed_route = False
    credential = ProviderCredential(
        secret=binding.secret,
        provider=target_provider,
        account=getattr(target, "account", "") or "",
        managed_route=_managed_route,
    )
    # P0-1: the health identity travels on the resolved binding, set by
    # resolve_credential_binding from the managed lease record (or the
    # env-var identity for env mode). Re-deriving from the lease
    # record is a fallback for bindings constructed before the field
    # existed. There is deliberately NO fallback to the plan
    # principal: a client label is not an upstream credential
    # identity, and tracking health under it would conflate unrelated
    # upstream keys (passthrough) or test fixture labels. Empty
    # identity means "no bound upstream identity": the coordinator
    # skips both the pre-dispatch recheck and result-side marking.
    credential_health_identity = (
        getattr(binding, "credential_health_identity", "") or "")
    lease = getattr(binding, "lease", None)
    record = getattr(lease, "record", None) if lease is not None else None
    if credential_health_identity:
        credential_id = credential_health_identity
        credential_version = (
            str(getattr(record, "version", "")) if record is not None
            else "")
    elif record is not None:
        credential_id = getattr(record, "credential_id", "")
        credential_version = str(getattr(record, "version", ""))
    else:
        credential_id = ""
        credential_version = ""
    # Spend estimation keeps the historical principal-derived label
    # when no upstream identity is bound (accounting continuity for
    # legacy/test bindings); health enforcement above uses "".
    spend_credential_id = credential_id or getattr(
        getattr(plan, "principal", None), "credential_id", "")
    try:
        req_features, _ = request_requirements(body)
    except Exception:
        req_features = ()

    timeout = min(
        H.config.connect_timeout,
        H.config.response_header_timeout,
        H.config.upstream_timeout,
    )
    max_attempts = max(
        1, max_retries_for_size(size_bucket, H.config) + 1)

    from gateway.runtime.http_budget import prepare_http_budget
    budget = prepare_http_budget(
        generation=generation,
        adapter=adapter,
        payload=payload,
        verbatim=verbatim,
        intent=intent,
        target_provider=target_provider,
        target=target,
        model=model,
        env=env,
        client=client,
        spend_credential_id=spend_credential_id,
        credential_version=credential_version,
        est_tokens=est_tokens,
        coordinator=coordinator,
        plan=plan,
        request_id=request_id,
        resources=resources,
        default_max_output_tokens=(
            getattr(H.config, "default_max_output_tokens", 0) or None),
    )
    if budget.denial is not None:
        exc = budget.denial
        message = str(exc) or "budget exceeded"
        log_entry.http_status = 429
        log_entry.downstream_status = 429
        log_entry.logical_status = 429
        log_entry.gateway_error_code = "GATEWAY_BUDGET_EXCEEDED"
        log_entry.error = message
        log_entry.failure_category = "gateway_capacity"
        log_entry.final_gateway_outcome = "budget_exceeded"
        H._send_client_error(429, "GATEWAY_BUDGET_EXCEEDED", message)
        return True
    service = budget.service
    reservation = budget.reservation
    budget_ownership = budget.budget_ownership

    views = getattr(H, "operational_views", None)
    state = {
        "headers_sent": False,
        "headers_status": 0,
        "headers": {},
        "bytes_relayed": 0,
        "upstream_bytes": 0,
        # Per-attempt upstream consumption, reset at each attempt's
        # headers: streamed chunks accumulate here as they arrive;
        # _deliver fills in the buffered body when no chunk hook
        # fired, so every attempt reports its own byte count and the
        # cumulative counter covers both relay styles.
        "attempt_upstream_bytes": 0,
        "attempt_started_monotonic": 0.0,
        "attempt_service_seconds": 0.0,
        "header_latency_ms": 0.0,
        "first_event_latency_ms": 0.0,
        "stream_chunk_count": 0,
        "stream_view_id": "",
        "attempt_no": 0,
        "retry_after": None,
        # P0-01 bounded precommit inspection window: 2xx SSE bytes
        # are held (never relayed, headers never committed) until a
        # terminal event is fully buffered and classified, progress
        # evidence releases the stream, or the window fills (genuine
        # long streams release and relay live). A withheld stub sets
        # "withheld_guard_verdict" and cancels the pump; delivery
        # then amends the result so the coordinator can retry.
        "upstream_is_sse": False,
        "precommit_held": bytearray(),
        "precommit_released": False,
        "precommit_window": PRECOMMIT_WINDOW_BYTES,
        "withheld_guard_verdict": None,
        # Attempt-scoped incremental stream evidence (P1/P2): created
        # fresh for every physical attempt in _report_headers, reset
        # never within an attempt. Fuse history lives in the
        # coordinator, never here.
        "precommit_evidence": None,
        # Incremental precommit scan cache: the whole-window scan
        # runs only when new complete frame(s) arrived since the
        # last scan. The window only grows by appending frames, so
        # a cached (terminal, progress) pair stays valid while the
        # evidence frame count is unchanged.
        "precommit_scanned_frames": None,
        "precommit_scan_terminal": None,
        "precommit_scan_progress": False,
        # P0-01 stall watchdog: one-shot timer releasing a held
        # prefix when the upstream stalls. All gate transitions
        # (sync or watchdog) run under gate_lock and are idempotent
        # via precommit_released; precommit_disarmed pins the gate
        # once delivery starts settling. Post-release live writes
        # need no lock: whoever set released did all its writes
        # inside its locked section, and the one-shot watchdog can
        # never write after released.
        "gate_lock": threading.Lock(),
        "precommit_timer": None,
        "precommit_timer_token": 0,
        "precommit_timer_pending": False,
        "precommit_disarmed": False,
        # P1-01a explicit commit state: header_committed flips with
        # the status line, bytes_committed counts body bytes on the
        # wire, write_failed marks a raised downstream write, and
        # downstream_disconnected marks a client observed gone. The
        # legacy headers_sent/bytes_relayed keys stay as synced
        # shadows until their readers migrate.
        "header_committed": False,
        "bytes_committed": 0,
        "write_failed": False,
        "downstream_disconnected": False,
    }
    redactor = StreamingRedactor(downstream_secrets)

    _attempt_observer = HTTPAttemptObserver(
        handler=H, environment=env, views=views, state=state,
        request_id=request_id, route_model=route_model, log_entry=log_entry,
        client=client, observe=_observe,
    )
    _attempt_start = _attempt_observer.attempt_start

    def _report_headers(status: int, headers: Any) -> None:
        state["headers_status"] = status
        state["headers"] = dict(headers or {})
        started = float(state.get("attempt_started_monotonic", 0.0) or 0.0)
        state["header_latency_ms"] = (
            max(0.0, time.monotonic() - started) * 1000
            if started else 0.0
        )
        # A new physical attempt starts its own byte count here, ahead
        # of any body byte (buffered bodies are filled in at _deliver).
        state["attempt_upstream_bytes"] = 0
        # A new physical attempt re-arms the precommit window: held
        # bytes from a previous attempt must never leak into this
        # one's gate (and a previous verdict stays on its own
        # attempt record, never on this one).
        state["upstream_is_sse"] = any(
            str(key).lower() == "content-type"
            and "text/event-stream" in str(value).lower()
            for key, value in state["headers"].items())
        state["precommit_held"] = bytearray()
        state["precommit_scanned_frames"] = None
        state["precommit_scan_terminal"] = None
        state["precommit_scan_progress"] = False
        # A stale watchdog from a prior attempt must never touch this
        # one's fresh window: the generation token invalidates it.
        # Cancel the old timer; a fire already past the check carries
        # the old generation and no-ops on the new gate.
        # A stale watchdog from a prior attempt must never touch this
        # one's fresh window: the owner token is invalidated (a fire
        # already past its check carries the old token and no-ops on
        # the new gate), exactly like the generation token.
        try:
            with state["gate_lock"]:
                old_timer = state.get("precommit_timer")
                state["precommit_timer"] = None
                try:
                    state["precommit_timer_token"] = int(
                        state.get("precommit_timer_token", 0) or 0) + 1
                except Exception:
                    state["precommit_timer_token"] = 1
                state["precommit_timer_pending"] = False
                state["precommit_disarmed"] = False
                state["precommit_released"] = False
                state["withheld_guard_verdict"] = None
                state["precommit_error"] = ""
                state["precommit_stall_reason"] = ""
            if old_timer is not None:
                try:
                    old_timer.cancel()
                except Exception:
                    pass
        except Exception:
            state["precommit_released"] = False
            state["withheld_guard_verdict"] = None
        try:
            new_generation = int(state.get("precommit_generation", 0) or 0) + 1
        except Exception:
            new_generation = 1
        state["precommit_generation"] = new_generation
        try:
            state["precommit_gate"] = PrecommitGate(
                window=int(state.get("precommit_window") or PRECOMMIT_WINDOW_BYTES),
                generation=new_generation,
                grace_s=PRECOMMIT_HOLD_GRACE_S)
        except Exception:
            state["precommit_gate"] = None
        # A new physical attempt starts with empty semantic evidence:
        # an earlier attempt's text buffer must never leak into this
        # one's gate (and a previous verdict stays on its own attempt
        # record, never on this one).
        try:
            from gateway.streaming import IncrementalStreamEvidence
            state["precommit_evidence"] = IncrementalStreamEvidence()
        except Exception:
            state["precommit_evidence"] = None
        if views is not None:
            ok = 200 <= status < 300
            _observe(
                views.record_provider_result,
                env,
                ok=ok,
                error=(None if ok else "upstream_error"),
                attempt_id=physical_attempt_id(
                    request_id, state["attempt_no"] + 1),
                phase="headers",
            )








    _precommit = PrecommitController(PrecommitContext(
        handler=H, body=body, intent=intent, route_model=route_model,
        downstream_secrets=downstream_secrets, client=client,
        environment=env, request_id=request_id, views=views,
        redact_header_values=redact_header_values, redactor=redactor,
        state=state, observe=_observe,
        grace_seconds=PRECOMMIT_HOLD_GRACE_S,
    ))
    _send_downstream_headers = _precommit.send_downstream_headers
    _classify_terminal_event = _precommit.classify_terminal_event
    _gate_input_tokens = _precommit.gate_input_tokens
    _gate_endpoint = _precommit.gate_endpoint
    _gate = _precommit.gate
    _evidence = _precommit.evidence
    _take_and_redact_held = _precommit.take_and_redact_held
    _write_precommit_redacted = _precommit.write_precommit_redacted
    _release_precommit_live = _precommit.release_precommit_live
    _pump_wait_tick = _precommit.pump_wait_tick
    _precommit_watchdog_fire = _precommit.precommit_watchdog_fire
    _schedule_precommit_watchdog = _precommit.schedule_precommit_watchdog
    _arm_precommit_watchdog = _precommit.arm_precommit_watchdog
    _rearm_precommit_watchdog = _precommit.rearm_precommit_watchdog
    _disarm_precommit_watchdog = _precommit.disarm_precommit_watchdog
    _fail_gate_closed = _precommit.fail_gate_closed
    _watchdog = _precommit.watchdog

    _stream_chunk_context = StreamChunkContext(
        handler=H, arm_precommit_watchdog=_arm_precommit_watchdog,
        classify_terminal_event=_classify_terminal_event, evidence=_evidence,
        fail_gate_closed=_fail_gate_closed, gate=_gate,
        gate_endpoint=_gate_endpoint, gate_input_tokens=_gate_input_tokens,
        rearm_precommit_watchdog=_rearm_precommit_watchdog,
        release_precommit_live=_release_precommit_live,
        send_downstream_headers=_send_downstream_headers, redactor=redactor,
        state=state, hold_grace_seconds=PRECOMMIT_HOLD_GRACE_S,
        window_bytes=PRECOMMIT_WINDOW_BYTES,
    )

    def _on_chunk(chunk: bytes) -> Any:
        return relay_stream_chunk(_stream_chunk_context, chunk)


    _observe_upstream_completion = _attempt_observer.observe_upstream_completion

    _observe_delivery_completion = _attempt_observer.observe_delivery_completion

    _propagate_upstream_identity = _attempt_observer.propagate_upstream_identity

    _controller_reports = _attempt_observer.controller_reports

    _wire_context = HTTPWireContext(
        handler=H,
        state=state,
        downstream_secrets=downstream_secrets,
        route_model=route_model,
        request_id=request_id,
        client=client,
        environment=env,
        views=views,
        observe=_observe,
        downstream_may_emit_status=downstream_may_emit_status,
        log_entry=log_entry,
    )

    def _relay_buffered(status: int, raw: bytes) -> None:
        return relay_buffered_response(_wire_context, status, raw)

    _usage_context = UsageRecordContext(
        handler=H, client=client, environment=env,
        log_entry=log_entry, views=views,
    )

    def _usage_provenance_fields(result: Any) -> Dict[str, Any]:
        return usage_provenance_fields(result)

    def _apply_usage_to_log_entry(result: Any) -> None:
        return apply_usage_to_log_entry(log_entry, result)

    def _record_request_views() -> None:
        return record_request_views(_usage_context)

    _delivery_context = DeliveryContext(
        handler=H,
        apply_usage_to_log_entry=_apply_usage_to_log_entry,
        classify_terminal_event=_classify_terminal_event,
        controller_reports=_controller_reports,
        disarm_precommit_watchdog=_disarm_precommit_watchdog,
        gate_input_tokens=_gate_input_tokens,
        observe_delivery_completion=_observe_delivery_completion,
        observe_upstream_completion=_observe_upstream_completion,
        propagate_upstream_identity=_propagate_upstream_identity,
        relay_buffered=_relay_buffered,
        release_precommit_live=_release_precommit_live,
        usage_provenance_fields=_usage_provenance_fields,
        intent=intent, log_entry=log_entry, redactor=redactor, state=state,
        views=views, wants_stream=wants_stream, observe=_observe,
        terminal_event_present=_terminal_event_present,
        upstream_body_finished=_upstream_body_finished,
    )

    def _deliver(*, attempt_id: str, attempt_number: int,
                 result: Any) -> Any:
        return deliver_attempt_response(
            _delivery_context, attempt_id=attempt_id,
            attempt_number=attempt_number, result=result)


    def _request_deadline_expired() -> None:
        # Called by the execution timer when an active upstream body crosses
        # the same absolute budget enforced by coordinator admission/retries.
        state["request_deadline_exceeded"] = True

    import functools

    bound_execute = functools.partial(
        execute_attempt,
        on_attempt_start=_attempt_start,
        on_headers=_report_headers,
        on_stream_chunk=_on_chunk,
        on_wait_tick=_pump_wait_tick,
        max_body_bytes=H.config.max_body_size,
        # P0-01: buffered 2xx SSE bodies are classified pre-commit
        # (streamed bodies go through the _on_chunk precommit gate
        # above); a non-progressing verdict fails the attempt with
        # the typed verdict attached for the coordinator.
        terminal_classifier=_classify_terminal_event,
        on_deadline=_request_deadline_expired,
    )
    # P1-02: pin the generation-owned transport policy for the whole
    # physical attempt sequence. The snapshot is frozen here (from the
    # request's own generation when present, else the environment),
    # so unrelated environment changes cannot silently alter plaintext
    # permissions for in-flight requests. Unpinned at settle/exit.
    _transport_pin_token = None
    try:
        from gateway.providers.base import (
            TransportPolicySnapshot as _TPS,
            pin_transport_policy as _pin_tp,
        )
        _gen_loop = bool(getattr(
            generation, "transport_allow_loopback_plaintext", False))
        _gen_insec = bool(getattr(
            generation, "transport_allow_insecure_auth", False))
        _gen_reuse = bool(getattr(
            generation, "transport_allow_connection_reuse", False))
        _has_gen_tp = (
            hasattr(generation, "transport_allow_loopback_plaintext")
            or hasattr(generation, "transport_allow_insecure_auth")
            or hasattr(generation, "transport_allow_connection_reuse"))
        if _has_gen_tp:
            _transport_pin_token = _pin_tp(_TPS(
                allow_loopback_plaintext=_gen_loop,
                allow_insecure_upstream_auth=_gen_insec,
                allow_upstream_connection_reuse=_gen_reuse))
        else:
            _transport_pin_token = _pin_tp()
    except Exception:
        _transport_pin_token = None
    def _cancel_requested() -> bool:
        # Downstream disconnect aborts the attempt exactly as before
        # (including its exception behavior -- untouched here). An
        # operator stop additionally aborts parked retry/backoff
        # waits through the gateway-wide shutdown signal.
        if H._client_is_disconnected():
            return True
        return _gateway_shutdown_set(H)
    outcome = None
    try:
        outcome = coordinator.execute_logical_request(
            plan,
            resources,
            request=canonical,
            credential=credential,
            adapter=adapter,
            target=ProviderTarget(
                base_url=base_url,
                provider=target_provider,
                account=getattr(target, "account", "") or "",
            ),
            reservation=reservation,
            budget_ownership=budget_ownership,
            # P0-1: the managed credential identity computed above
            # (lease.record.credential_id, else the principal's) must
            # travel into the attempt loop so provider-confirmed
            # quota/auth failures are recorded against the exact
            # credential whose health gates future dispatches -- never
            # the coordinator's env-var fallback guess.
            credential_id=credential_id,
            credential_version=credential_version,
            max_attempts=max_attempts,
            # The attempt socket timeout: connect/header/upstream
            # bound computed above. Without this the coordinator
            # default (60s) governs and an idle upstream outlasts
            # the downstream client instead of failing closed fast.
            timeout=timeout,
            cancel_check=_cancel_requested,
            policy="default",
            # Inference POSTs are billable and non-idempotent. They may be
            # replayed only when transport/provider evidence proves the
            # previous attempt was not sent or not executed.
            idempotent=bool(idempotent),
            provider_supports_retry=True,
            execute=bound_execute,
            # Legacy passes the 0-based attempt index and the failed
            # attempt's own Retry-After; physical.number is 1-based.
            retry_wait=lambda number, _decision: H._retry_delay(
                max(0, number - 1), state.get("retry_after")),
            deliver=_deliver,
            # The wire owns commitment truth: header_committed flips
            # only in _send_downstream_headers after the status line
            # goes out (bytes_committed counts body bytes), so a later
            # attempt can never replay committed bytes.
            output_committed=lambda: downstream_output_committed(
                state),
            admission=admission_holder,
            retry_total_seconds=float(
                getattr(H.config, "retry_total_seconds", 0) or 0),
            log_entry=log_entry,
            adapter_terminal_detection=bool(
                getattr(H, "adapter_terminal_detection", False)),
            lifecycle_v2=bool(getattr(H, "lifecycle_v2", True)),
            guard_fuse_enabled=bool(
                getattr(H.config, "fuse_enabled", True)),
            stub_retry_budget=max(
                0, int(getattr(
                    H.config, "stub_retry_budget", 2) or 0)),
        )
    except Exception:
        try:
            from gateway.providers.base import (
                unpin_transport_policy as _unpin_tp,
            )
            if _transport_pin_token is not None:
                _unpin_tp(_transport_pin_token)
                _transport_pin_token = None
        except Exception:
            pass
        # Mirror the legacy guard: only synthesize a 502 when nothing
        # was committed downstream; otherwise just close.
        if downstream_may_emit_status(state):
            H.send_error(502)
            started = True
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
        from gateway.providers.base import (
            unpin_transport_policy as _unpin_tp2,
        )
        if _transport_pin_token is not None:
            _unpin_tp2(_transport_pin_token)
            _transport_pin_token = None
    except Exception:
        pass
    from gateway.runtime.http_response import (
        HTTPResponseContext, finalize_coordinator_response,
    )
    return finalize_coordinator_response(HTTPResponseContext(
        handler=H,
        outcome=outcome,
        route_model=route_model,
        state=state,
        log_entry=log_entry,
        record_request_views=_record_request_views,
        relay_buffered=_relay_buffered,
        wants_stream=wants_stream,
        response_is_sse=response_is_sse,
        downstream_may_emit_status=downstream_may_emit_status,
    ))
