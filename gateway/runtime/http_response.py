"""Translate terminal coordinator outcomes into HTTP responses and logs."""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from gateway.runtime.coordinator import _attempt_category
from gateway.runtime.http_wire_delivery import append_sse_truncation_marker

def _delivered_then_closed(*, state: Any, log_entry: Any, result: Any,
                           disconnect_kind: str,
                           response_is_sse: bool) -> bool:
    """True only when every relayed byte provably landed and the peer has
    since closed orderly (FIN).

    Requires, all at once: a 2xx upstream result with no error and no
    terminal-incomplete flag; no failed downstream write and no
    mid-relay disconnect recorded; an observed terminal event (SSE) or
    finished body; and ``disconnect_kind == "orderly_close"``. A reset,
    any relay anomaly, or a missing terminal keeps the legacy
    client_disconnected classification (fail-closed): a completed
    upstream response alone never proves complete downstream delivery.

    The kind must be observed exactly once by the caller and passed in:
    a disconnect indication is one-shot (the first recv consumes an
    RST, later peeks read EOF), so re-probing here could mistake a
    consumed reset for an orderly FIN and wrongly upgrade it.
    """
    try:
        if disconnect_kind != "orderly_close":
            return False
        if getattr(result, "error", None) is not None:
            return False
        status = int(getattr(result, "status", 0) or 0)
        if not 200 <= status < 300:
            return False
        if bool(getattr(result, "terminal_incomplete", False)):
            return False
        if bool(state.get("write_failed")):
            return False
        if bool(state.get("downstream_disconnected")):
            # A disconnect observed during the relay (as opposed to the
            # post-settle probe) leaves terminal delivery in doubt.
            return False
        if response_is_sse:
            if getattr(log_entry, "terminal_event_present", None) is not True:
                return False
        elif not bool(getattr(log_entry, "body_finished", False)):
            return False
    except Exception:
        return False
    return True


@dataclass
class HTTPResponseContext:
    handler: Any
    wire_writer: Any
    outcome: Any
    route_model: str
    state: Any
    log_entry: Any
    record_request_views: Any
    relay_buffered: Any
    wants_stream: bool
    response_is_sse: Any
    downstream_may_emit_status: Any
    controller: Any = None


def finalize_coordinator_response(context: HTTPResponseContext) -> bool:
    H = context.handler
    controller = (context.controller if context.controller is not None
                  else H._ctl())
    outcome = context.outcome
    route_model = context.route_model
    state = context.state
    log_entry = context.log_entry
    _record_request_views = context.record_request_views
    _relay_buffered = context.relay_buffered
    wants_stream = context.wants_stream
    response_is_sse = context.response_is_sse
    downstream_may_emit_status = context.downstream_may_emit_status
    result = outcome.result if outcome is not None else None
    status = int(getattr(result, "status", 0) or 0)
    category = _attempt_category(result) if result is not None else (
        "gateway_error")
    log_entry.lifecycle_attempt_count = (
        int(getattr(outcome, "attempts", 0) or 0)
        if outcome is not None else 0)
    # `physical_attempts` are recorded only after the provider adapter has
    # been invoked. A lifecycle slot refused by the final route/credential
    # check must not appear as an upstream attempt in logs or the dashboard.
    log_entry.physical_attempt_count = len(
        getattr(log_entry, "physical_attempts", ()) or ())

    if outcome is not None and outcome.status == "abandoned":
        from gateway.runtime.http_response_abandoned import (
            finalize_abandoned_response,
        )

        return finalize_abandoned_response(context, result, status)
    try:
        terminal_reason = str(
            getattr(outcome, "reason", "") or "")
    except Exception:
        terminal_reason = ""
    if (outcome is not None
            and getattr(outcome, "status", "") == "failed"
            and (terminal_reason.startswith("GATEWAY_PROVIDER_STUB:")
                 or terminal_reason.startswith(
                     "GATEWAY_RUNAWAY_NO_PROGRESS:"))
            and downstream_may_emit_status(state)):
        # P0-01: the coordinator contained a non-progressing
        # completion (stub budget exhausted or runaway fuse
        # tripped). Nothing was committed downstream on the
        # precommit path, so synthesize the legacy 503 loudly
        # instead of the generic 502 below.
        stub_code = terminal_reason.split(":", 1)[0].strip()
        stub_message = terminal_reason.split(":", 1)[1].strip() if (
            ":" in terminal_reason) else terminal_reason
        wire_status = 503
        if stub_code == "GATEWAY_RUNAWAY_NO_PROGRESS":
            wasted_tokens = 0
            try:
                wasted_tokens = int(
                    getattr(log_entry, "fuse_wasted_tokens", 0) or 0)
            except Exception:
                wasted_tokens = 0
            error_body = json.dumps({
                "error": stub_message,
                "error_code": stub_code,
                "gateway_error_code": stub_code,
                "model": route_model,
                "upstream_status": status,
                "downstream_status": wire_status,
                "wasted_input_tokens": wasted_tokens,
            }).encode("utf-8")
        else:
            stub_reason_value = ""
            try:
                stub_reason_value = str(
                    getattr(log_entry, "stub_reason", "") or "")
            except Exception:
                stub_reason_value = ""
            error_body = json.dumps({
                "error": stub_message,
                "error_code": stub_code,
                "gateway_error_code": stub_code,
                "model": route_model,
                "upstream_status": status,
                "downstream_status": wire_status,
                "stub_reason": stub_reason_value,
            }).encode("utf-8")
        _relay_buffered(wire_status, error_body)
        log_entry.http_status = wire_status
        log_entry.downstream_status = wire_status
        log_entry.logical_status = wire_status
        log_entry.gateway_error_code = stub_code
        if not log_entry.error:
            log_entry.error = stub_message
        _record_request_views()
        return True
    if terminal_reason.startswith("GATEWAY_PRECOMMIT_FAILED:"):
        message = "gateway precommit inspection could not establish a safe response; upstream completion is unknown and the request was not replayed"
        code = "GATEWAY_PRECOMMIT_FAILED"
        _relay_buffered(504, json.dumps({
            "error": message, "error_code": code,
            "gateway_error_code": code, "model": route_model,
            "upstream_status": status, "downstream_status": 504,
        }).encode("utf-8"))
        log_entry.http_status = log_entry.downstream_status = 504
        log_entry.logical_status = 504
        log_entry.gateway_error_code = code
        log_entry.error = message
        log_entry.failure_category = "gateway_precommit"
        log_entry.upstream_status = status
        log_entry.upstream_outcome = "unknown"
        log_entry.downstream_outcome = "rejected_precommit"
        log_entry.final_gateway_outcome = "precommit_failed"
        log_entry.physical_attempt_count = len(
            getattr(log_entry, "physical_attempts", ()) or ())
        log_entry.retry_decision = "precommit_unknown_no_replay"
        _record_request_views()
        return True
    log_entry.http_status = 0
    log_entry.upstream_status = status
    log_entry.upstream_bytes = state["upstream_bytes"]
    log_entry.error = (
        result.error.message if result is not None
        and result.error is not None else "")
    log_entry.failure_category = category
    log_entry.physical_attempt_count = len(
        getattr(log_entry, "physical_attempts", ()) or ())

    # P1-03: upstream success and downstream delivery are separate
    # facts. A 200 the client never received is not end-to-end
    # success. This holds both when the coordinator saw the delivery
    # callback raise (outcome "failed" on an upstream-OK result) and
    # when the wire itself recorded a failed write or disconnect under
    # a coordinator "completed" (partial relay swallows BrokenPipe
    # internally instead of raising). Provider truth is untouched:
    # usage/spend were already persisted and provider-health observed
    # exactly once upstream, so nothing here re-reports the provider.
    upstream_ok_result = (
        result is not None and result.error is None
        and 200 <= int(result.status or 0) < 300
        and not getattr(result, "terminal_incomplete", False))
    delivery_failed = (
        outcome is not None and upstream_ok_result and (
            outcome.status == "failed" or (
                outcome.status == "completed" and (
                    state["write_failed"]
                    or state["downstream_disconnected"]))))
    if delivery_failed:
        log_entry.upstream_outcome = "success"
        log_entry.error = (
            outcome.reason or "downstream delivery failed")
        log_entry.failure_category = "delivery"
        if state["downstream_disconnected"] or H._client_is_disconnected():
            # The client is gone: the disconnect branch below owns the
            # wire (499/close contract); keep the delivery markers so
            # the log still shows upstream success versus downstream
            # loss.
            log_entry.downstream_outcome = "disconnected"
        elif not downstream_may_emit_status(state):
            # Committed output owns the wire: no second status, close.
            log_entry.downstream_outcome = "delivery_failed"
            log_entry.final_gateway_outcome = "delivery_failed"
            H.close_connection = True
            _record_request_views()
            return True
        else:
            # Nothing committed: fall through so the generic relay
            # below gets one delivery chance; the final outcome is
            # left for the relay truth, not preset here.
            log_entry.downstream_outcome = "delivery_failed"

    def _append_sse_truncation_marker() -> bool:
        return append_sse_truncation_marker(
            wire_writer=context.wire_writer,
            state=state,
            result=result,
            wants_stream=wants_stream,
            response_is_sse=response_is_sse,
        )

    if outcome is not None and outcome.status == "uncertain":
        # The dispatch may have executed but its outcome was never
        # observed: never replay, answer 504 with the legacy
        # UPSTREAM_OUTCOME_UNCERTAIN contract (mirrors the deleted
        # loop's _lifecycle_finalize_uncertain log fields + body).
        committed = not downstream_may_emit_status(state)
        wire_status = (
            int(state.get("headers_status", 0) or 0)
            if committed else 504)
        error_body = json.dumps({
            "error": (
                "the upstream connection failed after the request was "
                "sent; whether the provider executed it is unknown, so "
                "the gateway will not replay it automatically"
            ),
            "error_code": "UPSTREAM_OUTCOME_UNCERTAIN",
            "model": route_model,
            "upstream_status": status,
            "downstream_status": wire_status,
        }).encode("utf-8")
        if committed:
            # The wire already carries its committed status. Finish it as
            # an incomplete stream; a synthetic second 504 is impossible.
            _append_sse_truncation_marker()
            H.close_connection = True
        else:
            _relay_buffered(wire_status, error_body)
        log_entry.http_status = wire_status
        log_entry.downstream_status = wire_status
        log_entry.logical_status = wire_status
        log_entry.upstream_status = status
        log_entry.gateway_error_code = "UPSTREAM_OUTCOME_UNCERTAIN"
        log_entry.error = (
            result.error.message if result is not None
            and result.error is not None else "upstream outcome uncertain")
        log_entry.retry_decision = "uncertain_outcome"
        log_entry.failure_category = "transport"
        log_entry.upstream_outcome = "unknown"
        log_entry.final_gateway_outcome = "uncertain_outcome"
        log_entry.downstream_bytes = state["bytes_relayed"]
        if committed:
            log_entry.downstream_outcome = "incomplete"
            if state.get("request_deadline_exceeded"):
                log_entry.cancellation_cause = "request_deadline"
        if state["downstream_disconnected"]:
            # The attempt went uncertain because the relay observed
            # the client go away mid-stream (not because the upstream
            # stalled on a connected client): record the observed
            # cause instead of leaving it blank.
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
        _record_request_views()
        return True

    if (outcome is not None and outcome.status == "completed"
            and not delivery_failed):
        # 2xx bodies were already relayed by _deliver/_on_chunk.
        # The gate above diverted every completed outcome whose wire
        # recorded a failed write or disconnect, so reaching here
        # means the bytes actually landed.
        log_entry.http_status = status
        log_entry.downstream_status = status
        log_entry.logical_status = status
        log_entry.downstream_bytes = state["bytes_relayed"]
        log_entry.final_gateway_outcome = "success"
        if not log_entry.cancellation_cause:
            # Observe the disconnect kind exactly once: the indication
            # is one-shot (first recv consumes an RST), so this single
            # observation is shared by the branch below instead of
            # probing twice and mistaking a consumed reset for a FIN.
            disconnect_kind = H._client_disconnect_kind()
            if disconnect_kind == "connected":
                # Client still present: clean end-to-end success,
                # nothing further to record.
                pass
            elif _delivered_then_closed(
                    state=state, log_entry=log_entry, result=result,
                    disconnect_kind=disconnect_kind,
                    response_is_sse=(bool(response_is_sse(result))
                                     if callable(response_is_sse)
                                     else bool(response_is_sse))):
                # Orderly FIN after a clean, terminal-complete relay:
                # transport delivery is complete (pre-FIN bytes are
                # reliably delivered), so keep the success outcome and
                # record the post-delivery close separately. Per-client
                # attribution survives without polluting failure counts.
                log_entry.cancellation_cause = (
                    "client_closed_after_delivery")
                log_entry.downstream_outcome = "closed_after_delivery"
            else:
                # Reset, incomplete terminal, or any relay anomaly:
                # the client may never have received the response.
                # Record it exactly like the legacy relay did.
                state["downstream_disconnected"] = True
                log_entry.cancellation_cause = "client_disconnected"
                log_entry.downstream_outcome = "disconnected"
                log_entry.final_gateway_outcome = "client_disconnected"
        # Report the final physical attempt's monotonic service duration
        # and reported output-token count. Admission queue time is
        # excluded because the attempt clock starts at dispatch.
        first_event_ms = (
            getattr(log_entry, "first_event_latency_ms", 0.0)
            or state.get("first_event_latency_ms", 0.0)
            or 0.0
        )
        ttft_seconds = (float(first_event_ms) / 1000.0) if float(first_event_ms) > 0.0 else None

        from gateway.admission_route_state import normalize_workload_class

        queue_wait = getattr(log_entry, "queue_wait_ms", None)
        adm_conc = getattr(log_entry, "admission_concurrency", None)
        disp_conc = getattr(log_entry, "dispatch_concurrency", None)
        disp_start = getattr(log_entry, "dispatch_start_monotonic", None)
        disp_end = getattr(log_entry, "dispatch_end_monotonic", None)
        if disp_start is None:
            disp_start = state.get("dispatch_start_monotonic") or state.get("attempt_started_monotonic")
        if disp_end is None:
            disp_end = state.get("dispatch_end_monotonic") or state.get("attempt_completed_monotonic")

        w_class = normalize_workload_class(
            request_kind=getattr(log_entry, "request_kind", ""),
            stream_requested=bool(getattr(log_entry, "stream_requested", False)),
            priority=int(getattr(log_entry, "request_priority", 1)),
        )
        provider = getattr(log_entry, "served_provider", "") or getattr(log_entry, "provider_id", "")
        account = getattr(log_entry, "account", "")
        environment = getattr(log_entry, "environment", "")
        endpoint = getattr(log_entry, "endpoint", "") or getattr(log_entry, "endpoint_id", "") or getattr(log_entry, "path", "")
        disp_target = (
            getattr(log_entry, "_pinned_dispatch_target_key", "")
            or getattr(log_entry, "dispatch_target_key", "")
        )

        controller.report_success(
            model=route_model,
            latency_seconds=(log_entry.upstream_service_ms / 1000.0),
            output_tokens=(
                int(log_entry.actual_output_tokens)
                if int(log_entry.actual_output_tokens or 0) > 0 else None
            ),
            time_to_first_token_seconds=ttft_seconds,
            concurrency_at_dispatch=disp_conc,
            queue_wait_ms=queue_wait,
            workload_class=w_class,
            provider=provider,
            account=account,
            environment=environment,
            endpoint=endpoint,
            admission_concurrency=adm_conc,
            dispatch_concurrency=disp_conc,
            dispatch_start_time=disp_start,
            dispatch_end_time=disp_end,
            target_key=disp_target or None,
        )
        if state.get("streamed_raw"):
            # Incrementally relayed SSE has no length framing: delimit
            # the completed response by closing, exactly like the
            # truncated-stream path below.
            H.close_connection = True
        _record_request_views()
        return True

    if H._client_is_disconnected():
        # Client gone (cancelled): never write a second response.
        # The socket is unusable either way; close it.
        state["downstream_disconnected"] = True
        H.close_connection = True
        log_entry.http_status = status or 499
        log_entry.downstream_status = 0
        log_entry.logical_status = status or 499
        log_entry.final_gateway_outcome = "client_disconnected"
        log_entry.cancellation_cause = "client_disconnected"
        log_entry.downstream_outcome = "disconnected"
        log_entry.downstream_bytes = state["bytes_relayed"]
        _record_request_views()
        return True

    if not downstream_may_emit_status(state):
        # A truncated 2xx already committed: close without a second
        # status, exactly like the legacy stream-error path. When the
        # downstream is SSE and the stream never saw its terminal
        # event, the shared helper appends the legacy interruption
        # marker first.
        _append_sse_truncation_marker()
        log_entry.http_status = status
        log_entry.downstream_status = 0
        log_entry.logical_status = status
        log_entry.downstream_bytes = state["bytes_relayed"]
        if state["downstream_disconnected"]:
            # The relay observed the client go away (write failure or
            # disconnect probe), even though _client_is_disconnected()
            # reads clean at settle: record it like every other
            # disconnect branch instead of leaving the cause blank.
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
            log_entry.final_gateway_outcome = "client_disconnected"
        else:
            log_entry.final_gateway_outcome = "upstream_incomplete"
            if (result is not None and getattr(
                    getattr(getattr(result, "error", None), "kind", None),
                    "value", "") == "incomplete_response"):
                log_entry.gateway_error_code = "UPSTREAM_RESPONSE_INCOMPLETE"
                log_entry.failure_category = "incomplete_response"
                log_entry.upstream_outcome = "incomplete"
        H.close_connection = True
        _record_request_views()
        return True

    if result is not None and result.error is not None and (
            getattr(getattr(getattr(result, "error", None),
                            "kind", None), "value", "")
            == "route_disabled"):
        # Operator-disabled route refused at the dispatch boundary:
        # nothing was sent upstream and nothing committed downstream.
        # Typed 503, mirroring the pre-dispatch budget-denial refusal.
        message = (
            getattr(result.error, "message", "")
            or "Route is disabled by operator policy.")
        log_entry.http_status = 503
        log_entry.downstream_status = 503
        log_entry.logical_status = 503
        log_entry.upstream_status = 0
        log_entry.gateway_error_code = "GATEWAY_ROUTE_DISABLED"
        log_entry.error = message
        log_entry.failure_category = category
        log_entry.upstream_outcome = "not_dispatched"
        log_entry.final_gateway_outcome = "route_disabled"
        H._send_client_error(
            503, "GATEWAY_ROUTE_DISABLED", message)
        started = True
        _record_request_views()
        return True

    # A known-incomplete 2xx (truncated body) is a gateway 502, never
    # a relay of the fragment as success: the body bytes on the result
    # are a prefix the upstream never finished.
    if result is not None and result.error is not None and (
            status <= 0 or 300 <= status < 400
            or (200 <= status < 300 and getattr(
                result, "terminal_incomplete", False))):
        if 300 <= status < 400:
            error_body = json.dumps({
                "error": {
                    "type": "upstream_error",
                    "code": "upstream_redirect_rejected",
                    "message": "Upstream redirect rejected by gateway.",
                },
                "error_code": "upstream_redirect_rejected",
                "gateway_error_code": "upstream_redirect_rejected",
                "upstream_status": status,
                "downstream_status": 502,
                "upstream_failure_category": (
                    "upstream_redirect_rejected"),
            }).encode("utf-8")
            wire_status = 502
            log_entry.gateway_error_code = "upstream_redirect_rejected"
            log_entry.upstream_failure_category = (
                "upstream_redirect_rejected")
            log_entry.final_gateway_outcome = (
                "upstream_redirect_rejected")
        else:
            incomplete_response = (
                getattr(getattr(getattr(result, "error", None),
                                "kind", None), "value", "")
                == "incomplete_response")
            error_code = ("UPSTREAM_RESPONSE_INCOMPLETE"
                          if incomplete_response
                          else "UPSTREAM_TRANSPORT_ERROR")
            message = ("The upstream response was incomplete."
                       if incomplete_response
                       else "Gateway could not obtain an upstream response.")
            error_body = json.dumps({
                "error": {
                    "type": "upstream_error",
                    "code": error_code.lower(),
                    "message": message,
                },
                "error_code": error_code,
                "upstream_status": status,
                "downstream_status": 502,
                "upstream_failure_category": category,
            }).encode("utf-8")
            wire_status = 502
            log_entry.gateway_error_code = error_code
            log_entry.failure_category = category
            log_entry.upstream_outcome = (
                "incomplete" if incomplete_response else "unknown")
            log_entry.final_gateway_outcome = (
                "upstream_response_incomplete" if incomplete_response
                else "upstream_transport_error")
        _relay_buffered(wire_status, error_body)
        wire = wire_status
    elif result is not None and result.body:
        wire = status if status > 0 else 502
        relay_body = bytes(result.body or b"")
        if not 200 <= status < 300:
            # Provider error bodies are untrusted diagnostics and may echo
            # short managed credentials that value-based redaction cannot
            # identify safely. Preserve only typed status/category evidence.
            safe_category = category if category in {
                "auth_failure", "rate_limited", "quota_exhausted",
                "overload", "invalid_request", "upstream_outage",
                "incomplete_response", "protocol_violation", "transport",
                "upstream_5xx",
            } else "upstream_error"
            relay_body = json.dumps({
                "error": {
                    "type": "upstream_error",
                    "code": safe_category,
                    "message": "The upstream request failed.",
                },
                "error_code": "UPSTREAM_ERROR",
                "upstream_status": status,
                "upstream_failure_category": safe_category,
            }).encode("utf-8")
        _relay_buffered(wire, relay_body)
    else:
        wire = status if status > 0 else 502
        _relay_buffered(wire, b"")
    status = wire
    log_entry.http_status = status
    log_entry.downstream_status = status
    log_entry.logical_status = status
    log_entry.downstream_bytes = state["bytes_relayed"]
    if log_entry.final_gateway_outcome in ("", None):
        log_entry.final_gateway_outcome = (
            "upstream_error" if status >= 500
            else "client_error" if status >= 400 else "success")
    _record_request_views()
    return True
