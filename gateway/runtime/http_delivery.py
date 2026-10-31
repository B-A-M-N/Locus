"""Downstream response delivery and terminal outcome handling."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any


@dataclass
class DeliveryContext:
    handler: Any
    apply_usage_to_log_entry: Any
    classify_terminal_event: Any
    controller_reports: Any
    disarm_precommit_watchdog: Any
    gate_input_tokens: Any
    observe_delivery_completion: Any
    observe_upstream_completion: Any
    propagate_upstream_identity: Any
    relay_buffered: Any
    release_precommit_live: Any
    usage_provenance_fields: Any
    intent: Any
    log_entry: Any
    redactor: Any
    state: Any
    views: Any
    wants_stream: bool
    observe: Any
    terminal_event_present: Any
    upstream_body_finished: Any


def deliver_attempt_response(context: DeliveryContext, *, attempt_id: str,
                             attempt_number: int, result: Any) -> Any:
    H = context.handler
    _apply_usage_to_log_entry = context.apply_usage_to_log_entry
    _controller_reports = context.controller_reports
    _observe_delivery_completion = context.observe_delivery_completion
    _observe_upstream_completion = context.observe_upstream_completion
    _propagate_upstream_identity = context.propagate_upstream_identity
    _relay_buffered = context.relay_buffered
    _usage_provenance_fields = context.usage_provenance_fields
    log_entry = context.log_entry
    redactor = context.redactor
    state = context.state
    views = context.views
    wants_stream = context.wants_stream
    _observe = context.observe
    _terminal_event_present = context.terminal_event_present
    _upstream_body_finished = context.upstream_body_finished
    state["attempt_no"] = attempt_number
    from gateway.runtime.http_delivery_precommit import (
        settle_precommit_result,
    )
    result = settle_precommit_result(context, result)
    service_seconds = float(
        state.get("attempt_service_seconds", 0.0) or 0.0)
    # Upstream completion is observed first: a failed attempt
    # delivers nothing, so its terminal telemetry is final now. A
    # successful attempt claims nothing yet -- the delivery
    # observation below runs only after the bytes actually land.
    upstream_ok = _observe_upstream_completion(attempt_id, result)
    _controller_reports(result)
    identity_metadata = _propagate_upstream_identity(result)
    status = int(result.status or 0)
    # One record per physical attempt under the stable physical
    # attempt ID shared by headers-phase and terminal telemetry
    # (no secrets, no headers, no bodies -- only statuses, the
    # error summary, and usage numbers with provenance). The final
    # downstream outcome is filled in at settle, when the terminal
    # branch reports its views.
    try:
        # Buffered responses never fire the chunk hook, so their
        # body would otherwise count zero upstream bytes. A stream
        # already accumulated its chunks above; only fill the gap
        # when the hooks saw nothing, never double-counting.
        attempt_bytes = state["attempt_upstream_bytes"]
        if attempt_bytes == 0:
            attempt_bytes = len(bytes(result.body or b""))
            state["upstream_bytes"] += attempt_bytes
        record: Dict[str, Any] = {
            "attempt": attempt_number,
            "request_id": attempt_id,
            "upstream_status": status,
            "upstream_bytes": attempt_bytes,
            "upstream_service_ms": service_seconds * 1000,
            "header_latency_ms": float(
                state.get("header_latency_ms", 0.0) or 0.0),
            "first_event_latency_ms": float(
                state.get("first_event_latency_ms", 0.0) or 0.0),
            "stream_chunk_count": int(
                state.get("stream_chunk_count", 0) or 0),
            "terminal_event_present": (
                _terminal_event_present(result)
                if state.get("upstream_is_sse") else None
            ),
            "body_finished": _upstream_body_finished(result),
            "downstream_status": None,
            "downstream_bytes": None,
            "error": (result.error.message
                      if result is not None
                      and result.error is not None else ""),
            "gateway_error_code": "",
            "retry_decision": "",
            "upstream_request_id": str(
                identity_metadata.get(
                    "upstream_request_id", "")),
            "route_disable_generation": int(
                getattr(result, "route_disable_generation", 0)
                or 0),
        }
        transport_diagnostic = getattr(
            result, "transport_diagnostic", None)
        if isinstance(transport_diagnostic, dict):
            # The execution boundary already allowlists these values;
            # validate again before persistence so no exception detail
            # can enter request logs through a custom adapter.
            phase = str(transport_diagnostic.get("phase", "unknown"))
            if phase not in {
                    "connect_tls", "response_headers", "mid_body",
                    "unknown"}:
                phase = "unknown"
            category = str(
                transport_diagnostic.get("category", "unknown"))
            if category not in {
                    "dns", "refused", "timeout", "tls",
                    "transport_reset", "http_protocol", "unknown"}:
                category = "unknown"
            record["transport_diagnostic"] = {
                "phase": phase,
                "category": category,
                "reused": bool(
                    transport_diagnostic.get("reused", False)),
            }
            if category == "timeout":
                log_entry.timeout_phase = phase
        record.update(_usage_provenance_fields(result))
        try:
            guard_verdict = getattr(result, "guard_verdict", None)
            if guard_verdict is not None:
                record["stub_reason"] = str(
                    getattr(guard_verdict, "stub_reason", "")
                    or "")
                record["guard_disposition"] = str(
                    getattr(guard_verdict, "disposition", "")
                    or "")
                record["guard_detector"] = str(
                    getattr(guard_verdict, "detector", "") or "")
                record["guard_fingerprint"] = str(
                    getattr(guard_verdict, "fingerprint", "")
                    or "")
        except Exception:
            pass
        _apply_usage_to_log_entry(result)
        log_entry.physical_attempts.append(record)
        log_entry.physical_attempt_count = len(
            log_entry.physical_attempts)
    except Exception:
        pass
    # Relay only terminal-certain 2xx bodies here: the coordinator
    # always completes on success, so no second status can follow.
    # (Streams already relayed incrementally via _on_chunk.) A 2xx
    # carrying an error or a terminal-incomplete flag (truncated
    # body) must never commit downstream as success -- it falls
    # through to the terminal error branch below.
    if (200 <= status < 300 and not state["headers_sent"]
            and not wants_stream
            and getattr(result, "error", None) is None
            and not getattr(result, "terminal_incomplete", False)):
        _relay_buffered(status, bytes(result.body or b""))
    if views is not None and state["stream_view_id"]:
        _observe(
            views.record_stream_closed, state["stream_view_id"])
        state["stream_view_id"] = ""
    tail = redactor.flush()
    if tail and state["headers_sent"]:
        try:
            H.wfile.write(tail)
            state["bytes_relayed"] += len(tail)
            state["bytes_committed"] += len(tail)
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError):
            state["write_failed"] = True
            state["downstream_disconnected"] = True
            pass
    if upstream_ok:
        _observe_delivery_completion(attempt_id, result)
    log_entry.upstream_service_ms = service_seconds * 1000
    log_entry.header_latency_ms = float(
        state.get("header_latency_ms", 0.0) or 0.0)
    log_entry.first_event_latency_ms = float(
        state.get("first_event_latency_ms", 0.0) or 0.0)
    log_entry.terminal_event_present = (
        _terminal_event_present(result)
        if state.get("upstream_is_sse") else None
    )
    log_entry.body_finished = _upstream_body_finished(result)
    log_entry.stream_diagnostics = {
        "chunk_count": int(state.get("stream_chunk_count", 0) or 0),
        "upstream_bytes": int(state.get("attempt_upstream_bytes", 0) or 0),
        "terminal_event_present": log_entry.terminal_event_present,
        "body_finished": log_entry.body_finished,
    }
    evidence = state.get("precommit_evidence")
    log_entry.stream_diagnostics["event_type_counts"] = dict(
        getattr(evidence, "event_type_counts", {}) or {})
    log_entry.stream_diagnostics["semantic_event_count"] = int(
        getattr(evidence, "events_seen", 0) or 0)
    log_entry.stream_diagnostics["tool_event_count"] = int(
        getattr(evidence, "tool_calls", 0) or 0)
    # Record only the validated-start predicate, never the provider's
    # response ID or event payload. This distinguishes a start event
    # that actually released precommit from a similarly named but
    # malformed event when diagnosing upstream-200/precommit failures.
    log_entry.stream_diagnostics["response_start_validated"] = bool(
        getattr(evidence, "responses_started", False))
    last_chunk = float(state.get("last_stream_chunk_monotonic", 0.0) or 0.0)
    log_entry.stream_diagnostics["last_chunk_age_ms"] = (
        max(0.0, time.monotonic() - last_chunk) * 1000 if last_chunk else None)
    gate = state.get("precommit_gate")
    if gate is not None:
        with gate.lock:
            log_entry.stream_diagnostics["gate_transitions"] = list(gate.transitions)
            log_entry.stream_diagnostics["gate_policy"] = gate.policy.value
    return result
