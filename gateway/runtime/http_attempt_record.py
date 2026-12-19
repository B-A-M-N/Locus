"""Persist bounded, secret-free evidence for one delivered attempt."""
from __future__ import annotations

import time
from typing import Any


def _reported_output_stream_rate(usage_fields: Any,
                                 body_stream_ms: Any) -> Any:
    """Return reported output tokens per observed body-stream second.

    This is an aggregate rate over the complete body interval, not pure
    decode speed. Estimated usage and zero-duration samples remain absent.
    """
    if not isinstance(usage_fields, dict):
        return None
    if usage_fields.get("output_tokens_provenance") != "reported":
        return None
    tokens = usage_fields.get("output_tokens")
    if (not isinstance(tokens, int) or isinstance(tokens, bool)
            or tokens < 0):
        return None
    if (not isinstance(body_stream_ms, (int, float))
            or isinstance(body_stream_ms, bool)
            or not 0 < float(body_stream_ms) < float("inf")):
        return None
    return tokens / (float(body_stream_ms) / 1000.0)


def _elapsed_ms_between(start_ms: Any, end_ms: Any) -> Any:
    """Return a measured nonnegative interval, or None for absent/reversed data."""
    for value in (start_ms, end_ms):
        if (not isinstance(value, (int, float)) or isinstance(value, bool)
                or not 0 <= float(value) < float("inf")):
            return None
    if float(end_ms) < float(start_ms):
        return None
    return float(end_ms) - float(start_ms)


def _latency_classification(*, upstream_ms: float, header_ms: float,
                            first_byte_ms: Any, precommit_ms: Any,
                            parse_cpu_ms: float, write_block_ms: float,
                            admission_wait_ms: float,
                            retry_delay_ms: float,
                            first_output_ms: Any = None,
                            connect_setup_ms: Any = None,
                            request_write_ms: Any = None,
                            response_headers_wait_ms: Any = None) -> str:
    """Name only a dominant phase from a complete, non-overlapping timeline.

    Transport setup/write/header timings are stage durations. The first-byte
    and first-semantic-output values are timestamps from attempt start, so
    their differences form the remaining body intervals. Aggregate parse,
    precommit, downstream-blocking, admission, and retry timings overlap these
    stages or belong outside this physical attempt; they cannot be compared
    as peer durations here.
    """
    def measured(value: Any) -> Any:
        if (not isinstance(value, (int, float)) or isinstance(value, bool)
                or not 0 <= float(value) < float("inf")):
            return None
        return float(value)

    total = measured(upstream_ms)
    to_headers = measured(header_ms)
    first_byte = measured(first_byte_ms)
    first_output = measured(first_output_ms)
    connect = measured(connect_setup_ms)
    request_write = measured(request_write_ms)
    response_headers = measured(response_headers_wait_ms)
    if any(value is None for value in (
            total, to_headers, first_byte, first_output, connect,
            request_write, response_headers)):
        return "UNKNOWN"
    if (first_byte < to_headers or first_output < first_byte
            or total < first_output):
        return "UNKNOWN"

    setup_to_headers = connect + request_write + response_headers
    tolerance_ms = max(25.0, to_headers * 0.10)
    if abs(setup_to_headers - to_headers) > tolerance_ms:
        return "UNKNOWN"

    phases = [
        ("UPSTREAM_CONNECTION", connect),
        ("UPSTREAM_REQUEST_WRITE", request_write),
        ("UPSTREAM_HEADERS", response_headers),
        ("UPSTREAM_FIRST_BYTE", first_byte - to_headers),
        ("UPSTREAM_GENERATION", first_output - first_byte),
        ("UPSTREAM_BODY_STREAM", total - first_output),
    ]
    covered = sum(duration for _name, duration in phases)
    if abs(covered - total) > max(25.0, total * 0.05):
        return "UNKNOWN"
    ordered = sorted(phases, key=lambda item: item[1], reverse=True)
    dominant_name, dominant_ms = ordered[0]
    second_ms = ordered[1][1]
    if (total <= 0 or dominant_ms < total * 0.25
            or dominant_ms - second_ms < total * 0.10):
        return "UNKNOWN"
    return dominant_name


def record_delivery_attempt(
    *,
    state: Any,
    log_entry: Any,
    result: Any,
    attempt_id: str,
    attempt_number: int,
    service_seconds: float,
    identity_metadata: Any,
    environment: str = "",
) -> None:
    """Append one sanitized attempt record; telemetry errors stay isolated."""
    from gateway.runtime.http_accounting import (
        apply_usage_to_log_entry,
        usage_provenance_fields,
    )
    from gateway.runtime.http_guards import (
        _terminal_event_present,
        _upstream_body_finished,
    )

    try:
        # Buffered responses never fire the chunk hook, so their body
        # would otherwise count zero upstream bytes. Fill only the gap.
        attempt_bytes = state["attempt_upstream_bytes"]
        if attempt_bytes == 0:
            attempt_bytes = len(bytes(result.body or b""))
            state["upstream_bytes"] += attempt_bytes
        target = getattr(result, "target", None)
        # These are taken only from the validated bound target. Never infer
        # provider/account from display names or request headers.
        from gateway.observability.logentry import bounded_log_field
        transport_timings = getattr(result, "transport_timings", {})
        if not isinstance(transport_timings, dict):
            transport_timings = {}
        def safe_ms(name):
            value = transport_timings.get(name)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return max(0.0, min(float(value), 86_400_000.0))
            return None
        transport_reused = transport_timings.get("connection_reused")
        if not isinstance(transport_reused, bool):
            transport_reused = None
        first_output_ms = state.get("first_answer_or_tool_latency_ms")
        first_commit_ms = state.get("first_downstream_commit_latency_ms")
        output_to_commit_ms = _elapsed_ms_between(
            first_output_ms, first_commit_ms)
        first_reasoning_ms = state.get("first_reasoning_latency_ms")
        reasoning_to_output_ms = _elapsed_ms_between(
            first_reasoning_ms, first_output_ms)
        first_chunk_at = state.get("first_upstream_chunk_monotonic")
        last_chunk_at = state.get("last_stream_chunk_monotonic")
        body_stream_ms = None
        if (isinstance(first_chunk_at, (int, float))
                and not isinstance(first_chunk_at, bool)
                and isinstance(last_chunk_at, (int, float))
                and not isinstance(last_chunk_at, bool)):
            body_stream_ms = max(
                0.0, float(last_chunk_at) - float(first_chunk_at)) * 1000
        downstream_write_count = max(
            0, int(state.get("downstream_write_count", 0) or 0))
        downstream_write_bytes = max(
            0, int(state.get("downstream_write_attempt_bytes", 0) or 0))
        downstream_write_span_ms = None
        first_downstream_write = state.get(
            "downstream_first_write_monotonic")
        last_downstream_write = state.get("downstream_last_write_monotonic")
        if (downstream_write_count > 1
                and isinstance(first_downstream_write, (int, float))
                and isinstance(last_downstream_write, (int, float))):
            downstream_write_span_ms = max(
                0.0, float(last_downstream_write)
                - float(first_downstream_write)) * 1000
        downstream_write_bytes_per_attempt = (
            downstream_write_bytes / downstream_write_count
            if downstream_write_count else None)
        downstream_write_attempts_per_second = (
            downstream_write_count
            / (downstream_write_span_ms / 1000.0)
            if downstream_write_span_ms and downstream_write_span_ms > 0
            else None)
        attempt_started = state.get("attempt_started_monotonic")
        disconnect_detected = state.get(
            "downstream_disconnect_detected_monotonic")
        disconnect_detected_after_attempt_ms = None
        disconnect_to_attempt_result_ms = None
        if (isinstance(attempt_started, (int, float))
                and not isinstance(attempt_started, bool)
                and isinstance(disconnect_detected, (int, float))
                and not isinstance(disconnect_detected, bool)):
            disconnect_detected_after_attempt_ms = max(
                0.0, float(disconnect_detected) - float(attempt_started)
            ) * 1000
            disconnect_to_attempt_result_ms = max(
                0.0, time.monotonic() - float(disconnect_detected)) * 1000
        wait_poll_mode = state.get("upstream_wait_poll_mode", "unknown")
        if wait_poll_mode not in {
                "unknown", "disabled", "socket_unavailable", "selectable",
                "select_failed"}:
            wait_poll_mode = "unknown"
        execution_outcome = getattr(
            getattr(result, "evidence", None), "value", "unknown")
        if execution_outcome not in {
                "not_sent", "not_executed", "executed", "unknown"}:
            execution_outcome = "unknown"
        record: dict[str, Any] = {
            "attempt": attempt_number,
            "request_id": attempt_id,
            "execution_outcome": execution_outcome,
            "environment": bounded_log_field(str(environment or "")),
            "provider": bounded_log_field(str(
                getattr(target, "provider", "") or "")),
            "account": bounded_log_field(str(
                getattr(target, "account", "") or "")),
            # `credential_id` on RequestLogEntry is the inbound client-auth
            # fingerprint. Preserve the outbound provider identity under
            # separate, already-opaque names; never fall back across them.
            "upstream_credential_mode": str(getattr(
                log_entry, "upstream_credential_mode", "") or ""),
            "upstream_credential_reference": str(getattr(
                log_entry, "upstream_credential_reference", "") or ""),
            "upstream_credential_version_reference": str(getattr(
                log_entry, "upstream_credential_version_reference", "") or ""),
            "upstream_credential_fingerprint": str(getattr(
                log_entry, "upstream_credential_fingerprint", "") or ""),
            "resolved_model": bounded_log_field(str(
                getattr(log_entry, "resolved_model", "") or "")),
            "served_model": bounded_log_field(str(
                getattr(log_entry, "served_model", "") or "")),
            "affinity_action": bounded_log_field(str(
                getattr(log_entry, "affinity_action", "") or "")),
            "affinity_detail": bounded_log_field(str(
                getattr(log_entry, "affinity_detail", "") or "")),
            "served_provider": bounded_log_field(str(
                getattr(log_entry, "served_provider", "") or "")),
            "served_endpoint_id": bounded_log_field(str(
                getattr(log_entry, "served_endpoint_id", "") or "")),
            "upstream_status": int(result.status or 0),
            "upstream_bytes": attempt_bytes,
            "upstream_service_ms": service_seconds * 1000,
            "header_latency_ms": float(
                state.get("header_latency_ms", 0.0) or 0.0),
            "first_event_latency_ms": float(
                state.get("first_event_latency_ms", 0.0) or 0.0),
            "first_upstream_byte_latency_ms": state.get(
                "first_upstream_byte_latency_ms"),
            "first_reasoning_latency_ms": state.get(
                "first_reasoning_latency_ms"),
            "first_answer_or_tool_latency_ms": state.get(
                "first_answer_or_tool_latency_ms"),
            "reasoning_to_answer_or_tool_ms": reasoning_to_output_ms,
            "first_downstream_commit_latency_ms": state.get(
                "first_downstream_commit_latency_ms"),
            "semantic_output_to_commit_ms": output_to_commit_ms,
            "precommit_hold_ms": state.get("precommit_hold_ms"),
            "gateway_parse_cpu_ms": float(
                state.get("gateway_parse_cpu_ms", 0.0) or 0.0),
            "downstream_write_block_ms": float(
                state.get("downstream_write_block_ms", 0.0) or 0.0),
            "downstream_write_count": downstream_write_count,
            "downstream_write_attempt_bytes": downstream_write_bytes,
            "downstream_write_bytes_per_attempt": (
                downstream_write_bytes_per_attempt),
            "downstream_write_attempt_span_ms": downstream_write_span_ms,
            "downstream_write_attempts_per_second": (
                downstream_write_attempts_per_second),
            "retry_delay_ms": float(
                state.get("retry_delay_ms", 0.0) or 0.0),
            "transport_connect_setup_ms": safe_ms("connect_setup_ms"),
            "transport_request_write_ms": safe_ms("request_write_ms"),
            "transport_response_headers_wait_ms": safe_ms(
                "response_headers_wait_ms"),
            "transport_connection_reused": transport_reused,
            "latency_classification": _latency_classification(
                upstream_ms=max(0.0, service_seconds * 1000),
                header_ms=float(state.get("header_latency_ms", 0.0) or 0.0),
                first_byte_ms=state.get("first_upstream_byte_latency_ms"),
                precommit_ms=state.get("precommit_hold_ms"),
                parse_cpu_ms=float(
                    state.get("gateway_parse_cpu_ms", 0.0) or 0.0),
                write_block_ms=float(
                    state.get("downstream_write_block_ms", 0.0) or 0.0),
                admission_wait_ms=float(
                    getattr(log_entry, "admission_wait_ms", 0.0) or 0.0),
                retry_delay_ms=float(
                    state.get("retry_delay_ms", 0.0) or 0.0),
                first_output_ms=state.get(
                    "first_answer_or_tool_latency_ms"),
                connect_setup_ms=safe_ms("connect_setup_ms"),
                request_write_ms=safe_ms("request_write_ms"),
                response_headers_wait_ms=safe_ms(
                    "response_headers_wait_ms"),
            ),
            "stream_chunk_count": int(
                state.get("stream_chunk_count", 0) or 0),
            "upstream_wait_poll_mode": wait_poll_mode,
            "upstream_wait_poll_count": max(
                0, int(state.get("upstream_wait_poll_count", 0) or 0)),
            "downstream_disconnect_detected_by_wait_poll": bool(
                state.get("downstream_disconnect_detected_by_wait_poll")),
            "downstream_disconnect_probe_failed": bool(
                state.get("downstream_disconnect_probe_failed")),
            "downstream_disconnect_detected_after_attempt_ms": (
                disconnect_detected_after_attempt_ms),
            "disconnect_to_attempt_result_ms": (
                disconnect_to_attempt_result_ms),
            "upstream_body_stream_ms": body_stream_ms,
            "reported_output_tokens_per_stream_second": None,
            "max_upstream_chunk_gap_ms": state.get(
                "max_upstream_chunk_gap_ms"),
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
                identity_metadata.get("upstream_request_id", "")),
            "route_disable_generation": int(
                getattr(result, "route_disable_generation", 0) or 0),
        }
        diagnostic = getattr(result, "transport_diagnostic", None)
        if isinstance(diagnostic, dict):
            # Revalidate adapter data before persistence: custom adapters
            # must not write arbitrary exception details into request logs.
            phase = str(diagnostic.get("phase", "unknown"))
            if phase not in {
                    "connect_tls", "request_write", "response_headers",
                    "mid_body", "unknown"}:
                phase = "unknown"
            category = str(diagnostic.get("category", "unknown"))
            if category not in {
                    "dns", "refused", "timeout", "tls",
                    "transport_reset", "http_protocol", "unknown"}:
                category = "unknown"
            record["transport_diagnostic"] = {
                "phase": phase,
                "category": category,
                "reused": bool(diagnostic.get("reused", False)),
            }
            record["transport_failure_phase"] = phase
            if category == "timeout":
                log_entry.timeout_phase = phase
        usage_fields = usage_provenance_fields(result)
        record["reported_output_tokens_per_stream_second"] = (
            _reported_output_stream_rate(usage_fields, body_stream_ms))
        record.update(usage_fields)
        try:
            verdict = getattr(result, "guard_verdict", None)
            if verdict is not None:
                record["stub_reason"] = str(
                    getattr(verdict, "stub_reason", "") or "")
                record["guard_disposition"] = str(
                    getattr(verdict, "disposition", "") or "")
                record["guard_detector"] = str(
                    getattr(verdict, "detector", "") or "")
                record["guard_fingerprint"] = str(
                    getattr(verdict, "fingerprint", "") or "")
        except Exception:
            pass
        apply_usage_to_log_entry(log_entry, result)
        log_entry.physical_attempts.append(record)
        log_entry.physical_attempt_count = len(log_entry.physical_attempts)
    except Exception:
        # Attempt evidence cannot rewrite the upstream result or block
        # delivery. This preserves the existing telemetry isolation rule.
        pass
