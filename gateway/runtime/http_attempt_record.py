"""Persist bounded, secret-free evidence for one delivered attempt."""
from __future__ import annotations

from typing import Any


def _latency_classification(*, upstream_ms: float, header_ms: float,
                            first_byte_ms: Any, precommit_ms: Any,
                            parse_cpu_ms: float, write_block_ms: float,
                            admission_wait_ms: float,
                            retry_delay_ms: float) -> str:
    """Classify only latency with a directly measured dominant source."""
    local_precommit = float(precommit_ms or 0.0)
    accounted_gateway = max(0.0, parse_cpu_ms) + max(0.0, write_block_ms)
    if local_precommit >= 1000:
        return "PRECOMMIT_WITHHELD"
    if write_block_ms >= 1000 and write_block_ms >= upstream_ms * 0.25:
        return "DOWNSTREAM_BACKPRESSURE"
    if parse_cpu_ms >= 100 and parse_cpu_ms >= upstream_ms * 0.25:
        return "GATEWAY_PARSE_SLOW"
    if (admission_wait_ms >= 1000
            and admission_wait_ms >= max(upstream_ms, 0.0)):
        return "ADMISSION_WAIT"
    if (retry_delay_ms >= 1000
            and retry_delay_ms >= max(upstream_ms, admission_wait_ms)):
        return "RETRY_DELAY"
    upstream_residual = max(
        0.0, upstream_ms - local_precommit - accounted_gateway)
    if (upstream_residual >= 1000
            and max(header_ms, float(first_byte_ms or 0.0)) >= 1000):
        return "UPSTREAM_SLOW"
    # Retry delay lacks a measured elapsed interval at this boundary. Don't
    # infer it from attempt count; leave it UNKNOWN until measured directly.
    return "UNKNOWN"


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
        record: dict[str, Any] = {
            "attempt": attempt_number,
            "request_id": attempt_id,
            "environment": bounded_log_field(str(environment or "")),
            "provider": bounded_log_field(str(
                getattr(target, "provider", "") or "")),
            "account": bounded_log_field(str(
                getattr(target, "account", "") or "")),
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
            "first_downstream_commit_latency_ms": state.get(
                "first_downstream_commit_latency_ms"),
            "precommit_hold_ms": state.get("precommit_hold_ms"),
            "gateway_parse_cpu_ms": float(
                state.get("gateway_parse_cpu_ms", 0.0) or 0.0),
            "downstream_write_block_ms": float(
                state.get("downstream_write_block_ms", 0.0) or 0.0),
            "retry_delay_ms": float(
                state.get("retry_delay_ms", 0.0) or 0.0),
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
            ),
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
                    "connect_tls", "response_headers", "mid_body",
                    "unknown"}:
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
            if category == "timeout":
                log_entry.timeout_phase = phase
        record.update(usage_provenance_fields(result))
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
