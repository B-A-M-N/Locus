"""Capture the final bounded diagnostic snapshot for one HTTP attempt."""
from __future__ import annotations

import time
from typing import Any

from gateway.runtime.http_guards import (
    _terminal_event_present,
    _upstream_body_finished,
)


def record_stream_diagnostics(*, state: Any, log_entry: Any,
                              result: Any) -> None:
    """Persist stream health facts without retaining provider payloads."""
    log_entry.upstream_service_ms = float(
        state.get("attempt_service_seconds", 0.0) or 0.0) * 1000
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
        "upstream_bytes": int(
            state.get("attempt_upstream_bytes", 0) or 0),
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
    # Store only whether a valid response start was observed, never the
    # provider's response ID or event payload.
    log_entry.stream_diagnostics["response_start_validated"] = bool(
        getattr(evidence, "responses_started", False))
    last_chunk = float(
        state.get("last_stream_chunk_monotonic", 0.0) or 0.0)
    log_entry.stream_diagnostics["last_chunk_age_ms"] = (
        max(0.0, time.monotonic() - last_chunk) * 1000
        if last_chunk else None)
    gate = state.get("precommit_gate")
    if gate is not None:
        with gate.lock:
            log_entry.stream_diagnostics["gate_transitions"] = list(
                gate.transitions)
            log_entry.stream_diagnostics["gate_policy"] = gate.policy.value
