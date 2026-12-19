"""Reset per-attempt header and precommit state before body delivery."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from gateway.runtime.coordinator_support import physical_attempt_id
from gateway.runtime.http_precommit import (
    PRECOMMIT_HOLD_GRACE_S, PRECOMMIT_WINDOW_BYTES, PrecommitGate,
)


@dataclass(frozen=True)
class HeaderPhaseContext:
    state: Any
    views: Any
    environment: str
    request_id: str
    observe: Any
    hold_grace_seconds: float = PRECOMMIT_HOLD_GRACE_S
    window_bytes: int = PRECOMMIT_WINDOW_BYTES
    max_uncommitted_seconds: Any = None


def report_attempt_headers(context: HeaderPhaseContext, status: int,
                           headers: Any) -> None:
    state = context.state
    views = context.views
    env = context.environment
    request_id = context.request_id
    _observe = context.observe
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
    state["first_event_latency_ms"] = 0.0
    state["first_upstream_byte_latency_ms"] = 0.0
    state["first_reasoning_latency_ms"] = None
    state["first_answer_or_tool_latency_ms"] = None
    state["first_downstream_commit_latency_ms"] = None
    state["precommit_hold_ms"] = None
    state["first_upstream_byte_monotonic"] = None
    state["first_upstream_chunk_monotonic"] = None
    state["last_stream_chunk_monotonic"] = None
    state["max_upstream_chunk_gap_ms"] = None
    state["gateway_parse_cpu_ms"] = 0.0
    state["downstream_write_block_ms"] = 0.0
    state["downstream_write_count"] = 0
    state["downstream_write_attempt_bytes"] = 0
    state["downstream_first_write_monotonic"] = None
    state["downstream_last_write_monotonic"] = None
    # A new physical attempt re-arms the precommit window: held
    # bytes from a previous attempt must never leak into this
    # one's gate (and a previous verdict stays on its own
    # attempt record, never on this one).
    state["upstream_is_sse"] = any(
        str(key).lower() == "content-type"
        and "text/event-stream" in str(value).lower()
        for key, value in state["headers"].items())
    state["sse_wire_pending"] = bytearray()
    state["sse_wire_scan_from"] = 0
    state["precommit_held"] = bytearray()
    state["precommit_scanned_frames"] = None
    state["precommit_scan_terminal"] = None
    state["precommit_scan_progress"] = False
    # The streaming tool-name translator owns a per-stream carry buffer: a
    # retry must never reuse a prior attempt's translator (its buffer holds
    # bytes from a stream that never reached this client).
    reset_translator = getattr(state, "set_tool_name_stream_translator", None)
    if callable(reset_translator):
        reset_translator(None)
    else:
        state["_tool_name_stream_translator"] = None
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
            window=int(state.get("precommit_window") or context.window_bytes),
            generation=new_generation,
            grace_s=context.hold_grace_seconds,
            max_uncommitted_seconds=context.max_uncommitted_seconds)
    except Exception:
        state["precommit_gate"] = None
    # The request state and gate expose one append-only held window. The
    # gate lock owns mutations; snapshots are made only at commit/settle.
    if state.get("precommit_gate") is not None:
        state["precommit_held"] = state["precommit_gate"].buffer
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

