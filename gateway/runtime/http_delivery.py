"""Downstream response delivery and terminal outcome handling."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class AttemptDeliverySession:
    """Per-attempt delivery owner composed from the owning subsystems."""

    observer: Any
    wire_writer: Any
    precommit: Any
    usage: Any
    intent: Any
    redactor: Any
    state: Any
    views: Any
    wants_stream: bool
    # Captured from the request's pinned route context, never ambient config.
    environment: str = ""

    @property
    def log_entry(self) -> Any:
        return self.usage.log_entry


def deliver_attempt_response(context: AttemptDeliverySession, *, attempt_id: str,
                             attempt_number: int, result: Any) -> Any:
    from gateway.runtime.http_guards import (
        _observe,
    )

    H = context.wire_writer.handler
    observer = context.observer
    precommit = context.precommit
    log_entry = context.log_entry
    redactor = context.redactor
    state = context.state
    views = context.views
    wants_stream = context.wants_stream
    state["attempt_no"] = attempt_number
    from gateway.runtime.http_delivery_precommit import (
        settle_precommit_result,
    )
    result = settle_precommit_result(context, result)
    # A wire-level frame breach dropped delivered bytes: force the
    # truthful terminal-incomplete protocol-violation outcome here so
    # upstream observation, attempt recording, and the coordinator all
    # see it (never a clean completion, never a client-disconnect
    # misattribution). No-op when no breach occurred.
    from gateway.runtime.http_wire_delivery import amend_wire_frame_breach
    result = amend_wire_frame_breach(state, result)
    service_seconds = float(
        state.get("attempt_service_seconds", 0.0) or 0.0)
    # Upstream completion is observed first: a failed attempt
    # delivers nothing, so its terminal telemetry is final now. A
    # successful attempt claims nothing yet -- the delivery
    # observation below runs only after the bytes actually land.
    upstream_ok = observer.observe_upstream_completion(attempt_id, result)
    observer.controller_reports(result)
    identity_metadata = observer.propagate_upstream_identity(result)
    status = int(result.status or 0)
    # Attempt evidence has a single persistence owner. The call remains
    # between upstream observation and any downstream relay.
    from gateway.runtime.http_attempt_record import record_delivery_attempt
    record_delivery_attempt(
        state=state,
        log_entry=log_entry,
        result=result,
        attempt_id=attempt_id,
        attempt_number=attempt_number,
        service_seconds=service_seconds,
        identity_metadata=identity_metadata,
        environment=context.environment,
    )
    try:
        _status = int(getattr(result, "status", 0) or 0)
        if (
            200 <= _status < 300
            and getattr(result, "error", None) is None
            and not getattr(result, "terminal_incomplete", False)
        ):
            _actual = getattr(log_entry, "actual_input_tokens", 0) or 0
            _raw = getattr(log_entry, "raw_estimated_input_tokens", 0) or 0
            _model = str(
                getattr(log_entry, "resolved_model", "") or ""
            ).strip()
            if _actual > 0 and _raw > 0 and _model:
                controller = (
                    context.usage.controller
                    if context.usage.controller is not None else H._ctl())
                controller.record_token_usage(
                    _model, int(_raw), int(_actual))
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
        context.wire_writer.relay_buffered(
            status, bytes(result.body or b""))
    if views is not None and state["stream_view_id"]:
        _observe(
            views.record_stream_closed, state["stream_view_id"])
        state["stream_view_id"] = ""
    tail = redactor.flush()
    # Flush the tool-name translator if present. The redactor's retained tail
    # is LATER in the stream than any frame the tool-name translator is still
    # holding, so it must be fed through that translator first; flushing the
    # carry before it would reorder bytes on the wire.
    get_translator = getattr(state, "tool_name_stream_translator", None)
    if callable(get_translator):
        stream_translator = get_translator()
    else:
        stream_translator = state.get("_tool_name_stream_translator")
    if stream_translator is not None:
        lead = stream_translator.feed(tail) if tail else b""
        tail = (lead or b"") + stream_translator.flush()
    if tail and state["headers_sent"]:
        context.wire_writer.write_stream_bytes(tail)
    # Any bytes left here never formed a complete SSE event (including
    # bytes after an upstream terminal marker). Drop them before the
    # request settles; a partial event is not valid downstream data.
    pending = state.get("sse_wire_pending")
    if isinstance(pending, bytearray):
        pending.clear()
    if upstream_ok:
        observer.observe_delivery_completion(attempt_id, result)
    from gateway.runtime.http_stream_diagnostics import (
        record_stream_diagnostics,
    )
    record_stream_diagnostics(
        state=state, log_entry=log_entry, result=result)
    return result
