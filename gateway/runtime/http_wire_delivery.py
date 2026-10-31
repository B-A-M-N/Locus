"""HTTP downstream writes for buffered bodies and truncated SSE streams."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from gateway.security.secrets import redact_bytes, redact_header_values
from gateway.transport import _iter_bytes


UPSTREAM_STREAM_INTERRUPTED_EVENT = (
    b"event: error\ndata: "
    b'{"error":{"message":"upstream_stream_interrupted",'
    b'"type":"server_error","code":"upstream_stream_interrupted"}}\n\n'
)


@dataclass
class HTTPWireContext:
    handler: Any
    state: Any
    downstream_secrets: Any
    route_model: str
    request_id: str
    client: str
    environment: str
    views: Any
    observe: Any
    downstream_may_emit_status: Any
    log_entry: Any


class HTTPWireWriter:
    """Wire owner used by one attempt-delivery session."""

    def __init__(self, context: HTTPWireContext) -> None:
        self.context = context

    @property
    def handler(self) -> Any:
        return self.context.handler

    def relay_buffered(self, status: int, raw: bytes) -> None:
        relay_buffered_response(self.context, status, raw)

    def send_stream_headers(self, status: int) -> None:
        """Commit one streaming status and its filtered, redacted headers."""
        context = self.context
        handler = context.handler
        state = context.state
        if not context.downstream_may_emit_status(state):
            return
        filtered = {
            key: value for key, value in state["headers"].items()
            if key.lower() not in (
                "set-cookie", "set-cookie2", "content-length",
                "transfer-encoding", "connection")
        }
        filtered.update(handler._gateway_response_headers(
            context.route_model, state["attempt_no"]))
        redacted = redact_header_values(
            filtered, context.downstream_secrets)
        handler.send_response(status)
        for key, value in redacted.items():
            handler.send_header(key, str(value))
        handler.end_headers()
        state["headers_sent"] = True
        state["header_committed"] = True
        committed_at = time.monotonic()
        started = float(state.get("attempt_started_monotonic", 0.0) or 0.0)
        if started:
            state["first_downstream_commit_latency_ms"] = max(
                0.0, committed_at - started) * 1000
        first_byte = state.get("first_upstream_byte_monotonic")
        if first_byte is not None:
            state["precommit_hold_ms"] = max(
                0.0, committed_at - float(first_byte)) * 1000
        if context.views is not None:
            state["stream_view_id"] = "%s-s%d" % (
                context.request_id, state["attempt_no"])
            context.observe(
                context.views.record_stream_opened, state["stream_view_id"],
                context.client, context.environment)

    def write_stream_bytes(self, raw: bytes) -> bool:
        """Write already-redacted streaming bytes and account wire truth."""
        if not raw:
            return True
        context = self.context
        handler = context.handler
        state = context.state
        write_started = time.perf_counter()
        try:
            handler.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            state["write_failed"] = True
            state["downstream_disconnected"] = True
            return False
        finally:
            state["downstream_write_block_ms"] = float(
                state.get("downstream_write_block_ms", 0.0) or 0.0) + max(
                    0.0, time.perf_counter() - write_started) * 1000
        size = len(raw)
        state["bytes_relayed"] += size
        state["bytes_committed"] += size
        state["streamed_raw"] = True
        try:
            if handler._client_is_disconnected():
                state["downstream_disconnected"] = True
                return False
        except Exception:
            pass
        return True

    def write_interruption_marker(self) -> bool:
        """Write the terminal marker for a truncated committed SSE stream."""
        context = self.context
        handler = context.handler
        state = context.state
        try:
            handler.wfile.write(UPSTREAM_STREAM_INTERRUPTED_EVENT)
            handler.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            state["write_failed"] = True
            state["downstream_disconnected"] = True
            return False
        size = len(UPSTREAM_STREAM_INTERRUPTED_EVENT)
        state["bytes_relayed"] += size
        state["bytes_committed"] += size
        return True


def relay_buffered_response(context: HTTPWireContext, status: int,
                            raw: bytes) -> None:
    """Send one redacted buffered response and update wire-commit state."""
    H = context.handler
    state = context.state
    if not context.downstream_may_emit_status(state):
        H.close_connection = True
        return
    redacted = redact_bytes(raw, context.downstream_secrets)
    filtered = {
        key: value for key, value in state["headers"].items()
        if key.lower() not in (
            "set-cookie", "set-cookie2", "content-length",
            "transfer-encoding", "connection")
    }
    filtered.update(H._gateway_response_headers(
        context.route_model, state["attempt_no"]))
    redacted_headers = redact_header_values(
        filtered, context.downstream_secrets)
    metrics, stream_error, client_gone = H._send_stream_response(
        status, redacted_headers, _iter_bytes(redacted))
    if stream_error is not None and not metrics.get("headers_committed"):
        raise stream_error
    if stream_error is not None:
        state["write_failed"] = True
    bytes_sent = int(metrics.get("bytes_sent", 0) or 0)
    state["bytes_relayed"] += bytes_sent
    state["bytes_committed"] += bytes_sent
    if client_gone or metrics.get("cancellation_cause") == "client_disconnected":
        context.log_entry.cancellation_cause = "client_disconnected"
        context.log_entry.downstream_outcome = "disconnected"
        state["downstream_disconnected"] = True
    state["headers_sent"] = bool(metrics.get("headers_committed", False))
    if state["headers_sent"]:
        state["header_committed"] = True
    if context.views is not None:
        if not state["stream_view_id"]:
            state["stream_view_id"] = "%s-s%d" % (
                context.request_id, state["attempt_no"])
            context.observe(
                context.views.record_stream_opened,
                state["stream_view_id"], context.client, context.environment)
        context.observe(
            context.views.record_stream_closed, state["stream_view_id"])


def append_sse_truncation_marker(
    *,
    wire_writer: HTTPWireWriter,
    state: Any,
    result: Any,
    wants_stream: bool,
    response_is_sse: Any,
) -> bool:
    """Append the interruption event only to a committed truncated stream."""
    truncated = (
        result is not None
        and (getattr(result, "terminal_incomplete", False)
             or getattr(result, "error", None) is not None)
        and not any(
            getattr(event, "error", None) is not None
            for event in (getattr(result, "events", None) or ())))
    if not ((wants_stream or (result is not None and response_is_sse(result)))
            and truncated):
        return False
    return wire_writer.write_interruption_marker()
