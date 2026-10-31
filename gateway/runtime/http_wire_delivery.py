"""HTTP downstream writes for buffered bodies and truncated SSE streams."""
from __future__ import annotations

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
    handler: Any,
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
    try:
        handler.wfile.write(UPSTREAM_STREAM_INTERRUPTED_EVENT)
        handler.wfile.flush()
        state["bytes_relayed"] += len(UPSTREAM_STREAM_INTERRUPTED_EVENT)
        state["bytes_committed"] += len(UPSTREAM_STREAM_INTERRUPTED_EVENT)
        return True
    except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
        state["write_failed"] = True
        state["downstream_disconnected"] = True
        return False
