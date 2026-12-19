"""HTTP downstream writes for buffered bodies and truncated SSE streams."""
from __future__ import annotations

import time
import socket
from dataclasses import dataclass
from typing import Any

from gateway.security.secrets import redact_bytes, redact_header_values
from gateway.transport import _iter_bytes
from gateway.streaming_sse import _find_sse_boundary


UPSTREAM_STREAM_INTERRUPTED_EVENT = (
    b"event: error\ndata: "
    b'{"error":{"message":"upstream_stream_interrupted",'
    b'"type":"server_error","code":"upstream_stream_interrupted"}}\n\n'
)


DEFAULT_WIRE_EVENT_CAP_BYTES = 1024 * 1024


def wire_event_cap_bytes(handler: Any, config: Any = None) -> int:
    """Bound for the wire-level pending SSE frame, in bytes."""
    try:
        selected_config = (config if config is not None else
                           getattr(handler, "config", None))
        configured = getattr(selected_config, "max_sse_event_size", None)
        if configured is None or isinstance(configured, bool):
            return DEFAULT_WIRE_EVENT_CAP_BYTES
        cap = int(configured)
        if cap > 0:
            return cap
    except Exception:
        pass
    return DEFAULT_WIRE_EVENT_CAP_BYTES


def amend_wire_frame_breach(state: Any, result: Any) -> Any:
    """Amend a result whose wire path dropped an oversized SSE frame."""
    if not state.get("sse_wire_frame_too_large"):
        return result
    if result is None or not isinstance(state, dict):
        return result
    try:
        import dataclasses as _dataclasses
        from gateway.providers.base import (
            ProviderError, ProviderErrorKind,
        )
        from gateway.transport import OutcomeEvidence
        cap = int(state.get("sse_wire_frame_cap_bytes")
                  or DEFAULT_WIRE_EVENT_CAP_BYTES)
        return _dataclasses.replace(
            result,
            error=ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message=("upstream SSE event exceeded %d bytes; "
                         "incomplete frame discarded") % (cap,),
                status=int(getattr(result, "status", 0) or 0),
            ),
            terminal_incomplete=True,
            evidence=OutcomeEvidence.UNKNOWN,
        )
    except Exception:
        return result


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
    config: Any = None
    controller: Any = None
    terminal_policy: Any = None
    route_adapter: Any = None
    route_adapter_pinned: bool = False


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
            context.route_model, state["attempt_no"],
            request_id=context.request_id,
            controller=context.controller))
        redacted = redact_header_values(
            filtered, context.downstream_secrets)
        handler.send_response(status)
        for key, value in redacted.items():
            handler.send_header(key, str(value))
        handler.end_headers()
        committed_at = time.monotonic()
        record_commit = getattr(
            state, "record_downstream_header_commit", None)
        stream_view_id = (
            "%s-s%d" % (context.request_id, state["attempt_no"])
            if context.views is not None else None)
        if callable(record_commit):
            record_commit(committed_at, stream_view_id=stream_view_id)
        else:
            # Direct fixtures still pass a plain dict with the legacy shape.
            state["headers_sent"] = True
            state["header_committed"] = True
            started = float(
                state.get("attempt_started_monotonic", 0.0) or 0.0)
            if started:
                state["first_downstream_commit_latency_ms"] = max(
                    0.0, committed_at - started) * 1000
            first_byte = state.get("first_upstream_byte_monotonic")
            if first_byte is not None:
                state["precommit_hold_ms"] = max(
                    0.0, committed_at - float(first_byte)) * 1000
        if context.views is not None:
            if not callable(record_commit):
                state["stream_view_id"] = stream_view_id
            context.observe(
                context.views.record_stream_opened, state["stream_view_id"],
                context.client, context.environment)

    def _write_with_timeout(self, raw: bytes) -> None:
        """Write and flush one chunk under a bounded socket timeout."""
        handler = self.handler
        state = self.context.state
        started_at = time.perf_counter()
        state["downstream_write_count"] = int(
            state.get("downstream_write_count", 0) or 0) + 1
        state["downstream_write_attempt_bytes"] = int(
            state.get("downstream_write_attempt_bytes", 0) or 0) + len(raw)
        if state.get("downstream_first_write_monotonic") is None:
            state["downstream_first_write_monotonic"] = started_at
        connection = getattr(handler, "connection", None)
        gettimeout = getattr(connection, "gettimeout", None)
        settimeout = getattr(connection, "settimeout", None)
        previous = None
        bounded = callable(gettimeout) and callable(settimeout)
        if bounded:
            previous = gettimeout()
            config = (self.context.config if self.context.config is not None
                      else getattr(handler, "config", None))
            timeout = max(0.01, float(getattr(
                config, "downstream_write_timeout", 30.0) or 30.0))
            settimeout(timeout)
        try:
            handler.wfile.write(raw)
            flush = getattr(handler.wfile, "flush", None)
            if callable(flush):
                flush()
        finally:
            ended_at = time.perf_counter()
            state["downstream_last_write_monotonic"] = ended_at
            state["downstream_write_block_ms"] = float(
                state.get("downstream_write_block_ms", 0.0) or 0.0) + max(
                    0.0, ended_at - started_at) * 1000
            if bounded:
                try:
                    settimeout(previous)
                except Exception:
                    # The response path is already settling. A failed
                    # timeout restore must not mask a write outcome.
                    pass

    def write_stream_bytes(self, raw: bytes) -> bool:
        """Write already-redacted streaming bytes and account wire truth."""
        if not raw:
            return True
        context = self.context
        handler = context.handler
        state = context.state
        if state.get("upstream_is_sse"):
            # Preserve SSE event boundaries across transport read chunks.
            # If the upstream resets halfway through a frame, that
            # incomplete tail must not be written directly before the
            # gateway's terminal interruption event.
            pending = state.get("sse_wire_pending")
            if not isinstance(pending, bytearray):
                pending = bytearray(pending or b"")
                state["sse_wire_pending"] = pending
            pending.extend(raw)
            wire_cap = wire_event_cap_bytes(handler, context.config)
            try:
                state["sse_wire_frame_cap_bytes"] = int(wire_cap)
            except Exception:
                pass
            if len(pending) > wire_cap:
                # Post-commit error semantics for an oversized or
                # unterminated wire frame: the incomplete frame is
                # discarded (never relayed, never concatenated with the
                # gateway interruption marker), the stream fails
                # truthfully as incomplete/uncertain via the False
                # return (the pump cancels the upstream and settlement
                # appends exactly one interruption terminal; no [DONE]
                # is fabricated and clean completion is never claimed),
                # and the pending buffer is provably bounded: it is
                # empty after this call.
                try:
                    reason = ("upstream SSE event exceeded %d bytes; "
                              "incomplete frame discarded") % (wire_cap,)
                    state["sse_wire_frame_too_large"] = reason
                except Exception:
                    state["sse_wire_frame_too_large"] = "wire_frame_too_large"
                state["write_failed"] = True
                pending.clear()
                state["sse_wire_scan_from"] = 0
                return False
            complete = bytearray()
            try:
                scan_from = max(0, min(
                    int(state.get("sse_wire_scan_from", 0) or 0),
                    len(pending)))
            except (TypeError, ValueError):
                scan_from = 0
            consumed = 0
            while scan_from < len(pending):
                found = _find_sse_boundary(pending, scan_from)
                if found is None:
                    # A blank-line delimiter is at most four bytes. Keep
                    # that overlap so CR/LF/CRLF separators split across
                    # calls are found without rescanning the whole frame.
                    state["sse_wire_scan_from"] = max(
                        consumed, len(pending) - 4)
                    break
                boundary, separator_size = found
                end = boundary + separator_size
                complete.extend(memoryview(pending)[consumed:end])
                consumed = end
                scan_from = end
            if consumed:
                del pending[:consumed]
                state["sse_wire_scan_from"] = max(0, len(pending) - 4)
            elif not pending:
                state["sse_wire_scan_from"] = 0
            if not complete:
                return True
            raw = bytes(complete)
        try:
            self._write_with_timeout(raw)
        except OSError as exc:
            # Any OS-level write failure is a transport failure: contain
            # it exactly like the listed disconnect errors (fail the
            # wire, cancel the upstream via the False return) instead
            # of letting an unlisted errno/SSL failure escape the wire
            # layer as an unexpected exception.
            state["write_failed"] = True
            state["downstream_disconnected"] = not isinstance(
                exc, (socket.timeout, TimeoutError))
            return False
        size = len(raw)
        state["bytes_relayed"] += size
        state["bytes_committed"] += size
        state["streamed_raw"] = True
        try:
            if handler._client_is_disconnected():
                state["downstream_disconnected"] = True
                return False
        except Exception:
            # Match ProxyTransportMixin's fail-closed probe contract: a
            # broken disconnect probe means the downstream is unusable.
            state["downstream_disconnected"] = True
            return False
        return True

    def write_interruption_marker(self) -> bool:
        """Write the terminal marker for a truncated committed SSE stream."""
        context = self.context
        handler = context.handler
        state = context.state
        pending = state.get("sse_wire_pending")
        if isinstance(pending, bytearray):
            pending.clear()
        try:
            self._write_with_timeout(UPSTREAM_STREAM_INTERRUPTED_EVENT)
        except OSError as exc:
            state["write_failed"] = True
            state["downstream_disconnected"] = not isinstance(
                exc, (socket.timeout, TimeoutError))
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
    try:
        upstream_status = int(state.get("headers_status", 0) or 0)
    except (TypeError, ValueError):
        upstream_status = 0
    if not 200 <= upstream_status < 300:
        # Provider error headers are untrusted diagnostics. Keep only a
        # bounded numeric Retry-After; arbitrary header names can echo keys.
        retry_after = ""
        for name, value in (state.get("headers") or {}).items():
            if str(name).strip().lower() != "retry-after":
                continue
            candidate = str(value).strip()
            if candidate.isdigit() and len(candidate) <= 10:
                retry_after = candidate
            break
        state["headers"] = {"Content-Type": "application/json"}
        if retry_after:
            state["headers"]["Retry-After"] = retry_after
    if not context.downstream_may_emit_status(state):
        H.close_connection = True
        return
    redacted = redact_bytes(raw, context.downstream_secrets)
    # Apply tool-name translation after secret redaction
    from gateway.runtime.http_adapter_binding import route_adapter_for_context
    adapter = route_adapter_for_context(context)
    if adapter is not None:
        get_translator = getattr(adapter, "current_tool_name_translator", None)
        translator = get_translator() if callable(get_translator) else None
        if translator is not None:
            from gateway.providers.tool_name_buffered import translate_buffered_body
            redacted = translate_buffered_body(redacted, translator)
    filtered = {
        key: value for key, value in state["headers"].items()
        if key.lower() not in (
            "set-cookie", "set-cookie2", "content-length",
            "transfer-encoding", "connection")
    }
    filtered.update(H._gateway_response_headers(
        context.route_model, state["attempt_no"],
        request_id=context.request_id,
        controller=context.controller))
    redacted_headers = redact_header_values(
        filtered, context.downstream_secrets)
    metrics, stream_error, client_gone = H._send_stream_response(
        status, redacted_headers, _iter_bytes(redacted),
        terminal_policy=context.terminal_policy)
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
