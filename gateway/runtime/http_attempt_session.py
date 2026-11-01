"""Request-scoped HTTP attempt state and callback assembly."""

from __future__ import annotations

import functools
import threading
from typing import Any

from gateway.providers.execution import execute_attempt
from gateway.runtime.http_accounting import (
    UsageRecordContext,
    record_request_views,
)
from gateway.runtime.http_attempt_headers import (
    HeaderPhaseContext,
    report_attempt_headers,
)
from gateway.runtime.http_delivery import (
    AttemptDeliverySession,
    deliver_attempt_response,
)
from gateway.runtime.http_guards import (
    _gateway_shutdown_set,
    _observe,
)
from gateway.runtime.http_observability import HTTPAttemptObserver
from gateway.runtime.http_precommit import (
    PRECOMMIT_HOLD_GRACE_S,
    PRECOMMIT_WINDOW_BYTES,
    PrecommitContext,
    PrecommitController,
    downstream_may_emit_status,
)
from gateway.runtime.http_streaming import (
    StreamChunkContext,
    record_first_upstream_byte,
    relay_stream_chunk,
)
from gateway.runtime.http_wire_delivery import (
    HTTPWireContext,
    HTTPWireWriter,
)


class HTTPAttemptSession:
    """Own all mutable HTTP state and callbacks for one logical request."""

    def __init__(
        self,
        handler: Any,
        *,
        body: bytes,
        intent: Any,
        route_model: str,
        downstream_secrets: Any,
        request_id: str,
        client: str,
        environment: str,
        log_entry: Any,
        wants_stream: bool,
        hold_grace_seconds: float,
        window_bytes: int,
        max_uncommitted_seconds: Any = None,
    ) -> None:
        # Resolve at request-session construction time so secret-redaction
        # setup faults remain observable at the boundary that owns the hold.
        from gateway.security.secrets import (
            StreamingRedactor,
            redact_header_values,
        )

        self.handler = handler
        self.hold_grace_seconds = hold_grace_seconds
        self.window_bytes = window_bytes
        self.max_uncommitted_seconds = max_uncommitted_seconds
        self.views = getattr(handler, "operational_views", None)
        self.state = {
            "headers_sent": False,
            "headers_status": 0,
            "headers": {},
            "bytes_relayed": 0,
            "upstream_bytes": 0,
            # Per-attempt upstream consumption resets at each attempt's
            # headers; buffered delivery fills it when no chunk hook fired.
            "attempt_upstream_bytes": 0,
            "attempt_started_monotonic": 0.0,
            "proxy_entry_to_first_attempt_start_ms": None,
            "attempt_service_seconds": 0.0,
            "header_latency_ms": 0.0,
            "first_event_latency_ms": 0.0,
            "first_upstream_byte_latency_ms": 0.0,
            "first_reasoning_latency_ms": None,
            "first_answer_or_tool_latency_ms": None,
            "first_downstream_commit_latency_ms": None,
            "precommit_hold_ms": None,
            "first_upstream_byte_monotonic": None,
            "first_upstream_chunk_monotonic": None,
            "last_stream_chunk_monotonic": None,
            "max_upstream_chunk_gap_ms": None,
            "gateway_parse_cpu_ms": 0.0,
            "downstream_write_block_ms": 0.0,
            "downstream_write_count": 0,
            "downstream_write_attempt_bytes": 0,
            "downstream_first_write_monotonic": None,
            "downstream_last_write_monotonic": None,
            "retry_delay_ms": 0.0,
            "stream_chunk_count": 0,
            "stream_view_id": "",
            "attempt_no": 0,
            "retry_after": None,
            # Bound the precommit inspection window. Bytes remain held until
            # terminal/progress evidence releases them or the window fills.
            "upstream_is_sse": False,
            "precommit_held": bytearray(),
            "precommit_released": False,
            "precommit_window": window_bytes,
            "precommit_max_uncommitted_seconds": max_uncommitted_seconds,
            "withheld_guard_verdict": None,
            # Fresh per physical attempt; the coordinator owns fuse history.
            "precommit_evidence": None,
            "precommit_scanned_frames": None,
            "precommit_scan_terminal": None,
            "precommit_scan_progress": False,
            # One-shot stall watchdog and gate transition state.
            "gate_lock": threading.Lock(),
            "precommit_timer": None,
            "precommit_timer_token": 0,
            "precommit_timer_pending": False,
            "precommit_disarmed": False,
            # Explicit wire commitment state; legacy keys remain synced shadows.
            "header_committed": False,
            "bytes_committed": 0,
            "write_failed": False,
            "downstream_disconnected": False,
            "upstream_wait_poll_mode": "unknown",
            "upstream_wait_poll_count": 0,
            "downstream_disconnect_detected_by_wait_poll": False,
            "downstream_disconnect_detected_monotonic": None,
            "downstream_disconnect_probe_failed": False,
        }
        state = self.state
        views = self.views
        redactor = StreamingRedactor(downstream_secrets)

        observer = HTTPAttemptObserver(
            handler=handler, environment=environment, views=views, state=state,
            request_id=request_id, route_model=route_model,
            log_entry=log_entry, client=client, observe=_observe,
        )
        self.observer = observer

        header_phase = HeaderPhaseContext(
            state=state, views=views, environment=environment,
            request_id=request_id, observe=_observe,
            hold_grace_seconds=hold_grace_seconds,
            window_bytes=window_bytes,
            max_uncommitted_seconds=max_uncommitted_seconds,
        )
        self.header_phase = header_phase

        wire_context = HTTPWireContext(
            handler=handler,
            state=state,
            downstream_secrets=downstream_secrets,
            route_model=route_model,
            request_id=request_id,
            client=client,
            environment=environment,
            views=views,
            observe=_observe,
            downstream_may_emit_status=downstream_may_emit_status,
            log_entry=log_entry,
        )
        self.wire_writer = HTTPWireWriter(wire_context)

        precommit = PrecommitController(PrecommitContext(
            handler=handler,
            wire_writer=self.wire_writer,
            body=body,
            intent=intent,
            route_model=route_model,
            downstream_secrets=downstream_secrets,
            client=client,
            environment=environment,
            request_id=request_id,
            views=views,
            redact_header_values=redact_header_values,
            redactor=redactor,
            state=state,
            observe=_observe,
            grace_seconds=hold_grace_seconds,
        ))
        self.precommit = precommit

        stream_context = StreamChunkContext(
            handler=handler,
            wire_writer=self.wire_writer,
            arm_precommit_watchdog=precommit.arm_precommit_watchdog,
            classify_terminal_event=precommit.classify_terminal_event,
            evidence=precommit.evidence,
            fail_gate_closed=precommit.fail_gate_closed,
            gate=precommit.gate,
            gate_endpoint=precommit.gate_endpoint,
            gate_input_tokens=precommit.gate_input_tokens,
            rearm_precommit_watchdog=precommit.rearm_precommit_watchdog,
            release_precommit_live=precommit.release_precommit_live,
            send_downstream_headers=precommit.send_downstream_headers,
            redactor=redactor,
            state=state,
            hold_grace_seconds=hold_grace_seconds,
            window_bytes=window_bytes,
        )
        self.stream_context = stream_context

        usage_context = UsageRecordContext(
            handler=handler, client=client, environment=environment,
            log_entry=log_entry, views=views,
        )
        self.usage_context = usage_context
        self.delivery_context = AttemptDeliverySession(
            observer=observer,
            wire_writer=self.wire_writer,
            precommit=precommit,
            usage=usage_context,
            intent=intent,
            redactor=redactor,
            state=state,
            views=views,
            wants_stream=wants_stream,
            environment=environment,
        )

        self.execute = functools.partial(
            execute_attempt,
            on_attempt_start=observer.attempt_start,
            on_headers=self.report_headers,
            on_stream_chunk=self.on_chunk,
            on_first_byte=self.on_first_byte,
            on_wait_tick=precommit.pump_wait_tick,
            on_wait_capability=self.record_wait_poll_capability,
            max_body_bytes=handler.config.max_body_size,
            first_byte_timeout=getattr(
                handler.config, "first_byte_timeout", None),
            read_idle_timeout=getattr(
                handler.config, "read_idle_timeout", None),
            stream_read_size=getattr(
                handler.config, "sse_read_size", None),
            # Buffered 2xx SSE bodies use the same precommit verdict as streams.
            terminal_classifier=precommit.classify_terminal_event,
            on_deadline=self.request_deadline_expired,
        )
        self.cancel_check = self.cancel_requested

    def report_headers(self, status: int, headers: Any) -> None:
        return report_attempt_headers(self.header_phase, status, headers)

    def on_chunk(self, chunk: bytes) -> Any:
        return relay_stream_chunk(self.stream_context, chunk)

    def on_first_byte(self) -> None:
        record_first_upstream_byte(self.state)

    def record_wait_poll_capability(self, mode: str) -> None:
        if mode in {
                "disabled", "socket_unavailable", "selectable",
                "select_failed"}:
            self.state["upstream_wait_poll_mode"] = mode

    def deliver(self, *, attempt_id: str, attempt_number: int,
                result: Any) -> Any:
        return deliver_attempt_response(
            self.delivery_context,
            attempt_id=attempt_id,
            attempt_number=attempt_number,
            result=result,
        )

    def relay_buffered(self, status: int, raw: bytes) -> None:
        return self.wire_writer.relay_buffered(status, raw)

    def record_request_views(self) -> None:
        return record_request_views(self.usage_context)

    def retry_wait(self, number: int, _decision: Any) -> Any:
        # The coordinator supplies a 1-based physical attempt number; the
        # legacy retry delay contract consumes the 0-based index.
        return self.handler._retry_delay(
            max(0, number - 1), self.state.get("retry_after"))

    def retry_wait_observed(self, elapsed_seconds: float) -> None:
        self.state["retry_delay_ms"] = float(
            self.state.get("retry_delay_ms", 0.0) or 0.0) + max(
                0.0, float(elapsed_seconds)) * 1000

    def request_deadline_expired(self) -> None:
        # Called when an active upstream body crosses the absolute request budget.
        self.state["request_deadline_exceeded"] = True

    def cancel_requested(self) -> bool:
        # Disconnect aborts the physical attempt; process stop also cancels waits.
        if self.handler._client_is_disconnected():
            return True
        return _gateway_shutdown_set(self.handler)
