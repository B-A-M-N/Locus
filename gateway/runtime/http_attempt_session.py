"""Request-scoped HTTP attempt state and callback assembly."""

from __future__ import annotations

import functools
import threading
from typing import Any

from gateway.providers.execution import execute_attempt
from gateway.runtime.http_attempt_state import HTTPAttemptState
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

_UNSET = object()


def _resolve_operational_views(handler: Any, pinned: Any = _UNSET) -> Any:
    """Honor an explicit generation value, including disabled ``None``."""
    if pinned is not _UNSET:
        return pinned
    return getattr(handler, "operational_views", None)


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
        config: Any = None,
        controller: Any = None,
        terminal_policy: Any = None,
        route_adapter: Any = None,
        route_adapter_pinned: bool = False,
        operational_views: Any = _UNSET,
    ) -> None:
        # Resolve at request-session construction time so secret-redaction
        # setup faults remain observable at the boundary that owns the hold.
        from gateway.security.secrets import (
            StreamingRedactor,
            redact_header_values,
        )

        self.handler = handler
        self.config = config if config is not None else handler.config
        self.controller = controller
        self.hold_grace_seconds = hold_grace_seconds
        self.window_bytes = window_bytes
        self.max_uncommitted_seconds = max_uncommitted_seconds
        self.views = _resolve_operational_views(handler, operational_views)
        # F03: typed state sections (AttemptTiming / StreamParseState /
        # PrecommitState / WireCommitState) behind the SAME dict adapter
        # every precommit/wire/stream module already uses -- see
        # gateway.runtime.http_attempt_state. No access site changes.
        self.state = HTTPAttemptState(
            window_bytes=window_bytes,
            max_uncommitted_seconds=max_uncommitted_seconds,
        )
        state = self.state
        views = self.views
        redactor = StreamingRedactor(downstream_secrets)

        observer = HTTPAttemptObserver(
            handler=handler, environment=environment, views=views, state=state,
            request_id=request_id, route_model=route_model,
            log_entry=log_entry, client=client, observe=_observe,
            controller=controller,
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
            config=self.config,
            controller=controller,
            terminal_policy=terminal_policy,
            route_adapter=route_adapter,
            route_adapter_pinned=route_adapter_pinned,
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
            config=self.config,
            route_adapter=route_adapter,
            route_adapter_pinned=route_adapter_pinned,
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
            route_adapter=route_adapter,
            route_adapter_pinned=route_adapter_pinned,
        )
        self.stream_context = stream_context

        usage_context = UsageRecordContext(
            handler=handler, client=client, environment=environment,
            log_entry=log_entry, views=views, controller=controller,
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
            first_byte_timeout=getattr(
                self.config, "first_byte_timeout", None),
            read_idle_timeout=getattr(
                self.config, "read_idle_timeout", None),
            stream_read_size=getattr(
                self.config, "sse_read_size", None),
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
            max(0, number - 1), self.state.get("retry_after"),
            config=self.config)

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
