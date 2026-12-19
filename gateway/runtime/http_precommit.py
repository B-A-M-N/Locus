"""Request-scoped precommit classification, watchdog, and commit gate."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from gateway.runtime.http_precommit_gate import (
    PRECOMMIT_HOLD_GRACE_S,
    PRECOMMIT_WINDOW_BYTES,
    PrecommitGate,
    PrecommitPolicy,
    _precommit_best_effort_enabled,
    downstream_may_emit_status,
)
from gateway.runtime.http_precommit_watchdog import PrecommitWatchdog
from gateway.runtime.http_precommit_classification import (
    PrecommitClassificationMixin,
)


@dataclass
class PrecommitContext:
    handler: Any
    wire_writer: Any
    body: bytes
    intent: Any
    route_model: str
    downstream_secrets: Any
    client: str
    environment: str
    request_id: str
    views: Any
    redact_header_values: Any
    redactor: Any
    state: Any
    observe: Any
    grace_seconds: float = PRECOMMIT_HOLD_GRACE_S
    config: Any = None
    route_adapter: Any = None
    route_adapter_pinned: bool = False


class PrecommitController(PrecommitClassificationMixin):
    """Own all per-request operations around the precommit gate."""

    def __init__(self, context: PrecommitContext) -> None:
        self.context = context
        self.watchdog = PrecommitWatchdog(context.state, self.gate)

    @staticmethod
    def _record_precommit_hold_elapsed(state: Any) -> None:
        """Record the first-byte-to-gate-decision time, including failures."""
        first_byte = state.get("first_upstream_byte_monotonic")
        if first_byte is None or state.get("precommit_hold_ms") is not None:
            return
        state["precommit_hold_ms"] = max(
            0.0, time.monotonic() - float(first_byte)) * 1000

    def send_downstream_headers(self, status: int) -> None:
        self.context.wire_writer.send_stream_headers(status)

    def take_and_redact_held(
        self,
    ) -> bytes:
        # Request-thread only, phase 1 of the commit: snapshot held
        # bytes under the gate lock, then redact OUTSIDE the lock
        # (never hold the gate lock during a downstream write --
        # redaction is pure compute with no wire IO). A redactor
        # failure is a typed terminal failure: the gate closes, the
        # error is recorded, and the caller must fail the attempt --
        # bytes are never silently dropped while keeping a success
        # outcome. Runs BEFORE headers commit so a redactor failure
        # keeps pre-commit truth (5xx) instead of truncating a
        # committed 200 stream.
        _gate = self.gate
        redactor = self.context.redactor
        state = self.context.state
        gate = _gate()
        if gate is not None:
            held = gate.take_held()
        else:
            held = bytes(state["precommit_held"] or b"")
        state["precommit_held"] = bytearray()
        state["precommit_scanned_frames"] = None
        state["precommit_scan_terminal"] = None
        state["precommit_scan_progress"] = False
        if not held:
            return b""
        try:
            out = redactor.feed(held)
        except Exception as exc:
            state["precommit_error"] = "redactor: %s: %s" % (type(exc).__name__, exc)
            if gate is not None:
                try:
                    gate.classification_error = str(state["precommit_error"])
                except Exception:
                    pass
            raise
        # Tool-name translation runs on the bytes that are about to be
        # written, not only on post-release tail chunks. The gate commonly
        # releases ON tool-call evidence, and the frame carrying that
        # evidence sits inside this held window: skipping translation here
        # would deliver the alias to the client for exactly the frames the
        # feature exists to fix. The translator is request-scoped and owns
        # the SSE carry buffer, so the live relay resumes from the same
        # position and no byte is translated twice.
        if out:
            try:
                from gateway.providers.tool_name_streaming import (
                    streaming_translator_for,
                )
                from gateway.runtime.http_adapter_binding import (
                    route_adapter_for_context,
                )
                adapter = route_adapter_for_context(self.context)
                stream_translator = streaming_translator_for(adapter, state)
                if stream_translator is not None:
                    out = stream_translator.feed(out)
            except Exception as exc:
                state["precommit_error"] = (
                    "tool_name_translation: %s: %s"
                    % (type(exc).__name__, exc))
                raise
        return out or b""

    def write_precommit_redacted(self, out: bytes) -> None:
        # Request-thread only, phase 2 of the commit: write already
        # redacted bytes to the wire (headers must already be
        # committed by the caller). Pure wire IO -- no redaction.
        self.context.wire_writer.write_stream_bytes(out)

    def release_precommit_live(
        self,
    ) -> bool:
        # Request-thread only commit: exactly-once COMMITTED via the
        # gate's generation-checked try_commit, then redact (pure
        # compute, no wire IO), then headers, then the redacted-bytes
        # write -- all OUTSIDE the gate lock. The watchdog never calls
        # this. Returns True when this call performed the commit.
        # Redaction runs BEFORE headers commit so a redactor failure
        # keeps pre-commit truth (settle fails closed with a 5xx);
        # header or write errors roll the COMMITTED flag back where no
        # headers were emitted, and propagate (typed) otherwise: the
        # caller decides failover.
        _gate = self.gate
        _send_downstream_headers = self.send_downstream_headers
        _take_and_redact_held = self.take_and_redact_held
        _write_precommit_redacted = self.write_precommit_redacted
        state = self.context.state
        gate = _gate()
        generation = int(state.get("precommit_generation", 0) or 0)
        if gate is not None:
            if not gate.try_commit(generation):
                return False
        else:
            with state["gate_lock"]:
                if state["precommit_released"]:
                    return False
                state["precommit_released"] = True
        with state["gate_lock"]:
            state["precommit_released"] = True
        try:
            redacted = _take_and_redact_held()
        except Exception:
            # No wire IO has happened: roll the COMMITTED flag back
            # so settle observes uncommitted truth and fails closed.
            if gate is not None:
                try:
                    gate.rollback_commit(generation)
                except Exception:
                    pass
            with state["gate_lock"]:
                state["precommit_released"] = bool(state.get("headers_sent"))
            raise
        opened_headers = not state["headers_sent"]
        try:
            if opened_headers:
                _send_downstream_headers(state["headers_status"])
            _write_precommit_redacted(redacted)
        except Exception:
            # Roll back only when headers never went out (send
            # failure with headers_sent still False): nothing
            # committed, so settle must observe uncommitted truth
            # and fail closed. When headers ARE on the wire the
            # commit stands -- wire truth wins -- and settle
            # truncates + reports incomplete delivery.
            if not state["headers_sent"]:
                if gate is not None:
                    try:
                        gate.rollback_commit(generation)
                    except Exception:
                        pass
                with state["gate_lock"]:
                    state["precommit_released"] = False
            raise
        self._record_precommit_hold_elapsed(state)
        return True

    def pump_wait_tick(
        self,
    ) -> bool:
        H = self.context.handler
        _release_precommit_live = self.release_precommit_live
        state = self.context.state
        state["upstream_wait_poll_count"] = int(
            state.get("upstream_wait_poll_count", 0) or 0) + 1
        """Request-thread pump wait tick (0.25s granularity, P0-01/P0-02).

        Runs on the request thread inside the pump's idle wait -- the
        gate lock is never held across it, and all downstream writes
        it triggers stay request-owned. Deterministic ordering: a
        downstream disconnect observed here always wins over a
        coincident stall deadline (disconnect is checked first).
        Returns True to keep waiting, False to abort the pump as
        cancelled (settle maps the abort: disconnect stays
        disconnect; a pre-commit stall becomes a typed
        upstream-incomplete BEFORE headers commit).
        """
        try:
            if H._client_is_disconnected():
                state["downstream_disconnected"] = True
                state["precommit_error"] = "downstream_disconnected"
                state["downstream_disconnect_detected_by_wait_poll"] = True
                if state.get("downstream_disconnect_detected_monotonic") is None:
                    state["downstream_disconnect_detected_monotonic"] = (
                        time.monotonic())
                return False
        except Exception:
            # A broken disconnect probe is downstream loss, not an
            # upstream pre-commit timeout.
            state["downstream_disconnected"] = True
            state["precommit_error"] = "downstream_disconnected"
            state["downstream_disconnect_probe_failed"] = True
            if state.get("downstream_disconnect_detected_monotonic") is None:
                state["downstream_disconnect_detected_monotonic"] = (
                    time.monotonic())
            return False
        gate = state.get("precommit_gate")
        if gate is None:
            return True
        try:
            if bool(state.get("precommit_released")) or bool(state.get("headers_sent")):
                return True
            if bool(getattr(gate, "committed", False)):
                return True
            held = gate.snapshot()
        except Exception:
            return True
        if not held:
            # Nothing withheld: an idle upstream with zero bytes is
            # the transport's first-byte-timeout domain, not the
            # gate's. Keep waiting.
            return True
        try:
            deadline = float(getattr(gate, "deadline", 0.0) or 0.0)
        except Exception:
            deadline = 0.0
        try:
            stalled = bool(gate.is_stalled())
        except Exception:
            stalled = False
        if not stalled and deadline and (time.monotonic() < deadline):
            return True
        # Deadline reached without sufficient progress evidence.
        # Best-effort opt-in alone may forward early (documented: no
        # stub-suppression guarantee); the default fails closed.
        try:
            best_effort = bool(getattr(gate, "best_effort", False))
        except Exception:
            best_effort = False
        interactive_deadline = (
            str(getattr(gate, "stall_reason", "") or "")
            == "interactive_no_answer_deadline"
            or (getattr(gate, "uncommitted_deadline", None) is not None
                and time.monotonic() >= gate.uncommitted_deadline))
        if best_effort and not interactive_deadline:
            try:
                _release_precommit_live()
            except Exception as exc:
                state["precommit_error"] = "best_effort_commit: %s: %s" % (
                    type(exc).__name__,
                    exc,
                )
                return False
            return True
        try:
            generation = int(state.get("precommit_generation", 0) or 0)
        except Exception:
            generation = 0
        try:
            gate.signal_stall(generation, "precommit_stall_timeout")
        except Exception:
            pass
        stall_reason = str(
            getattr(gate, "stall_reason", "")
            or ("interactive_no_answer_deadline" if interactive_deadline
                else "precommit_stall_timeout"))
        try:
            with state["gate_lock"]:
                state["precommit_stall_reason"] = stall_reason
        except Exception:
            pass
        self._record_precommit_hold_elapsed(state)
        return False

    def precommit_watchdog_fire(
        self,
        _generation: int = 0,
        _gate: Any = None,
        _token: int = 0,
    ) -> None:
        # Thin delegate: ownership lives in PrecommitWatchdog.
        _watchdog = self.watchdog
        _watchdog.fire(_generation, _gate, _token)

    def schedule_precommit_watchdog(self, delay_s: float) -> None:
        # Thin delegate: reserve-start-publish with owner token.
        _watchdog = self.watchdog
        _watchdog.schedule(delay_s)

    def arm_precommit_watchdog(
        self,
    ) -> None:
        # Thin delegate: ensure one watchdog for the remaining hold.
        _watchdog = self.watchdog
        _watchdog.arm()

    def rearm_precommit_watchdog(
        self,
    ) -> None:
        # Liveness is proven by ``PrecommitGate.append`` renewing the
        # monotonic deadline on every held chunk. Do NOT cancel and
        # recreate the timer here: the single active watchdog
        # reschedules itself on fire when it observes an extended
        # deadline. This keeps >1,000 tiny chunks to one live timer
        # instead of ~1,000 timer threads. Silence still fails
        # closed when the deadline finally passes with no chunk.
        _watchdog = self.watchdog
        _watchdog.rearm()

    def disarm_precommit_watchdog(
        self,
    ) -> None:
        # Thin delegate: invalidate every outstanding schedule.
        _watchdog = self.watchdog
        _watchdog.disarm()

    def fail_gate_closed(self, reason: str, verdict: Any = None) -> bool:
        # Shared fail-closed terminal: record the typed reason and
        # verdict, close the gate, cancel the pump (return False).
        # Never commits headers; never relays held bytes. Delivery
        # synthesizes the typed 504/502 pre-commit.
        state = self.context.state
        self._record_precommit_hold_elapsed(state)
        state["precommit_error"] = reason
        with state["gate_lock"]:
            state["precommit_stall_reason"] = reason
            if verdict is not None:
                state["withheld_guard_verdict"] = verdict
        gate = state.get("precommit_gate")
        if gate is not None:
            try:
                if verdict is not None:
                    gate.publish_verdict(verdict)
                    if bool(getattr(verdict, "no_progress", False)):
                        gate.mark_stub_rejected()
            except Exception:
                pass
            try:
                if not bool(getattr(gate, "committed", False)):
                    with gate.lock:
                        if gate.policy is not PrecommitPolicy.STALLED_UNCLASSIFIED:
                            if verdict is not None:
                                gate.policy = PrecommitPolicy.STUB_REJECTED
                            else:
                                gate.policy = PrecommitPolicy.STALLED_UNCLASSIFIED
                            gate.stall_reason = reason
                            gate.stalled.set()
            except Exception:
                pass
        return False
