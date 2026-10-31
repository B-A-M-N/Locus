"""Request-scoped precommit classification, watchdog, and commit gate."""
from __future__ import annotations

import os
import threading
import time
from enum import Enum
from dataclasses import dataclass
from typing import Any

from gateway.runtime.coordinator import downstream_output_committed

#: Fail-closed time allowed for classifying a withheld stream prefix.
PRECOMMIT_HOLD_GRACE_S = 15.0
#: Maximum withheld raw SSE bytes examined before fail-closed handling.
PRECOMMIT_WINDOW_BYTES = 1 << 20

class PrecommitPolicy(str, Enum):
    """Explicit, typed precommit gate policy (P0-01)."""

    HOLDING = "holding"
    PROGRESS_CONFIRMED = "progress_confirmed"
    STUB_REJECTED = "stub_rejected"
    STALLED_UNCLASSIFIED = "stalled_unclassified"
    COMMITTED = "committed"
    CLOSED = "closed"


def _precommit_best_effort_enabled() -> bool:
    """Whether best-effort early forwarding is explicitly opted in.

    Read live so tests can pin/unpin per case. Default fail-closed.
    """
    try:
        return os.environ.get("FI_GW_PRECOMMIT_BEST_EFFORT", "0") == "1"
    except Exception:
        return False


class PrecommitGate:
    """Request-scoped precommit gate with synchronized state (P0-02).

    The request's delivery executor is the SOLE owner of ``H.wfile``
    and HTTP header writes. The watchdog thread NEVER writes: it only
    transitions this gate to :data:`PrecommitPolicy.STALLED_UNCLASSIFIED`
    and sets :attr:`stalled`. All buffer mutation, snapshot, verdict
    publication, and terminal transitions happen under :attr:`lock`;
    exactly one actor may transition into ``COMMITTED`` via
    :meth:`try_commit`. The gate lock is NEVER held during a network
    read or a downstream write: commit byte-copies are snapshotted
    under the lock, then written outside it.

    ``generation`` invalidates stale watchdog events: a fire carrying
    an older generation is a no-op and can never touch a newer
    attempt's window.
    """

    def __init__(
        self, *, window: int = PRECOMMIT_WINDOW_BYTES, generation: int = 0,
        grace_s: float = PRECOMMIT_HOLD_GRACE_S,
    ):
        self.lock = threading.Lock()
        self._created_monotonic = time.monotonic()
        self.transitions = []
        self.policy = PrecommitPolicy.HOLDING
        self.buffer = bytearray()
        self.window = int(window or PRECOMMIT_WINDOW_BYTES)
        self.generation = int(generation or 0)
        self.stalled = threading.Event()
        self.stall_reason = ""
        self.overflow = False
        self.verdict: Any = None
        self.classification_error = ""
        self.committed = False
        self.closed = False
        self.grace_s = max(0.05, float(grace_s))
        self.deadline = time.monotonic() + self.grace_s
        self.best_effort = _precommit_best_effort_enabled()

    @property
    def policy(self) -> PrecommitPolicy:
        return self._policy

    @policy.setter
    def policy(self, value: PrecommitPolicy) -> None:
        if getattr(self, "_policy", None) != value:
            self.transitions.append({
                "policy": value.value,
                "elapsed_ms": max(0.0, time.monotonic() - self._created_monotonic) * 1000,
            })
            del self.transitions[:-16]
        self._policy = value

    def arm_deadline(self, grace_s: Optional[float] = None) -> None:
        with self.lock:
            if self.closed or self.committed:
                return
            effective_grace = self.grace_s if grace_s is None else grace_s
            self.deadline = time.monotonic() + max(
                0.05, float(effective_grace))

    def signal_stall(
        self, generation: int, reason: str = "precommit_stall_timeout"
    ) -> bool:
        """Watchdog-only transition: HOLDING -> STALLED_UNCLASSIFIED.

        Never writes. Returns True when this call stalled the gate.
        """
        with self.lock:
            if generation != self.generation:
                return False
            if self.closed or self.committed:
                return False
            if self.policy is not PrecommitPolicy.HOLDING:
                return False
            if time.monotonic() < self.deadline:
                # A cancelled watchdog may already be running when a fresh
                # chunk rearms the deadline. Recheck under the gate lock.
                return False
            if not self.buffer:
                # Nothing withheld: no commit exists to protect, and an
                # idle upstream with zero bytes is the transport's
                # first-byte timeout domain, not the gate's.
                return False
            if self.best_effort:
                # Explicit opt-in: caller (request thread) may forward
                # early; the watchdog itself still writes nothing.
                return False
            self.policy = PrecommitPolicy.STALLED_UNCLASSIFIED
            self.stall_reason = reason
            self.stalled.set()
            return True

    def signal_overflow(self) -> bool:
        """Window-exhaustion without trustworthy classification.

        Best-effort opt-in lets the request thread forward; otherwise
        the gate stalls fail-closed with an explicit overflow reason.
        Watchdog/thread-safe; never writes.
        """
        with self.lock:
            if self.closed or self.committed:
                return False
            if self.policy is not PrecommitPolicy.HOLDING:
                return False
            if self.best_effort:
                return False
            self.policy = PrecommitPolicy.STALLED_UNCLASSIFIED
            self.stall_reason = "precommit_window_overflow"
            self.overflow = True
            self.stalled.set()
            return True

    def append(self, chunk: bytes, *, grace_s: Optional[float] = None) -> Tuple[bytes, bool, str]:
        """Publish bytes and optional liveness renewal in one lock transaction."""
        with self.lock:
            if chunk:
                self.buffer.extend(chunk)
                if (grace_s is not None and not self.closed
                        and not self.committed
                        and self.policy is PrecommitPolicy.HOLDING):
                    self.deadline = time.monotonic() + max(0.05, float(grace_s))
            return (
                bytes(self.buffer),
                self.stalled.is_set(),
                self.stall_reason,
            )

    def snapshot(self) -> bytes:
        with self.lock:
            return bytes(self.buffer)

    def take_held(self) -> bytes:
        """Drain the withheld window under lock (settle path only)."""
        with self.lock:
            held = bytes(self.buffer)
            self.buffer.clear()
            return held

    def publish_verdict(self, verdict: Any) -> None:
        with self.lock:
            self.verdict = verdict

    def try_commit(self, generation: int) -> bool:
        """Exactly-once COMMITTED transition for the owning thread."""
        with self.lock:
            if generation != self.generation:
                return False
            if self.closed or self.committed:
                return False
            if self.policy is PrecommitPolicy.STALLED_UNCLASSIFIED:
                return False
            if self.policy is PrecommitPolicy.STUB_REJECTED:
                return False
            self.committed = True
            self.policy = PrecommitPolicy.COMMITTED
            return True

    def rollback_commit(self, generation: int) -> None:
        """Undo a try_commit whose downstream write failed (request thread).

        Only the committing request thread calls this, synchronously
        after its own failed commit, so no other actor can have
        legitimately committed meanwhile. Restores HOLDING (or the
        prior terminal state) so settle observes uncommitted truth.
        """
        with self.lock:
            if generation != self.generation:
                return
            if not self.committed:
                return
            self.committed = False
            if self.policy is PrecommitPolicy.COMMITTED:
                self.policy = PrecommitPolicy.HOLDING

    def mark_progress(self) -> None:
        with self.lock:
            if (
                self.policy is PrecommitPolicy.HOLDING
                and not self.committed
                and not self.closed
            ):
                self.policy = PrecommitPolicy.PROGRESS_CONFIRMED

    def mark_stub_rejected(self) -> None:
        with self.lock:
            if not self.committed and not self.closed:
                self.policy = PrecommitPolicy.STUB_REJECTED

    def close(self) -> None:
        with self.lock:
            self.closed = True
            if (
                self.policy is not PrecommitPolicy.COMMITTED
                and self.policy is not PrecommitPolicy.STUB_REJECTED
                and self.policy
                is not PrecommitPolicy.STALLED_UNCLASSIFIED
            ):
                self.policy = PrecommitPolicy.CLOSED
            self.stalled.set()

    def is_stalled(self) -> bool:
        return self.stalled.is_set()


class PrecommitWatchdog:
    """Single-schedule precommit stall watchdog with owner-token fencing.

    Exactly one live timer per request. Every schedule mints a new
    owner token under ``state["gate_lock"]`` and reserves the slot
    (pending) BEFORE ``Timer.start()`` runs, so a concurrent arm can
    never observe a published-but-unstarted timer via ``is_alive()``
    and schedule a duplicate. A firing callback proves ownership --
    token match under the same lock -- before it may clear or
    reschedule the slot; stale generations and disarmed gates no-op.
    The callback never writes downstream output; it only signals the
    gate, exactly like the previous implementation.
    """

    def __init__(self, state: Any, gate_fn: Any) -> None:
        self._state = state
        self._gate_fn = gate_fn

    def _gate(self) -> Any:
        try:
            return self._gate_fn()
        except Exception:
            return None

    def schedule(self, delay_s: float) -> bool:
        """Reserve, start, and publish one watchdog. Returns True if live."""
        state = self._state
        try:
            gate = self._gate()
            try:
                generation = int(
                    state.get("precommit_generation", 0) or 0)
            except Exception:
                generation = 0
            try:
                delay = max(0.05, float(delay_s))
            except Exception:
                delay = PRECOMMIT_HOLD_GRACE_S
            with state["gate_lock"]:
                if state.get("precommit_disarmed"):
                    return False
                if state.get("precommit_timer_pending"):
                    # Another thread reserved a schedule that is
                    # starting now; exactly one watchdog is on its way.
                    return True
                existing = state.get("precommit_timer")
                if existing is not None:
                    try:
                        if bool(existing.is_alive()):
                            return True
                    except Exception:
                        return True
                    state["precommit_timer"] = None
                try:
                    token = int(state.get("precommit_timer_token", 0) or 0) + 1
                except Exception:
                    token = 1
                state["precommit_timer_token"] = token
                state["precommit_timer"] = None
                state["precommit_timer_pending"] = True
            timer = threading.Timer(
                delay,
                self.fire,
                args=(generation, gate, token))
            timer.daemon = True
            try:
                timer.start()
            except Exception:
                with state["gate_lock"]:
                    if state.get("precommit_timer_token") == token:
                        state["precommit_timer_pending"] = False
                return False
            with state["gate_lock"]:
                if state.get("precommit_disarmed") or (
                        state.get("precommit_timer_token") != token):
                    # Superseded or disarmed while starting: cancel the
                    # orphan; its fire (if it ever runs) carries a
                    # stale token and no-ops.
                    state["precommit_timer_pending"] = False
                    orphan = timer
                else:
                    state["precommit_timer"] = timer
                    state["precommit_timer_pending"] = False
                    return True
            try:
                orphan.cancel()
            except Exception:
                pass
            return False
        except Exception:
            return False

    def arm(self) -> None:
        """Ensure one watchdog exists for the remaining hold interval.

        The exactly-once guarantee lives in schedule()'s atomic
        reserve: concurrent arms serialize there, so this only
        computes the remaining interval.
        """
        state = self._state
        try:
            gate = self._gate()
            if gate is not None:
                try:
                    remaining = float(getattr(
                        gate, "deadline", 0.0) or 0.0) - time.monotonic()
                except Exception:
                    remaining = PRECOMMIT_HOLD_GRACE_S
            else:
                remaining = PRECOMMIT_HOLD_GRACE_S
            if remaining <= 0:
                remaining = PRECOMMIT_HOLD_GRACE_S
            self.schedule(remaining)
        except Exception:
            pass

    def rearm(self) -> None:
        """Liveness is proven by deadline renewal in the gate; never
        recreate the timer here. Ensures one watchdog is live."""
        self.arm()

    def disarm(self) -> None:
        """Pin the gate: invalidate every outstanding schedule."""
        state = self._state
        try:
            with state["gate_lock"]:
                state["precommit_disarmed"] = True
                try:
                    token = int(state.get("precommit_timer_token", 0) or 0) + 1
                except Exception:
                    token = 1
                state["precommit_timer_token"] = token
                state["precommit_timer_pending"] = False
                timer = state.get("precommit_timer")
                state["precommit_timer"] = None
            if timer is not None:
                try:
                    timer.cancel()
                except Exception:
                    pass
        except Exception:
            pass

    def reset_for_new_attempt(self) -> Any:
        """Invalidate the prior attempt's schedule; returns its timer."""
        state = self._state
        try:
            with state["gate_lock"]:
                try:
                    token = int(state.get("precommit_timer_token", 0) or 0) + 1
                except Exception:
                    token = 1
                state["precommit_timer_token"] = token
                state["precommit_timer_pending"] = False
                old_timer = state.get("precommit_timer")
                state["precommit_timer"] = None
                state["precommit_disarmed"] = False
            if old_timer is not None:
                try:
                    old_timer.cancel()
                except Exception:
                    pass
        except Exception:
            pass
        return None

    def fire(
        self,
        _generation: int = 0,
        _gate: Any = None,
        _token: int = 0,
    ) -> None:
        """Watchdog thread: signal-only. Proves schedule ownership
        before touching the slot; reschedules when the monotonic
        deadline was extended, stalls fail-closed otherwise."""
        state = self._state
        reschedule_delay: float = 0.0
        try:
            gate = _gate if _gate is not None else self._gate()
            if gate is None:
                return
            try:
                generation = int(_generation or 0)
            except Exception:
                generation = 0
            if not generation:
                try:
                    generation = int(getattr(
                        gate, "generation", 0) or 0)
                except Exception:
                    return
            try:
                token = int(_token or 0)
            except Exception:
                return
            with state["gate_lock"]:
                if state.get("precommit_disarmed"):
                    return
                if int(state.get("precommit_timer_token", 0) or 0) != token:
                    # Stale schedule: a newer arm/disarm owns the slot.
                    return
                if state.get("precommit_timer") is None and not bool(
                        state.get("precommit_timer_pending")):
                    # Slot already consumed and nothing pending: a
                    # duplicate fire. Never stall twice.
                    return
                state["precommit_timer"] = None
                state["precommit_timer_pending"] = False
            try:
                if int(getattr(gate, "generation", generation)
                        or 0) != int(generation or 0):
                    return
            except Exception:
                pass
            try:
                if bool(getattr(gate, "committed", False)) or bool(
                        getattr(gate, "closed", False)):
                    return
            except Exception:
                pass
            try:
                if getattr(gate, "policy", None) is not PrecommitPolicy.HOLDING:
                    return
            except Exception:
                pass
            try:
                remaining = float(getattr(
                    gate, "deadline", 0.0) or 0.0) - time.monotonic()
            except Exception:
                remaining = 0.0
            if remaining > 0.05:
                reschedule_delay = remaining
            else:
                try:
                    gate.signal_stall(generation)
                except Exception:
                    pass
                try:
                    with state["gate_lock"]:
                        if gate.is_stalled():
                            state["precommit_stall_reason"] = str(
                                getattr(gate, "stall_reason", "") or (
                                    "precommit_stall_timeout"))
                except Exception:
                    pass
                return
        except Exception:
            return
        if reschedule_delay > 0:
            self.schedule(reschedule_delay)


def downstream_may_emit_status(state: Any) -> bool:
    """Whether a fresh downstream status line may still be emitted.

    The negation of the coordinator's commitment reading: once any
    header or byte is committed, a second status line can never go
    out -- the error path closes the connection instead. Every emit
    site consults this, never the legacy ``headers_sent`` shadow
    alone.
    """
    return not downstream_output_committed(state)


@dataclass
class PrecommitContext:
    handler: Any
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


class PrecommitController:
    """Own all per-request operations around the precommit gate."""

    def __init__(self, context: PrecommitContext) -> None:
        self.context = context
        self.watchdog = PrecommitWatchdog(context.state, self.gate)

    def send_downstream_headers(self, status: int) -> None:
        _observe = self.context.observe
        H = self.context.handler
        client = self.context.client
        downstream_secrets = self.context.downstream_secrets
        env = self.context.environment
        redact_header_values = self.context.redact_header_values
        request_id = self.context.request_id
        route_model = self.context.route_model
        state = self.context.state
        views = self.context.views
        if not downstream_may_emit_status(state):
            # Committed output already owns the wire: a second status
            # line can never be emitted.
            return
        filtered = {
            key: value for key, value in state["headers"].items()
            if key.lower() not in (
                "set-cookie", "set-cookie2", "content-length",
                "transfer-encoding", "connection")
        }
        filtered.update(H._gateway_response_headers(
            route_model, state["attempt_no"]))
        redacted_headers = redact_header_values(
            filtered, downstream_secrets)
        H.send_response(status)
        for key, value in redacted_headers.items():
            H.send_header(key, str(value))
        H.end_headers()
        state["headers_sent"] = True
        state["header_committed"] = True
        if views is not None:
            state["stream_view_id"] = "%s-s%d" % (
                request_id, state["attempt_no"])
            _observe(
                views.record_stream_opened,
                state["stream_view_id"], client, env)

    def classify_terminal_event(self, event: bytes,
                                   input_tokens: Any,
                                   held: bytes = b"",
                                   evidence: Any = "__unset__") -> Any:
        # Coordinator-path terminal classifier (P0-01/P0-03/P1-01/P2):
        # the shared runaway-guard bridge when present, else the legacy
        # inline fallback. Never raises. ``None`` means positively
        # LEGITIMATE genuine progress; a verdict with
        # ``classification_error`` means the classifier itself is
        # unavailable (fail-closed); ``no_progress`` means STUB or
        # INCOMPLETE; an explicit non-no-progress verdict with
        # ``suspect_reason`` records SUSPECTED evidence as telemetry
        # while staying legitimate. Use ``guard_outcome_of`` at
        # consumption sites. ``held`` carries the withheld window and
        # ``evidence`` the attempt's incremental observation, so a
        # warmup placeholder split across independent SSE events --
        # at any padding -- is still judged on its accumulated text.
        H = self.context.handler
        intent = self.context.intent
        state = self.context.state
        try:
            from gateway.streaming import (
                accumulated_output_text,
                classify_terminal_guard,
            )
            try:
                context = accumulated_output_text(bytes(held or b""))
            except Exception:
                context = ""
            if evidence == "__unset__":
                evidence = state.get("precommit_evidence")
            return classify_terminal_guard(
                event, endpoint=(intent or ""),
                config=getattr(H, "config", None),
                input_tokens=input_tokens,
                bridge=getattr(H, "guard_bridge", None),
                context_text=context,
                evidence=evidence)
        except Exception as exc:
            try:
                from gateway.streaming import TerminalGuardVerdict
                return TerminalGuardVerdict(
                    no_progress=True,
                    classification_error=True,
                    classification_error_reason=(
                        "http_gate: %s: %s"
                        % (type(exc).__name__, exc)),
                    detector="http_gate",
                    guard_reason="classifier failure")
            except Exception:
                return None

    def gate_input_tokens(self, ) -> Any:
        # Prompt size for the guard: the request body's own estimate.
        # (Response usage is not parsed yet mid-stream.)
        body = self.context.body
        try:
            from gateway.usage import estimate_tokens
            return int(estimate_tokens(bytes(body or b"")) or 0)
        except Exception:
            return 0

    def gate_endpoint(self, ) -> str:
        # Legacy endpoint family for terminal rules (mirrors the
        # execution intake mapping): adapter-family markers
        # ([DONE] / finish_reason / message_stop) only count on
        # their own families. The generic "completed" rule fires
        # on any endpoint.
        intent = self.context.intent
        if (intent or "") == "messages":
            return "/v1/messages"
        if (intent or "") in ("chat", "completion"):
            return "/v1/chat/completions"
        return ""

    def gate(self, ) -> Any:
        state = self.context.state
        gate = state.get("precommit_gate")
        if gate is None:
            try:
                gate = PrecommitGate(
                    window=int(state.get("precommit_window") or PRECOMMIT_WINDOW_BYTES),
                    generation=int(
                        state.get("precommit_generation", 0) or 0),
                    grace_s=self.context.grace_seconds)
            except Exception:
                return None
            state["precommit_gate"] = gate
        return gate

    def evidence(self, ) -> Any:
        state = self.context.state
        evidence = state.get("precommit_evidence")
        if evidence is None:
            try:
                from gateway.streaming import (
                    IncrementalStreamEvidence,
                )
                evidence = IncrementalStreamEvidence()
            except Exception:
                return None
            state["precommit_evidence"] = evidence
        return evidence

    def take_and_redact_held(self, ) -> bytes:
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
            state["precommit_error"] = "redactor: %s: %s" % (
                type(exc).__name__, exc)
            if gate is not None:
                try:
                    gate.classification_error = str(
                        state["precommit_error"])
                except Exception:
                    pass
            raise
        return out or b""

    def write_precommit_redacted(self, out: bytes) -> None:
        # Request-thread only, phase 2 of the commit: write already
        # redacted bytes to the wire (headers must already be
        # committed by the caller). Pure wire IO -- no redaction.
        H = self.context.handler
        state = self.context.state
        if not out:
            return
        try:
            H.wfile.write(out)
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError):
            state["write_failed"] = True
            state["downstream_disconnected"] = True
            return
        state["bytes_relayed"] += len(out)
        state["bytes_committed"] += len(out)
        state["streamed_raw"] = True
        try:
            if H._client_is_disconnected():
                state["downstream_disconnected"] = True
        except Exception:
            pass

    def release_precommit_live(self, ) -> bool:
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
                state["precommit_released"] = bool(
                    state.get("headers_sent"))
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
        return True

    def pump_wait_tick(self, ) -> bool:
        H = self.context.handler
        _release_precommit_live = self.release_precommit_live
        state = self.context.state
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
                return False
        except Exception as exc:
            state["precommit_error"] = (
                "disconnect_check: %s: %s"
                % (type(exc).__name__, exc))
            return False
        gate = state.get("precommit_gate")
        if gate is None:
            return True
        try:
            if bool(state.get("precommit_released")) or bool(
                    state.get("headers_sent")):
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
        if not stalled and deadline and (
                time.monotonic() < deadline):
            return True
        # Deadline reached without sufficient progress evidence.
        # Best-effort opt-in alone may forward early (documented: no
        # stub-suppression guarantee); the default fails closed.
        try:
            best_effort = bool(getattr(gate, "best_effort", False))
        except Exception:
            best_effort = False
        if best_effort:
            try:
                _release_precommit_live()
            except Exception as exc:
                state["precommit_error"] = (
                    "best_effort_commit: %s: %s"
                    % (type(exc).__name__, exc))
                return False
            return True
        try:
            generation = int(
                state.get("precommit_generation", 0) or 0)
        except Exception:
            generation = 0
        try:
            gate.signal_stall(
                generation, "precommit_stall_timeout")
        except Exception:
            pass
        try:
            with state["gate_lock"]:
                state["precommit_stall_reason"] = (
                    "precommit_stall_timeout")
        except Exception:
            pass
        return False

    def precommit_watchdog_fire(self, 
        _generation: int = 0, _gate: Any = None, _token: int = 0,
    ) -> None:
        # Thin delegate: ownership lives in PrecommitWatchdog.
        _watchdog = self.watchdog
        _watchdog.fire(_generation, _gate, _token)

    def schedule_precommit_watchdog(self, delay_s: float) -> None:
        # Thin delegate: reserve-start-publish with owner token.
        _watchdog = self.watchdog
        _watchdog.schedule(delay_s)

    def arm_precommit_watchdog(self, ) -> None:
        # Thin delegate: ensure one watchdog for the remaining hold.
        _watchdog = self.watchdog
        _watchdog.arm()

    def rearm_precommit_watchdog(self, ) -> None:
        # Liveness is proven by ``PrecommitGate.append`` renewing the
        # monotonic deadline on every held chunk. Do NOT cancel and
        # recreate the timer here: the single active watchdog
        # reschedules itself on fire when it observes an extended
        # deadline. This keeps >1,000 tiny chunks to one live timer
        # instead of ~1,000 timer threads. Silence still fails
        # closed when the deadline finally passes with no chunk.
        _watchdog = self.watchdog
        _watchdog.rearm()

    def disarm_precommit_watchdog(self, ) -> None:
        # Thin delegate: invalidate every outstanding schedule.
        _watchdog = self.watchdog
        _watchdog.disarm()

    def fail_gate_closed(self, reason: str, verdict: Any = None) -> bool:
        # Shared fail-closed terminal: record the typed reason and
        # verdict, close the gate, cancel the pump (return False).
        # Never commits headers; never relays held bytes. Delivery
        # synthesizes the typed 504/502 pre-commit.
        state = self.context.state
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
                    if bool(getattr(
                            verdict, "no_progress", False)):
                        gate.mark_stub_rejected()
            except Exception:
                pass
            try:
                if not bool(getattr(gate, "committed", False)):
                    with gate.lock:
                        if (gate.policy
                                is not PrecommitPolicy
                                .STALLED_UNCLASSIFIED):
                            if verdict is not None:
                                gate.policy = (
                                    PrecommitPolicy.STUB_REJECTED)
                            else:
                                gate.policy = (
                                    PrecommitPolicy
                                    .STALLED_UNCLASSIFIED)
                            gate.stall_reason = reason
                            gate.stalled.set()
            except Exception:
                pass
        return False

