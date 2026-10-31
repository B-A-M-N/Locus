"""Synchronized precommit buffer and watchdog state machines."""
from __future__ import annotations

import os
import threading
import time
from enum import Enum
from typing import Any, Optional, Tuple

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


