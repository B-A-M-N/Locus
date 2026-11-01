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
        from gateway.environment import gateway_env
        return gateway_env("PRECOMMIT_BEST_EFFORT", "0") == "1"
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
        max_uncommitted_seconds: Optional[float] = None,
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
        now = time.monotonic()
        self._idle_deadline = now + self.grace_s
        self.max_uncommitted_seconds = (
            max(0.05, float(max_uncommitted_seconds))
            if max_uncommitted_seconds is not None else None)
        self.uncommitted_deadline: Optional[float] = None
        self.deadline = self._idle_deadline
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
            self._idle_deadline = time.monotonic() + max(
                0.05, float(effective_grace))
            self._refresh_effective_deadline()

    def _refresh_effective_deadline(self) -> None:
        deadline = self._idle_deadline
        if self.uncommitted_deadline is not None:
            deadline = min(deadline, self.uncommitted_deadline)
        self.deadline = deadline

    def _expire_interactive_locked(self, now: float) -> None:
        deadline = self.uncommitted_deadline
        if (deadline is None or now < deadline or not self.buffer
                or self.closed or self.committed
                or self.policy is not PrecommitPolicy.HOLDING):
            return
        self.policy = PrecommitPolicy.STALLED_UNCLASSIFIED
        self.stall_reason = "interactive_no_answer_deadline"
        self.stalled.set()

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
            now = time.monotonic()
            if now < self.deadline:
                # A cancelled watchdog may already be running when a fresh
                # chunk rearms the deadline. Recheck under the gate lock.
                return False
            if not self.buffer:
                # Nothing withheld: no commit exists to protect, and an
                # idle upstream with zero bytes is the transport's
                # first-byte timeout domain, not the gate's.
                return False
            if (self.uncommitted_deadline is not None
                    and now >= self.uncommitted_deadline):
                reason = "interactive_no_answer_deadline"
            if self.best_effort and reason != "interactive_no_answer_deadline":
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
                now = time.monotonic()
                self._expire_interactive_locked(now)
                self.buffer.extend(chunk)
                if (self.uncommitted_deadline is None
                        and self.max_uncommitted_seconds is not None):
                    self.uncommitted_deadline = (
                        now + self.max_uncommitted_seconds)
                if (grace_s is not None and not self.closed
                        and not self.committed
                        and self.policy is PrecommitPolicy.HOLDING):
                    self._idle_deadline = now + max(
                        0.05, float(grace_s))
                self._refresh_effective_deadline()
            return (bytes(self.buffer), self.stalled.is_set(),
                    self.stall_reason)

    def append_chunk(self, chunk: bytes, *, grace_s: Optional[float] = None) -> Tuple[int, bool, str]:
        """Append without copying the entire held window on every chunk."""
        with self.lock:
            if chunk:
                now = time.monotonic()
                self._expire_interactive_locked(now)
                self.buffer.extend(chunk)
                if (self.uncommitted_deadline is None
                        and self.max_uncommitted_seconds is not None):
                    self.uncommitted_deadline = (
                        now + self.max_uncommitted_seconds)
                if (grace_s is not None and not self.closed
                        and not self.committed
                        and self.policy is PrecommitPolicy.HOLDING):
                    self._idle_deadline = now + max(0.05, float(grace_s))
                self._refresh_effective_deadline()
            return (len(self.buffer), self.stalled.is_set(), self.stall_reason)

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




def downstream_may_emit_status(state: Any) -> bool:
    """Whether a fresh downstream status line may still be emitted.

    The negation of the coordinator's commitment reading: once any
    header or byte is committed, a second status line can never go
    out -- the error path closes the connection instead. Every emit
    site consults this, never the legacy ``headers_sent`` shadow
    alone.
    """
    return not downstream_output_committed(state)



from gateway.runtime.http_precommit_watchdog import PrecommitWatchdog
