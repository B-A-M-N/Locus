"""Signal-only stall watchdog for the precommit gate."""
from __future__ import annotations

import threading
import time
from typing import Any

from gateway.runtime.http_precommit_gate import (
    PRECOMMIT_HOLD_GRACE_S, PrecommitPolicy,
)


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

