"""P0: precommit watchdog ownership — executable race and timer-count tests.

One live timer per request. Every schedule mints an owner token under
the gate lock; a firing callback proves ownership before it may clear
or reschedule the slot. These tests drive the real
``PrecommitWatchdog`` (not source text) with a counting fake timer.
"""

from __future__ import annotations

import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

from gateway.runtime import http as runtime_http
from gateway.runtime.http import PrecommitGate, PrecommitWatchdog


class FakeTimer:
    created: list = []

    def __init__(self, delay, fn, args=()):
        self.delay = delay
        self.fn = fn
        self.args = tuple(args or ())
        self._alive = False
        self.cancelled = False
        FakeTimer.created.append(self)

    def start(self):
        self._alive = True

    def cancel(self):
        self._alive = False
        self.cancelled = True

    def is_alive(self):
        return self._alive and not self.cancelled

    def run_fire(self):
        self._alive = False
        self.fn(*self.args)


def make_state(generation=7, window=1 << 20):
    gate = PrecommitGate(window=window, generation=generation)
    state = {
        "gate_lock": threading.Lock(),
        "precommit_timer": None,
        "precommit_timer_token": 0,
        "precommit_timer_pending": False,
        "precommit_disarmed": False,
        "precommit_generation": generation,
        "precommit_gate": gate,
        "precommit_stall_reason": "",
    }
    return state, gate


class WatchdogOwnershipTests(unittest.TestCase):
    def test_failed_precommit_records_elapsed_hold_for_diagnostics(self):
        from gateway.runtime.http_precommit import PrecommitController

        state = {
            "gate_lock": threading.Lock(),
            "precommit_gate": None,
            "first_upstream_byte_monotonic": 10.0,
            "precommit_hold_ms": None,
        }
        controller = PrecommitController(SimpleNamespace(
            state=state, grace_seconds=15.0))
        with mock.patch(
                "gateway.runtime.http_precommit.time.monotonic",
                return_value=13.25):
            self.assertFalse(controller.fail_gate_closed("stall"))
        self.assertEqual(state["precommit_hold_ms"], 3250.0)
        self.assertEqual(state["precommit_error"], "stall")

    def test_idle_pump_deadline_records_precommit_hold_duration(self):
        from gateway.runtime.http_precommit import PrecommitController

        state, gate = make_state()
        state["first_upstream_byte_monotonic"] = 10.0
        state["precommit_hold_ms"] = None
        gate.append_chunk(b"withheld", grace_s=15.0)
        gate.deadline = 10.0
        handler = SimpleNamespace(_client_is_disconnected=lambda: False)
        controller = PrecommitController(SimpleNamespace(
            state=state, handler=handler, grace_seconds=15.0))
        with mock.patch(
                "gateway.runtime.http_precommit.time.monotonic",
                return_value=13.25):
            self.assertFalse(controller.pump_wait_tick())
        self.assertEqual(state["precommit_hold_ms"], 3250.0)

    def setUp(self):
        FakeTimer.created = []

    def test_many_arms_single_schedule(self):
        state, gate = make_state()
        watchdog = PrecommitWatchdog(state, lambda: gate)
        with mock.patch.object(
                runtime_http.threading, "Timer", FakeTimer):
            for _ in range(1500):
                gate.append(b"x")
                watchdog.rearm()
        self.assertEqual(len(FakeTimer.created), 1)
        self.assertFalse(gate.is_stalled())
        live = [t for t in FakeTimer.created if t.is_alive()]
        self.assertEqual(len(live), 1)

    def test_concurrent_arms_single_timer(self):
        state, gate = make_state()
        watchdog = PrecommitWatchdog(state, lambda: gate)
        errors = []

        def hammer():
            try:
                for _ in range(200):
                    gate.append(b"y")
                    watchdog.arm()
            except Exception as exc:  # noqa: BLE - surfaced below
                errors.append(exc)

        with mock.patch.object(
                runtime_http.threading, "Timer", FakeTimer):
            threads = [threading.Thread(target=hammer) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)
        self.assertEqual(errors, [])
        live = [t for t in FakeTimer.created if t.is_alive()]
        self.assertLessEqual(len(FakeTimer.created), 8)
        self.assertEqual(len(live), 1)
        self.assertFalse(gate.is_stalled())

    def test_stale_fire_noops_after_reschedule(self):
        state, gate = make_state()
        watchdog = PrecommitWatchdog(state, lambda: gate)
        with mock.patch.object(
                runtime_http.threading, "Timer", FakeTimer):
            watchdog.arm()
            first = FakeTimer.created[-1]
            first_token = int(state["precommit_timer_token"])
            # Supersede via the true generation-replacement path:
            # reset mints a new owner token, re-arm installs it.
            watchdog.reset_for_new_attempt()
            watchdog.arm()
            second_token = int(state["precommit_timer_token"])
        self.assertNotEqual(first_token, second_token)
        # Stale callback must not touch the slot or stall the gate.
        watchdog.fire(first_token and 7, gate, first_token)
        self.assertFalse(gate.is_stalled())
        self.assertIsNotNone(state["precommit_timer"])
        # Current owner with an expired deadline still fails closed
        # (withheld bytes present: there is a commit to protect).
        gate.append(b"withheld")
        gate.deadline = time.monotonic() - 1.0
        watchdog.fire(7, gate, second_token)
        self.assertTrue(gate.is_stalled())

    def test_fire_reschedules_on_renewed_deadline(self):
        state, gate = make_state()
        watchdog = PrecommitWatchdog(state, lambda: gate)
        with mock.patch.object(
                runtime_http.threading, "Timer", FakeTimer):
            watchdog.arm()
            token = int(state["precommit_timer_token"])
            gate.append(b"fresh-chunk")
            first = FakeTimer.created[-1]
            watchdog.fire(7, gate, token)
            # A fired timer has run to completion: like a real
            # threading.Timer post-run, it is no longer alive.
            first._alive = False
        # Renewed deadline: no stall, and exactly one reschedule.
        self.assertFalse(gate.is_stalled())
        self.assertEqual(len(FakeTimer.created), 2)
        live = [t for t in FakeTimer.created if t.is_alive()]
        self.assertEqual(len(live), 1)

    def test_fire_after_commit_or_cancel_never_stalls(self):
        state, gate = make_state()
        watchdog = PrecommitWatchdog(state, lambda: gate)
        with mock.patch.object(
                runtime_http.threading, "Timer", FakeTimer):
            watchdog.arm()
            token = int(state["precommit_timer_token"])
            gate.deadline = time.monotonic() - 1.0
            watchdog.disarm()
            watchdog.fire(7, gate, token)
        self.assertFalse(gate.is_stalled())
        self.assertEqual(len(FakeTimer.created), 1)

    def test_wrong_generation_never_stalls(self):
        state, gate = make_state()
        watchdog = PrecommitWatchdog(state, lambda: gate)
        gate.append(b"withheld")
        with mock.patch.object(
                runtime_http.threading, "Timer", FakeTimer):
            watchdog.arm()
            token = int(state["precommit_timer_token"])
            gate.deadline = time.monotonic() - 1.0
            # Right token, wrong generation: must not stall even with
            # an expired deadline and withheld bytes.
            watchdog.fire(9999, gate, token)
        self.assertFalse(gate.is_stalled())

    def test_many_tiny_chunks_extend_deadline_without_stall(self):
        gate = PrecommitGate(generation=9)
        for _ in range(1500):
            held, stalled, _reason = gate.append(b"x")
            self.assertFalse(stalled)
        self.assertFalse(gate.is_stalled())
        self.assertEqual(len(held), 1500)


if __name__ == "__main__":
    unittest.main()
