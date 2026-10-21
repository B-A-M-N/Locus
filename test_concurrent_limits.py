#!/usr/bin/env python3
"""Global limits under concurrent load with rotating labels and disconnects.

The per-client limits are cooperative, so a rotating label can always take a
fresh per-client budget. What must hold regardless is the global and per-model
concurrency and queue limits: a caller rotating 1,000 identities must never push
active work past ``max_concurrent_global`` or the queue past ``max_queue_size``.

These tests drive the real admission path from many threads at once and sample
controller state under its own condition lock.
"""

import sys
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import AdmissionController, GatewayConfig

MODEL = "glm-5.3-flash"


def controller(**overrides):
    settings = dict(
        max_concurrent_global=2,
        max_concurrent_per_client=1,
        max_queued_per_client=4,
        max_queue_size=16,
        max_client_history=64,
    )
    settings.update(overrides)
    return AdmissionController(GatewayConfig(**settings))


class ConcurrentSampler:
    """Sample controller state without re-entering the condition lock.

    ``get_status()`` acquires ``_condition``, which wraps a non-reentrant
    ``Lock``. Calling it from inside a ``with controller._condition`` block
    self-deadlocks and strands every other thread, so queue depth is read
    directly here instead.
    """

    def __init__(self, controller):
        self.controller = controller
        self.stop = threading.Event()
        self.max_active = 0
        self.max_queued = 0
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def _run(self):
        while not self.stop.is_set():
            with self.controller._condition:
                active = self.controller._active_count
                queued = len(self.controller._queue)
            self.max_active = max(self.max_active, active)
            self.max_queued = max(self.max_queued, queued)
            time.sleep(0.001)

    def finish(self):
        self.stop.set()
        self.thread.join(timeout=5)


class TestGlobalLimitsUnderRotation(unittest.TestCase):
    def test_active_and_queue_never_exceed_their_limits(self):
        c = controller()
        try:
            sampler = ConcurrentSampler(c).start()

            def worker(index):
                # A fresh label per request: the per-client caps are useless
                # here by construction, so only the global limits can hold.
                for attempt in range(12):
                    label = f"worker-{index}-{attempt}"
                    ticket = c.request_admission(label, priority=1, model=MODEL)
                    if ticket is None:
                        continue
                    if c.wait_for_admission(ticket, timeout=0.5):
                        time.sleep(0.002)
                        c.release(label, priority=1, model=MODEL)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)
            self.assertFalse(
                any(t.is_alive() for t in threads), "worker threads wedged"
            )
            time.sleep(0.2)
            sampler.finish()

            self.assertLessEqual(sampler.max_active, 2, "global concurrency exceeded")
            self.assertLessEqual(sampler.max_queued, 16, "queue limit exceeded")
        finally:
            c.close()

    def test_no_accounting_leak_after_concurrent_rotation(self):
        c = controller()
        try:
            def worker(index):
                for attempt in range(10):
                    label = f"leak-{index}-{attempt}"
                    ticket = c.request_admission(label, priority=1, model=MODEL)
                    if ticket is None:
                        continue
                    if c.wait_for_admission(ticket, timeout=0.5):
                        c.release(label, priority=1, model=MODEL)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)

            self.assertEqual(c._accounting_anomalies, 0)
            self.assertEqual(c._active_count, 0, "leaked active capacity")
            self.assertEqual(dict(c._client_inflight), {}, "leaked inflight entry")
            self.assertEqual(dict(c._client_queued), {}, "leaked queued entry")
        finally:
            c.close()


class TestReleaseAccounting(unittest.TestCase):
    def test_a_ticket_releases_exactly_once(self):
        """Once-only release ownership: a ticket cannot free capacity twice."""
        c = controller()
        try:
            ticket = c.request_admission("once", priority=1, model=MODEL)
            self.assertTrue(c.wait_for_admission(ticket, timeout=1))
            c.release("once", priority=1, model=MODEL, ticket=ticket)
            c.release("once", priority=1, model=MODEL, ticket=ticket)

            self.assertEqual(c._active_count, 0, "duplicate release decremented twice")
            self.assertEqual(c._accounting_anomalies, 1)
            self.assertEqual(dict(c._client_inflight), {})
        finally:
            c.close()

    def test_duplicate_release_is_counted_and_never_negative(self):
        c = controller()
        try:
            ticket = c.request_admission("dup", priority=1, model=MODEL)
            self.assertTrue(c.wait_for_admission(ticket, timeout=1))
            c.release("dup", priority=1, model=MODEL)
            c.release("dup", priority=1, model=MODEL)  # duplicate

            self.assertEqual(c._accounting_anomalies, 1)
            self.assertEqual(c._active_count, 0, "counter went negative")
            self.assertEqual(dict(c._client_inflight), {})
        finally:
            c.close()

    def test_disconnect_while_queued_leaves_the_holders_slot_intact(self):
        """The real path: a queued ticket that loses its client is dequeued.

        ``wait_for_admission`` returns False and the caller returns without ever
        calling ``release()``, so a queued disconnect must not consume active
        capacity belonging to a request that is genuinely in flight.
        """
        c = controller(max_concurrent_global=1, max_queued_per_client=4)
        try:
            holder = c.request_admission("holder", priority=1, model=MODEL)
            self.assertTrue(c.wait_for_admission(holder, timeout=1))

            queued = c.request_admission("queued", priority=1, model=MODEL)
            assert queued is not None, "ticket was not queued"
            self.assertEqual(c._active_count, 1)

            admitted = c.wait_for_admission(
                queued, timeout=0.2, cancel_check=lambda: True
            )
            self.assertFalse(admitted)

            self.assertEqual(c._active_count, 1, "queued disconnect freed a slot")
            self.assertEqual(c._accounting_anomalies, 0)
            self.assertEqual(c._client_inflight.get("queued", 0), 0)
            self.assertEqual(len(c._queue), 0, "ticket left in the queue")

            c.release("holder", priority=1, model=MODEL)
            self.assertEqual(c._active_count, 0)
        finally:
            c.close()

    def test_release_of_a_never_admitted_ticket_is_flagged_not_hidden(self):
        """Misusing release() must surface, not be absorbed silently.

        ``release()`` decrements the active count and then lets the queue refill,
        so a release for a request that never held a slot would otherwise vanish
        without a trace. The anomaly counter is what makes that visible.
        """
        c = controller(max_concurrent_global=1, max_queued_per_client=4)
        try:
            holder = c.request_admission("holder", priority=1, model=MODEL)
            self.assertTrue(c.wait_for_admission(holder, timeout=1))
            c.request_admission("queued", priority=1, model=MODEL)

            c.release("queued", priority=1, model=MODEL)
            self.assertGreaterEqual(
                c._accounting_anomalies, 1,
                "release of a never-admitted ticket was not flagged",
            )
            self.assertGreaterEqual(c._active_count, 0)
        finally:
            c.close()


if __name__ == "__main__":
    unittest.main()
