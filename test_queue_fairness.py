#!/usr/bin/env python3
"""Per-client queue fairness.

Without a per-client queued cap, a client with nothing in flight can occupy most
of the shared queue and starve every other client. These tests cover the cap
itself and, more importantly, that the maintained counter never leaks: every
path that takes a ticket out of the queue must release its slot exactly once.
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
    """A controller with one global slot, so extra requests are forced to queue."""
    settings = {
        "max_concurrent_global": 1,
        "max_concurrent_per_client": 8,
        "max_queued_per_client": 2,
        "max_queue_size": 64,
    }
    settings.update(overrides)
    return AdmissionController(GatewayConfig(**settings))


class TestPerClientQueueCap(unittest.TestCase):
    def test_a_client_cannot_fill_the_shared_queue(self):
        c = controller()
        try:
            admitted = c.request_admission("A", priority=1, model=MODEL)
            self.assertIsNotNone(admitted)
            self.assertTrue(admitted.is_set(), "the first request should be admitted at once")

            queued = [c.request_admission("A", priority=1, model=MODEL) for _ in range(2)]
            self.assertTrue(all(ticket is not None for ticket in queued))
            self.assertEqual(c._client_queued["A"], 2)

            overflow = c.request_admission("A", priority=1, model=MODEL)
            self.assertIsNone(overflow, "client A queued past its own allowance")
        finally:
            c.close()

    def test_other_clients_keep_admission_capacity(self):
        c = controller()
        try:
            c.request_admission("A", priority=1, model=MODEL)
            for _ in range(2):
                c.request_admission("A", priority=1, model=MODEL)
            self.assertIsNone(c.request_admission("A", priority=1, model=MODEL))

            b = c.request_admission("B", priority=1, model=MODEL)
            self.assertIsNotNone(b, "client B lost admission capacity to client A's queue")
            self.assertEqual(c._client_queued["B"], 1)
        finally:
            c.close()

    def test_released_slots_are_reusable(self):
        c = controller()
        try:
            c.request_admission("A", priority=1, model=MODEL)
            first = c.request_admission("A", priority=1, model=MODEL)
            self.assertIsNotNone(first)
            self.assertFalse(c.wait_for_admission(first, timeout=0.05))
            self.assertEqual(c._client_queued.get("A", 0), 0)

            again = c.request_admission("A", priority=1, model=MODEL)
            self.assertIsNotNone(again, "the released slot was not reusable")
        finally:
            c.close()

    def test_timeout_releases_exactly_one_slot_each(self):
        c = controller()
        try:
            c.request_admission("A", priority=1, model=MODEL)
            tickets = [c.request_admission("A", priority=1, model=MODEL) for _ in range(2)]
            self.assertEqual(c._client_queued["A"], 2)

            self.assertFalse(c.wait_for_admission(tickets[0], timeout=0.05))
            self.assertEqual(c._client_queued["A"], 1, "timeout released more than one slot")

            self.assertFalse(c.wait_for_admission(tickets[1], timeout=0.05))
            self.assertEqual(c._client_queued["A"], 0)
        finally:
            c.close()

    def test_cancellation_releases_the_slot(self):
        c = controller()
        try:
            c.request_admission("A", priority=1, model=MODEL)
            entry = c.request_admission("A", priority=1, model=MODEL)
            self.assertIsNotNone(entry)
            cancelled = {"flag": False}
            outcome = {}

            def cancel_check():
                return cancelled["flag"]

            def wait():
                outcome["result"] = c.wait_for_admission(
                    entry, timeout=5.0, cancel_check=cancel_check
                )

            thread = threading.Thread(target=wait)
            thread.start()
            time.sleep(0.05)
            cancelled["flag"] = True
            thread.join(5)

            self.assertFalse(thread.is_alive(), "the waiter did not return after cancellation")
            self.assertFalse(outcome.get("result"))
            self.assertEqual(c._client_queued.get("A", 0), 0)
        finally:
            c.close()

    def test_double_release_cannot_go_negative(self):
        c = controller()
        try:
            c._client_queued["A"] = 1
            c._release_queued_slot("A")
            c._release_queued_slot("A")
            self.assertEqual(c._client_queued["A"], 0)
            c._release_queued_slot("A")
            self.assertGreaterEqual(c._client_queued["A"], 0)
        finally:
            c.close()

    def test_status_reports_queued_by_client(self):
        c = controller()
        try:
            c.request_admission("A", priority=1, model=MODEL)  # admitted
            c.request_admission("A", priority=1, model=MODEL)  # queued
            c.request_admission("A", priority=1, model=MODEL)  # queued
            c.request_admission("B", priority=1, model=MODEL)  # queued
            status = c.get_status()
            self.assertEqual(status["queued_by_client"], {"A": 2, "B": 1})
        finally:
            c.close()

    def test_cap_is_configurable(self):
        c = controller(max_queued_per_client=1)
        try:
            c.request_admission("A", priority=1, model=MODEL)
            self.assertIsNotNone(c.request_admission("A", priority=1, model=MODEL))
            self.assertIsNone(c.request_admission("A", priority=1, model=MODEL))
        finally:
            c.close()


class TestShutdownLifecycle(unittest.TestCase):
    def test_admission_after_close_is_rejected(self):
        c = controller()
        try:
            c.close()
            ticket = c.request_admission("A", priority=1, model=MODEL)
            self.assertIsNone(ticket, "a closed controller admitted new work")
            self.assertEqual(c.get_status()["active_by_client"], {})
        finally:
            c.close()

    def test_close_drains_unattended_queued_tickets(self):
        c = controller()
        try:
            c.request_admission("A", priority=1, model=MODEL)  # holds the only slot
            for _ in range(2):
                self.assertIsNotNone(c.request_admission("A", priority=1, model=MODEL))
            self.assertEqual(c.get_status()["queued"], 2)

            c.close()
            self.assertEqual(c.get_status()["queued"], 0)
            self.assertEqual(c._client_queued.get("A", 0), 0)
        finally:
            c.close()

    def test_waiter_wakes_with_shutdown_not_success(self):
        c = controller()
        try:
            c.request_admission("A", priority=1, model=MODEL)
            entry = c.request_admission("B", priority=1, model=MODEL)
            self.assertIsNotNone(entry)
            c.close()
            self.assertFalse(c.wait_for_admission(entry, timeout=0.05))
            self.assertEqual(entry._admission_state, "controller_shutdown")
        finally:
            c.close()

    def test_shutdown_then_wait_does_not_double_release(self):
        c = controller()
        try:
            c.request_admission("A", priority=1, model=MODEL)
            entry = c.request_admission("A", priority=1, model=MODEL)
            c.close()
            self.assertFalse(c.wait_for_admission(entry, timeout=0.05))
            self.assertEqual(c._client_queued.get("A", 0), 0)
            self.assertGreaterEqual(c._client_queued.get("A", 0), 0)
        finally:
            c.close()

    def test_queued_client_b_is_admitted_when_capacity_frees(self):
        c = controller()
        try:
            self.assertIsNotNone(c.request_admission("A", priority=1, model=MODEL))
            b = c.request_admission("B", priority=1, model=MODEL)
            self.assertIsNotNone(b)
            self.assertFalse(b.is_set(), "B was admitted while the only slot was held")

            c.release("A", priority=1, model=MODEL)
            self.assertTrue(b.is_set(), "B was never admitted after capacity freed")
            self.assertEqual(c._client_queued.get("B", 0), 0)
        finally:
            c.close()

    def test_zero_counters_are_dropped_not_retained(self):
        c = controller()
        try:
            c._client_queued["A"] = 1
            c._release_queued_slot("A")
            self.assertNotIn(
                "A", c._client_queued, "zero-valued identity state was retained"
            )
        finally:
            c.close()


if __name__ == "__main__":
    unittest.main()
