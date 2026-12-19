from __future__ import annotations

import unittest

from gateway.admission import AdmissionController
from gateway.config import GatewayConfig


class TestPriorityAging(unittest.TestCase):
    def test_aged_background_work_is_not_starved_by_new_foreground_work(self):
        now = [100.0]
        controller = AdmissionController(
            GatewayConfig(
                max_concurrent_global=1,
                max_concurrent_per_client=1,
                max_concurrent_per_model=1,
                max_queue_size=8,
                max_queued_per_client=4,
            ),
            clock=lambda: now[0],
        )
        try:
            holder = controller.acquire(
                client="holder", priority=1, timeout=1, model="m")
            self.assertIsNotNone(holder)
            background = controller.request_admission(
                client="batch", priority=2, timeout=60, model="m")
            self.assertIsNotNone(background)
            now[0] += 31.0
            foreground = controller.request_admission(
                client="interactive", priority=0, timeout=60, model="m")
            self.assertIsNotNone(foreground)

            controller.release("holder", priority=1, model="m", ticket=holder)
            self.assertTrue(background.is_set())
            self.assertFalse(foreground.is_set())
            controller.release("batch", priority=2, model="m", ticket=background)
        finally:
            controller.close()


if __name__ == "__main__":
    unittest.main()
