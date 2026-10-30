"""Deadline-aware ingress checks using fake clocks and known service time."""

from __future__ import annotations

import unittest

from gateway.admission import AdmissionController
from gateway.config import GatewayConfig
from gateway.runtime.coordinator import map_admission_rejection


def make_config(**overrides):
    values = dict(
        max_concurrent_global=4,
        max_concurrent_per_client=4,
        max_concurrent_per_model=1,
        model_max_concurrent=1,
        max_queue_size=4,
        max_queued_per_client=4,
        max_queue_wait_seconds=3,
        max_client_history=32,
    )
    values.update(overrides)
    return GatewayConfig(**values)


def observe_service(controller, model, seconds, output_tokens=None):
    for _ in range(3):
        controller.report_success(
            model=model,
            latency_seconds=seconds,
            output_tokens=output_tokens,
        )


class AdmissionPressureTests(unittest.TestCase):
    def test_short_known_burst_fits_deadline_and_releases_exactly_once(self):
        now = [20.0]
        cfg = make_config(max_concurrent_global=1)
        controller = AdmissionController(cfg, clock=lambda: now[0])
        observe_service(controller, "m", 0.5)
        active = controller.acquire("active", model="m")
        diagnostic = {}

        queued = controller.request_admission(
            "burst", model="m", timeout=1.0,
            result_diagnostic=diagnostic,
        )

        self.assertIsNotNone(queued)
        self.assertEqual(queued._admission_state, "queued")
        self.assertFalse(queued.is_set())
        self.assertEqual(diagnostic, {})
        controller.release("active", model="m", ticket=active)
        self.assertTrue(queued.is_set())
        controller.release("burst", model="m", ticket=queued)
        status = controller.get_status()
        self.assertEqual(status["active_upstream"], 0)
        self.assertEqual(status["accounting_anomalies"], 0)
        self.assertEqual(status["service_latency_by_model"][controller._model_key("m")]["samples"], 3)

    def test_known_backlog_that_exceeds_budget_is_shed_without_health_change(self):
        now = [50.0]
        cfg = make_config(max_concurrent_global=1)
        controller = AdmissionController(cfg, clock=lambda: now[0])
        observe_service(controller, "m", 1.0)
        active = controller.acquire("active", model="m")
        queued = controller.request_admission("queued", model="m", timeout=10)
        self.assertEqual(queued._admission_state, "queued")
        before_health = controller.get_status()["health_state"]
        diagnostic = {}

        rejected = controller.request_admission(
            "late", model="m", priority=1, timeout=1.5,
            result_diagnostic=diagnostic,
        )

        self.assertIsNone(rejected)
        self.assertEqual(diagnostic["rejection_reason"], "admission_deadline")
        self.assertEqual(diagnostic["retry_admission_reason"], "admission_deadline")
        self.assertEqual(diagnostic["service_latency_samples"], 3)
        self.assertEqual(diagnostic["matching_queued_requests"], 1)
        self.assertEqual(diagnostic["model_dispatch_cap"], 1)
        self.assertAlmostEqual(diagnostic["estimated_queue_delay_seconds"], 2.0)
        self.assertAlmostEqual(diagnostic["remaining_admission_budget_seconds"], 1.5)
        self.assertEqual(controller.get_status()["health_state"], before_health)
        self.assertEqual(controller._active_count, 1)
        self.assertEqual(len(controller._queue), 1)
        now[0] = 51.25
        snapshot = controller.get_status()
        self.assertAlmostEqual(snapshot["queue_oldest_age_seconds"], 1.25)
        self.assertEqual(
            snapshot["service_latency_by_model"][controller._model_key("m")]["samples"],
            3,
        )
        self.assertAlmostEqual(
            snapshot["service_latency_by_model"][controller._model_key("m")]["ewma_seconds"],
            1.0,
        )

        controller.release("active", model="m", ticket=active)
        self.assertTrue(queued.is_set())
        controller.release("queued", model="m", ticket=queued)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(controller._accounting_anomalies, 0)

    def test_no_service_history_uses_bounded_queue_without_prediction(self):
        cfg = make_config(max_concurrent_global=1, max_queue_size=1,
                         max_queued_per_client=1)
        controller = AdmissionController(cfg, clock=lambda: 80.0)
        active = controller.acquire("active", model="m")
        diagnostic = {}

        queued = controller.request_admission(
            "queued", model="m", timeout=0.1,
            result_diagnostic=diagnostic,
        )
        self.assertIsNotNone(queued)
        self.assertEqual(queued._admission_state, "queued")
        self.assertNotIn("estimated_queue_delay_seconds", diagnostic)
        self.assertEqual(len(controller._queue), 1)

        rejected_diag = {}
        rejected = controller.request_admission(
            "third", model="m", timeout=0.1,
            result_diagnostic=rejected_diag,
        )
        self.assertIsNone(rejected)
        self.assertEqual(rejected_diag["retry_admission_reason"], "gateway_queue_full")
        controller.release("active", model="m", ticket=active)
        controller.release("queued", model="m", ticket=queued)
        self.assertEqual(controller._active_count, 0)
        self.assertFalse(controller._client_queued)
        self.assertEqual(controller._accounting_anomalies, 0)

    def test_raw_service_seconds_not_token_normalized_latency_drive_estimate(self):
        now = [100.0]
        cfg = make_config(max_concurrent_global=1)
        controller = AdmissionController(cfg, clock=lambda: now[0])
        observe_service(controller, "m", 10.0, output_tokens=100)
        model_key = controller._model_key("m")
        status = controller.get_status()
        self.assertAlmostEqual(
            status["service_latency_by_model"][model_key]["ewma_seconds"], 10.0
        )
        self.assertAlmostEqual(controller._model_ewma_latency[model_key], 0.1)

        active = controller.acquire("active", model="m")
        diagnostic = {}
        rejected = controller.request_admission(
            "late", model="m", timeout=5.0,
            result_diagnostic=diagnostic,
        )

        self.assertIsNone(rejected)
        self.assertEqual(diagnostic["rejection_reason"], "admission_deadline")
        self.assertAlmostEqual(diagnostic["service_latency_ewma_seconds"], 10.0)
        self.assertAlmostEqual(diagnostic["estimated_queue_delay_seconds"], 10.0)
        self.assertAlmostEqual(diagnostic["remaining_admission_budget_seconds"], 5.0)
        controller.release("active", model="m", ticket=active)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(controller._accounting_anomalies, 0)

    def test_deadline_rejection_maps_to_typed_503(self):
        rejection = map_admission_rejection(
            {
                "rejection_reason": "admission_deadline",
                "retry_after_seconds": 4,
                "estimated_queue_delay_seconds": 8.5,
                "remaining_admission_budget_seconds": 2.0,
            },
            {},
        )
        self.assertEqual(rejection.downstream_status, 503)
        self.assertEqual(rejection.error_code, "GATEWAY_DEADLINE_UNLIKELY")
        self.assertIn("estimated gateway queue delay", rejection.error_message)
        self.assertEqual(rejection.retry_after, 4)


if __name__ == "__main__":
    unittest.main()
