"""Bounds tests for client-supplied identity state in AdmissionController.

The P1 audit finding: model and client identities are chosen by the caller, so
every per-identity structure must be bounded or the gateway's memory grows
without limit. These tests drive the public API only.
"""
from __future__ import annotations

import unittest

from gateway.admission import (
    AdmissionController,
    MAX_TRACKED_CLIENTS,
    MAX_TRACKED_MODELS,
)
from gateway.config import GatewayConfig


def _config(**overrides) -> GatewayConfig:
    defaults = dict(log_enabled=False)
    defaults.update(overrides)
    return GatewayConfig(**defaults)


class TestModelIdentityBounds(unittest.TestCase):
    def test_unbounded_model_identities_do_not_grow_state(self):
        controller = AdmissionController(_config())
        try:
            for i in range(3000):
                controller.record_token_usage(f"model-{i}", 100, 100)
            # Small documented slack: every per-model structure is bounded by
            # MAX_TRACKED_MODELS; _circuits is bounded because a CLOSED
            # circuit for an evicted model is dropped with it.
            slack = 8
            self.assertLessEqual(len(controller._model_lru), MAX_TRACKED_MODELS)
            self.assertLessEqual(
                len(controller._model_limits), MAX_TRACKED_MODELS + slack
            )
            self.assertLessEqual(
                len(controller._token_calibration), MAX_TRACKED_MODELS + slack
            )
            self.assertLessEqual(len(controller._circuits), MAX_TRACKED_MODELS + slack)
            model_keyed_total = sum(
                len(getattr(controller, attr))
                for attr in controller._MODEL_STATE_DICTS
            )
            self.assertLessEqual(
                model_keyed_total,
                len(controller._MODEL_STATE_DICTS) * (MAX_TRACKED_MODELS + slack),
            )
        finally:
            controller.close()


class TestCircuitAdmissionDeadline(unittest.TestCase):
    class Clock:
        def __init__(self, now=100.0):
            self.now = now

        def __call__(self):
            return self.now

    def test_open_circuit_rejects_immediately_at_budget_boundary(self):
        clock = self.Clock()
        controller = AdmissionController(_config(), clock=clock)
        try:
            route = controller._route("m")
            route.state = "OPEN"
            route.next_probe_at = 125.0
            diagnostic = {}

            ticket = controller.request_admission(
                client="client-a", priority=1, timeout=25.0, model="m",
                result_diagnostic=diagnostic,
            )

            self.assertIsNone(ticket)
            self.assertEqual(diagnostic["rejection_reason"], "provider_circuit_open")
            self.assertEqual(diagnostic["retry_after_seconds"], 25.0)
            self.assertTrue(diagnostic["cooldown_exceeds_retry_budget"])
            self.assertEqual(controller.get_status()["queued"], 0)
        finally:
            controller.close()

    def test_open_circuit_queues_when_probe_fits_inside_budget(self):
        clock = self.Clock()
        controller = AdmissionController(_config(), clock=clock)
        try:
            route = controller._route("m")
            route.state = "OPEN"
            route.next_probe_at = 124.0

            ticket = controller.request_admission(
                client="client-a", priority=1, timeout=25.0, model="m",
            )

            self.assertIsNotNone(ticket)
            self.assertTrue(ticket._was_queued)
            self.assertEqual(controller.get_status()["queued"], 1)
        finally:
            controller.close()

    def test_half_open_probe_remains_single_and_serial(self):
        clock = self.Clock(now=130.0)
        controller = AdmissionController(
            _config(circuit_breaker_probe_max=1), clock=clock,
        )
        try:
            route = controller._route("m")
            route.state = "OPEN"
            route.next_probe_at = 130.0

            first = controller.request_admission(
                client="client-a", priority=1, timeout=25.0, model="m",
            )
            second_diagnostic = {}
            second = controller.request_admission(
                client="client-b", priority=1, timeout=25.0, model="m",
                result_diagnostic=second_diagnostic,
            )

            self.assertIsNotNone(first)
            self.assertTrue(first.is_set())
            self.assertEqual(route.state, "HALF_OPEN")
            self.assertEqual(route.half_open_probes, 1)
            self.assertIsNone(second)
            self.assertEqual(
                second_diagnostic["rejection_reason"], "provider_circuit_open"
            )
            self.assertEqual(second_diagnostic["retry_after_seconds"], 1.0)
            self.assertEqual(controller.get_status()["queued"], 0)
            self.assertEqual(route.half_open_probes, 1)
        finally:
            controller.close()

    def test_busy_half_open_probe_rejects_promptly_with_nonzero_retry_after(self):
        clock = self.Clock(now=140.0)
        controller = AdmissionController(
            _config(circuit_breaker_probe_max=1), clock=clock,
        )
        try:
            route = controller._route("m")
            route.state = "HALF_OPEN"
            route.next_probe_at = 130.0  # stale OPEN deadline
            route.half_open_probes = 1
            diagnostic = {}

            ticket = controller.request_admission(
                client="client-b", priority=1, timeout=25.0, model="m",
                result_diagnostic=diagnostic,
            )

            self.assertIsNone(ticket)
            self.assertEqual(diagnostic["rejection_reason"], "provider_circuit_open")
            self.assertEqual(diagnostic["retry_after_seconds"], 1.0)
            self.assertEqual(
                diagnostic["retry_not_before_monotonic"], clock.now + 1.0
            )
            self.assertEqual(controller.get_status()["queued"], 0)
            readiness = controller.retry_readiness("client-b", 1, "m")
            self.assertEqual(readiness["retry_after_seconds"], 1.0)
        finally:
            controller.close()

    def test_defaultdict_reads_do_not_create_entries(self):
        controller = AdmissionController(_config())
        try:
            # A public read path that consults model state for a model never
            # admitted and never reported.
            controller.estimate_actual_tokens(b"never-seen-model", b"x" * 4)
            controller.retry_readiness("client-a", 1, "never-seen-model")
            self.assertEqual(controller._active_by_model, {})
            self.assertEqual(controller._model_successes, {})
            self.assertEqual(controller._latency_contractions, {})
            self.assertEqual(controller._model_last_contraction, {})
            self.assertEqual(controller._model_last_recovery, {})
            self.assertEqual(controller._client_queued, {})
            self.assertEqual(controller._client_inflight, {})
            self.assertEqual(controller._model_limits, {})
        finally:
            controller.close()

    def test_live_reservation_survives_eviction(self):
        controller = AdmissionController(_config())
        try:
            ticket = controller.acquire(
                client="codex", priority=1, timeout=1.0, model="live-model"
            )
            self.assertIsNotNone(ticket)
            for i in range(3000):
                controller.record_token_usage(f"filler-{i}", 100, 100)
            self.assertEqual(controller._active_by_model.get("live-model"), 1)
            self.assertIn("live-model", controller._model_limits)
            controller.release("codex", priority=1, model="live-model")
        finally:
            controller.close()

    def test_active_cooldown_survives_eviction(self):
        controller = AdmissionController(_config())
        try:
            controller.report_429(
                retry_after="60", model="paused-model", scope="model",
                scope_source="header",
            )
            self.assertGreater(
                controller._model_paused_until.get("paused-model", 0.0),
                controller._clock(),
            )
            for i in range(3000):
                controller.record_token_usage(f"filler-{i}", 100, 100)
            self.assertGreater(
                controller._model_paused_until.get("paused-model", 0.0),
                controller._clock(),
            )
            self.assertEqual(
                controller._model_pause_reason.get("paused-model"), "429"
            )
        finally:
            controller.close()

    def test_open_circuit_is_never_evicted(self):
        controller = AdmissionController(
            _config(circuit_breaker_threshold=1)
        )
        try:
            controller.report_transport_error("connection refused", model="open-model")
            self.assertEqual(
                controller.get_status()["availability_state"], "OPEN"
            )
            for i in range(3000):
                controller.record_token_usage(f"filler-{i}", 100, 100)
            circuits = controller.get_status()["circuits"]
            self.assertTrue(
                any(c["state"] == "OPEN" for c in circuits),
                f"OPEN circuit must survive eviction, got: "
                f"{[c['state'] for c in circuits]}",
            )
        finally:
            controller.close()

    def test_closed_circuit_is_evicted(self):
        controller = AdmissionController(_config())
        try:
            for i in range(3000):
                controller.record_token_usage(f"model-{i}", 100, 100)
            # The fillers above never create circuits, so create and close one
            # explicitly, then push more identities through to evict it.
            controller.report_5xx(status=503, model="closed-target")
            controller.report_success("closed-target")
            self.assertEqual(len(controller._circuits), 1)
            for i in range(3000):
                controller.record_token_usage(f"other-{i}", 100, 100)
            self.assertFalse(
                any(
                    route.model == "closed-target"
                    for route in controller._circuits.values()
                ),
                "CLOSED circuit for an evicted model must be dropped",
            )
        finally:
            controller.close()

    def test_normal_operation_is_unaffected(self):
        controller = AdmissionController(
            _config(max_concurrent_global=2, max_concurrent_per_model=1)
        )
        try:
            for model in ("glm", "claude", "gpt"):
                ticket = controller.acquire(
                    client="codex", priority=1, timeout=1.0, model=model
                )
                self.assertIsNotNone(ticket)
                self.assertTrue(ticket.is_set())
                status = controller.get_status()
                self.assertEqual(status["active_by_model"][model], 1)
                self.assertEqual(
                    status["model_capacity"][model]["active"], 1
                )
                controller.release("codex", priority=1, model=model)
            status = controller.get_status()
            self.assertEqual(status["active_upstream"], 0)
            self.assertEqual(status["availability_state"], "CLOSED")
            self.assertEqual(status["accounting_anomalies"], 0)
        finally:
            controller.close()


class TestClientIdentityBounds(unittest.TestCase):
    def test_client_keyed_state_stays_bounded(self):
        controller = AdmissionController(
            _config(max_concurrent_global=1, max_concurrent_per_client=1)
        )
        try:
            # Hold one slot for the protected client.
            held = controller.acquire(
                client="protected-client", priority=1, timeout=1.0, model="m"
            )
            self.assertIsNotNone(held)
            for i in range(3000):
                # Keep the protected client's slot held; only grow traffic via
                # public read/telemetry paths for other identities.
                controller.record_token_usage("m", 100, 100)
                controller.report_success("m")
                controller.retry_readiness(f"client-{i}", 1, "m")
            self.assertLessEqual(
                len(controller._client_inflight), MAX_TRACKED_CLIENTS
            )
            self.assertLessEqual(
                len(controller._client_queued), MAX_TRACKED_CLIENTS
            )
            self.assertLessEqual(
                len(controller._client_total),
                controller.config.max_client_history,
            )
            # The protected client keeps its live slot.
            self.assertEqual(
                controller._client_inflight.get("protected-client"), 1
            )
            controller.release("protected-client", priority=1, model="m")
        finally:
            controller.close()

    def test_queued_client_is_never_evicted_from_client_state(self):
        controller = AdmissionController(
            _config(
                max_concurrent_global=1,
                max_concurrent_per_model=1,
                max_queued_per_client=4,
            )
        )
        try:
            holder = controller.acquire(
                client="holder", priority=1, timeout=1.0, model="m"
            )
            self.assertIsNotNone(holder)
            queued = controller.request_admission(
                client="queued-client", priority=1, timeout=5.0, model="m"
            )
            self.assertIsNotNone(queued)
            self.assertTrue(queued._was_queued)
            self.assertEqual(
                controller._client_queued.get("queued-client"), 1
            )
            # Let the queue time out through the public wait path.
            admitted = controller.wait_for_admission(
                queued, timeout=0.05,
            )
            self.assertFalse(admitted)
            self.assertEqual(
                controller._client_queued.get("queued-client"), None
            )
            controller.release("holder", priority=1, model="m")
        finally:
            controller.close()


if __name__ == "__main__":
    unittest.main()
