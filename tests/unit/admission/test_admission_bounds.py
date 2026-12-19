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
from gateway.admission_route_state import CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS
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
            # The outstanding probe has no knowable completion time, so the
            # gateway advertises a bounded recheck floor, never a schedule.
            self.assertEqual(
                second_diagnostic["circuit_retry_state"],
                "provider_circuit_probe_in_flight",
            )
            self.assertFalse(
                second_diagnostic["circuit_retry_deadline_known"]
            )
            self.assertEqual(
                second_diagnostic["retry_after_seconds"],
                CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS,
            )
            # A one-second hint is the lie that produced the retry storm.
            self.assertGreater(
                second_diagnostic["retry_after_seconds"], 1.0
            )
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
            self.assertEqual(
                diagnostic["retry_after_seconds"],
                CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS,
            )
            self.assertEqual(
                diagnostic["retry_not_before_monotonic"],
                clock.now + CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS,
            )
            # The stale OPEN deadline must not be published as a schedule.
            self.assertFalse(diagnostic["circuit_retry_deadline_known"])
            self.assertEqual(
                diagnostic["circuit_retry_state"],
                "provider_circuit_probe_in_flight",
            )
            # The gateway cannot prove the cooldown outlives the budget when
            # the probe's completion time is unknown.
            self.assertFalse(diagnostic["cooldown_exceeds_retry_budget"])
            self.assertEqual(controller.get_status()["queued"], 0)
            readiness = controller.retry_readiness("client-b", 1, "m")
            self.assertEqual(
                readiness["retry_after_seconds"],
                CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS,
            )
            self.assertFalse(readiness["circuit_retry_deadline_known"])
        finally:
            controller.close()

    def test_open_circuit_publishes_its_scheduled_probe_deadline(self):
        """A KNOWN recovery deadline stays an exact, keepable schedule."""
        clock = self.Clock(now=140.0)
        controller = AdmissionController(
            _config(circuit_breaker_probe_max=1), clock=clock,
        )
        try:
            route = controller._route("m")
            route.state = "OPEN"
            route.next_probe_at = 165.0
            diagnostic = {}

            ticket = controller.request_admission(
                client="client-b", priority=1, timeout=25.0, model="m",
                result_diagnostic=diagnostic,
            )

            self.assertIsNone(ticket)
            self.assertEqual(diagnostic["rejection_reason"], "provider_circuit_open")
            self.assertEqual(diagnostic["retry_after_seconds"], 25.0)
            self.assertTrue(diagnostic["circuit_retry_deadline_known"])
            self.assertEqual(
                diagnostic["circuit_retry_state"], "provider_circuit_open"
            )
            self.assertTrue(diagnostic["cooldown_exceeds_retry_budget"])
            readiness = controller.retry_readiness("client-b", 1, "m")
            self.assertEqual(readiness["retry_after_seconds"], 25.0)
            self.assertTrue(readiness["circuit_retry_deadline_known"])
        finally:
            controller.close()

    def test_recheck_floor_does_not_grow_with_probe_age(self):
        """A long-running probe must not push the caller's re-check later.

        A floor that grew with probe age would postpone every re-check
        further, so recovery latency would be bounded by the floor rather
        than by the provider. The floor is a rate limit on the caller, so
        it stays constant.
        """
        clock = self.Clock(now=140.0)
        controller = AdmissionController(
            _config(circuit_breaker_probe_max=1), clock=clock,
        )
        try:
            route = controller._route("m")
            route.state = "HALF_OPEN"
            route.next_probe_at = 130.0
            route.half_open_probes = 1

            first = {}
            controller.request_admission(
                client="client-b", priority=1, timeout=25.0, model="m",
                result_diagnostic=first,
            )
            # The probe has now been outstanding for a long time.
            clock.now = 140.0 + 600.0
            second = {}
            controller.request_admission(
                client="client-c", priority=1, timeout=25.0, model="m",
                result_diagnostic=second,
            )

            self.assertEqual(
                second["retry_after_seconds"],
                CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS,
            )
            self.assertEqual(
                second["retry_after_seconds"],
                first["retry_after_seconds"],
            )
            self.assertFalse(second["circuit_retry_deadline_known"])
        finally:
            controller.close()

    def test_cancelled_probe_releases_its_slot_and_restores_admission(self):
        """A cancelled recovery probe must free the single probe slot."""
        clock = self.Clock(now=140.0)
        controller = AdmissionController(
            _config(circuit_breaker_probe_max=1), clock=clock,
        )
        try:
            route = controller._route("m")
            route.state = "HALF_OPEN"
            route.next_probe_at = 130.0
            route.half_open_probes = 1

            blocked = {}
            ticket = controller.request_admission(
                client="client-b", priority=1, timeout=25.0, model="m",
                result_diagnostic=blocked,
            )
            self.assertIsNone(ticket)

            # The outstanding probe is cancelled: the slot is released.
            route.release_probe(clock.now)
            self.assertEqual(route.half_open_probes, 0)

            recovered = controller.request_admission(
                client="client-c", priority=1, timeout=25.0, model="m",
            )
            self.assertIsNotNone(recovered)
            self.assertTrue(recovered.is_set())
            self.assertEqual(route.half_open_probes, 1)
        finally:
            controller.close()

    def test_concurrent_callers_get_one_probe_and_bounded_floor_for_the_rest(self):
        """Concurrent callers must not multiply probe slots or retry hints."""
        clock = self.Clock(now=140.0)
        controller = AdmissionController(
            _config(circuit_breaker_probe_max=1), clock=clock,
        )
        try:
            route = controller._route("m")
            route.state = "HALF_OPEN"
            route.next_probe_at = 130.0
            route.half_open_probes = 1

            diagnostics = []
            tickets = []
            for index in range(5):
                diagnostic = {}
                tickets.append(controller.request_admission(
                    client="client-%d" % index, priority=1, timeout=25.0,
                    model="m", result_diagnostic=diagnostic,
                ))
                diagnostics.append(diagnostic)

            self.assertTrue(all(ticket is None for ticket in tickets))
            for diagnostic in diagnostics:
                self.assertEqual(
                    diagnostic["rejection_reason"], "provider_circuit_open"
                )
                self.assertFalse(diagnostic["circuit_retry_deadline_known"])
                self.assertEqual(
                    diagnostic["retry_after_seconds"],
                    CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS,
                )
            # Probe protection is intact: still exactly one outstanding probe.
            self.assertEqual(route.half_open_probes, 1)
            self.assertEqual(controller.get_status()["queued"], 0)
        finally:
            controller.close()

    def test_probe_success_closes_the_circuit_and_restores_admission(self):
        """Actual provider recovery must still work after the signalling fix."""
        clock = self.Clock(now=140.0)
        controller = AdmissionController(
            _config(circuit_breaker_probe_max=1), clock=clock,
        )
        try:
            route = controller._route("m")
            route.state = "HALF_OPEN"
            route.next_probe_at = 130.0
            route.half_open_probes = 1

            blocked = {}
            self.assertIsNone(controller.request_admission(
                client="client-b", priority=1, timeout=25.0, model="m",
                result_diagnostic=blocked,
            ))

            # The outstanding probe succeeds: the circuit closes.
            route.release_probe(clock.now)
            controller.report_success(model="m")
            self.assertEqual(route.state, "CLOSED")

            admitted = controller.request_admission(
                client="client-c", priority=1, timeout=25.0, model="m",
            )
            self.assertIsNotNone(admitted)
            self.assertTrue(admitted.is_set())
        finally:
            controller.close()

    def test_failed_probe_reopens_the_circuit_with_a_known_deadline(self):
        """A failed probe must reopen the circuit with a real schedule."""
        clock = self.Clock(now=140.0)
        controller = AdmissionController(
            _config(circuit_breaker_probe_max=1), clock=clock,
        )
        try:
            route = controller._route("m")
            route.state = "HALF_OPEN"
            route.next_probe_at = 130.0
            route.half_open_probes = 1

            route.release_probe(clock.now)
            controller.report_5xx(status=503, model="m")

            self.assertEqual(route.state, "OPEN")
            self.assertGreater(route.next_probe_at, clock.now)

            diagnostic = {}
            self.assertIsNone(controller.request_admission(
                client="client-c", priority=1, timeout=25.0, model="m",
                result_diagnostic=diagnostic,
            ))
            # A reopened circuit has a scheduled probe: a KNOWN deadline.
            self.assertTrue(diagnostic["circuit_retry_deadline_known"])
            self.assertEqual(
                diagnostic["circuit_retry_state"], "provider_circuit_open"
            )
            self.assertGreater(diagnostic["retry_after_seconds"], 0.0)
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
        from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key
        controller = AdmissionController(_config())
        try:
            target = make_target_dispatch_key("provider", "account", "env", "paused-model", "/v1/responses")
            controller.report_429(
                retry_after="60", model="paused-model", scope="model",
                scope_source="header", target_key=target,
            )
            rate_key = controller._model_rate_limit_key("paused-model", target)
            self.assertGreater(
                controller._model_rate_limits[rate_key].not_before,
                controller._clock(),
            )
            for i in range(3000):
                controller.record_token_usage(f"filler-{i}", 100, 100)
            self.assertGreater(
                controller._model_rate_limits[rate_key].not_before,
                controller._clock(),
            )
            self.assertEqual(
                controller._model_rate_limits[rate_key].reason, "upstream_429"
            )
        finally:
            controller.close()

    def test_model_rate_limit_streak_isolated_by_pinned_provider_target(self):
        from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key

        controller = AdmissionController(_config())
        try:
            target_a = make_target_dispatch_key(
                provider="provider-a", account="account-a",
                environment="staging", model="shared-model",
                endpoint="/v1/chat/completions",
            )
            target_b = make_target_dispatch_key(
                provider="provider-b", account="account-b",
                environment="staging", model="shared-model",
                endpoint="/v1/chat/completions",
            )
            controller.report_429(
                retry_after="30", model="shared-model", scope="model",
                scope_source="header", target_key=target_a,
            )
            ready_b = controller.retry_readiness(
                "client-b", 1, "shared-model", target_key=target_b,
            )
            blocked_a = controller.retry_readiness(
                "client-a", 1, "shared-model", target_key=target_a,
            )
            self.assertEqual(ready_b["rejection_reason"], "")
            self.assertEqual(blocked_a["rejection_reason"], "model_paused")

            key_a = controller._model_rate_limit_key("shared-model", target_a)
            key_b = controller._model_rate_limit_key("shared-model", target_b)
            self.assertNotEqual(key_a, key_b)
            controller.report_429(
                retry_after="0", model="shared-model", scope="model",
                target_key=target_b,
            )
            controller.report_success(
                model="shared-model", target_key=target_b,
            )
            self.assertEqual(controller._model_rate_limits[key_a].failure_streak, 1)
            self.assertEqual(controller._model_rate_limits[key_b].failure_streak, 0)
            controller.report_429(
                retry_after="30", model="shared-model", scope="model",
                target_key=target_a,
            )
            self.assertEqual(controller._model_rate_limits[key_a].failure_streak, 2)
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
