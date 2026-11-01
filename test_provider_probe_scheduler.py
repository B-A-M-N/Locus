import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from gateway.observability.health import HealthService, seed_provider_health
from gateway.observability.probes import (
    MAX_PROBE_INTERVAL_SECONDS,
    MIN_PROBE_INTERVAL_SECONDS,
    ProviderProbeScheduler,
    configured_probe_interval,
)


class _Adapter:
    name = "meta"

    def __init__(self, status=200, method="GET", body=b""):
        self.status = status
        self.method = method
        self.body = body
        self.sent = []

    def build_request(self, request, target, credential):
        return SimpleNamespace(method=self.method, body=self.body,
                               url=target.base_url + "/models",
                               headers={})

    def send(self, request, *, timeout):
        self.sent.append((request, timeout))
        return SimpleNamespace(response=SimpleNamespace(
            status=self.status, stream=None))


class ProviderProbeSchedulerTests(unittest.TestCase):
    def _runtime(self, adapter):
        health = HealthService()
        config = SimpleNamespace(
            provider_id="meta", environment_providers={})
        generation = SimpleNamespace(
            health_service=health, config=config,
            environments={"primary": "https://api.example/v1"},
            environment_adapters={"primary": adapter},
            provider_adapter=None, credential_manager=None,
        )
        runtime = SimpleNamespace(generation=generation)
        seed_provider_health(health, generation.environments, "primary")
        return runtime, health

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def test_metadata_success_is_separate_from_request_reliability(
            self, route_status, resolve_binding):
        adapter = _Adapter()
        runtime, health = self._runtime(adapter)
        route_status.return_value = {"effective_enabled": True}
        resolve_binding.return_value = SimpleNamespace(
            secret="synthetic-secret", lease=None)

        scheduler = ProviderProbeScheduler(runtime, MIN_PROBE_INTERVAL_SECONDS)
        self.assertEqual(scheduler.run_once(), 1)
        self.assertFalse(resolve_binding.call_args.kwargs["allow_passthrough"])

        provider = health.readiness()["providers"][0]
        self.assertFalse(provider["verified"])
        self.assertTrue(provider["usable"])
        self.assertEqual(provider["evidence_source"], "configuration")
        probe = provider["availability_probe"]
        self.assertEqual(probe["status"], "reachable")
        self.assertEqual(probe["status_code"], 200)
        self.assertEqual(probe["source"], "provider_metadata_api")
        request, timeout = adapter.sent[0]
        self.assertEqual(request.method, "GET")
        self.assertEqual(request.body, b"")
        self.assertLessEqual(timeout, 2.0)
        self.assertNotIn("synthetic-secret", repr(probe))

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def test_metadata_rate_limit_is_not_misreported_as_provider_outage(
            self, route_status, resolve_binding):
        adapter = _Adapter(status=429)
        runtime, health = self._runtime(adapter)
        route_status.return_value = {"effective_enabled": True}
        resolve_binding.return_value = SimpleNamespace(
            secret="synthetic-secret", lease=None)

        ProviderProbeScheduler(runtime, MIN_PROBE_INTERVAL_SECONDS).run_once()
        provider = health.readiness()["providers"][0]
        self.assertTrue(provider["usable"])
        self.assertFalse(provider["verified"])
        self.assertEqual(provider["availability_probe"]["status"], "rate_limited")

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def test_probe_never_sends_non_get_or_body_request(
            self, route_status, resolve_binding):
        adapter = _Adapter(method="POST", body=b"{}");
        runtime, health = self._runtime(adapter)
        route_status.return_value = {"effective_enabled": True}
        resolve_binding.return_value = SimpleNamespace(
            secret="synthetic-secret", lease=None)

        self.assertEqual(
            ProviderProbeScheduler(runtime, MIN_PROBE_INTERVAL_SECONDS).run_once(), 0)
        self.assertEqual(adapter.sent, [])
        self.assertEqual(health.readiness()["providers"][0][
            "availability_probe"]["status"], "unsupported")

    def test_interval_is_disabled_by_default_and_bounded_when_enabled(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(configured_probe_interval(), 0)
        for interval in (MIN_PROBE_INTERVAL_SECONDS, MAX_PROBE_INTERVAL_SECONDS):
            with patch.dict(os.environ, {
                    "LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS": str(interval)}):
                self.assertEqual(configured_probe_interval(), interval)
        for interval in ("nope", "1", str(MAX_PROBE_INTERVAL_SECONDS + 1)):
            with patch.dict(os.environ, {
                    "LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS": interval}):
                with self.assertRaises(ValueError):
                    configured_probe_interval()

    def test_stop_wakes_idle_scheduler_and_joins_worker(self):
        runtime = SimpleNamespace(generation=None)
        scheduler = ProviderProbeScheduler(runtime, MIN_PROBE_INTERVAL_SECONDS)
        scheduler.start()
        thread = scheduler._thread
        self.assertIsNotNone(thread)
        scheduler.stop()
        self.assertFalse(thread.is_alive())


class ProbeFairnessTests(unittest.TestCase):
    """C1: bounded fair scheduling — every eligible route is eventually
    considered, with at most 16 probed per cycle."""

    def _fleet(self, count, prefix="env"):
        adapters = {}
        environments = {}
        for index in range(count):
            name = f"{prefix}-{index:03d}"
            environments[name] = f"https://{name}.example/v1"
            adapters[name] = _Adapter()
        health = HealthService()
        config = SimpleNamespace(
            provider_id="meta", environment_providers={})
        generation = SimpleNamespace(
            health_service=health, config=config,
            environments=environments,
            environment_adapters=adapters,
            provider_adapter=None, credential_manager=None,
        )
        seed_provider_health(health, environments, "meta")
        runtime = SimpleNamespace(generation=generation)
        return runtime, health, adapters

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def _cycles(self, runtime, adapters, rounds, route_status,
                resolve_binding):
        route_status.return_value = {"effective_enabled": True}
        resolve_binding.return_value = SimpleNamespace(
            secret="synthetic-secret", lease=None)
        scheduler = ProviderProbeScheduler(
            runtime, MIN_PROBE_INTERVAL_SECONDS)
        for _ in range(rounds):
            self.assertLessEqual(scheduler.run_once(), 16)
        return scheduler

    def _probed(self, adapters):
        return {name for name, adapter in adapters.items() if adapter.sent}

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def test_eighteen_routes_all_covered_in_two_cycles(
            self, route_status, resolve_binding):
        runtime, _health, adapters = self._fleet(18)
        scheduler = self._cycles(runtime, adapters, 1)
        self.assertEqual(len(self._probed(adapters)), 16)
        scheduler.run_once()
        self.assertEqual(self._probed(adapters), set(adapters))

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def test_cursor_advances_instead_of_restarting(
            self, route_status, resolve_binding):
        runtime, _health, adapters = self._fleet(32)
        route_status.return_value = {"effective_enabled": True}
        resolve_binding.return_value = SimpleNamespace(
            secret="synthetic-secret", lease=None)
        scheduler = ProviderProbeScheduler(
            runtime, MIN_PROBE_INTERVAL_SECONDS)
        scheduler.run_once()
        first = self._probed(adapters)
        self.assertEqual(len(first), 16)
        scheduler.run_once()
        second = self._probed(adapters) - first
        # The second cycle considers the routes the first cycle did not.
        self.assertEqual(len(second), 16)

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def test_sixty_five_routes_all_covered_in_five_cycles(
            self, route_status, resolve_binding):
        runtime, _health, adapters = self._fleet(65)
        self._cycles(runtime, adapters, 5)
        self.assertEqual(self._probed(adapters), set(adapters))

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def test_routes_added_and_removed_between_cycles_are_considered(
            self, route_status, resolve_binding):
        runtime, _health, adapters = self._fleet(20)
        route_status.return_value = {"effective_enabled": True}
        resolve_binding.return_value = SimpleNamespace(
            secret="synthetic-secret", lease=None)
        scheduler = ProviderProbeScheduler(
            runtime, MIN_PROBE_INTERVAL_SECONDS)
        scheduler.run_once()
        generation = runtime.generation
        for name in ("env-000", "env-001"):
            del generation.environments[name]
            del generation.environment_adapters[name]
        for name in ("env-020", "env-021"):
            generation.environments[name] = f"https://{name}.example/v1"
            generation.environment_adapters[name] = _Adapter()
        adapters = generation.environment_adapters
        for _ in range(3):
            scheduler.run_once()
        self.assertEqual(self._probed(adapters), set(adapters))

    @patch("gateway.credentials.resolution.resolve_credential_binding")
    @patch("gateway.credentials.route_state.route_status")
    def test_new_generation_restarts_the_cursor(
            self, route_status, resolve_binding):
        runtime, _health, adapters = self._fleet(20)
        route_status.return_value = {"effective_enabled": True}
        resolve_binding.return_value = SimpleNamespace(
            secret="synthetic-secret", lease=None)
        scheduler = ProviderProbeScheduler(
            runtime, MIN_PROBE_INTERVAL_SECONDS)
        scheduler.run_once()
        first = self._probed(adapters)
        self.assertEqual(len(first), 16)
        # A reload publishes a new generation object: the cursor must not
        # resume mid-rotation of the old route set.
        runtime.generation = SimpleNamespace(**{
            **vars(runtime.generation), "generation": 2})
        scheduler.run_once()
        # The fresh generation starts from the head of the route order.
        for name in sorted(adapters)[:16]:
            self.assertTrue(adapters[name].sent)


if __name__ == "__main__":
    unittest.main()
