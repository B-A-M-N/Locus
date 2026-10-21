#!/usr/bin/env python3
"""Regression tests for the FI gateway concurrency audit (2026-10-20).

Four defects, each with at least one test that fails on the pre-fix code:

P0  Adaptive concurrency was fed total logical-request time, so the gateway's
    own queue wait inflated the latency it used to decide whether to shrink a
    model's concurrency. Congestion therefore contracted the very limit that
    caused it, and because contraction also zeroes the success counter the
    growth path could not be reached again -- the limit latched at 1 while the
    ceiling was 8. Fixed by measuring upstream service time from the monotonic
    per-attempt start, and by comparing the EWMA against a rolling median
    baseline instead of the first sample ever observed.

P1  Staging requests were classified as client "unknown", because client
    identification matched only the primary /v1/... surfaces.

P1  Response headers and /__fi_gateway_status reported the PRIMARY controller,
    so staging diagnostics showed production's state.

P1  One model's 5xx streak degraded the whole environment, removing capacity
    from models that were never failing.

Each test that guards a fix is load-bearing: reverting the corresponding fix
makes it fail (see the module docstring in the commit message for the exact
revert used to check each one).
"""

import json
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
    RouteContext,
    resolve_route,
)

MODEL = "glm-5.3-flash"


class Clock:
    """Controllable monotonic clock so contraction timing is deterministic."""

    def __init__(self, start: float = 1000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class SlowUpstreamHandler(BaseHTTPRequestHandler):
    """Upstream that sleeps before answering, to force real queueing."""

    delay = 0.0
    body = json.dumps({
        "id": "msg_test",
        "model": MODEL,
        "content": [{"type": "text", "text": "ok"}],
        "usage": {"input_tokens": 10, "output_tokens": 2},
    }).encode()

    def do_POST(self):
        time.sleep(type(self).delay)
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        payload = type(self).body
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


class HandlerStateMixin(unittest.TestCase):
    """Save and restore the shared GatewayHandler class attributes.

    These are process-global; leaving them mutated leaks state into other test
    modules that run in the same interpreter.
    """

    names = (
        "admission_controller", "admission_controllers", "config",
        "environments", "log_file_handle",
    )

    def setUp(self):
        self._saved = {}
        for name in self.names:
            self._saved[name] = getattr(GatewayHandler, name, None)

    def tearDown(self):
        for name, value in self._saved.items():
            setattr(GatewayHandler, name, value)


# ---------------------------------------------------------------------------
# P0: latency accounting and the contraction baseline
# ---------------------------------------------------------------------------


class TestContractionBaseline(HandlerStateMixin):
    def _controller(self, clock, **kwargs):
        config = GatewayConfig(max_concurrent_per_model=4, **kwargs)
        return AdmissionController(config, clock=clock)

    def test_sustained_heavier_workload_does_not_contract(self):
        """A rolling baseline follows the workload instead of punishing it.

        Pre-fix the baseline was the first sample ever seen, so a workload that
        legitimately got heavier looked anomalous forever and kept halving
        capacity. Post-fix the baseline is the recent norm, so once the heavier
        workload has been running for a window there are no further
        contractions -- while the step itself still contracts (proved by the
        mid-phase assertion).
        """
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            for _ in range(40):
                controller.report_success(model=MODEL, latency_seconds=0.30)
                clock.advance(0.1)
            # A step up: this is a real change and may contract while the
            # baseline is still describing the old level.
            for _ in range(60):
                controller.report_success(model=MODEL, latency_seconds=1.20)
                clock.advance(0.1)
            mid = controller.get_status()["model_capacity"][MODEL]["latency_contractions"]
            self.assertGreaterEqual(
                mid, 1, "the step up itself should register as a contraction"
            )
            # ...but a sustained heavier workload must become the new normal.
            for _ in range(100):
                controller.report_success(model=MODEL, latency_seconds=1.20)
                clock.advance(0.1)
            capacity = controller.get_status()["model_capacity"][MODEL]
            self.assertEqual(
                capacity["latency_contractions"], mid,
                "the baseline never adapted to the heavier workload",
            )
            self.assertAlmostEqual(capacity["latency_baseline_seconds"], 1.20, places=2)
            self.assertEqual(capacity["latency_baseline_basis"], "rolling_median")
        finally:
            controller.close()

    def test_early_outlier_before_baseline_is_meaningful_does_not_contract(self):
        """One slow sample cannot contract before the baseline means anything."""
        clock = Clock(0.0)
        controller = self._controller(clock, latency_baseline_min_samples=8)
        try:
            for _ in range(3):
                controller.report_success(model=MODEL, latency_seconds=0.05)
                clock.advance(0.1)
            controller.report_success(model=MODEL, latency_seconds=5.0)
            # Materialise the model's limit so it appears in the status view:
            # a model only enters ``model_capacity`` once its limit is resolved.
            limit = controller._model_limit(MODEL)
            capacity = controller.get_status()["model_capacity"][MODEL]
            self.assertEqual(capacity["latency_contractions"], 0)
            self.assertEqual(limit, 4)
            self.assertEqual(capacity["concurrency_limit"], 4)
            self.assertEqual(capacity["latency_samples"], 4)
        finally:
            controller.close()

    def test_latency_contraction_does_not_block_recovery(self):
        """A slow response may halve the limit; it must not stop it climbing back.

        Pre-fix the contraction zeroed the success counter, so while the EWMA
        stayed above 2x baseline the >=3-success growth gate was unreachable and
        the limit was pinned -- which is what held glm-5.3-flash at 1 with the
        ceiling at 8.
        """
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            controller._model_limit(MODEL)  # materialise so it appears in the status view
            for _ in range(40):
                controller.report_success(model=MODEL, latency_seconds=0.30)
                clock.advance(0.1)
            self.assertEqual(
                controller.get_status()["model_capacity"][MODEL]["concurrency_limit"], 4
            )
            # A genuinely slow response contracts the limit...
            controller.report_success(model=MODEL, latency_seconds=3.0)
            clock.advance(0.1)
            self.assertEqual(
                controller.get_status()["model_capacity"][MODEL]["concurrency_limit"], 2
            )
            # ...and the next success must be able to grow it back.
            clock.advance(6.0)
            controller.report_success(model=MODEL, latency_seconds=3.0)
            self.assertGreater(
                controller.get_status()["model_capacity"][MODEL]["concurrency_limit"], 1,
                "growth was still blocked after a latency contraction",
            )
        finally:
            controller.close()

    def test_one_capacity_transition_per_observation(self):
        """A completion that just contracted must not also grow the limit.

        Pre-fix a single slow response could halve the limit and then raise it
        again in the same report_success call, which is how the limit bounced
        between 1 and 6 under a healthy workload.
        """
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            controller._model_limit(MODEL)
            for _ in range(40):
                controller.report_success(model=MODEL, latency_seconds=0.30)
                clock.advance(0.1)
            clock.advance(2.0)  # satisfy the growth time gate
            controller.report_success(model=MODEL, latency_seconds=3.0)
            self.assertEqual(
                controller.get_status()["model_capacity"][MODEL]["concurrency_limit"], 2,
                "the same completion both contracted and grew the limit",
            )
        finally:
            controller.close()

    def test_contraction_hold_down(self):
        """A contractible response cannot contract again inside the hold window."""
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            controller._model_limit(MODEL)
            for _ in range(40):
                controller.report_success(model=MODEL, latency_seconds=0.30)
                clock.advance(0.1)
            clock.advance(2.0)
            controller.report_success(model=MODEL, latency_seconds=3.0)
            clock.advance(1.0)
            controller.report_success(model=MODEL, latency_seconds=3.0)
            self.assertEqual(
                controller.get_status()["model_capacity"][MODEL]["latency_contractions"], 1,
                "a second contraction fired inside the hold window",
            )
            clock.advance(20.0)  # hold window has elapsed
            controller.report_success(model=MODEL, latency_seconds=3.0)
            self.assertEqual(
                controller.get_status()["model_capacity"][MODEL]["latency_contractions"], 2,
                "contraction never fired again after the hold window elapsed",
            )
        finally:
            controller.close()

    def test_contraction_hold_down_is_configurable(self):
        """With a zero hold the contraction fires on every eligible response."""
        clock = Clock(0.0)
        controller = self._controller(clock, latency_contraction_hold_seconds=0.0)
        try:
            controller._model_limit(MODEL)
            for _ in range(40):
                controller.report_success(model=MODEL, latency_seconds=0.30)
                clock.advance(0.1)
            clock.advance(2.0)
            controller.report_success(model=MODEL, latency_seconds=3.0)
            clock.advance(1.0)
            controller.report_success(model=MODEL, latency_seconds=3.0)
            self.assertEqual(
                controller.get_status()["model_capacity"][MODEL]["latency_contractions"], 2
            )
        finally:
            controller.close()

    def test_healthy_long_generation_does_not_contract(self):
        """A long generation is not pressure if it produced proportionally more.

        Raw duration cannot distinguish a 20s generation that produced 1500
        tokens from a 20s stall that produced 50. Normalising by output tokens
        can, which is the whole point of the workload-normalised signal.
        """
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            controller._model_limit(MODEL)
            # Baseline: ~0.01 seconds per output token.
            for _ in range(40):
                controller.report_success(
                    model=MODEL, latency_seconds=1.0, output_tokens=100
                )
                clock.advance(0.1)
            controller.report_success(
                model=MODEL, latency_seconds=20.0, output_tokens=1500
            )
            clock.advance(0.1)
            capacity = controller.get_status()["model_capacity"][MODEL]
            self.assertEqual(capacity["latency_basis"], "seconds_per_output_token")
            self.assertEqual(
                capacity["latency_contractions"], 0,
                "a 20s generation producing 1500 tokens was read as pressure",
            )
        finally:
            controller.close()

    def test_stall_on_few_tokens_still_contracts(self):
        """The mechanism still fires when the provider genuinely stalls."""
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            controller._model_limit(MODEL)
            for _ in range(40):
                controller.report_success(
                    model=MODEL, latency_seconds=1.0, output_tokens=100
                )
                clock.advance(0.1)
            controller.report_success(
                model=MODEL, latency_seconds=30.0, output_tokens=20
            )
            clock.advance(0.1)
            capacity = controller.get_status()["model_capacity"][MODEL]
            self.assertGreaterEqual(capacity["latency_contractions"], 1)
        finally:
            controller.close()

    def test_raw_duration_is_used_when_token_count_is_unknown(self):
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            controller._model_limit(MODEL)
            for _ in range(40):
                controller.report_success(model=MODEL, latency_seconds=0.30)
                clock.advance(0.1)
            controller.report_success(model=MODEL, latency_seconds=0.30)
            clock.advance(0.1)
            capacity = controller.get_status()["model_capacity"][MODEL]
            self.assertEqual(capacity["latency_basis"], "service_seconds")
            self.assertEqual(capacity["latency_contractions"], 0)
        finally:
            controller.close()

    def test_contraction_counter_is_per_model(self):
        """The contraction counter is exposed per model, not as a controller total."""
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            controller._model_limit(MODEL)
            controller._model_limit("other-model")
            for _ in range(40):
                controller.report_success(model=MODEL, latency_seconds=0.30)
                clock.advance(0.1)
            controller.report_success(model=MODEL, latency_seconds=3.0)
            clock.advance(0.1)
            controller.report_success(model="other-model", latency_seconds=0.05)
            clock.advance(0.1)
            capacity = controller.get_status()["model_capacity"]
            self.assertEqual(capacity[MODEL]["latency_contractions"], 1)
            self.assertEqual(capacity["other-model"]["latency_contractions"], 0)
        finally:
            controller.close()

    def test_sustained_step_up_still_contracts(self):
        """The contraction mechanism survives: this is not 'disable it'."""
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            for _ in range(40):
                controller.report_success(model=MODEL, latency_seconds=0.30)
                clock.advance(0.1)
            for _ in range(12):
                controller.report_success(model=MODEL, latency_seconds=1.20)
                clock.advance(0.1)
            capacity = controller.get_status()["model_capacity"][MODEL]
            self.assertGreaterEqual(capacity["latency_contractions"], 1)
        finally:
            controller.close()

    def test_queue_wait_is_excluded_from_the_reported_latency(self):
        """Queue congestion alone must not contract capacity.

        Drives the real HTTP path with a slow upstream and a per-model limit of
        1 so the second request genuinely waits in the gateway queue, then
        asserts the latency the controller acted on was upstream service time,
        not the queue wait.
        """
        SlowUpstreamHandler.delay = 0.5
        # Both servers must be threaded: the gateway needs to accept the second
        # request while the first is in flight, otherwise nothing ever queues.
        upstream = ThreadingHTTPServer(("127.0.0.1", 0), SlowUpstreamHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        with tempfile.NamedTemporaryFile(mode="w+", delete=False) as log_file:
            config = GatewayConfig(
                upstream=f"http://127.0.0.1:{upstream.server_port}",
                log_file=log_file.name,
                max_retries_small=0,
                max_concurrent_per_model=1,
            )
            controller = AdmissionController(config)
            GatewayHandler.admission_controller = controller
            GatewayHandler.admission_controllers = {config.provider_id: controller}
            GatewayHandler.config = config
            GatewayHandler.log_file_handle = open(log_file.name, "a", buffering=1)
            server = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                body = json.dumps({"model": MODEL, "input": "x"}).encode()
                url = f"http://127.0.0.1:{server.server_port}/v1/responses"

                def send():
                    request = urllib.request.Request(
                        url, data=body, method="POST",
                        headers={"Content-Type": "application/json"},
                    )
                    with urllib.request.urlopen(request, timeout=10) as response:
                        response.read()

                first = threading.Thread(target=send)
                first.start()
                time.sleep(0.15)  # let the first request take the only slot
                second = threading.Thread(target=send)
                second.start()
                first.join(timeout=15)
                second.join(timeout=15)
                capacity = controller.get_status()["model_capacity"][MODEL]
            finally:
                server.shutdown()
                upstream.shutdown()
                GatewayHandler.log_file_handle.close()
                controller.close()

            entries = []
            with open(log_file.name) as handle:
                for line in handle:
                    if line.strip():
                        entries.append(json.loads(line))

        completed = [e for e in entries if e.get("http_status") == 200]
        self.assertEqual(len(completed), 2, f"expected 2 completed rows, got {entries}")
        queued = max(completed, key=lambda e: e.get("admission_wait_ms", 0))
        service_ms = queued["upstream_service_ms"]
        wait_ms = queued["admission_wait_ms"]
        self.assertGreater(
            wait_ms, 200,
            "the second request was expected to wait in the gateway queue",
        )
        # Upstream service time is ~500ms. Pre-fix this figure was the whole
        # logical request (queue wait + service), i.e. >= 700ms here.
        self.assertGreater(service_ms, 200)
        self.assertLess(
            service_ms, 900,
            f"upstream_service_ms={service_ms:.0f} includes queue wait "
            f"(admission_wait_ms={wait_ms:.0f})",
        )
        # The whole point: congestion did not contract the model's capacity.
        self.assertEqual(capacity["latency_contractions"], 0)


# ---------------------------------------------------------------------------
# P1: staging client identification
# ---------------------------------------------------------------------------


class TestStagingClientIdentification(unittest.TestCase):
    def _handler(self, path, headers=None, route=None):
        handler = GatewayHandler.__new__(GatewayHandler)
        handler.path = path
        handler.headers = headers or {}
        handler.active_route = route
        return handler

    def setUp(self):
        self.config = GatewayConfig(
            upstream="https://production.example",
            upstreams={"staging": "https://staging.example"},
        )

    def test_environment_prefixed_paths_are_identified(self):
        cases = {
            "/staging/v1/responses": "codex",
            "/staging/v1/chat/completions": "openai-compatible",
            "/staging/v1/messages": "claude",
            "/staging/anthropic/v1/messages": "claude",
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                handler = self._handler(path, route=resolve_route(path, self.config))
                self.assertEqual(handler._identify_client(), expected)

    def test_primary_paths_are_unchanged(self):
        cases = {
            "/v1/responses": "codex",
            "/v1/chat/completions": "openai-compatible",
            "/v1/messages": "claude",
            "/anthropic/v1/messages": "claude",
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                handler = self._handler(path, route=resolve_route(path, self.config))
                self.assertEqual(handler._identify_client(), expected)

    def test_explicit_client_header_still_wins(self):
        handler = self._handler(
            "/staging/v1/responses",
            headers={"X-FI-Local-Client": "my-agent"},
            route=resolve_route("/staging/v1/responses", self.config),
        )
        self.assertEqual(handler._identify_client(), "my-agent")

    def test_unknown_surface_is_still_unknown(self):
        handler = self._handler(
            "/staging/v1/embeddings",
            route=resolve_route("/staging/v1/embeddings", self.config),
        )
        self.assertEqual(handler._identify_client(), "unknown")


# ---------------------------------------------------------------------------
# P1: environment-scoped observability
# ---------------------------------------------------------------------------


class TestEnvironmentScopedObservability(HandlerStateMixin):
    def _two_environments(self):
        config = GatewayConfig(
            upstream="https://production.example",
            upstreams={"staging": "https://staging.example"},
            log_enabled=False,
        )
        controllers = {
            config.provider_id: AdmissionController(
                config,
                route=RouteContext(config.provider_id, config.upstream, "/"),
            ),
            "staging": AdmissionController(
                config,
                route=RouteContext("staging", config.upstreams["staging"], "/"),
            ),
        }
        GatewayHandler.config = config
        GatewayHandler.admission_controllers = controllers
        GatewayHandler.admission_controller = controllers[config.provider_id]
        GatewayHandler.environments = {
            config.provider_id: config.upstream,
            "staging": config.upstreams["staging"],
        }
        return config, controllers

    def test_response_headers_reflect_the_requests_own_environment(self):
        config, controllers = self._two_environments()
        try:
            controllers["staging"].report_429(retry_after="30", model=MODEL)
            self.assertEqual(
                controllers["staging"].get_status()["health_state"], "rate_limited"
            )
            self.assertEqual(
                controllers[config.provider_id].get_status()["health_state"], "healthy"
            )

            handler = GatewayHandler.__new__(GatewayHandler)
            handler.active_route = RouteContext(
                "staging", config.upstreams["staging"], "/v1/responses"
            )
            headers = handler._gateway_response_headers(MODEL, 1)
            # Pre-fix this reported the PRIMARY controller, i.e. "healthy".
            self.assertEqual(headers["X-FI-Gateway-State"], "rate_limited")

            handler.active_route = RouteContext(
                config.provider_id, config.upstream, "/v1/responses"
            )
            primary = handler._gateway_response_headers(MODEL, 1)
            self.assertEqual(primary["X-FI-Gateway-State"], "healthy")
        finally:
            for controller in controllers.values():
                controller.close()

    def test_status_endpoint_reports_every_environment(self):
        config, controllers = self._two_environments()
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            controllers["staging"].report_429(retry_after="30", model=MODEL)
            with urllib.request.urlopen(
                f"http://127.0.0.1:{server.server_port}/__fi_gateway_status",
                timeout=5,
            ) as response:
                payload = json.loads(response.read())
        finally:
            server.shutdown()
            for controller in controllers.values():
                controller.close()

        # Primary fields stay at the top level for existing consumers.
        self.assertEqual(payload["environment"], config.provider_id)
        self.assertEqual(payload["health_state"], "healthy")
        # ...and the per-environment view separates staging from production.
        self.assertIn("environments", payload)
        self.assertEqual(
            payload["environments"]["staging"]["health_state"], "rate_limited"
        )
        self.assertEqual(
            payload["environments"][config.provider_id]["health_state"], "healthy"
        )


# ---------------------------------------------------------------------------
# P1: model failures must not remove capacity from other models
# ---------------------------------------------------------------------------


class TestModelFailureIsolation(unittest.TestCase):
    def _controller(self, clock=None, **kwargs):
        config = GatewayConfig(
            max_concurrent_global=8,
            degraded_max_concurrent=2,
            circuit_breaker_threshold=3,
            **kwargs,
        )
        return AdmissionController(config, clock=clock or Clock(0.0))

    def test_one_models_streak_does_not_degrade_the_environment(self):
        controller = self._controller()
        try:
            for _ in range(3):
                controller.report_5xx(status=503, model="glm-5.3-flash")
            status = controller.get_status()
            self.assertEqual(status["health_state"], "healthy")
            self.assertEqual(status["effective_max_concurrent"], 8)
            self.assertEqual(status["recent_5xx_models"], ["glm-5.3-flash"])
            # The failing model is still contained on its own.
            self.assertEqual(status["model_capacity"]["glm-5.3-flash"]["concurrency_limit"], 1)
            self.assertEqual(
                controller._route("glm-5.3-flash").state, "OPEN"
            )
        finally:
            controller.close()

    def test_breadth_of_failure_still_degrades_the_environment(self):
        controller = self._controller()
        try:
            for _ in range(2):
                controller.report_5xx(status=503, model="glm-5.3-flash")
            for _ in range(2):
                controller.report_5xx(status=503, model="deepseek-v4-flash")
            status = controller.get_status()
            self.assertEqual(status["health_state"], "degraded")
            # The bounded environment-wide safety limit still applies.
            self.assertEqual(status["effective_max_concurrent"], 2)
        finally:
            controller.close()

    def test_unattributed_failures_still_degrade_the_environment(self):
        controller = self._controller()
        try:
            for _ in range(3):
                controller.report_5xx(status=503)
            status = controller.get_status()
            self.assertEqual(status["health_state"], "degraded")
            self.assertEqual(status["recent_5xx_unattributed_count"], 3)
        finally:
            controller.close()

    def test_success_and_recovery_window_restore_health(self):
        """Degradation must not become sticky just because it needs breadth."""
        clock = Clock(0.0)
        controller = self._controller(clock)
        try:
            for _ in range(2):
                controller.report_5xx(status=503, model="glm-5.3-flash")
            controller.report_5xx(status=503, model="deepseek-v4-flash")
            self.assertEqual(controller.get_status()["health_state"], "degraded")
            controller.report_success(model="glm-5.3-flash", latency_seconds=0.05)
            controller.report_success(model="deepseek-v4-flash", latency_seconds=0.05)
            # Once the failure window has expired and the circuit recovery
            # window has elapsed, the environment serves at full width again.
            clock.advance(400.0)
            status = controller.get_status()
            self.assertEqual(status["health_state"], "healthy")
            self.assertEqual(status["recent_5xx_models"], [])
            self.assertEqual(status["effective_max_concurrent"], 8)
        finally:
            controller.close()


if __name__ == "__main__":
    unittest.main()
