#!/usr/bin/env python3
"""
Regression tests for the gateway's recovery-path deadlock.

Failure chain observed in production (2026-10-02)
-------------------------------------------------
    provider degradation
      -> circuit opens
      -> recovery probe is needed to earn a success and close the circuit
      -> admission rejects the probe (capacity / degraded / thread parking)
      -> the circuit can never observe a success
      -> permanently wedged degraded state against a provider that was healthy

The gateway was left serving 503s for ~90 minutes while direct calls to the same
provider returned HTTP 200 in under 600 ms.

Three independent defects, one per test class below:

1. Known-model requests parked a thread for the entire queue wait on an open
   circuit instead of failing fast, saturating admission.
2. Ordinary capacity and degraded-state rules also rejected the circuit's own
   recovery probe, so the breaker blocked its only route to closing.
3. A breaker whose probes kept failing oscillated OPEN forever with no path back
   to serving.
"""

from __future__ import annotations

import os
import sys
import time

import pytest

from fi_gateway import AdmissionController, GatewayConfig


def _open_circuit(controller: AdmissionController, model: str, times: int = 3) -> None:
    route = controller._route(model)
    for _ in range(times):
        route.record_failure("transport", 0, time.monotonic())


class TestOpenCircuitFailsFast:
    """A caller that cannot be served before its deadline must be told so."""

    def test_known_model_fails_fast_instead_of_parking(self):
        """
        Regression: with a 30s recovery window and a caller willing to wait
        0.2s, the old code enqueued and slept. Repeated calls saturated the queue
        and admission stopped draining.
        """
        config = GatewayConfig(
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=30.0,
            circuit_breaker_max_recovery_seconds=30.0,
            max_queue_wait_seconds=300.0,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        _open_circuit(controller, "deepseek-v4-flash")

        started = time.monotonic()
        admitted = controller.acquire(
            client="codex", priority=1, timeout=0.2, model="deepseek-v4-flash"
        )
        elapsed = time.monotonic() - started

        assert admitted is None, "must reject, not queue behind an open circuit"
        assert elapsed < 0.15, f"must fail fast, took {elapsed:.3f}s"
        assert controller.get_status()["queued"] == 0, "must not hold a queue slot"
        controller.close()

    def test_rejection_reason_is_actionable(self):
        config = GatewayConfig(
            circuit_breaker_threshold=1, circuit_breaker_recovery_seconds=30.0,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        _open_circuit(controller, "m")
        diag = controller.admission_diagnostic("codex", 1, "m")
        assert diag["rejection_reason"] == "provider_circuit_open"
        assert diag["retry_after_seconds"] > 0, "caller must learn when to retry"
        controller.close()

    def test_model_less_caller_still_fails_fast(self):
        """No model means no safe route to resume onto."""
        config = GatewayConfig(
            circuit_breaker_threshold=3, max_concurrent_global=4,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        for _ in range(3):
            controller.report_5xx(503)
        started = time.monotonic()
        assert controller.acquire(client="claude", priority=0, timeout=5.0) is None
        assert time.monotonic() - started < 0.2
        controller.close()


class TestQueuedAdmissionCancellation:
    def test_disconnected_waiter_is_removed_before_slot_release(self):
        config = GatewayConfig(
            max_concurrent_global=1,
            max_concurrent_per_model=1,
            max_queue_wait_seconds=1.0,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        active = controller.acquire(
            client="codex", priority=1, timeout=0.2, model="glm"
        )
        queued = controller.request_admission(
            client="codex", priority=1, timeout=1.0, model="glm"
        )

        assert active is not None and active.is_set()
        assert queued is not None and queued._was_queued
        assert controller.get_status()["queued"] == 1

        admitted = controller.wait_for_admission(
            queued, timeout=1.0, cancel_check=lambda: True
        )

        assert admitted is False
        assert queued._admission_state == "client_disconnected"
        assert controller.get_status()["queued"] == 0
        controller.release("codex", priority=1, model="glm")
        assert controller.get_status()["active_upstream"] == 0
        controller.close()


class TestProbeIsNotBlocked:
    """The breaker must never reject the request that would close it."""

    def test_half_open_probe_bypasses_degraded_capacity(self):
        config = GatewayConfig(
            max_concurrent_global=2,
            degraded_max_concurrent=1,
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.05,
            circuit_breaker_max_recovery_seconds=0.05,
            max_queue_wait_seconds=0.3,
            environment_degradation_min_models=2,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        # One attributed model 5xx is contained by that model's own circuit and
        # limit; the environment stays healthy until failure breadth is shown.
        controller.report_5xx(status=503, model="glm")
        assert controller._health_state == "healthy", (
            "a single failing model must not degrade the whole environment"
        )
        # A second distinct failing model crosses environment_degradation_min_models
        # and degrades the environment as the model-aware policy intends.
        controller.report_5xx(status=503, model="claude")
        assert controller._health_state == "degraded"

        time.sleep(0.06)  # let the recovery window elapse
        route = controller._route("glm")
        assert route.can_attempt(time.monotonic()) is True
        assert route.state == "HALF_OPEN"

        assert controller._is_recovery_probe("glm") is True
        # The probe must be admissible even though environment capacity is
        # degraded; breaker probes do not rewrite the model's learned target.
        admitted = controller.acquire(client="codex", priority=1, timeout=0.3, model="glm")
        assert admitted is not None, "degraded/capacity must not block the probe"
        assert admitted.is_set()

        controller.release("codex", 1, "glm")
        controller.report_success(model="glm", latency_seconds=0.01)
        assert controller._route("glm").state == "CLOSED"
        controller.close()

    def test_single_model_failure_is_contained(self):
        """A single model's 5xx streak is circuit-scoped and does not rewrite caps."""
        config = GatewayConfig(
            max_concurrent_global=4,
            max_concurrent_per_model=4,
            degraded_max_concurrent=1,
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.05,
            environment_degradation_min_models=2,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        controller.report_5xx(status=503, model="glm")
        # The unhealthy model is contained by its circuit; its target stays 4.
        assert controller._model_limit("glm") == 4
        # ...but a healthy model keeps its full allowance and the environment
        # is not degraded by one bad route.
        assert controller._health_state == "healthy"
        assert controller._model_limit("claude") == 4
        admitted = controller.acquire(client="codex", priority=1, timeout=0.2, model="claude")
        assert admitted is not None and admitted.is_set()
        controller.release("codex", 1, "claude")
        controller.close()

    def test_single_model_transport_error_does_not_degrade(self):
        """A single model's transport fault opens only its own circuit.

        Regression for the merged degradation decision: the old
        report_transport_error degraded the whole environment whenever any one
        model's circuit opened, even though an isolated model 5xx cannot. One
        model failing transport must stay contained and leave the environment
        healthy so healthy models keep their full allowance.
        """
        config = GatewayConfig(
            max_concurrent_global=4,
            max_concurrent_per_model=4,
            degraded_max_concurrent=1,
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.05,
            environment_degradation_min_models=2,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        controller.report_transport_error("connection reset by peer", model="glm")
        # The model's own circuit opened (threshold=1)...
        assert controller._route("glm").state == "OPEN"
        # ...but the environment is not degraded and a healthy model is untouched.
        assert controller._health_state == "healthy"
        assert controller._model_limit("claude") == 4
        admitted = controller.acquire(client="codex", priority=1, timeout=0.2, model="claude")
        assert admitted is not None and admitted.is_set()
        controller.release("codex", 1, "claude")
        controller.close()

    def test_transport_error_breadth_degrades_environment(self):
        """Failures across the configured number of distinct models do degrade.

        The merged decision still bounds a genuine environment-wide transport
        outage: once failures span environment_degradation_min_models distinct
        models, the environment degrades as designed.
        """
        config = GatewayConfig(
            max_concurrent_global=4,
            degraded_max_concurrent=1,
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.05,
            environment_degradation_min_models=2,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        controller.report_transport_error("connection reset", model="glm")
        assert controller._health_state == "healthy"
        controller.report_transport_error("tls handshake failed", model="claude")
        assert controller._health_state == "degraded"
        controller.close()

    def test_probe_success_restores_serving(self):
        """End-to-end: degraded + open -> probe -> success -> serving again."""
        config = GatewayConfig(
            max_concurrent_global=4,
            degraded_max_concurrent=1,
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.05,
            circuit_breaker_max_recovery_seconds=0.05,
            max_queue_wait_seconds=0.3,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        controller.report_5xx(status=503, model="glm")
        time.sleep(0.06)

        admitted = controller.acquire(client="codex", priority=1, timeout=0.3, model="glm")
        assert admitted is not None and admitted.is_set()
        controller.release("codex", 1, "glm")
        controller.report_success(model="glm", latency_seconds=0.01)

        status = controller.get_status()
        assert status["circuits"][0]["state"] == "CLOSED"
        # A fresh request must now be admitted normally.
        again = controller.acquire(client="codex", priority=1, timeout=0.3, model="glm")
        assert again is not None and again.is_set()
        controller.release("codex", 1, "glm")
        controller.close()

    def test_probe_still_respects_a_model_pause(self):
        """
        The exemption is for recovery capacity, not correctness. An explicit
        provider pause (e.g. a 429 cooldown) must still hold.
        """
        config = GatewayConfig(
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.05,
            circuit_breaker_max_recovery_seconds=0.05,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        controller.report_5xx(status=503, model="glm")
        time.sleep(0.06)
        controller.report_429(retry_after="30", model="glm", scope="model")

        admitted = controller.acquire(client="codex", priority=1, timeout=0.2, model="glm")
        assert admitted is None, "an explicit model pause must still be honoured"
        controller.close()


class TestFlappingIsBounded:
    """A breaker that will not converge must get a clean serving window."""

    def test_force_closes_after_max_open_cycles(self):
        config = GatewayConfig(
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.01,
            circuit_breaker_max_recovery_seconds=0.01,
            circuit_breaker_max_open_cycles=3,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        route = controller._route("m")

        states = []
        for _ in range(8):
            controller.report_5xx(status=503, model="m")
            states.append(route.state)
            time.sleep(0.02)
            # Probe fires and fails again.
            route.next_probe_at = time.monotonic() - 1
            if route.can_attempt(time.monotonic()) and route.state == "HALF_OPEN":
                route.begin_attempt(time.monotonic())
                route.record_failure("transport", 0, time.monotonic())
            if route.state == "CLOSED":
                break

        assert route.state == "CLOSED", (
            f"breaker never converged; states seen: {states}"
        )
        assert "force_closed" in route.last_transition_reason
        controller.close()

    def test_normal_single_failure_does_not_force_close(self):
        """A brief blip must not be mistaken for flapping."""
        config = GatewayConfig(
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.01,
            circuit_breaker_max_recovery_seconds=0.01,
            circuit_breaker_max_open_cycles=3,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        controller.report_5xx(status=503, model="m")
        time.sleep(0.02)
        route = controller._route("m")
        assert route.can_attempt(time.monotonic()) is True
        assert route.state == "HALF_OPEN", "one blip should probe, not force-close"
        controller.close()

    def test_config_validates_the_new_knob(self):
        config = GatewayConfig(circuit_breaker_max_open_cycles=3)
        assert validate(config)
        config.circuit_breaker_max_open_cycles = 0
        with pytest.raises(
            ValueError,
            match="circuit breaker max open cycles must be positive",
        ):
            validate(config)
        config.circuit_breaker_max_open_cycles = -1
        with pytest.raises(
            ValueError,
            match="circuit breaker max open cycles must be positive",
        ):
            validate(config)


def validate(config: GatewayConfig) -> str:
    from fi_gateway import validate_gateway_config

    return validate_gateway_config(config)

class TestHealthyStreamIsNeverWithheld:
    """
    Regression: the legacy empty-completion probe was applied to the FIRST chunk
    of a normal stream.

    A healthy SSE stream opens with ``response.created`` -- an event that
    legitimately contains no assistant text yet. The probe concluded the whole
    response was empty and withheld it, so every real request failed with
    ``upstream returned a non-progressing completion`` while the shared guard had
    correctly classified the same chunk as VALID.

    The shared guard is the authority; the legacy probe may only speak when the
    guard is unavailable, and then only for a terminal event.
    """

    def test_progress_opening_event_is_not_non_progressing(self):
        import json as _json

        from fi_gateway import _legacy_non_progressing

        config = GatewayConfig(log_enabled=False)
        opening = (
            b"event: response.created\ndata: "
            + _json.dumps({
                "type": "response.created", "sequence_number": 0,
                "response": {"id": "resp_x", "status": "in_progress"},
            }).encode()
            + b"\n\n"
        )
        assert _legacy_non_progressing(opening, config) is True, (
            "this probe is unsound by design; it must never be consulted for a "
            "non-terminal event"
        )

    def test_guard_classifies_the_same_event_as_valid(self):
        import json as _json

        guard_dir = os.path.join(
            os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..")),
            "runaway_guard")
        if not os.path.isdir(guard_dir):
            # Credential isolation: on PR runs the trusted provision-guard
            # job does not execute and the private mirror sibling is
            # absent; this assertion is enforced on the trusted post-merge
            # run where the sibling always exists.
            import pytest
            pytest.skip(
                "the pinned runaway_guard sibling checkout is not present; "
                "the guard-parity comparison needs its source")
        sys.path.insert(0, guard_dir)
        from runaway_guard.compat import GuardBridge

        opening = (
            b"event: response.created\ndata: "
            + _json.dumps({
                "type": "response.created", "sequence_number": 0,
                "response": {"id": "resp_x", "status": "in_progress"},
            }).encode()
            + b"\n\n"
        )
        verdict = GuardBridge(logical_request_id="r").classify(
            opening, input_tokens=100, http_status=200
        )
        assert verdict.is_no_progress is False, verdict.disposition

    def test_gateway_gives_the_guard_veto(self):
        """
        With a guard bridge attached, a non-terminal opening chunk must never be
        withheld as a non-progressing completion.
        """
        from fi_gateway import GatewayConfig as _Cfg

        assert _Cfg().stub_large_prompt_tokens == 32_000
        # The structural guard in the gateway: legacy_may_speak is False
        # whenever a guard bridge exists.
        #
        # The streaming writer OWNS this rule. It was extracted from
        # fi_gateway.py into gateway/streaming_writer.py, which owns
        # incremental downstream writes. Assert against that owner so the
        # invariant cannot silently regress into a compatibility facade.
        repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
        owner = os.path.join(repo_root, "gateway", "streaming_writer.py")
        source = open(owner, encoding="utf-8").read()
        assert "legacy_may_speak" in source, (
            "the legacy probe must be gated on guard availability"
        )
        assert 'getattr(self, "guard_bridge", None) is None' in source
