"""Adaptive governor recovery, capacity authority, and telemetry regressions."""
from __future__ import annotations

import unittest

from gateway.admission import AdmissionController
from gateway.config import GatewayConfig


class Clock:
    """Deterministic controllable clock (drives the controller's ``_clock``)."""

    def __init__(self):
        self.t = 0.0

    def advance(self, dt: float) -> None:
        self.t += dt

    def __call__(self) -> float:
        return self.t


def _config(**overrides) -> GatewayConfig:
    kwargs = dict(
        max_concurrent_global=24,
        max_concurrent_per_client=16,
        max_concurrent_per_model=8,
        model_max_concurrent=8,
        adaptive_recovery_interval_seconds=0.0,
        latency_baseline_window=32,
        latency_baseline_min_samples=8,
        latency_contraction_ratio=2.0,
        latency_contraction_hold_seconds=3600.0,
        log_enabled=False,
    )
    kwargs.update(overrides)
    return GatewayConfig(**kwargs)


class AdaptiveGovernorRecoveryTests(unittest.TestCase):
    def _healthy_series(self, clock, ctl, model="muse", n=8):
        for _ in range(n):
            ctl.report_success(model=model, latency_seconds=2.0, output_tokens=100)
            clock.advance(1.0)

    def _degraded_series(self, clock, ctl, model="muse", n=12):
        for _ in range(n):
            ctl.report_success(model=model, latency_seconds=20.0, output_tokens=100)
            clock.advance(1.0)

    def test_status_exposes_floor_queue_and_successful_output_throughput(self):
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            ctl._set_model_limit(key, 1)
            ctl._model_capacity_reduction_reason[key] = "availability_failure"
            for _ in range(2):
                ctl.report_success(model=model, latency_seconds=1.0, output_tokens=120)
                clock.advance(1.0)
            status = ctl.get_status()
            cap = status["model_capacity"][key]
            self.assertEqual(status["capacity_mutation_authority"], "none_shadow")
            self.assertEqual(cap["queue_depth"], 0)
            self.assertEqual(cap["successful_output_tokens_last_60s"], 240)
            self.assertEqual(cap["successful_output_tokens_per_second_last_60s"], 4.0)
            self.assertEqual(cap["successful_output_requests_last_60s"], 2)
            self.assertEqual(cap["completed_requests_last_60s"], 2)
            self.assertEqual(cap["completed_requests_per_second_last_60s"], 0.033)
            self.assertEqual(cap["queue_timeouts_last_60s"], 0)
            self.assertEqual(cap["queue_timeout_rate_last_60s"], 0.0)
            self.assertEqual(cap["seconds_at_minimum"], 2.0)
            self.assertEqual(cap["recovery_block_reason"], "planner_shadow_no_mutation")
        finally:
            ctl.close()

    def test_phase2_enforce_disables_legacy_capacity_mutations(self):
        clock = Clock()
        ctl = AdmissionController(
            _config(adaptive_capacity_mode="enforce"), clock=clock)
        try:
            model = "muse"
            self.assertEqual(ctl._model_limit(model), 8)
            ctl.report_5xx(status=503, model=model)
            self.assertEqual(ctl._model_limit(model), 8)
            status = ctl.get_status()
            self.assertEqual(status["capacity_mutation_authority"], "phase2_planner")
            self.assertEqual(status["adaptive_capacity_planner_mode"], "enforce")
        finally:
            ctl.close()

    def test_operator_freeze_and_expiring_target_override_are_bounded_and_audited(self):
        from gateway.admission_capacity_planner import CapacityDecision

        clock = Clock()
        target = "freeinference:staging:staging:deepseek-v4.1-flash:/v1/chat/completions"
        config = _config(
            provider_id="freeinference", adaptive_capacity_mode="enforce",
            max_concurrent_global=24, max_concurrent_per_model=8,
            model_max_concurrent=8, provider_limits={"freeinference": 2},
        )
        ctl = AdmissionController(config, clock=clock)
        try:
            model = "deepseek-v4.1-flash"
            key = ctl._model_key(model)
            ctl.reconcile_scope_targets({key: {target}})
            with self.assertRaisesRegex(ValueError, "hard ceiling 2"):
                ctl.set_target_capacity_override(target, model, 3, 60, "too high")
            applied = ctl.set_target_capacity_override(
                target, model, 2, 30, "bounded recovery probe")
            self.assertEqual(applied["limit"], 2)
            self.assertEqual(ctl._model_limit(model, target_key=target), 2)
            self.assertEqual(ctl._model_limit(model), 8)
            status_capacity = ctl.get_status()["model_capacity"][key]
            self.assertEqual(status_capacity["learned_model_target"], 8)
            self.assertEqual(status_capacity["operator_override_limit"], 2)
            self.assertEqual(status_capacity["effective_admission_ceiling"], 2)
            ctl.set_adaptive_frozen(True, "incident investigation")
            self.assertTrue(ctl.get_status()["adaptive_frozen"])
            self.assertEqual(ctl.get_status()["target_capacity_overrides"][0]["limit"], 2)
            self.assertEqual(ctl.get_status()["capacity_operator_audit"][-1]["event"], "adaptive_freeze")
            clock.advance(31.0)
            self.assertEqual(ctl._model_limit(model, target_key=target), 8)
            self.assertEqual(ctl.get_status()["capacity_operator_audit"][-1]["event"], "capacity_override_expired")
            decision = CapacityDecision(
                target_key=target, admission_scope=key, applied=False,
                current_limit=8, recommended_limit=7, action="contract",
                mode="enforce", confidence=1.0, expected_benefit="test",
                reason="test", evaluated_at=clock(),
            )
            self.assertFalse(ctl._capacity_planner.apply_decision(decision, ctl))
            self.assertEqual(ctl._model_limit(model), 8)
            ctl.set_adaptive_frozen(False, "investigation complete")
            self.assertFalse(ctl.get_status()["adaptive_frozen"])
        finally:
            ctl.close()

    def test_target_override_rejects_ambiguous_shared_model_scope(self):
        clock = Clock()
        model = "shared-model"
        key = "freeinference:shared:staging:shared-model:/v1/chat/completions"
        other = "minimax:shared:staging:shared-model:/v1/chat/completions"
        ctl = AdmissionController(_config(max_concurrent_per_model=8, model_max_concurrent=8), clock=clock)
        try:
            scope = ctl._model_key(model)
            ctl.reconcile_scope_targets({scope: {key, other}})
            with self.assertRaisesRegex(ValueError, "requires unique ownership"):
                ctl.set_target_capacity_override(key, model, 1, 60, "provider test")
            b = ctl.acquire("client-b", model=model, target_key=other)
            self.assertIsNotNone(b)
            a = ctl.acquire("client-a", model=model, target_key=key)
            self.assertIsNotNone(a)
        finally:
            ctl.close()

    def test_registry_reconciliation_clears_removed_target_override(self):
        target = "provider:account:staging:model:/v1/chat/completions"
        replacement = "provider:account:staging:model:/v1/responses"
        ctl = AdmissionController(
            _config(max_concurrent_per_model=8, model_max_concurrent=8))
        try:
            scope = ctl._model_key("model")
            ctl.reconcile_scope_targets({scope: {target}})
            ctl.set_target_capacity_override(
                target, "model", 2, 120, "temporary qualification")
            ctl.reconcile_scope_targets({scope: {replacement}})
            status = ctl.get_status()
            self.assertEqual(status["target_capacity_overrides"], [])
            self.assertEqual(
                status["capacity_operator_audit"][-1]["reason"], "target_removed")
        finally:
            ctl.close()

    def test_status_distinguishes_learned_and_health_limited_capacity(self):
        ctl = AdmissionController(_config(
            max_concurrent_global=8, model_max_concurrent=8,
            degraded_max_concurrent=2, cooldown_max_concurrent=1))
        try:
            ctl._model_limits[ctl._model_key("model")] = 8
            ctl._health_state = "degraded"
            ctl._degraded_since = ctl._clock()
            capacity = ctl.get_status()["model_capacity"]["model"]
            self.assertEqual(capacity["configured_model_ceiling"], 8)
            self.assertEqual(capacity["learned_model_target"], 8)
            self.assertEqual(capacity["environment_health_ceiling"], 2)
            self.assertEqual(capacity["effective_admission_ceiling"], 2)
            self.assertIsNone(capacity["output_token_evidence_coverage_last_60s"])
        finally:
            ctl.close()

    def test_operator_policy_survives_controller_replacement_when_target_remains(self):
        target = "provider:account:staging:model:/v1/chat/completions"
        old = AdmissionController(_config(max_concurrent_per_model=8, model_max_concurrent=8))
        new = AdmissionController(_config(max_concurrent_per_model=8, model_max_concurrent=8))
        try:
            scope = old._model_key("model")
            old.reconcile_scope_targets({scope: {target}})
            new.reconcile_scope_targets({scope: {target}})
            old.set_adaptive_frozen(True, "replacement test")
            old.set_target_capacity_override(target, "model", 2, 120, "bounded test")
            new.inherit_capacity_operator_policy(old)
            status = new.get_status()
            self.assertTrue(status["adaptive_frozen"])
            self.assertEqual(status["target_capacity_overrides"][0]["limit"], 2)
        finally:
            old.close()
            new.close()

    def test_provider_capacity_uses_shared_budget_effective_ceiling(self):
        from gateway.admission_shared import SharedAdmissionBudget

        config = _config(
            provider_id="provider", max_concurrent_global=18,
            max_concurrent_per_model=18, model_max_concurrent=18,
            provider_limits={"provider": 96},
        )
        budget = SharedAdmissionBudget.from_config(config)
        ctl = AdmissionController(config, shared_budget=budget)
        tickets = []
        try:
            for index in range(17):
                ticket = ctl.acquire(f"client-{index}", model="model")
                self.assertIsNotNone(ticket)
                tickets.append(ticket)
            capacity = ctl.get_status()["model_capacity"]["model"]
            self.assertEqual(capacity["provider_configured_ceiling"], 96)
            self.assertEqual(capacity["provider_effective_ceiling"], 18)
            self.assertEqual(capacity["provider_admission_remaining"], 1)
            self.assertEqual(capacity["effective_admission_ceiling"], 18)
        finally:
            for index, ticket in enumerate(tickets):
                ctl.release(f"client-{index}", model="model", ticket=ticket)
            ctl.close()

    def _normalized_ratio(self, ctl, model="muse"):
        key = ctl._model_key(model)
        ewma = ctl._model_ewma_latency.get(key)
        base = ctl._model_latency_baseline.get(key)
        if not ewma or not base:
            return None
        return ewma / base

    def test_continued_degradation_never_grows(self):
        """(a) THE defect: while normalized ratio is above the threshold the
        per-model limit must not increase, regardless of the hold window."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            self._healthy_series(clock, ctl)          # limit stays 8 (default)
            self.assertEqual(ctl._model_limit("muse"), 8)
            # Latency degradation alone is not evidence that reducing the cap
            # improves completed throughput, so legacy mode must not contract.
            ctl.report_success(model="muse", latency_seconds=20.0, output_tokens=100)
            clock.advance(1.0)
            self.assertEqual(ctl._model_limit("muse"), 8)
            self._degraded_series(clock, ctl, n=6)
            self.assertGreater(self._normalized_ratio(ctl), 2.0)
            self.assertEqual(
                ctl._latency_contractions.get(ctl._model_key("muse"), 0), 0)
            self.assertEqual(ctl._model_limit("muse"), 8)
            self.assertEqual(ctl.get_status()["capacity_mutation_authority"], "none_shadow")
        finally:
            ctl.close()

    def test_recovery_after_healthy_signal(self):
        """(b) Once the normalized signal genuinely returns to healthy, the
        limit grows again in bounded increments up to the model ceiling."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            self._healthy_series(clock, ctl)
            ctl.report_success(model="muse", latency_seconds=20.0,
                               output_tokens=100)     # 8 -> 4
            clock.advance(1.0)
            # Keep feeding degraded until the EWMA is clearly elevated.
            self._degraded_series(clock, ctl, n=6)
            # Now the signal genuinely returns to healthy (2.0s / 100 tokens).
            for _ in range(40):
                ctl.report_success(model="muse", latency_seconds=2.0,
                                   output_tokens=100)
                clock.advance(1.0)
            ratio = self._normalized_ratio(ctl)
            self.assertIsNotNone(ratio)
            self.assertLess(ratio, 2.0)
            self.assertEqual(ctl._model_limit("muse"), 8)  # capped at model ceiling
        finally:
            ctl.close()

    def test_sparse_usage_never_contracts_nor_grows(self):
        """(c) Missing or short usage never enters the token-normalized series
        and never justifies a contraction or a growth."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            initial = ctl._model_limit("muse")
            for _ in range(20):
                ctl.report_success(model="muse", latency_seconds=30.0)
                clock.advance(1.0)
            for _ in range(20):
                ctl.report_success(model="muse", latency_seconds=5.0,
                                   output_tokens=3)
                clock.advance(1.0)
            key = ctl._model_key("muse")
            self.assertEqual(ctl._model_limit("muse"), initial)
            self.assertEqual(ctl._latency_contractions.get(key, 0), 0)
            self.assertNotIn(key, ctl._model_ewma_latency)
            self.assertNotIn(key, ctl._model_latency_samples)
            obs = ctl._model_latency_observations.get(key, {})
            self.assertEqual(obs.get("normalized"), 0)
            self.assertEqual(obs.get("raw"), 40)
        finally:
            ctl.close()

    def test_latency_signal_does_not_mutate_capacity_in_legacy_mode(self):
        """Degraded latency alone never contracts the active admission cap."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)  # hold=3600
        try:
            self._healthy_series(clock, ctl)
            ctl.report_success(model="muse", latency_seconds=20.0,
                               output_tokens=100)
            clock.advance(1.0)
            key = ctl._model_key("muse")
            self.assertEqual(ctl._model_limit("muse"), 8)
            recovery_before = ctl._model_last_recovery.get(key, 0.0)
            # Sustained degraded latency records evidence but does not mutate.
            clock.advance(100.0)
            ctl.report_success(model="muse", latency_seconds=20.0,
                               output_tokens=100)
            clock.advance(100.0)
            self.assertGreater(self._normalized_ratio(ctl), 2.0)
            self.assertEqual(ctl._model_limit("muse"), 8)
            self.assertEqual(ctl._latency_contractions.get(key, 0), 0)
            self.assertEqual(ctl._model_last_recovery.get(key, 0.0),
                             recovery_before)
            self.assertEqual(ctl._model_limit("muse"), 8)
            clock.advance(3600.0)
            ctl.report_success(model="muse", latency_seconds=20.0,
                               output_tokens=100)
            self.assertEqual(ctl._latency_contractions.get(key, 0), 0)
            self.assertEqual(ctl._model_limit("muse"), 8)
            detail = ctl._model_last_contraction_noop_detail.get(key, {})
            self.assertEqual(detail.get("reason"), "requires_measured_capacity_evidence")
        finally:
            ctl.close()

    def test_cross_model_isolation(self):
        """(e) Degrading one model must not change another model's limit."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            baseline_other = ctl._model_limit("nova")
            self._healthy_series(clock, ctl, model="muse")
            self._degraded_series(clock, ctl, model="muse", n=12)
            # Other model was never touched: limit unchanged, no latency state.
            self.assertEqual(ctl._model_limit("nova"), baseline_other)
            other_key = ctl._model_key("nova")
            self.assertNotIn(other_key, ctl._model_ewma_latency)
            self.assertEqual(
                ctl._latency_contractions.get(other_key, 0), 0)
            # Muse records the signal but does not contract without capacity evidence.
            self.assertEqual(ctl._model_limit("muse"), baseline_other)
            self.assertIn(ctl._model_key("muse"), ctl._model_ewma_latency)
        finally:
            ctl.close()

    def test_sustained_degradation_does_not_raise_the_baseline(self):
        """(f) THE defect: a SUSTAINED degradation must not ratchet the
        rolling baseline up to the degraded level and thereby retire its own
        detection signal.

        The baseline is the reference the degraded signal is measured
        against. If degraded observations were admitted into the baseline
        window, a long enough degraded run drags the median up to the
        degraded rate; the EWMA/baseline ratio then collapses back toward
        1.0, ``degraded`` goes False, the growth gate reopens, and the
        per-model limit climbs back to the ceiling while the provider is
        still measurably slow.

        The baseline window therefore admits only observations that were
        NOT themselves degraded: the baseline is the healthy reference, and
        it moves only on healthy evidence.
        """
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            self._healthy_series(clock, ctl, model=model, n=40)
            healthy_baseline = ctl._model_latency_baseline[key]
            self.assertGreater(healthy_baseline, 0)
            self.assertEqual(ctl._model_limit(model), 8)

            # Sustained degradation far longer than the baseline window
            # (32 samples): the degraded run must not raise the baseline.
            self._degraded_series(clock, ctl, model=model, n=200)

            self.assertAlmostEqual(
                ctl._model_latency_baseline[key], healthy_baseline,
                places=9,
                msg="sustained degradation ratcheted the baseline up")
            ratio = self._normalized_ratio(ctl)
            self.assertIsNotNone(ratio)
            assert ratio is not None
            self.assertGreater(
                ratio, 2.0,
                "the degradation signal was retired by baseline contamination")
            # Latency telemetry is diagnostic; only a measured capacity
            # comparison may mutate the active cap.
            self.assertEqual(ctl._model_limit(model), 8)
            self.assertEqual(ctl._latency_contractions.get(key, 0), 0)
        finally:
            ctl.close()

    def test_contraction_at_floor_is_noop_not_counted(self):
        """Latency never contracts the cap, including when already at one."""
        clock = Clock()
        # hold=0 so every degraded observation evaluates contraction.
        ctl = AdmissionController(
            _config(latency_contraction_hold_seconds=0.0), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            self._healthy_series(clock, ctl, model=model, n=8)
            ctl._set_model_limit(key, 1)
            for _ in range(12):
                ctl.report_success(model=model, latency_seconds=20.0,
                                   output_tokens=100)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 1)
            real = ctl._latency_contractions.get(key, 0)
            self.assertEqual(real, 0)
            noops_before = ctl._latency_contraction_noops.get(key, 0)
            self.assertGreater(noops_before, 0)
            last_before = ctl._model_last_contraction.get(key)
            for _ in range(5):
                ctl.report_success(model=model, latency_seconds=20.0,
                                   output_tokens=100)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 1)
            self.assertEqual(ctl._latency_contractions.get(key, 0), real)
            self.assertGreater(ctl._latency_contraction_noops.get(key, 0),
                               noops_before)
            self.assertEqual(ctl._model_last_contraction.get(key), last_before)
            noop_detail = ctl._model_last_contraction_noop_detail.get(key, {})
            self.assertEqual(noop_detail.get("reason"), "requires_measured_capacity_evidence")
            # Status surface exposes the split honestly.
            status = ctl.get_status()
            cap = status["model_capacity"][key]
            self.assertEqual(cap["latency_contractions"], real)
            self.assertGreater(cap["latency_contraction_noops"], 0)
        finally:
            ctl.close()

    def test_availability_failure_does_not_rewrite_learned_target(self):
        """Safety handling for availability errors leaves learned capacity intact."""
        clock = Clock()
        # hold=10s: a phantom refresh would block the post-recovery
        # contraction for 10s; without the bug it contracts immediately.
        ctl = AdmissionController(
            _config(latency_contraction_hold_seconds=10.0,
                    adaptive_recovery_interval_seconds=0.0), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            self._healthy_series(clock, ctl, model=model, n=8)
            ctl.report_5xx(status=503, model=model)
            self.assertEqual(ctl._model_limit(model), 8)
            self.assertNotIn(key, ctl._model_capacity_reduction_reason)
            for _ in range(3):
                clock.advance(11.0)
                ctl.report_success(model=model, latency_seconds=2.0, output_tokens=100)
            self.assertEqual(ctl._model_limit(model), 8)
        finally:
            ctl.close()

    def test_noop_state_is_lru_evicted_with_model_state(self):
        """_latency_contraction_noops evicts with the other per-model state."""
        clock = Clock()
        ctl = AdmissionController(
            _config(latency_contraction_hold_seconds=0.0), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            self._healthy_series(clock, ctl, model=model, n=8)
            for _ in range(12):
                ctl.report_success(model=model, latency_seconds=20.0,
                                   output_tokens=100)
                clock.advance(1.0)
            self.assertIn(key, ctl._latency_contraction_noops)
            self.assertIn(key, ctl._model_last_contraction_noop_detail)
            # Force eviction past MAX_TRACKED_MODELS.
            for i in range(600):
                ctl._touch_model("other-%d" % i)
            self.assertNotIn(key, ctl._latency_contraction_noops)
            self.assertNotIn(key, ctl._model_last_contraction_noop_detail)
        finally:
            ctl.close()

    def test_recovery_after_sustained_degradation_regrows(self):
        """(g) Once the signal genuinely returns to healthy, capacity grows
        again -- the held baseline must not make recovery unreachable."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            self._healthy_series(clock, ctl, model=model, n=40)
            self._degraded_series(clock, ctl, model=model, n=200)
            self.assertEqual(ctl._model_limit(model), 8)
            # The provider returns to its healthy rate.
            self._healthy_series(clock, ctl, model=model, n=40)
            ratio = self._normalized_ratio(ctl)
            self.assertIsNotNone(ratio)
            assert ratio is not None
            self.assertLess(ratio, 2.0)
            self.assertEqual(ctl._model_limit(model), 8)  # capped at ceiling
        finally:
            ctl.close()


    def test_503_does_not_mutate_learned_target(self):
        """Circuit and retry policy handle 503 without capacity-target mutation."""
        clock = Clock()
        ctl = AdmissionController(_config(max_concurrent_per_model=4), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            self.assertEqual(ctl._model_limit(model), 4)

            ctl.report_5xx(status=503, model=model)
            self.assertEqual(ctl._model_limit(model), 4)
            self.assertNotIn(key, ctl._model_capacity_reduction_reason)

            ctl.report_success(model=model, latency_seconds=1.0)
            clock.advance(1.0)
            ctl.report_success(model=model, latency_seconds=1.0)
            clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 4)

            ctl.report_success(model=model, latency_seconds=1.0)
            clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 4)

            for _ in range(6):
                ctl.report_success(model=model, latency_seconds=1.0)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 4)
            self.assertNotIn(key, ctl._model_capacity_reduction_reason)

            # Further raw successes at default limit cannot expand to ceiling (8)
            for _ in range(6):
                ctl.report_success(model=model, latency_seconds=1.0)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 4)
        finally:
            ctl.close()

    def test_slow_latency_never_contracts_active_limit(self):
        """Repeated slow service observations alone leave capacity unchanged."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            self._healthy_series(clock, ctl, model=model)
            self.assertEqual(ctl._model_limit(model), 8)

            for _ in range(12):
                ctl.report_success(model=model, latency_seconds=20.0, output_tokens=100)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 8)
            self.assertNotEqual(ctl._model_capacity_reduction_reason.get(key), "latency_contraction")
            # The planner, not this legacy signal, owns evidence-based
            # latency/throughput capacity changes.
            self.assertEqual(ctl.get_status()["capacity_mutation_authority"], "none_shadow")
            for _ in range(20):
                ctl.report_success(model=model, latency_seconds=2.0, output_tokens=100)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 8)
        finally:
            ctl.close()

    def test_heavy_prefill_with_ttft_does_not_contract(self):
        """When TTFT is reported, decode latency separates from prefill time,
        preventing false throughput contractions on long-prompt requests."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            # Baseline: 0.02s per decode token (raw 2.0s, TTFT 0.0s, 100 tokens)
            for _ in range(10):
                ctl.report_success(
                    model=model, latency_seconds=2.0, output_tokens=100,
                    time_to_first_token_seconds=0.0)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 8)

            # Heavy prefill: total raw latency 10.0s, but TTFT was 8.0s,
            # so generation was 2.0s for 100 tokens (0.02s/token).
            # Should NOT contract!
            for _ in range(10):
                ctl.report_success(
                    model=model, latency_seconds=10.0, output_tokens=100,
                    time_to_first_token_seconds=8.0)
                clock.advance(1.0)

            self.assertEqual(ctl._model_limit(model), 8)
            self.assertEqual(ctl._latency_contractions.get(key, 0), 0)
            self.assertEqual(ctl._model_latency_basis.get(key), "decode_seconds_per_output_token")

            # Status reflects TTFT and generation EWMA
            status = ctl.get_status()["model_capacity"][key]
            self.assertIsNotNone(status.get("ttft_ewma_seconds"))
            self.assertIsNotNone(status.get("generation_ewma_seconds"))
            self.assertGreater(status.get("ttft_samples", 0), 0)
            self.assertGreater(status.get("generation_samples", 0), 0)
            self.assertGreater(status.get("recent_observations_count", 0), 0)
        finally:
            ctl.close()

    def test_alternating_ttft_and_missing_ttft_never_collapses_concurrency(self):
        """Alternating TTFT-present and TTFT-absent observations must maintain
        independent baselines and never falsely collapse concurrency."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            # 8 identical requests with valid TTFT (total 2.0s, TTFT 1.8s -> decode 0.2s / 100 tokens = 0.002 s/token)
            for _ in range(8):
                ctl.report_success(
                    model=model, latency_seconds=2.0, output_tokens=100,
                    time_to_first_token_seconds=1.8,
                    concurrency_at_dispatch=8, queue_wait_ms=0.5,
                    workload_class="interactive",
                )
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 8)
            decode_baseline = ctl._model_decode_baseline.get(key)
            self.assertIsNotNone(decode_baseline)
            self.assertAlmostEqual(decode_baseline, 0.002, places=4)

            # Next request: same total service time (2.0s) and output tokens (100), but TTFT missing.
            # Must NOT collapse concurrency from 8 to 4!
            ctl.report_success(
                model=model, latency_seconds=2.0, output_tokens=100,
                time_to_first_token_seconds=None,
                concurrency_at_dispatch=8, queue_wait_ms=0.0,
                workload_class="background",
            )
            clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 8, "missing TTFT caused false contraction")
            self.assertEqual(ctl._latency_contractions.get(key, 0), 0)

            # 20 alternating requests with TTFT and without TTFT
            for _ in range(10):
                ctl.report_success(
                    model=model, latency_seconds=2.0, output_tokens=100,
                    time_to_first_token_seconds=1.8,
                    concurrency_at_dispatch=8, queue_wait_ms=1.2,
                    workload_class="interactive",
                )
                clock.advance(1.0)
                ctl.report_success(
                    model=model, latency_seconds=2.0, output_tokens=100,
                    time_to_first_token_seconds=None,
                    concurrency_at_dispatch=8, queue_wait_ms=0.0,
                    workload_class="background",
                )
                clock.advance(1.0)

            self.assertEqual(ctl._model_limit(model), 8)
            self.assertEqual(ctl._latency_contractions.get(key, 0), 0)

            # Verify CapacityObservation attributes
            observations = list(ctl._model_observations.get(key, ()))
            self.assertGreater(len(observations), 0)
            last_obs = observations[-1]
            self.assertEqual(last_obs.workload_class, "background")
            self.assertEqual(last_obs.concurrency_at_dispatch, 8)
            self.assertEqual(last_obs.queue_wait_ms, 0.0)

            interactive_obs = [o for o in observations if o.workload_class == "interactive"]
            self.assertGreater(len(interactive_obs), 0)
            self.assertEqual(interactive_obs[-1].concurrency_at_dispatch, 8)
            self.assertEqual(interactive_obs[-1].queue_wait_ms, 1.2)
            self.assertAlmostEqual(interactive_obs[-1].first_semantic_ms, 1800.0)
            self.assertAlmostEqual(interactive_obs[-1].generation_ms, 200.0)
        finally:
            ctl.close()


if __name__ == "__main__":
    unittest.main()
