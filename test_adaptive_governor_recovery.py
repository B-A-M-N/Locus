"""Adaptive governor capacity-recovery regression tests.

REG (defect): a model whose token-normalized latency EWMA/baseline ratio is
above ``latency_contraction_ratio`` must NEVER have its per-model limit
INCREASED by the adaptive recovery path, even while ``latency_contraction_hold_seconds``
is blocking a second contraction. Today the hold gate collapses the contraction
signal into ``False``, which also opens the growth gate (``not contract``), so
capacity grows back while the provider is still measurably degraded.

The fix separates the "latency is degraded" signal from the "may contract right
now" eligibility. Growth requires ``not degraded`` (signal healthy), not merely
``not contract`` (no contraction eligible this observation).
"""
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
            # First degraded observation contracts 8 -> 4.
            ctl.report_success(model="muse", latency_seconds=20.0, output_tokens=100)
            clock.advance(1.0)
            self.assertEqual(ctl._model_limit("muse"), 4)
            self.assertEqual(ctl._latency_contractions.get(ctl._model_key("muse"), 0), 1)
            self.assertEqual(ctl._model_successes[ctl._model_key("muse")], 3)
            # Sustained degradation pushed the EWMA well above 2x baseline, but
            # the hold window blocks a further contraction. The limit must stay
            # at the contracted value -- it must NOT regrow. With only 8 total
            # degraded observations the rolling-window median stays at the
            # healthy 0.02 sample rate, so the ratio remains above the 2x
            # threshold throughout.
            self._degraded_series(clock, ctl, n=6)
            self.assertGreater(self._normalized_ratio(ctl), 2.0)
            for _ in range(7):
                self.assertLessEqual(
                    ctl._model_limit("muse"), 4,
                    "per-model limit grew while normalized ratio was elevated")
            self.assertEqual(
                ctl._latency_contractions.get(ctl._model_key("muse"), 0), 1)
            self.assertEqual(ctl._model_limit("muse"), 4)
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

    def test_hold_blocks_contraction_but_not_growth_escape(self):
        """(d) During the hold window a second contraction is blocked but the
        growth path must NOT open; after the hold elapses, contraction proceeds."""
        clock = Clock()
        ctl = AdmissionController(_config(), clock=clock)  # hold=3600
        try:
            self._healthy_series(clock, ctl)
            ctl.report_success(model="muse", latency_seconds=20.0,
                               output_tokens=100)
            clock.advance(1.0)
            key = ctl._model_key("muse")
            self.assertEqual(ctl._model_limit("muse"), 4)
            recovery_before = ctl._model_last_recovery.get(key, 0.0)
            # Inside the hold window, still degraded: no contraction AND no growth.
            clock.advance(100.0)
            ctl.report_success(model="muse", latency_seconds=20.0,
                               output_tokens=100)
            clock.advance(100.0)
            self.assertGreater(self._normalized_ratio(ctl), 2.0)
            self.assertEqual(ctl._model_limit("muse"), 4)
            self.assertEqual(ctl._latency_contractions.get(key, 0), 1)
            # A hold-blocked contraction must not have stolen a growth step: the
            # recovery timestamp (which growth updates) is unchanged and the
            # limit never grew.
            self.assertEqual(ctl._model_last_recovery.get(key, 0.0),
                             recovery_before)
            self.assertEqual(ctl._model_limit("muse"), 4)
            # After the hold elapses (still degraded), contraction proceeds again.
            clock.advance(3600.0)
            ctl.report_success(model="muse", latency_seconds=20.0,
                               output_tokens=100)
            self.assertEqual(ctl._latency_contractions.get(key, 0), 2)
            self.assertEqual(ctl._model_limit("muse"), 2)
            self.assertEqual(ctl._model_last_contraction[key], clock.t)
            detail = ctl._model_last_contraction_detail.get(key, {})
            self.assertEqual(detail.get("basis"), "seconds_per_output_token")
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
            # Muse itself contracted and stayed degraded.
            self.assertLess(ctl._model_limit("muse"), baseline_other)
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
            # The limit must not climb back to the ceiling while the
            # provider is still degraded.
            self.assertLess(ctl._model_limit(model), 8)
            # And the run must have actually contracted at least once.
            self.assertGreaterEqual(
                ctl._latency_contractions.get(key, 0), 1)
        finally:
            ctl.close()

    def test_contraction_at_floor_is_noop_not_counted(self):
        """A degraded signal at limit 1 must not inflate _latency_contractions.

        Halving 1 stays 1: no capacity was reduced, so it is not a
        contraction. The hold-down must also not be refreshed by a no-op,
        so the next real contraction after a later growth is not blocked
        by a phantom hold. No-ops are tracked separately.
        """
        clock = Clock()
        # hold=0 so every degraded observation evaluates contraction.
        ctl = AdmissionController(
            _config(latency_contraction_hold_seconds=0.0), clock=clock)
        try:
            model = "muse"
            key = ctl._model_key(model)
            self._healthy_series(clock, ctl, model=model, n=8)
            # Drive limit to floor: 8 -> 4 -> 2 -> 1 (3 real contractions).
            for _ in range(12):
                ctl.report_success(model=model, latency_seconds=20.0,
                                   output_tokens=100)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 1)
            real = ctl._latency_contractions.get(key, 0)
            self.assertEqual(real, 3)
            noops_before = ctl._latency_contraction_noops.get(key, 0)
            self.assertGreater(noops_before, 0)
            last_before = ctl._model_last_contraction.get(key)
            # More degraded observations at the floor: no new counted
            # contractions, no hold refresh.
            for _ in range(5):
                ctl.report_success(model=model, latency_seconds=20.0,
                                   output_tokens=100)
                clock.advance(1.0)
            self.assertEqual(ctl._model_limit(model), 1)
            self.assertEqual(ctl._latency_contractions.get(key, 0), real)
            self.assertGreater(ctl._latency_contraction_noops.get(key, 0),
                               noops_before)
            self.assertEqual(ctl._model_last_contraction.get(key), last_before)
            # No-op must NOT overwrite the last real contraction metadata.
            real_detail = ctl._model_last_contraction_detail.get(key, {})
            self.assertNotIn("noop_at_limit", real_detail)
            noop_detail = ctl._model_last_contraction_noop_detail.get(key, {})
            self.assertTrue(noop_detail.get("noop_at_limit"))
            # Status surface exposes the split honestly.
            status = ctl.get_status()
            cap = status["model_capacity"][key]
            self.assertEqual(cap["latency_contractions"], real)
            self.assertGreater(cap["latency_contraction_noops"], 0)
        finally:
            ctl.close()

    def test_repeated_floor_noops_with_nonzero_hold_then_recovery_contracts(self):
        """Nonzero hold: repeated floor no-ops must not refresh the hold,
        so recovery followed by degradation still contracts for real."""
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
            # Hold is 10s and observations are spaced 6s, so a real
            # contraction fires roughly every other observation.
            for _ in range(30):
                ctl.report_success(model=model, latency_seconds=20.0,
                                   output_tokens=100)
                clock.advance(6.0)
            self.assertEqual(ctl._model_limit(model), 1)
            real = ctl._latency_contractions.get(key, 0)
            self.assertGreater(real, 0)
            last_real = ctl._model_last_contraction.get(key)
            real_detail_at = ctl._model_last_contraction_detail[key]["at"]
            # Repeated floor no-ops inside the hold window.
            for _ in range(5):
                ctl.report_success(model=model, latency_seconds=20.0,
                                   output_tokens=100)
                clock.advance(6.0)
            self.assertEqual(ctl._latency_contractions.get(key, 0), real)
            self.assertEqual(ctl._model_last_contraction.get(key), last_real)
            self.assertEqual(
                ctl._model_last_contraction_detail[key]["at"], real_detail_at)
            # Recovery: healthy series grows the limit back up.
            for _ in range(30):
                ctl.report_success(model=model, latency_seconds=2.0,
                                   output_tokens=100)
                clock.advance(1.0)
            self.assertGreater(ctl._model_limit(model), 1)
            # Degrade again: must be a real counted contraction.
            degraded_before = ctl._latency_contractions.get(key, 0)
            ctl.report_success(model=model, latency_seconds=20.0,
                               output_tokens=100)
            clock.advance(1.0)
            self.assertEqual(ctl._latency_contractions.get(key, 0),
                             degraded_before + 1)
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
            self.assertLess(ctl._model_limit(model), 8)
            # The provider returns to its healthy rate.
            self._healthy_series(clock, ctl, model=model, n=40)
            ratio = self._normalized_ratio(ctl)
            self.assertIsNotNone(ratio)
            assert ratio is not None
            self.assertLess(ratio, 2.0)
            self.assertEqual(ctl._model_limit(model), 8)  # capped at ceiling
        finally:
            ctl.close()


if __name__ == "__main__":
    unittest.main()