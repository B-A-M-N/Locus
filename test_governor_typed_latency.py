"""P0-1: governor latency series are typed and never mix units.

Raw service seconds (any usage, including missing/short) record to the
observability-only service series. Only actual-token generations at or
above MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION enter the token-normalized
contraction series. Short/missing usage must not collapse concurrency;
genuine per-token degradation must still contract (limits untouched --
only the signal was fixed).
"""

from __future__ import annotations

import unittest

from gateway.admission import (
    AdmissionController,
    LATENCY_SERIES_VERSION,
)
from gateway.config import GatewayConfig


def _config(**overrides) -> GatewayConfig:
    kwargs = dict(
        max_concurrent_global=24,
        max_concurrent_per_client=16,
        max_concurrent_per_model=8,
        model_max_concurrent=8,
        adaptive_recovery_interval_seconds=3600.0,
        latency_baseline_window=32,
        latency_baseline_min_samples=8,
        latency_contraction_ratio=2.0,
        latency_contraction_hold_seconds=0.0,
        log_enabled=False,
    )
    kwargs.update(overrides)
    return GatewayConfig(**kwargs)


class TypedLatencySeriesTests(unittest.TestCase):
    def test_mixed_token_lengths_do_not_collapse(self):
        controller = AdmissionController(_config())
        try:
            initial = controller._model_limit("muse")
            # Constant healthy decode rate: 0.02 s/token at 50/500/5000
            # tokens, plus missing-usage and short observations.
            plan = ([(1.0, 50)] * 10 + [(10.0, 500)] * 10
                    + [(100.0, 5000)] * 10
                    + [(3.0, None)] * 10 + [(0.5, 5)] * 10)
            for latency, tokens in plan:
                controller.report_success(
                    model="muse", latency_seconds=latency,
                    output_tokens=tokens)
            self.assertEqual(controller._model_limit("muse"), initial)
            self.assertEqual(
                controller._latency_contractions.get("muse", 0), 0)
            key = controller._model_key("muse")
            obs = controller._model_latency_observations.get(key, {})
            self.assertEqual(obs.get("normalized"), 30)
            self.assertEqual(obs.get("raw"), 50)
            status = controller.get_status()["model_capacity"]["muse"]
            self.assertEqual(status["latency_basis"],
                             "seconds_per_output_token")
            self.assertEqual(status["latency_normalized_observations"], 30)
            self.assertEqual(status["latency_raw_observations"], 50)
            # Raw series observed everything; contraction series holds
            # only normalized per-token rates.
            self.assertEqual(len(
                controller._model_service_samples[key]), 32)  # windowed
            for sample in controller._model_latency_samples[key]:
                self.assertAlmostEqual(sample, 0.02, places=6)
        finally:
            controller.close()

    def test_missing_and_short_usage_never_contract(self):
        controller = AdmissionController(_config())
        try:
            initial = controller._model_limit("muse")
            for _ in range(40):
                controller.report_success(
                    model="muse", latency_seconds=30.0)  # no usage
            for _ in range(40):
                controller.report_success(
                    model="muse", latency_seconds=5.0, output_tokens=3)
            self.assertEqual(controller._model_limit("muse"), initial)
            self.assertEqual(
                controller._latency_contractions.get("muse", 0), 0)
            key = controller._model_key("muse")
            self.assertNotIn(key, controller._model_ewma_latency)
            self.assertEqual(
                controller._model_latency_observations[key]["raw"], 80)
            status = controller.get_status()["model_capacity"]["muse"]
            self.assertEqual(status["latency_basis"],
                             "service_seconds_observed_only")
        finally:
            controller.close()

    def test_genuine_per_token_degradation_still_contracts(self):
        controller = AdmissionController(_config())
        try:
            for _ in range(8):
                controller.report_success(
                    model="muse", latency_seconds=2.0, output_tokens=100)
            initial = controller._model_limit("muse")
            for _ in range(16):
                controller.report_success(
                    model="muse", latency_seconds=20.0, output_tokens=100)
            self.assertLess(controller._model_limit("muse"), initial)
            key = controller._model_key("muse")
            detail = controller._model_last_contraction_detail.get(key, {})
            self.assertEqual(detail.get("basis"), "seconds_per_output_token")
            self.assertGreaterEqual(
                detail.get("normalized_observations", 0), 8)
            status = controller.get_status()["model_capacity"]["muse"]
            self.assertEqual(
                status["last_contraction_detail"]["basis"],
                "seconds_per_output_token")
            self.assertIsNotNone(status["decode_tokens_per_second"])
        finally:
            controller.close()

    def test_v1_contaminated_state_is_dropped_not_migrated(self):
        controller = AdmissionController(_config())
        try:
            key = controller._model_key("muse")
            controller._model_ewma_latency[key] = 999.0
            controller._model_latency_baseline[key] = 888.0
            controller._model_latency_samples[key].append(777.0) \
                if key in controller._model_latency_samples else None
            from collections import deque
            controller._model_latency_samples[key] = deque([777.0], maxlen=32)
            controller.report_success(
                model="muse", latency_seconds=2.0, output_tokens=100)
            self.assertEqual(
                controller._model_latency_version.get(key),
                LATENCY_SERIES_VERSION)
            self.assertNotIn(777.0, controller._model_latency_samples[key])
            self.assertLess(controller._model_ewma_latency[key], 1.0)
        finally:
            controller.close()


if __name__ == "__main__":
    unittest.main()
