"""Per-model latency-contraction calibration (global 2.0 + minimax override).

Live telemetry (2026-11-04/05, ~/.local/state/locus/gateway-requests.jsonl,
last24 n=8587 window 11-04 15:26 to 11-05 15:26):
- glm-5.3-flash: per-model concurrency 0 ok 92.3% p50 2890ms; conc 2
  (3 total) ok 62.5% p50 15353ms; conc 3 ok 50.5% p50 25005ms. Live
  EWMA/baseline 0.125/0.015 = 8.3x. Governor contracting glm to 1 is
  legitimate protection against demonstrated congestion.
- minimax-m3.1-flash: per-model conc 0 ok 89.5% p50 5281, conc 1 (2 total)
  ok 92.9% p50 3927 (faster), conc 2 (3 total) ok 91.7% p50 5088. Live
  EWMA/baseline 0.0285/0.0115 = 2.47x but only 1 queue timeout in 2275
  requests. Limit 1 is not throughput-limiting on average; 2.47x is a
  heavy-tail EWMA artefact (status EWMA 0.0285 vs log mean 0.0147),
  not congestion.

A global 3.0 would weaken glm protection for nearly no benefit (minimax
has 1 timeout). The correct calibration keeps global 2.0 (systemd sets
no LOCUS_LATENCY_RATIO, so deployed runs the code default) and scopes
3.0 to minimax via LOCUS_LATENCY_RATIO_PER_MODEL. Genuine 5x+ still
contracts for both. Per-environment LOCUS_<NAME>_LATENCY_RATIO exists
but cannot separate glm/minimax (shared freeinference env), hence the
per-model map is the smallest maintainable scope.
"""
from __future__ import annotations

import os
import unittest
from unittest import mock

from gateway.admission import AdmissionController
from gateway.config import GatewayConfig


def _controller(**overrides):
    kwargs = dict(
        max_concurrent_global=24,
        max_concurrent_per_client=16,
        max_concurrent_per_model=8,
        model_max_concurrent=8,
        adaptive_recovery_interval_seconds=3600.0,
        latency_baseline_window=32,
        latency_baseline_min_samples=8,
        latency_contraction_ratio=2.0,
        latency_contraction_ratio_by_model={},
        latency_contraction_hold_seconds=0.0,
        log_enabled=False,
    )
    kwargs.update(overrides)
    return AdmissionController(GatewayConfig(**kwargs))


def _series(ctl, model, per_token, n):
    for _ in range(n):
        ctl.report_success(
            model=model, latency_seconds=per_token * 100.0,
            output_tokens=100)


class PerModelLatencyRatioTests(unittest.TestCase):
    def test_global_default_stays_2_0(self):
        self.assertEqual(GatewayConfig().latency_contraction_ratio, 2.0)
        self.assertEqual(
            GatewayConfig().latency_contraction_ratio_by_model, {})
        with mock.patch.dict(os.environ, {}, clear=True):
            from gateway.config_env import gateway_config_from_env
            cfg = gateway_config_from_env(
                GatewayConfig, max_queue_wait_seconds=25.0)
            self.assertEqual(cfg.latency_contraction_ratio, 2.0)
            self.assertEqual(
                cfg.latency_contraction_ratio_by_model, {})

    def test_env_per_model_parses(self):
        with mock.patch.dict(os.environ, {
            "LOCUS_LATENCY_RATIO_PER_MODEL": "minimax-m3.1-flash=3.0",
        }, clear=True):
            from gateway.config_env import gateway_config_from_env
            cfg = gateway_config_from_env(
                GatewayConfig, max_queue_wait_seconds=25.0)
            self.assertEqual(
                cfg.latency_contraction_ratio_by_model,
                {"minimax-m3.1-flash": 3.0})
        from gateway.config import parse_latency_ratio_per_model
        self.assertEqual(parse_latency_ratio_per_model(""), {})
        with self.assertRaises(ValueError):
            parse_latency_ratio_per_model("bad-entry")
        with self.assertRaises(ValueError):
            parse_latency_ratio_per_model("m=0")
        with self.assertRaises(ValueError):
            parse_latency_ratio_per_model("m=-1")
        with self.assertRaises(ValueError):
            parse_latency_ratio_per_model("m=nan")
        with self.assertRaises(ValueError):
            parse_latency_ratio_per_model("m=inf")
        with self.assertRaises(ValueError):
            parse_latency_ratio_per_model("m=1.0,m=2.0")

    def test_minimax_latency_spike_is_diagnostic_with_or_without_ratio_override(self):
        # Per-token latency alone cannot mutate the learned target.
        ctl_global = _controller()
        try:
            initial = ctl_global._model_limit("minimax-m3.1-flash")
            _series(ctl_global, "minimax-m3.1-flash", 0.0115, 8)
            self.assertEqual(
                ctl_global._model_limit("minimax-m3.1-flash"), initial)
            _series(ctl_global, "minimax-m3.1-flash", 0.0285, 16)
            self.assertEqual(
                ctl_global._model_limit("minimax-m3.1-flash"), initial)
        finally:
            ctl_global.close()
        # With per-model 3.0: same elevation stays healthy.
        ctl_scoped = _controller(
            latency_contraction_ratio_by_model={
                "minimax-m3.1-flash": 3.0})
        try:
            initial = ctl_scoped._model_limit("minimax-m3.1-flash")
            _series(ctl_scoped, "minimax-m3.1-flash", 0.0115, 8)
            _series(ctl_scoped, "minimax-m3.1-flash", 0.0285, 16)
            self.assertEqual(
                ctl_scoped._model_limit("minimax-m3.1-flash"), initial)
        finally:
            ctl_scoped.close()

    def test_glm_latency_spike_does_not_contract_without_throughput_evidence(self):
        ctl = _controller()
        try:
            _series(ctl, "glm-5.3-flash", 0.015, 8)
            initial = ctl._model_limit("glm-5.3-flash")
            _series(ctl, "glm-5.3-flash", 0.125, 16)
            self.assertEqual(ctl._model_limit("glm-5.3-flash"), initial)
        finally:
            ctl.close()

    def test_minimax_latency_ratio_override_does_not_mutate_target(self):
        ctl = _controller(
            latency_contraction_ratio_by_model={
                "minimax-m3.1-flash": 3.0})
        try:
            _series(ctl, "minimax-m3.1-flash", 0.0115, 8)
            initial = ctl._model_limit("minimax-m3.1-flash")
            _series(ctl, "minimax-m3.1-flash", 0.0575, 16)  # 5x
            self.assertEqual(
                ctl._model_limit("minimax-m3.1-flash"), initial)
        finally:
            ctl.close()

    def test_validation_rejects_bad_per_model(self):
        from gateway.config_validation import validate_gateway_config
        for bad in (-1.0, 0.0, "3.0", True, False, None, "nan", "inf",
                    float("nan"), float("inf")):
            cfg = GatewayConfig(
                latency_contraction_ratio_by_model={"m": bad})
            with self.assertRaisesRegex(ValueError, "latency ratio", msg=repr(bad)):
                validate_gateway_config(cfg)

    def test_validation_accepts_valid_numeric_per_model(self):
        from gateway.config_validation import validate_gateway_config
        for good in (3.0, 0.85, 1, 2):
            cfg = GatewayConfig(
                latency_contraction_ratio_by_model={"m": float(good)})
            validate_gateway_config(cfg)  # must not raise

    def test_per_model_override_affects_only_intended_model(self):
        ctl = _controller(
            latency_contraction_ratio_by_model={
                "minimax-m3.1-flash": 3.0})
        try:
            self.assertEqual(
                ctl._latency_contraction_ratio(
                    "minimax-m3.1-flash", "minimax-m3.1-flash"), 3.0)
            self.assertEqual(
                ctl._latency_contraction_ratio(
                    "glm-5.3-flash", "glm-5.3-flash"), 2.0)
            self.assertEqual(
                ctl._latency_contraction_ratio(
                    "unknown-model", "unknown-model"), 2.0)
        finally:
            ctl.close()


if __name__ == "__main__":
    unittest.main()
