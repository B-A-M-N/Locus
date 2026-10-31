"""Locus environment names take precedence with legacy compatibility."""

from __future__ import annotations

import os
import unittest
from unittest.mock import patch

from gateway.config import GatewayConfig
from gateway.environment import normalize_gateway_environment


class LocusEnvironmentTests(unittest.TestCase):
    def test_canonical_name_wins_and_is_visible_to_legacy_readers(self):
        values = {
            "LOCUS_MAX_CONCURRENT": "12",
            "FI_GW_MAX_CONCURRENT": "4",
        }
        with patch("gateway.environment._WARNED", False):
            with self.assertWarns(DeprecationWarning):
                normalize_gateway_environment(values)
        self.assertEqual(values["FI_GW_MAX_CONCURRENT"], "12")

    def test_legacy_name_remains_supported_with_warning(self):
        values = {"FI_GW_MAX_CONCURRENT": "6"}
        with patch("gateway.environment._WARNED", False):
            with self.assertWarns(DeprecationWarning):
                normalize_gateway_environment(values)
        self.assertEqual(values["FI_GW_MAX_CONCURRENT"], "6")
        self.assertNotIn("LOCUS_MAX_CONCURRENT", values)

    def test_config_reads_canonical_retry_budget(self):
        with patch.dict(os.environ, {
            "LOCUS_MAX_RETRIES_LARGE": "1",
            "FI_GW_MAX_RETRIES_LARGE": "3",
        }, clear=True):
            config = GatewayConfig.from_env()
        self.assertEqual(config.max_retries_large, 1)

    def test_capacity_defaults_match_high_concurrency_candidate(self):
        with patch.dict(os.environ, {}, clear=True):
            config = GatewayConfig.from_env()
        self.assertEqual(config.max_concurrent_global, 256)
        self.assertEqual(config.max_concurrent_per_client, 64)
        self.assertEqual(config.max_concurrent_per_model, 32)
        self.assertEqual(config.model_max_concurrent, 128)
        self.assertEqual(config.max_inbound_connections, 128)

    def test_logical_request_deadline_matches_upstream_lifecycle_default(self):
        with patch.dict(os.environ, {}, clear=True):
            config = GatewayConfig.from_env()
        self.assertEqual(config.retry_total_seconds, config.upstream_timeout)
        self.assertEqual(config.retry_total_seconds, 600)

    def test_canonical_provider_caps_parse_as_independent_limits(self):
        with patch.dict(os.environ, {
            "LOCUS_PROVIDER_LIMITS":
                "freeinference=96,meta_model_api=96,openrouter=64",
        }, clear=True):
            config = GatewayConfig.from_env()
        self.assertEqual(config.provider_limits, {
            "freeinference": 96,
            "meta_model_api": 96,
            "openrouter": 64,
        })


if __name__ == "__main__":
    unittest.main()
