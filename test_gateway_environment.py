"""Locus environment names take precedence with legacy compatibility."""

from __future__ import annotations

import os
import unittest
from unittest.mock import patch

from gateway.config import GatewayConfig
from gateway.environment import gateway_env, normalize_gateway_environment
from gateway.config_routes import environment_overrides


class LocusEnvironmentTests(unittest.TestCase):
    def test_canonical_name_wins_without_mutating_legacy_value(self):
        values = {
            "LOCUS_MAX_CONCURRENT": "12",
            "FI_GW_MAX_CONCURRENT": "4",
        }
        with patch("gateway.environment._WARNED", False):
            with self.assertWarns(DeprecationWarning):
                normalize_gateway_environment(values)
        self.assertEqual(values["FI_GW_MAX_CONCURRENT"], "4")
        self.assertEqual(gateway_env("MAX_CONCURRENT", environ=values), "12")

    def test_legacy_name_remains_supported_with_warning(self):
        values = {"FI_GW_MAX_CONCURRENT": "6"}
        with patch("gateway.environment._WARNED", False):
            with self.assertWarns(DeprecationWarning):
                normalize_gateway_environment(values)
        self.assertEqual(values["FI_GW_MAX_CONCURRENT"], "6")
        self.assertNotIn("LOCUS_MAX_CONCURRENT", values)
        self.assertEqual(gateway_env("MAX_CONCURRENT", environ=values), "6")

    def test_fi_gateway_alias_is_read_but_canonical_wins(self):
        self.assertEqual(gateway_env("PORT", environ={
            "FI_GATEWAY_PORT": "18000"}), "18000")
        self.assertEqual(gateway_env("LOCUS_PORT", environ={
            "LOCUS_PORT": "18001", "FI_GW_PORT": "18002",
        }), "18001")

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

    def test_scoped_canonical_setting_and_legacy_alias(self):
        config = GatewayConfig(upstreams={
            "staging": "https://staging.freeinference.org"})
        with patch.dict(os.environ, {"LOCUS_STAGING_MAX_CONCURRENT": "9"},
                        clear=True):
            self.assertEqual(
                environment_overrides("staging", config)[
                    "max_concurrent_global"], 9)
        with patch.dict(os.environ, {"FI_GATEWAY_STAGING_MAX_CONCURRENT": "7"},
                        clear=True):
            self.assertEqual(
                environment_overrides("staging", config)[
                    "max_concurrent_global"], 7)


if __name__ == "__main__":
    unittest.main()
