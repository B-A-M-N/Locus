"""Tests for the environment->provider binding table (FI_GW_ENVIRONMENT_PROVIDERS).

Covers fail-closed parsing (``parse_environment_providers``), provider
resolution per environment (``provider_for_environment``), and the
fail-closed completeness check in ``validate_gateway_config``: a non-empty
binding table must map EVERY configured environment.
"""

from __future__ import annotations

import unittest
import os
from dataclasses import replace
from unittest import mock

from gateway.config import (
    ClientCredential,
    ConfigValidationError,
    GatewayConfig,
    parse_environment_providers,
    provider_for_environment,
    resolve_environments,
    validate_gateway_config,
)


def _base_config(**overrides) -> GatewayConfig:
    defaults = dict(
        port=18769,
        bind="127.0.0.1",
        upstream="https://freeinference.org",
        provider_id="freeinference",
        client_credentials=(
            ClientCredential("ci", "secret-one"),
        ),
    )
    defaults.update(overrides)
    return GatewayConfig(**defaults)


class TestParseEnvironmentProviders(unittest.TestCase):
    def test_stream_profile_honors_locus_precedence_and_legacy_alias(self) -> None:
        with mock.patch.dict(os.environ, {
            "LOCUS_STREAM_RESPONSE_PROFILE": "interactive",
            "FI_GW_STREAM_RESPONSE_PROFILE": "long_running",
            "LOCUS_INTERACTIVE_MAX_UNCOMMITTED_SECONDS": "45",
            "FI_GW_INTERACTIVE_MAX_UNCOMMITTED_SECONDS": "15",
        }, clear=True):
            config = GatewayConfig.from_env()
            self.assertEqual(config.stream_response_profile, "interactive")
            self.assertEqual(config.interactive_max_uncommitted_seconds, 45)
        with mock.patch.dict(os.environ, {
            "FI_GW_STREAM_RESPONSE_PROFILE": "interactive",
            "FI_GW_INTERACTIVE_MAX_UNCOMMITTED_SECONDS": "15",
        }, clear=True):
            config = GatewayConfig.from_env()
            self.assertEqual(config.stream_response_profile, "interactive")
            self.assertEqual(config.interactive_max_uncommitted_seconds, 15)

    def test_interactive_profile_is_explicit_and_budget_is_calibrated(self) -> None:
        config = _base_config(stream_response_profile="interactive")
        validate_gateway_config(config)
        for seconds in (15, 30, 45):
            validate_gateway_config(replace(
                config, interactive_max_uncommitted_seconds=seconds))
        with self.assertRaises(ValueError):
            validate_gateway_config(replace(
                config, interactive_max_uncommitted_seconds=20))
        with self.assertRaises(ValueError):
            validate_gateway_config(replace(
                config, stream_response_profile="unknown"))

    def test_empty_spec_yields_empty_table(self) -> None:
        self.assertEqual(parse_environment_providers(""), {})
        self.assertEqual(parse_environment_providers("   "), {})
        self.assertEqual(parse_environment_providers(" , , "), {})

    def test_valid_spec_parses(self) -> None:
        bindings = parse_environment_providers(
            "openrouter=openrouter,nim=nvidia_nim"
        )
        self.assertEqual(
            bindings,
            {"openrouter": "openrouter", "nim": "nvidia_nim"},
        )

    def test_valid_spec_with_spaces_and_trailing_comma(self) -> None:
        bindings = parse_environment_providers(
            " openrouter = openrouter , nim = nvidia_nim , "
        )
        self.assertEqual(
            bindings,
            {"openrouter": "openrouter", "nim": "nvidia_nim"},
        )

    def test_missing_separator_raises(self) -> None:
        with self.assertRaises(ValueError) as caught:
            parse_environment_providers("openrouter")
        self.assertIn("openrouter", str(caught.exception))

    def test_blank_name_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_environment_providers("=openrouter")

    def test_blank_provider_raises(self) -> None:
        with self.assertRaises(ValueError) as caught:
            parse_environment_providers("openrouter=")
        self.assertIn("openrouter", str(caught.exception))

    def test_invalid_environment_name_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_environment_providers("-bad=openrouter")
        with self.assertRaises(ValueError):
            parse_environment_providers("bad name=openrouter")

    def test_invalid_provider_name_raises(self) -> None:
        with self.assertRaises(ValueError) as caught:
            parse_environment_providers("openrouter=open router")
        self.assertIn("open router", str(caught.exception))
        with self.assertRaises(ValueError):
            parse_environment_providers("openrouter=-bad")

    def test_duplicate_environment_name_raises(self) -> None:
        with self.assertRaises(ValueError) as caught:
            parse_environment_providers(
                "openrouter=openrouter,openrouter=nvidia_nim"
            )
        self.assertIn("openrouter", str(caught.exception))


class TestProviderForEnvironment(unittest.TestCase):
    def test_mapped_environment_returns_bound_provider(self) -> None:
        config = _base_config(
            environment_providers={
                "openrouter": "openrouter",
                "nim": "nvidia_nim",
                "meta": "meta-model-api",
            }
        )
        self.assertEqual(provider_for_environment(config, "openrouter"), "openrouter")
        self.assertEqual(provider_for_environment(config, "nim"), "nvidia_nim")
        self.assertEqual(provider_for_environment(config, "meta"), "meta_model_api")

    def test_empty_mapping_falls_back_to_primary_provider(self) -> None:
        config = _base_config()
        self.assertEqual(
            provider_for_environment(config, config.provider_id),
            "freeinference",
        )
        self.assertEqual(provider_for_environment(config, "anything"), "freeinference")


class TestEnvironmentProviderValidation(unittest.TestCase):
    def test_complete_mapping_is_accepted(self) -> None:
        config = _base_config(
            upstreams={"openrouter": "https://openrouter.ai/api"},
            environment_providers={"openrouter": "openrouter"},
        )
        envs = resolve_environments(config)
        self.assertEqual(envs, {
            "freeinference": "https://freeinference.org",
            "openrouter": "https://openrouter.ai/api",
        })
        # The non-empty mapping must cover every configured environment,
        # including the primary one.
        validate_gateway_config(replace(
            config,
            environment_providers={
                "freeinference": "freeinference",
                "openrouter": "openrouter",
            },
        ))

    def test_incomplete_mapping_rejected_naming_unmapped_environment(self) -> None:
        config = _base_config(
            upstreams={"openrouter": "https://openrouter.ai/api"},
            environment_providers={"openrouter": "openrouter"},
        )
        with self.assertRaises(ValueError) as caught:
            validate_gateway_config(config)
        self.assertIn("freeinference", str(caught.exception))

    def test_legacy_path_without_bindings_is_unchanged(self) -> None:
        # No FI_GW_ENVIRONMENT_PROVIDERS: validation behaves exactly as before.
        config = _base_config(
            upstreams={"openrouter": "https://openrouter.ai/api"}
        )
        self.assertEqual(config.environment_providers, {})
        self.assertEqual(validate_gateway_config(config), "https://freeinference.org/")
        # Unmapped environments fall back to the primary provider identity.
        self.assertEqual(
            provider_for_environment(config, "openrouter"), "freeinference"
        )

    def test_meta_model_api_binding_is_valid(self) -> None:
        config = _base_config(
            upstreams={"meta": "https://api.meta.ai"},
            environment_providers={
                "freeinference": "freeinference",
                "meta": "meta_model_api",
            },
        )
        validate_gateway_config(config)

    def test_unknown_provider_binding_is_rejected(self) -> None:
        config = _base_config(
            upstreams={"meta": "https://api.meta.ai"},
            environment_providers={
                "freeinference": "freeinference",
                "meta": "not_registered",
            },
        )
        with self.assertRaisesRegex(ValueError, "unknown provider"):
            validate_gateway_config(config)


if __name__ == "__main__":
    unittest.main()
