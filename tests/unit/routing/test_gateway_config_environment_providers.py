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
    def test_account_capacity_limit_environment_parser_is_composite_and_strict(self):
        import json
        from gateway.config_env import _parse_account_capacity_limits

        limits = _parse_account_capacity_limits(json.dumps([
            {"provider": "provider-a", "account": "shared",
             "max_concurrent_requests": 2},
            {"provider": "provider-b", "account": "shared",
             "max_concurrent_requests": 3},
        ]))
        self.assertEqual(len(limits), 2)
        self.assertEqual(limits[0]["provider"], "provider-a")
        self.assertEqual(limits[1]["max_concurrent_requests"], 3)
        for invalid in (
                '[{"provider":"a","account":"x",'
                '"max_concurrent_requests":true}]',
                '[{"provider":"a","account":"x",'
                '"max_concurrent_requests":0}]',
                '[{"provider":"a","account":"x",'
                '"max_concurrent_requests":1},'
                '{"provider":"a","account":"x",'
                '"max_concurrent_requests":2}]'):
            with self.assertRaises(ValueError):
                _parse_account_capacity_limits(invalid)

    def test_gemini_endpoint_resolves_on_primary_and_named_environments(self):
        from gateway.config_routes import resolve_route
        from gateway.runtime.handler_edge_gate import is_proxy_path

        config = _base_config(
            provider_id="opencode_go",
            upstream="https://opencode.ai/inference/go",
            upstreams={"zen": "https://opencode.ai/inference"},
        )
        path = "/v1beta/models/gemini-4-argon:generateContent"
        assert is_proxy_path(path)
        primary = resolve_route(path, config)
        self.assertEqual(primary.environment, "opencode_go")
        self.assertEqual(primary.forwarded_path, path)
        named = resolve_route(
            "/zen/v1beta/models/gemini-4-argon:streamGenerateContent", config)
        self.assertEqual(named.environment, "zen")
        self.assertEqual(
            named.forwarded_path,
            "/v1beta/models/gemini-4-argon:streamGenerateContent")

    def test_unverified_rotation_policy_uses_locus_setting(self) -> None:
        with mock.patch.dict(os.environ, {
            "LOCUS_ALLOW_UNVERIFIED_CREDENTIAL_ROTATION": "1",
        }, clear=True):
            self.assertTrue(
                GatewayConfig.from_env().allow_unverified_credential_rotation)
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertFalse(
                GatewayConfig.from_env().allow_unverified_credential_rotation)

    def test_capacity_authority_is_snapshotted_and_validated(self) -> None:
        with mock.patch.dict(os.environ, {"LOCUS_CAPACITY_MODE": "Go"},
                             clear=True):
            config = GatewayConfig.from_env()
        self.assertEqual(config.capacity_authority_mode, "go")
        validate_gateway_config(config)
        with self.assertRaisesRegex(ValueError, "LOCUS_CAPACITY_MODE"):
            validate_gateway_config(replace(
                config, capacity_authority_mode="go-misspelled"))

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
    def test_bundled_launcher_defaults_to_safe_retry_lifecycle(self) -> None:
        from ops.launch_locus import configure_retry_safety_default

        with mock.patch.dict(os.environ, {}, clear=True):
            configure_retry_safety_default()
            self.assertEqual(os.environ.get("LOCUS_LIFECYCLE_V2"), "1")

    def test_bundled_launcher_preserves_explicit_retry_compatibility_choice(self) -> None:
        from ops.launch_locus import configure_retry_safety_default

        with mock.patch.dict(os.environ, {
                "LOCUS_LIFECYCLE_V2": "false"}, clear=True):
            configure_retry_safety_default()
            self.assertEqual(os.environ.get("LOCUS_LIFECYCLE_V2"), "false")
        with mock.patch.dict(os.environ, {
                "LOCUS_LEGACY_UNKNOWN_RETRY": "1"}, clear=True):
            configure_retry_safety_default()
            self.assertNotIn("LOCUS_LIFECYCLE_V2", os.environ)

    def test_bundled_routes_have_distinct_provider_identities(self) -> None:
        from ops.launch_locus import PROVIDERS, UPSTREAMS
        from gateway.config_routes import parse_upstream_spec

        bindings = parse_environment_providers(PROVIDERS)
        self.assertEqual(len(bindings), len(set(bindings.values())))
        self.assertEqual(bindings["staging"], "freeinference_staging")
        self.assertEqual(bindings["jev"], "openrouter_jev")
        config = _base_config(
            upstreams=parse_upstream_spec(UPSTREAMS),
            environment_providers=bindings,
        )
        validate_gateway_config(config)

    def test_freeinference_staging_is_a_distinct_provider(self) -> None:
        config = _base_config(
            upstreams={"staging": "https://staging.freeinference.org"},
            environment_providers={
                "freeinference": "freeinference",
                "staging": "freeinference_staging",
            },
        )
        validate_gateway_config(config)
        self.assertEqual(
            provider_for_environment(config, "freeinference"), "freeinference")
        self.assertEqual(
            provider_for_environment(config, "staging"), "freeinference_staging")

    def test_jev_uses_its_dedicated_openrouter_provider_identity(self) -> None:
        config = _base_config(
            upstreams={"jev": "https://openrouter.ai/api/v1"},
            environment_providers={
                "freeinference": "freeinference",
                "jev": "openrouter_jev",
            },
        )
        validate_gateway_config(config)
        self.assertEqual(provider_for_environment(config, "jev"), "openrouter_jev")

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
