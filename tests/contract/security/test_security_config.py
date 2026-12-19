"""Tests for per-client permission and quota configuration parsing/validation."""
import os
import unittest
from unittest.mock import patch

from gateway.config import (
    ClientCredential,
    GatewayConfig,
    parse_client_credentials,
    parse_client_permissions,
    parse_client_quotas,
    validate_gateway_config,
)


class ParseClientPermissionsTests(unittest.TestCase):
    def test_empty(self):
        self.assertEqual(parse_client_permissions(""), {})
        self.assertEqual(parse_client_permissions("  "), {})

    def test_single_client_sorted_unique(self):
        result = parse_client_permissions("alice: traffic:use, *, traffic:use ")
        self.assertEqual(result, {"alice": ("*", "traffic:use")})

    def test_multiple_clients(self):
        result = parse_client_permissions("alice:traffic:use;bob:diagnostics:read")
        self.assertEqual(
            result,
            {"alice": ("traffic:use",), "bob": ("diagnostics:read",)},
        )


class ParseClientQuotasTests(unittest.TestCase):
    def test_per_request_input_limit_parses_as_integer_quota(self):
        self.assertEqual(
            parse_client_quotas("alice:max_input_tokens_per_request=128"),
            {"alice": {"max_input_tokens_per_request": 128}},
        )

    def test_scoped_tokens(self):
        result = parse_client_permissions(
            "a:provider:staging,account:prod,model:code-fast"
        )
        self.assertEqual(
            result,
            {"a": ("account:prod", "model:code-fast", "provider:staging")},
        )

    def test_unknown_token(self):
        with self.assertRaises(ValueError):
            parse_client_permissions("alice:nope")

    def test_empty_scope_suffix(self):
        with self.assertRaises(ValueError):
            parse_client_permissions("alice:provider:")

    def test_missing_colon(self):
        with self.assertRaises(ValueError):
            parse_client_permissions("alice-traffic:use")

    def test_duplicate_client(self):
        with self.assertRaises(ValueError):
            parse_client_permissions("alice:traffic:use;alice:*")

    def test_invalid_client_name(self):
        with self.assertRaises(ValueError):
            parse_client_permissions("-bad:traffic:use")


class ParseClientQuotasTests(unittest.TestCase):
    def test_empty(self):
        self.assertEqual(parse_client_quotas(""), {})
        self.assertEqual(parse_client_quotas("  "), {})

    def test_integer_and_float_types(self):
        result = parse_client_quotas(
            "alice:max_concurrent_requests=4,max_daily_spend_usd=12.5"
        )
        self.assertEqual(result, {
            "alice": {
                "max_concurrent_requests": 4,
                "max_daily_spend_usd": 12.5,
            },
        })
        self.assertIsInstance(
            result["alice"]["max_concurrent_requests"], int)
        self.assertIsInstance(result["alice"]["max_daily_spend_usd"], float)

    def test_unknown_key(self):
        with self.assertRaises(ValueError):
            parse_client_quotas("alice:banana=1")

    def test_negative_value(self):
        with self.assertRaises(ValueError):
            parse_client_quotas("alice:max_daily_spend_usd=-1")

    def test_fractional_integer_key(self):
        with self.assertRaises(ValueError):
            parse_client_quotas("alice:max_concurrent_requests=2.5")


class ClientKeyModeConfigTests(unittest.TestCase):
    def test_supported_client_key_modes_validate(self):
        for mode in ("unified", "provider_isolated", "hybrid"):
            with self.subTest(mode=mode):
                validate_gateway_config(GatewayConfig(client_key_mode=mode))

    def test_unknown_client_key_mode_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "LOCUS_CLIENT_KEY_MODE"):
            validate_gateway_config(GatewayConfig(client_key_mode="provider-ish"))

    def test_non_numeric_value(self):
        with self.assertRaises(ValueError):
            parse_client_quotas("alice:max_concurrent_requests=abc")

    def test_missing_equals(self):
        with self.assertRaises(ValueError):
            parse_client_quotas("alice:max_concurrent_requests")

    def test_duplicate_client(self):
        with self.assertRaises(ValueError):
            parse_client_quotas("alice:max_concurrent_requests=1;alice:max_daily_spend_usd=1")


class FromEnvTests(unittest.TestCase):
    def test_client_key_mode_uses_canonical_environment_setting(self):
        with patch.dict(os.environ,
                        {"LOCUS_CLIENT_KEY_MODE": "provider_isolated"},
                        clear=True):
            self.assertEqual(
                GatewayConfig.from_env().client_key_mode,
                "provider_isolated")

    def test_from_env_picks_up_grants(self):
        env = {
            "FI_GW_CLIENT_PERMISSIONS": "alice:traffic:use",
            "FI_GW_CLIENT_QUOTAS": "alice:max_concurrent_requests=2",
        }
        with patch.dict(os.environ, env):
            config = GatewayConfig.from_env()
        self.assertEqual(config.client_permissions, {"alice": ("traffic:use",)})
        self.assertEqual(
            config.client_quotas, {"alice": {"max_concurrent_requests": 2}})


class ValidateGatewayConfigTests(unittest.TestCase):
    def _config(self, **overrides):
        with patch.dict(os.environ, {}, clear=True):
            config = GatewayConfig.from_env()
        for key, value in overrides.items():
            object.__setattr__(config, key, value)
        return config

    def test_default_config_still_validates(self):
        with patch.dict(os.environ, {}, clear=True):
            config = GatewayConfig.from_env()
        validate_gateway_config(config)

    def test_default_noarg_validates(self):
        validate_gateway_config(GatewayConfig())

    def test_unknown_permission_token_rejected(self):
        config = self._config(
            client_permissions={"alice": ("bogus:token",)},
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_authenticated_unknown_client_rejected(self):
        config = self._config(
            client_identity_mode="authenticated",
            client_credentials=(),
            client_permissions={"ghost": ("traffic:use",)},
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_authenticated_quota_unknown_client_rejected(self):
        config = self._config(
            client_identity_mode="authenticated",
            client_credentials=(),
            client_quotas={"ghost": {"max_concurrent_requests": 1}},
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_cooperative_client_grants_require_authenticated_identity(self):
        # Contract change (B3): cooperative labels always receive the
        # default grants, so per-client grants under cooperative identity
        # claim unenforceable limits. The old allowance for naming
        # unknown clients cooperatively is withdrawn for grant-bearing
        # configs; grant-free cooperative operation still validates.
        config = self._config(
            client_permissions={"ghost": ("traffic:use",)},
            client_quotas={"ghost": {"max_concurrent_requests": 1}},
        )
        with self.assertRaisesRegex(ValueError, "authenticated client identity"):
            validate_gateway_config(config)

    def test_cooperative_grant_free_config_still_validates(self):
        validate_gateway_config(self._config())

    def test_per_request_token_quota_requires_authenticated_identity(self):
        config = self._config(
            client_identity_mode="cooperative",
            client_quotas={"alice": {"max_input_tokens_per_request": 128}},
        )
        with self.assertRaisesRegex(ValueError, "authenticated client identity"):
            validate_gateway_config(config)

    def test_per_client_quotas_require_authenticated_identity(self):
        config = self._config(
            client_identity_mode="cooperative",
            client_quotas={"alice": {"max_requests_per_minute": 1}},
        )
        with self.assertRaisesRegex(ValueError, "authenticated client identity"):
            validate_gateway_config(config)

    def test_per_client_permissions_require_authenticated_identity(self):
        config = self._config(
            client_identity_mode="cooperative",
            client_permissions={"alice": ("traffic:use",)},
        )
        with self.assertRaisesRegex(ValueError, "authenticated client identity"):
            validate_gateway_config(config)

    def test_authenticated_client_grants_validate(self):
        config = self._config(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("alice", "secret-one"),),
            client_permissions={"alice": ("traffic:use",)},
            client_quotas={"alice": {"max_requests_per_minute": 1}},
        )
        validate_gateway_config(config)

    def test_hardened_security_profile_requires_explicit_scoped_grants(self):
        config = self._config(
            security_profile="hardened",
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("alice", "test-secret-alice"),),
            client_permissions={"alice": (
                "traffic:use", "provider:freeinference",
                "account:primary", "model:code-model")},
        )
        validate_gateway_config(config)

    def test_service_profile_requires_complete_private_ingress_contract(self):
        config = self._config(
            deployment_profile="service",
            security_profile="hardened",
            client_identity_mode="authenticated",
            client_key_store_path="/var/lib/locus/keys.sqlite3",
            production_environments=("freeinference",),
            client_credentials=(ClientCredential("alice", "test-secret-alice"),),
            client_permissions={"alice": (
                "traffic:use", "provider:freeinference",
                "account:primary", "model:code-model")},
            status_api_key="test-status-key",
            trusted_proxy_cidrs=("10.0.0.0/8",),
            external_ingress_url="https://gateway.example.test",
            external_ingress_authentication="oidc",
            external_ingress_public_routes=("/v1/*",),
        )
        validate_gateway_config(config)

    def test_service_profile_rejects_unlisted_or_management_ingress_routes(self):
        config = self._config(
            deployment_profile="service",
            security_profile="hardened",
            client_identity_mode="authenticated",
            client_key_store_path="/var/lib/locus/keys.sqlite3",
            production_environments=("freeinference",),
            client_credentials=(ClientCredential("alice", "test-secret-alice"),),
            client_permissions={"alice": (
                "traffic:use", "provider:freeinference",
                "account:primary", "model:code-model")},
            status_api_key="test-status-key",
            trusted_proxy_cidrs=("10.0.0.0/8",),
            external_ingress_url="https://gateway.example.test",
            external_ingress_authentication="oidc",
            external_ingress_public_routes=("/__locus_gateway_status",),
        )
        with self.assertRaisesRegex(ValueError, r"only /v1/\* and /anthropic/\*"):
            validate_gateway_config(config)

    def test_hardened_security_profile_rejects_cooperative_identity(self):
        config = self._config(security_profile="hardened")
        with self.assertRaisesRegex(ValueError, "authenticated"):
            validate_gateway_config(config)

    def test_hardened_security_profile_rejects_missing_client_credentials(self):
        config = self._config(
            security_profile="hardened", client_identity_mode="authenticated")
        with self.assertRaisesRegex(ValueError, "CLIENT_CREDENTIALS"):
            validate_gateway_config(config)

    def test_client_key_store_can_supply_authenticated_identity(self):
        config = self._config(
            client_identity_mode="authenticated",
            client_key_store_path="/tmp/locus-client-keys.json",
            production_environments=("freeinference",),
        )
        validate_gateway_config(config)

    def test_client_key_store_requires_explicit_production_route_inventory(self):
        config = self._config(
            client_identity_mode="authenticated",
            client_key_store_path="/tmp/locus-client-keys.json",
        )
        with self.assertRaisesRegex(ValueError, "PRODUCTION_ENVIRONMENTS"):
            validate_gateway_config(config)

    def test_client_key_store_rejects_staging_as_production(self):
        config = self._config(
            client_identity_mode="authenticated",
            client_key_store_path="/tmp/locus-client-keys.json",
            production_environments=("staging",),
        )
        with self.assertRaisesRegex(ValueError, "staging"):
            validate_gateway_config(config)

    def test_client_key_store_requires_authenticated_identity_on_each_route(self):
        config = self._config(
            client_identity_mode="authenticated",
            client_key_store_path="/tmp/locus-client-keys.json",
            production_environments=("freeinference",),
            upstreams={"staging": "http://127.0.0.1:2"},
        )
        with patch.dict(os.environ,
                        {"LOCUS_STAGING_CLIENT_IDENTITY_MODE": "cooperative"}):
            with self.assertRaisesRegex(ValueError, "every route"):
                validate_gateway_config(config)

    def test_hardened_security_profile_rejects_broad_scopes(self):
        config = self._config(
            security_profile="hardened",
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("alice", "test-secret-alice"),),
            client_permissions={"alice": (
                "traffic:use", "provider:*", "account:primary", "model:code-model")},
        )
        with self.assertRaisesRegex(ValueError, "explicit traffic"):
            validate_gateway_config(config)

    def test_hardened_security_profile_rejects_legacy_credential_passthrough(self):
        config = self._config(
            security_profile="hardened",
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("alice", "test-secret-alice"),),
            client_permissions={"alice": (
                "traffic:use", "provider:freeinference",
                "account:primary", "model:code-model")},
            allow_legacy_credential_passthrough=True,
        )
        with self.assertRaisesRegex(ValueError, "forbids legacy"):
            validate_gateway_config(config)


class FailClosedCredentialIdentityTests(unittest.TestCase):
    """A malformed client identity must fail at STARTUP, not be ignored.

    The startup path validates the configuration with
    ``validate_gateway_config`` before the listener opens, so every rule
    enforced only during a RELOAD would leave the initial deployment
    accepting something an operator believes was rejected.
    """

    def _authenticated(self, **overrides):
        base = dict(
            upstream="http://127.0.0.1:1",
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("ci", "s3cr3t-value"),),
        )
        base.update(overrides)
        return GatewayConfig(**base)

    def test_invalid_credential_client_name_rejected(self):
        config = self._authenticated(
            client_credentials=(ClientCredential("bad name", "s3cr3t-value"),)
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_duplicate_credential_client_name_rejected(self):
        config = self._authenticated(
            client_credentials=(
                ClientCredential("ci", "secret-one"),
                ClientCredential("ci", "secret-two"),
            )
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_shared_credential_secret_rejected(self):
        # One secret owned by two client identities would let the second
        # client launder the identity of the first.
        config = self._authenticated(
            client_credentials=(
                ClientCredential("ci", "shared-secret"),
                ClientCredential("other", "shared-secret"),
            )
        )
        with self.assertRaises(ValueError) as caught:
            validate_gateway_config(config)
        self.assertNotIn("shared-secret", str(caught.exception))

    def test_non_client_credential_entry_rejected(self):
        config = self._authenticated(client_credentials=("not-a-credential",))
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_unknown_quota_key_rejected(self):
        config = self._authenticated(
            client_quotas={"ci": {"not_a_quota_key": 5}}
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_negative_quota_limit_rejected(self):
        config = self._authenticated(
            client_quotas={"ci": {"max_daily_spend_usd": -1.0}}
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_non_numeric_quota_limit_rejected(self):
        config = self._authenticated(
            client_quotas={"ci": {"max_daily_spend_usd": "lots"}}
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_non_finite_quota_limit_rejected(self):
        config = self._authenticated(
            client_quotas={"ci": {"max_daily_spend_usd": float("inf")}}
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_valid_configuration_still_accepted(self):
        config = self._authenticated(
            client_permissions={"ci": ("traffic:use", "provider:freeinference")},
            client_quotas={"ci": {"max_requests_per_minute": 10}},
        )
        validate_gateway_config(config)

    def test_parser_rejects_invalid_credential_client_name(self):
        with self.assertRaises(ValueError):
            parse_client_credentials("bad name:s3cr3t-value")

    def test_parser_rejects_duplicate_credential_client_name(self):
        with self.assertRaises(ValueError):
            parse_client_credentials("ci:one,ci:two")


if __name__ == "__main__":
    unittest.main()
