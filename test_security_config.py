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

    def test_cooperative_unknown_client_allowed(self):
        config = self._config(
            client_permissions={"ghost": ("traffic:use",)},
            client_quotas={"ghost": {"max_concurrent_requests": 1}},
        )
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
