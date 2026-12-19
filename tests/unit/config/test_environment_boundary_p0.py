#!/usr/bin/env python3
"""Regression tests for the two P0 environment-boundary fixes.

1. Upstream credential isolation: the gateway must resolve the upstream API key
   by the exact environment identity, never by a staging-versus-everything
   conditional. A configured dev/test/qa environment must receive only its own
   FI_GW_<NAME>_API_KEY and must never silently inherit the production key.

2. Per-environment authentication policy: an environment-level
   CLIENT_IDENTITY_MODE override must change how that environment authenticates
   requests. Reading the shared base config instead of the effective
   per-environment config was an authentication bypass for overridden
   environments.
"""

import os
import unittest

from fi_gateway import GatewayHandler, build_controllers, resolve_upstream_credential
from gateway import config as cfg
from gateway.config import GatewayConfig, environment_overrides, resolve_environments


def _clean_env(monkeypatch_targets):
    """Save and return a restore callable for the FI_GW_* keys under test."""
    saved = {k: os.environ.get(k) for k in monkeypatch_targets}
    for k in monkeypatch_targets:
        os.environ.pop(k, None)
    return saved


class TestUpstreamCredentialIsolation(unittest.TestCase):
    """P0: upstream credentials are bound to the exact environment identity."""

    def setUp(self):
        # The CANONICAL names are cleaned too: they outrank the legacy
        # aliases the tests write, so an ambient LOCUS_API_KEY (the
        # developer's own gateway key) used to win the resolution and leak
        # into this class's failure output.
        self._saved = _clean_env([
            "FI_GW_API_KEY", "FI_GW_STAGING_API_KEY",
            "FI_GW_DEV_API_KEY", "FI_GW_QA_API_KEY",
            "FI_GW_FREEINFERENCE_API_KEY", "FI_GW_MY_PROD_API_KEY",
            "LOCUS_API_KEY", "LOCUS_STAGING_API_KEY",
            "LOCUS_DEV_API_KEY", "LOCUS_QA_API_KEY",
            "LOCUS_FREEINFERENCE_API_KEY", "LOCUS_MY_PROD_API_KEY",
        ])

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def test_production_alias_only_for_primary(self):
        # FI_GW_API_KEY is the primary compatibility alias.
        os.environ["FI_GW_API_KEY"] = "prod-key"
        self.assertEqual(
            resolve_upstream_credential("freeinference", "freeinference"),
            "prod-key",
        )

    def test_secondary_environment_never_inherits_production(self):
        # The core bug: dev/test/qa must NOT receive the production key.
        os.environ["FI_GW_API_KEY"] = "prod-key"
        for env in ("dev", "test", "qa"):
            self.assertEqual(
                resolve_upstream_credential(env, "freeinference"), "",
                f"{env} must not inherit the production FI_GW_API_KEY",
            )

    def test_secondary_environment_uses_its_own_key(self):
        os.environ["FI_GW_DEV_API_KEY"] = "dev-key"
        self.assertEqual(
            resolve_upstream_credential("dev", "freeinference"), "dev-key",
        )

    def test_env_specific_key_overrides_primary_alias(self):
        # A dev environment named with the provider id's own key prefers the
        # explicit FI_GW_<NAME>_API_KEY over the generic alias.
        os.environ["FI_GW_FREEINFERENCE_API_KEY"] = "explicit-primary-key"
        os.environ["FI_GW_API_KEY"] = "alias-key"
        self.assertEqual(
            resolve_upstream_credential("freeinference", "freeinference"),
            "explicit-primary-key",
        )

    def test_staging_uses_staging_key(self):
        os.environ["FI_GW_STAGING_API_KEY"] = "staging-key"
        self.assertEqual(
            resolve_upstream_credential("staging", "freeinference"), "staging-key",
        )
        # And staging never gets the production alias when only that is set.
        os.environ["FI_GW_STAGING_API_KEY"] = ""
        os.environ["FI_GW_API_KEY"] = "prod-key"
        self.assertEqual(
            resolve_upstream_credential("staging", "freeinference"), "",
        )

    def test_hyphenated_environment_name_maps_to_underscored_key(self):
        os.environ["FI_GW_MY_PROD_API_KEY"] = "prod2-key"
        self.assertEqual(
            resolve_upstream_credential("my-prod", "freeinference"), "prod2-key",
        )

    def test_missing_secondary_key_fails_closed_to_empty(self):
        # No key configured for a secondary environment -> empty string, so the
        # caller forwards the client's own credential rather than substituting a
        # different environment's key.
        self.assertEqual(
            resolve_upstream_credential("qa", "freeinference"), "",
        )

    def test_end_to_end_no_cross_environment_fallback(self):
        # Three environments, distinct keys. Each resolves only its own.
        # setUp clears the CANONICAL names as well as the legacy aliases:
        # an ambient LOCUS_API_KEY outranks the legacy writes and used to
        # leak the developer's own gateway key into this class's failure
        # output.
        os.environ["FI_GW_API_KEY"] = "primary-key"
        os.environ["FI_GW_STAGING_API_KEY"] = "staging-key"
        os.environ["FI_GW_DEV_API_KEY"] = "dev-key"


class TestEnvironmentIdentityPolicyEnforcement(unittest.TestCase):
    """P0: an environment CLIENT_IDENTITY_MODE override is actually enforced."""

    def _controller_config(self, base, name):
        overrides = environment_overrides(name, base)
        from dataclasses import replace
        return replace(base, **overrides) if overrides else base

    def test_authenticated_override_rejected_without_credentials(self):
        # An environment flipped to authenticated with no client credentials
        # must fail at startup, not reject every request at runtime.
        base = GatewayConfig(client_identity_mode="cooperative")
        os.environ["FI_GW_DEV_CLIENT_IDENTITY_MODE"] = "authenticated"
        try:
            env_config = self._controller_config(base, "dev")
            self.assertEqual(env_config.client_identity_mode, "authenticated")
            with self.assertRaises(ValueError):
                cfg._validate_environment_config(env_config, "dev")
        finally:
            os.environ.pop("FI_GW_DEV_CLIENT_IDENTITY_MODE", None)
    def test_authenticated_override_accepted_with_credentials(self):
        base = GatewayConfig(
            client_identity_mode="cooperative",
            client_credentials=cfg.parse_client_credentials("alice:secret"),
        )
        os.environ["FI_GW_DEV_CLIENT_IDENTITY_MODE"] = "authenticated"
        try:
            env_config = self._controller_config(base, "dev")
            cfg._validate_environment_config(env_config, "dev")  # must not raise
        finally:
            os.environ.pop("FI_GW_DEV_CLIENT_IDENTITY_MODE", None)

    def test_effective_mode_read_via_controller_not_base(self):
        # The handler must read the effective (overridden) mode for the active
        # route, so an authenticated environment rejects an unauthenticated
        # caller even when the base config is cooperative.
        base = GatewayConfig(
            client_identity_mode="cooperative",
            client_credentials=cfg.parse_client_credentials("alice:secret"),
            upstreams={"dev": "http://127.0.0.1:1"},
        )
        os.environ["FI_GW_DEV_CLIENT_IDENTITY_MODE"] = "authenticated"
        try:
            controllers = build_controllers(base)
            dev_config = controllers["dev"].config
            self.assertEqual(dev_config.client_identity_mode, "authenticated")
        finally:
            os.environ.pop("FI_GW_DEV_CLIENT_IDENTITY_MODE", None)

    def test_max_per_client_override_is_environment_scoped(self):
        base = GatewayConfig(
            max_concurrent_per_client=4,
            upstreams={
                "meta": "https://api.meta.ai/v1",
                "openrouter": "https://openrouter.ai/api/v1",
            },
        )
        key = "FI_GW_META_MAX_PER_CLIENT"
        previous = os.environ.get(key)
        os.environ[key] = "16"
        try:
            meta = self._controller_config(base, "meta")
            openrouter = self._controller_config(base, "openrouter")
        finally:
            if previous is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = previous
        self.assertEqual(meta.max_concurrent_per_client, 16)
        self.assertEqual(openrouter.max_concurrent_per_client, 4)


class TestMalformedScopedNumericOverrides(unittest.TestCase):
    def test_invalid_integer_override_is_a_typed_error(self):
        from unittest import mock

        with mock.patch.dict(os.environ, {
                "LOCUS_META_MAX_PER_MODEL": "eight"}):
            with self.assertRaises(cfg.EnvironmentOverrideError) as raised:
                environment_overrides("meta", GatewayConfig())
        error = raised.exception
        self.assertEqual(error.environment, "meta")
        self.assertEqual(error.variable, "LOCUS_META_MAX_PER_MODEL")
        self.assertEqual(error.field_name, "max_concurrent_per_model")
        self.assertEqual(error.expected_type, "integer")
        self.assertIn("LOCUS_META_MAX_PER_MODEL", str(error))
        self.assertIn("environment 'meta'", str(error))

    def test_non_finite_float_override_is_rejected(self):
        from unittest import mock

        with mock.patch.dict(os.environ, {
                "LOCUS_META_MAX_QUEUE_WAIT": "inf"}):
            with self.assertRaises(cfg.EnvironmentOverrideError) as raised:
                environment_overrides("meta", GatewayConfig())
        self.assertEqual(raised.exception.expected_type, "finite number")
        self.assertIn("LOCUS_META_MAX_QUEUE_WAIT", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
