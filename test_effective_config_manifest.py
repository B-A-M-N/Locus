"""P1-11: deployment receipt fingerprints the complete effective config.

The old fingerprint covered admission limits only. These tests prove the
manifest covers routing, identity, security, governor, retry, transport,
and declared bindings; is deterministic; is sensitive to real changes;
and never carries secret material.
"""
import copy
import json
import unittest


def _manifest(config=None, controllers=None):
    from gateway.runtime.composition_helpers import effective_config_manifest
    from gateway.config import GatewayConfig
    return effective_config_manifest(config or GatewayConfig(),
                                     controllers or {})


class ManifestCoverageTest(unittest.TestCase):
    def test_top_level_sections(self):
        manifest = _manifest()
        for section in ("listener", "routes", "admission",
                        "identity_security", "governor_circuit_retry",
                        "transport"):
            self.assertIn(section, manifest)
        self.assertEqual(manifest["manifest_version"], 1)

    def test_covers_routing_identity_security_retry_transport(self):
        manifest = _manifest()
        self.assertIn("upstreams", manifest["routes"])
        self.assertIn("environment_providers", manifest["routes"])
        self.assertIn("declared_models", manifest["routes"])
        self.assertIn("client_identity_mode",
                      manifest["identity_security"])
        self.assertIn("allow_legacy_credential_passthrough",
                      manifest["identity_security"])
        self.assertIn("status_auth_configured",
                      manifest["identity_security"])
        self.assertIn("circuit_breaker_threshold",
                      manifest["governor_circuit_retry"])
        self.assertIn("latency_contraction_ratio",
                      manifest["governor_circuit_retry"])
        self.assertIn("upstream_timeout", manifest["transport"])
        self.assertIn("installed_scopes", manifest["admission"])

    def test_deterministic_and_json_stable(self):
        first = _manifest()
        second = _manifest()
        self.assertEqual(first, second)
        json.dumps(first, sort_keys=True)  # must serialize cleanly
        from gateway.runtime.composition_helpers import fingerprint_manifest
        self.assertEqual(fingerprint_manifest(first),
                         fingerprint_manifest(second))
        self.assertEqual(len(fingerprint_manifest(first)), 64)

    def test_sensitive_to_each_section(self):
        from gateway.runtime.composition_helpers import fingerprint_manifest
        from gateway.config import GatewayConfig
        base = fingerprint_manifest(_manifest())
        mutations = [
            ("provider_limits", {"meta": 3}),
            ("client_identity_mode", "authenticated"),
            ("circuit_breaker_threshold", 99),
            ("upstream_timeout", 11.5),
            ("upstreams", {"fi": "https://example.invalid"}),
        ]
        for field, value in mutations:
            config = GatewayConfig()
            setattr(config, field, value)
            changed = fingerprint_manifest(_manifest(config=config))
            self.assertNotEqual(changed, base,
                                f"fingerprint ignores {field}")

    def test_no_secret_material(self):
        from gateway.config import GatewayConfig
        config = GatewayConfig()
        object.__setattr__(config, "status_api_key", "STATUS-SECRET-XYZ")
        manifest = _manifest(config=config)
        blob = json.dumps(manifest, sort_keys=True, default=str)
        self.assertNotIn("STATUS-SECRET-XYZ", blob)
        self.assertTrue(manifest["identity_security"]["status_auth_configured"])

    def test_declared_tables_scrubbed_not_dropped(self):
        from gateway.config import GatewayConfig
        config = GatewayConfig()
        object.__setattr__(config, "declared_models", (
            {"id": "m1", "provider": "meta", "credential_id": "cred-9",
             "api_token": "LITERAL-SECRET"},))
        manifest = _manifest(config=config)
        models = manifest["routes"]["declared_models"]
        self.assertEqual(models[0]["credential_id"], "cred-9")
        blob = json.dumps(models, sort_keys=True)
        self.assertNotIn("LITERAL-SECRET", blob)


if __name__ == "__main__":
    unittest.main()
