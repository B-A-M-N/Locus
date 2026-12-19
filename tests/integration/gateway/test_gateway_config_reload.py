"""Phase 5b tests: validated configuration snapshots and atomic hot reload.

Covers fail-closed route parsing, configuration generations, atomic snapshot
installation (ConfigManager), duplicate credential ownership, the structured
TOML configuration file with secret references, and env/file precedence.
"""

from __future__ import annotations

import os
import tempfile
import textwrap
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path

from gateway.config import (
    ClientCredential,
    ConfigFileError,
    ConfigManager,
    ConfigValidationError,
    GatewayConfig,
    build_config_from_file,
    load_initial_config,
    parse_upstream_spec,
    resolve_secret_reference,
    validate_secret_reference,
)

from unittest.mock import patch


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


class TestFailClosedRouteParsing(unittest.TestCase):
    def test_empty_spec_yields_empty_table(self) -> None:
        self.assertEqual(parse_upstream_spec(""), {})
        self.assertEqual(parse_upstream_spec("   "), {})
        self.assertEqual(parse_upstream_spec(" , , "), {})

    def test_valid_spec_parses(self) -> None:
        routes = parse_upstream_spec("staging=https://stg.example.org/,prod2=https://p2.example.org")
        self.assertEqual(
            routes,
            {"staging": "https://stg.example.org", "prod2": "https://p2.example.org"},
        )

    def test_missing_separator_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_upstream_spec("staging")

    def test_blank_name_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_upstream_spec("=https://x.example.org")

    def test_blank_url_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_upstream_spec("staging=")

    def test_invalid_name_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_upstream_spec("-bad=https://x.example.org")
        with self.assertRaises(ValueError):
            parse_upstream_spec("bad name=https://x.example.org")

    def test_non_http_url_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_upstream_spec("staging=ftp://x.example.org")
        with self.assertRaises(ValueError):
            parse_upstream_spec("staging=https://")

    def test_credential_bearing_url_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_upstream_spec("staging=https://user:pw@x.example.org")

    def test_duplicate_name_raises(self) -> None:
        with self.assertRaises(ValueError):
            parse_upstream_spec("staging=https://a.example.org,staging=https://b.example.org")

    def test_blank_chunks_around_valid_entry_do_not_raise(self) -> None:
        routes = parse_upstream_spec(" , staging=https://x.example.org , ")
        self.assertEqual(routes, {"staging": "https://x.example.org"})


class TestSnapshotValidation(unittest.TestCase):
    def _manager(self, **overrides) -> ConfigManager:
        return ConfigManager(_base_config(**overrides))

    def test_initial_manager_rejects_invalid_config(self) -> None:
        with self.assertRaises(ConfigValidationError):
            ConfigManager(_base_config(upstreams={"bad": "https://a.example.org,bad=https://b.example.org"}))

    def test_malformed_route_rejected_by_snapshot(self) -> None:
        # A route with a blank URL cannot come through parse_upstream_spec
        # anymore; build it programmatically to simulate any malformed entry
        # reaching the snapshot validator.
        config = _base_config()
        config.upstreams = {"staging": "https://stg.example.org"}
        manager = ConfigManager(config)
        bad = _base_config()
        bad.upstreams = {"broken": "not a url at all"}
        before = manager.snapshot
        with self.assertRaises(ConfigValidationError):
            manager.install(bad)
        self.assertIs(manager.snapshot, before)
        self.assertEqual(manager.snapshot.config.upstreams,
                         {"staging": "https://stg.example.org"})

    def test_unknown_permission_name_fails_snapshot(self) -> None:
        manager = self._manager()
        bad = _base_config(client_permissions={"ci": ("bogus:perm",)})
        with self.assertRaises(ConfigValidationError) as caught:
            manager.install(bad)
        self.assertIn("bogus:perm", str(caught.exception))

    def test_unknown_credential_reference_fails_snapshot(self) -> None:
        manager = self._manager()
        bad = _base_config(client_identity_mode="authenticated",
                           client_permissions={"ghost": ("traffic:use",)})
        with self.assertRaises(ConfigValidationError):
            manager.install(bad)

    def test_duplicate_client_fails_snapshot(self) -> None:
        manager = self._manager()
        bad = _base_config(
            client_credentials=(
                ClientCredential("ci", "secret-one"),
                ClientCredential("ci", "secret-two"),
            ),
        )
        with self.assertRaises(ConfigValidationError) as caught:
            manager.install(bad)
        # validate_gateway_config flags the duplicated credential ownership
        # by name (seen_secret_owners check + duplicate-name check).
        self.assertIn("duplicate", str(caught.exception))

    def test_duplicate_credential_ownership_fails_snapshot(self) -> None:
        # The same SECRET claimed by two different client identities is the
        # duplicate-credential-ownership rule: a secret is owned by exactly
        # one client, otherwise the second client launders the first's
        # identity.
        manager = self._manager()
        bad = _base_config(
            client_credentials=(
                ClientCredential("ci", "shared-secret"),
                ClientCredential("other", "shared-secret"),
            ),
        )
        with self.assertRaises(ConfigValidationError) as caught:
            manager.install(bad)
        self.assertIn("duplicate credential ownership", str(caught.exception))
        # The secret value itself must never appear in the error text.
        self.assertNotIn("shared-secret", str(caught.exception))

    def test_invalid_client_name_fails_snapshot(self) -> None:
        manager = self._manager()
        bad = _base_config(client_permissions={"-bad": ("traffic:use",)})
        with self.assertRaises(ConfigValidationError):
            manager.install(bad)

    def test_negative_quota_fails_snapshot(self) -> None:
        manager = self._manager()
        bad = _base_config(
            client_quotas={"ci": {"max_daily_spend_usd": -1.0}},
        )
        with self.assertRaises(ConfigValidationError):
            manager.install(bad)

    def test_valid_snapshot_installs_and_generation_increases(self) -> None:
        manager = self._manager()
        first = manager.generation
        candidate = _base_config(max_concurrent_global=12)
        new_generation = manager.install(candidate)
        self.assertEqual(new_generation, first + 1)
        self.assertEqual(manager.generation, first + 1)
        self.assertEqual(manager.config.max_concurrent_global, 12)

    def test_failed_install_keeps_previous_generation_and_values(self) -> None:
        manager = self._manager(max_concurrent_global=8)
        before = manager.snapshot
        bad = _base_config(max_concurrent_global=0)
        with self.assertRaises(ConfigValidationError):
            manager.install(bad)
        self.assertIs(manager.snapshot, before)
        self.assertEqual(manager.snapshot.generation, before.generation)
        self.assertEqual(manager.config.max_concurrent_global, 8)


class TestAtomicInstallUnderThreads(unittest.TestCase):
    def test_no_reader_observes_mixed_snapshot(self) -> None:
        config = _base_config(max_concurrent_global=8)
        manager = ConfigManager(config)
        stop = threading.Event()
        observed: list = []
        errors: list = []

        def reader() -> None:
            while not stop.is_set():
                snapshot = manager.snapshot
                # Every observation must be ENTIRELY one generation or the
                # other: generation and its matching values always agree.
                if snapshot.generation % 2 == 1:
                    if snapshot.config.max_concurrent_global != 8:
                        errors.append(
                            f"mixed snapshot: gen={snapshot.generation} "
                            f"value={snapshot.config.max_concurrent_global}"
                        )
                else:
                    if snapshot.config.max_concurrent_global != 16:
                        errors.append(
                            f"mixed snapshot: gen={snapshot.generation} "
                            f"value={snapshot.config.max_concurrent_global}"
                        )
                observed.append(snapshot.generation)

        readers = [
            threading.Thread(target=reader, daemon=True) for _ in range(4)
        ]
        for thread in readers:
            thread.start()
        try:
            for _ in range(40):
                manager.install(_base_config(max_concurrent_global=16))
                manager.install(_base_config(max_concurrent_global=8))
                time.sleep(0.001)
        finally:
            stop.set()
            for thread in readers:
                thread.join(timeout=5)
        self.assertEqual(errors, [])
        self.assertGreater(len(observed), 0)


class TestGenerationSemantics(unittest.TestCase):
    def test_replace_keeps_generation_by_default(self) -> None:
        config = _base_config()
        config.generation = 7
        derived = replace(config, max_concurrent_global=3)
        self.assertEqual(derived.generation, 7)
        self.assertEqual(derived.max_concurrent_global, 3)

    def test_replace_can_assign_generation_explicitly(self) -> None:
        config = _base_config()
        config.generation = 7
        derived = replace(config, generation=9)
        self.assertEqual(derived.generation, 9)

    def test_manager_install_assigns_new_generation(self) -> None:
        manager = ConfigManager(_base_config())
        candidate = _base_config()
        candidate.generation = 0  # irrelevant; the manager assigns
        new_generation = manager.install(candidate)
        self.assertGreater(new_generation, 1)
        self.assertEqual(manager.snapshot.config.generation, new_generation)


class TestStructuredConfigFile(unittest.TestCase):
    def _write(self, content: str) -> str:
        handle = tempfile.NamedTemporaryFile(
            "w", suffix=".toml", delete=False, encoding="utf-8"
        )
        handle.write(textwrap.dedent(content))
        handle.close()
        self.addCleanup(os.unlink, handle.name)
        return handle.name

    def test_full_file_loads(self) -> None:
        path = self._write("""
            [gateway]
            max_concurrent_global = 12
            port = 18800
            log_enabled = false

            [[providers]]
            name = "freeinference"
            url = "https://freeinference.org"

            [[accounts]]
            name = "staging"
            upstream = "https://staging.example.org"

            [[models]]
            id = "glm-5.3-flash"
            provider = "freeinference"

            [policies]
            max_queue_size = 128

            [routing]
            routing_mode = "unified"
        """)
        with patch.dict(os.environ, {}, clear=True):
            config = build_config_from_file(path)
        self.assertEqual(config.max_concurrent_global, 12)
        self.assertEqual(config.port, 18800)
        self.assertFalse(config.log_enabled)
        self.assertEqual(config.upstreams, {"staging": "https://staging.example.org"})
        self.assertEqual(config.max_queue_size, 128)
        self.assertEqual(config.routing_mode, "unified")
        self.assertEqual(config.provider_id, "freeinference")
        self.assertEqual(config.upstream, "https://freeinference.org")

    def test_env_overridden_by_file_for_present_keys(self) -> None:
        path = self._write("""
            [gateway]
            max_concurrent_global = 12
        """)
        env = {"FI_GW_MAX_CONCURRENT": "5"}
        with patch.dict(os.environ, env, clear=True):
            # File present: file wins for the key it sets.
            config = build_config_from_file(path)
            self.assertEqual(config.max_concurrent_global, 12)
            # No file: environment governs (backward compatibility).
            plain = GatewayConfig.from_env()
            self.assertEqual(plain.max_concurrent_global, 5)
            # Keys absent from the file still fall back to the environment.
            self.assertEqual(config.max_queue_size, 64)

    def test_file_route_wins_over_same_name_env_route(self) -> None:
        path = self._write("""
            [[accounts]]
            name = "staging"
            upstream = "https://from-file.example.org"
        """)
        env = {"FI_GW_UPSTREAMS": "staging=https://from-env.example.org"}
        with patch.dict(os.environ, env, clear=True):
            config = build_config_from_file(path)
        self.assertEqual(
            config.upstreams["staging"], "https://from-file.example.org"
        )

    def test_malformed_toml_raises(self) -> None:
        path = self._write("this is not [valid toml")
        with self.assertRaises(ConfigFileError):
            build_config_from_file(path)

    def test_missing_file_raises(self) -> None:
        with self.assertRaises(ConfigFileError):
            build_config_from_file("/nonexistent/path/config.toml")

    def test_unknown_table_raises(self) -> None:
        path = self._write("""
            [bogus]
            key = 1
        """)
        with self.assertRaises(ConfigFileError) as caught:
            build_config_from_file(path)
        self.assertIn("bogus", str(caught.exception))

    def test_unknown_key_raises(self) -> None:
        path = self._write("""
            [gateway]
            not_a_real_field = 1
        """)
        with self.assertRaises(ConfigFileError):
            build_config_from_file(path)

    def test_trusted_proxy_cidrs_are_loaded_as_canonical_networks(self) -> None:
        path = self._write('''
            [gateway]
            trusted_proxy_cidrs = "10.4.5.6/8, 2001:db8::/32"
        ''')
        config = build_config_from_file(path)
        self.assertEqual(config.trusted_proxy_cidrs,
                         ("10.0.0.0/8", "2001:db8::/32"))

    def test_invalid_trusted_proxy_cidr_fails_config_load(self) -> None:
        path = self._write('''
            [gateway]
            trusted_proxy_cidrs = "not-a-network"
        ''')
        with self.assertRaises(ConfigFileError):
            build_config_from_file(path)

    def test_latency_contraction_ratio_by_model_toml_table_loads(self) -> None:
        path = self._write('''
            [gateway]
            latency_contraction_ratio_by_model = {"crouton-alpha" = 0.85, "other-model" = 1}
        ''')
        config = build_config_from_file(path)
        self.assertEqual(
            config.latency_contraction_ratio_by_model,
            {"crouton-alpha": 0.85, "other-model": 1.0},
        )

    def test_latency_contraction_ratio_by_model_invalid_fails_config_load(self) -> None:
        for bad in (
            '{"crouton-alpha" = true}',
            '{"crouton-alpha" = "fast"}',
            '{"  " = 0.85}',
        ):
            path = self._write(f'''
                [gateway]
                latency_contraction_ratio_by_model = {bad}
            ''')
            with self.assertRaises(ConfigFileError, msg=bad):
                build_config_from_file(path)

    def test_duplicate_provider_name_raises(self) -> None:
        path = self._write("""
            [[providers]]
            name = "a"
            url = "https://a.example.org"

            [[providers]]
            name = "a"
            url = "https://b.example.org"
        """)
        with self.assertRaises(ConfigFileError):
            build_config_from_file(path)

    def test_model_referencing_unknown_provider_raises(self) -> None:
        path = self._write("""
            [[providers]]
            name = "freeinference"
            url = "https://freeinference.org"

            [[models]]
            id = "x"
            provider = "elsewhere"
        """)
        with self.assertRaises(ConfigFileError):
            build_config_from_file(path)


class TestSecretReferences(unittest.TestCase):
    def _write(self, content: str) -> str:
        handle = tempfile.NamedTemporaryFile(
            "w", suffix=".toml", delete=False, encoding="utf-8"
        )
        handle.write(textwrap.dedent(content))
        handle.close()
        self.addCleanup(os.unlink, handle.name)
        return handle.name

    def test_reference_accepted_and_resolved_from_env(self) -> None:
        path = self._write("""
            [secrets]
            status_api_key = "env:FI_GW_TEST_SECRET"
        """)
        with patch.dict(os.environ, {"FI_GW_TEST_SECRET": "hush"}, clear=True):
            self.assertEqual(resolve_secret_reference("env:FI_GW_TEST_SECRET"), "hush")
        # The reference itself is safe to store and show; the value is not
        # part of the loaded configuration object.
        with patch.dict(os.environ, {"FI_GW_TEST_SECRET": "hush"}, clear=True):
            config = build_config_from_file(path)
            self.assertNotIn("hush", repr(config))
            self.assertNotIn("hush", str(ConfigValidationError(["x"])))

    def test_literal_secret_rejected(self) -> None:
        path = self._write("""
            [secrets]
            status_api_key = "literal-hush-value"
        """)
        with self.assertRaises(ConfigFileError) as caught:
            build_config_from_file(path)
        # A literal secret must not be echoed in the error message.
        self.assertNotIn("literal-hush-value", str(caught.exception))

    def test_validate_secret_reference_rejects_literals(self) -> None:
        with self.assertRaises(ConfigFileError):
            validate_secret_reference("secrets.api_key", "hunter2")
        with self.assertRaises(ConfigFileError):
            validate_secret_reference("secrets.api_key", "")
        with self.assertRaises(ConfigFileError):
            validate_secret_reference("secrets.api_key", 12345)
        self.assertEqual(
            validate_secret_reference("secrets.api_key", "ref:NAME"), "ref:NAME"
        )

    def test_file_reference_resolves_from_file(self) -> None:
        secret_handle = tempfile.NamedTemporaryFile(
            "w", suffix=".txt", delete=False, encoding="utf-8"
        )
        secret_handle.write("file-secret\n")
        secret_handle.close()
        self.addCleanup(os.unlink, secret_handle.name)
        self.assertEqual(
            resolve_secret_reference(f"file:{secret_handle.name}"), "file-secret"
        )

    def test_manager_snapshot_repr_hides_credentials(self) -> None:
        manager = ConfigManager(_base_config())
        text = repr(manager.snapshot)
        self.assertNotIn("secret-one", text)


class TestBackwardCompatibility(unittest.TestCase):
    def test_no_file_env_only_matches_today(self) -> None:
        with patch.dict(os.environ, {"FI_GW_MAX_CONCURRENT": "9"}, clear=True):
            self.assertEqual(load_initial_config(), GatewayConfig.from_env())
            self.assertEqual(load_initial_config("").max_concurrent_global, 9)

    def test_load_initial_config_with_file(self) -> None:
        handle = tempfile.NamedTemporaryFile(
            "w", suffix=".toml", delete=False, encoding="utf-8"
        )
        handle.write('[gateway]\nmax_concurrent_global = 21\n')
        handle.close()
        self.addCleanup(os.unlink, handle.name)
        with patch.dict(os.environ, {}, clear=True):
            config = load_initial_config(handle.name)
        self.assertEqual(config.max_concurrent_global, 21)


if __name__ == "__main__":
    unittest.main()
