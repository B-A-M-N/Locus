"""P1-6 (Slice 2): startup candidate rejects credential aliasing.

A launcher that copies FI_GW_OPENROUTER_API_KEY into FI_GW_JEV_API_KEY
defeats per-route isolation while looking configured. Generation
construction (startup and reload) must fail the candidate when two
environment identities resolve to the same upstream secret -- unless
the sharing is explicitly allowed -- and when a declared managed-only
route (Jev) has no usable credential at all.
"""
from __future__ import annotations

import contextlib
import os
import unittest

from gateway.credentials.resolution import (
    ManagedCredentialUnavailable,
    default_credential_passthrough_policy,
    describe_credential_policy,
    effective_env_credentials,
    parse_shared_credential_policy,
    validate_candidate_credential_isolation,
    validate_credential_isolation,
)


@contextlib.contextmanager
def _env(**values):
    """Temporarily set env vars (None removes); restore afterwards."""
    saved = {}
    canonical_aliases = {
        key.replace("FI_GW_", "LOCUS_", 1): None
        for key in values if key.startswith("FI_GW_")
    }
    values = {**canonical_aliases, **values}
    for key in values:
        saved[key] = os.environ.get(key)
    try:
        for key, value in values.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        yield
    finally:
        for key, old in saved.items():
            if old is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old


_ENVS = {"test": "http://127.0.0.1:9",
         "jev": "http://127.0.0.1:9",
         "openrouter": "http://127.0.0.1:9"}
_PID = "test"


class ParsePolicyTests(unittest.TestCase):
    def test_empty_policy_allows_nothing(self) -> None:
        self.assertEqual(parse_shared_credential_policy(""), frozenset())
        self.assertEqual(parse_shared_credential_policy("  "), frozenset())

    def test_pair_parses(self) -> None:
        policy = parse_shared_credential_policy(
            "env:FI_GW_JEV_API_KEY+env:FI_GW_OPENROUTER_API_KEY")
        self.assertEqual(policy, frozenset({
            ("env:FI_GW_JEV_API_KEY", "env:FI_GW_OPENROUTER_API_KEY")}))

    def test_malformed_entries_raise(self) -> None:
        for bad in ("env:FI_GW_A_API_KEY",
                    "env:FI_GW_A_API_KEY+",
                    "+env:FI_GW_B_API_KEY",
                    "env:FI_GW_A_API_KEY+env:FI_GW_B_API_KEY+"
                    "env:FI_GW_C_API_KEY"):
            with self.assertRaises(ManagedCredentialUnavailable, msg=bad):
                parse_shared_credential_policy(bad)


class IsolationValidationTests(unittest.TestCase):
    def test_distinct_keys_pass(self) -> None:
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY="sk-jev-1",
                  FI_GW_OPENROUTER_API_KEY="sk-or-1",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            validate_candidate_credential_isolation(
                _ENVS, _PID, manager=None)

    def test_aliased_jev_key_fails(self) -> None:
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY="sk-same-secret",
                  FI_GW_OPENROUTER_API_KEY="sk-same-secret",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            with self.assertRaises(ManagedCredentialUnavailable) as ctx:
                validate_candidate_credential_isolation(
                    _ENVS, _PID, manager=None)
            message = str(ctx.exception)
            # Identities are named so the operator can fix the binding;
            # the secret itself must never appear.
            self.assertIn("env:FI_GW_JEV_API_KEY", message)
            self.assertIn("env:FI_GW_OPENROUTER_API_KEY", message)
            self.assertNotIn("sk-same-secret", message)

    def test_explicit_shared_policy_allows(self) -> None:
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY="sk-same-secret",
                  FI_GW_OPENROUTER_API_KEY="sk-same-secret",
                  FI_GW_SHARED_CREDENTIAL_POLICY=(
                      "env:FI_GW_JEV_API_KEY+"
                      "env:FI_GW_OPENROUTER_API_KEY")):
            validate_candidate_credential_isolation(
                _ENVS, _PID, manager=None)

    def test_unrelated_pair_policy_does_not_allow(self) -> None:
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY="sk-same-secret",
                  FI_GW_OPENROUTER_API_KEY="sk-same-secret",
                  FI_GW_SHARED_CREDENTIAL_POLICY=(
                      "env:FI_GW_TEST_API_KEY+"
                      "env:FI_GW_OPENROUTER_API_KEY")):
            with self.assertRaises(ManagedCredentialUnavailable):
                validate_candidate_credential_isolation(
                    _ENVS, _PID, manager=None)

    def test_jev_without_credential_fails_candidate(self) -> None:
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY=None,
                  FI_GW_OPENROUTER_API_KEY="sk-or-1",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            with self.assertRaises(ManagedCredentialUnavailable):
                validate_candidate_credential_isolation(
                    _ENVS, _PID, manager=None)

    def test_jev_without_credential_allowed_with_manager(self) -> None:
        # A credential manager may gain the record at runtime; the
        # strict request-time check remains the authority there.
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY=None,
                  FI_GW_OPENROUTER_API_KEY="sk-or-1",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            validate_candidate_credential_isolation(
                _ENVS, _PID, manager=object())

    def test_undeclared_jev_has_no_requirement(self) -> None:
        envs = {"test": "http://127.0.0.1:9"}
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY=None,
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            validate_candidate_credential_isolation(
                envs, _PID, manager=None)

    def test_effective_identities_skip_unconfigured(self) -> None:
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY=None,
                  FI_GW_OPENROUTER_API_KEY="",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            identities = effective_env_credentials(_ENVS, _PID)
            self.assertEqual(
                identities, {"env:FI_GW_TEST_API_KEY": "sk-test-1"})

    def test_base_validator_unchanged(self) -> None:
        with self.assertRaises(ManagedCredentialUnavailable):
            validate_credential_isolation(
                {"env:FI_GW_A_API_KEY": "same",
                 "env:FI_GW_B_API_KEY": "same"})


class GenerationCandidateTests(unittest.TestCase):
    def test_generation_rejects_key_shared_between_environment_and_manager(self):
        from gateway.credentials import CredentialManager

        with _env(FI_GW_TEST_API_KEY=None,
                  FI_GW_JEV_API_KEY=None,
                  FI_GW_OPENROUTER_API_KEY="cross-source-shared-key",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None,
                  LOCUS_SHARED_CREDENTIAL_POLICY=None):
            manager = CredentialManager()
            manager.register("custom-provider", "primary",
                             "cross-source-shared-key")
            with self.assertRaises(ManagedCredentialUnavailable):
                validate_candidate_credential_isolation(
                    _ENVS, _PID, manager=manager)

    def test_generation_allows_exact_cross_source_sharing_pair(self):
        from gateway.credentials import CredentialManager

        pair = ("env:FI_GW_OPENROUTER_API_KEY+"
                "managed:custom-provider/primary")
        with _env(FI_GW_TEST_API_KEY=None,
                  FI_GW_JEV_API_KEY=None,
                  FI_GW_OPENROUTER_API_KEY="cross-source-shared-key",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None,
                  LOCUS_SHARED_CREDENTIAL_POLICY=pair):
            manager = CredentialManager()
            manager.register("custom-provider", "primary",
                             "cross-source-shared-key")
            validate_candidate_credential_isolation(
                _ENVS, _PID, manager=manager)

    def test_generation_reload_rechecks_managed_identity_sharing_policy(self):
        from gateway.credentials import CredentialManager

        policy = "managed:openai/production+managed:openai/staging"
        with _env(FI_GW_SHARED_CREDENTIAL_POLICY=None,
                 LOCUS_SHARED_CREDENTIAL_POLICY=policy):
            manager = CredentialManager()
            manager.register("openai", "production", "shared-reload-key")
            manager.register("openai", "staging", "shared-reload-key")

        with _env(FI_GW_SHARED_CREDENTIAL_POLICY=None,
                 LOCUS_SHARED_CREDENTIAL_POLICY=""):
            with self.assertRaises(ManagedCredentialUnavailable):
                validate_candidate_credential_isolation(
                    _ENVS, _PID, manager=manager)

    def _config(self, **overrides):
        from gateway.config import ClientCredential, GatewayConfig
        kwargs = dict(
            upstream="http://127.0.0.1:9",
            provider_id="test",
            status_api_key="s",
            client_credentials=(ClientCredential("ci", "secret-one"),),
            upstreams={"jev": "http://127.0.0.1:9",
                       "openrouter": "http://127.0.0.1:9"},
        )
        kwargs.update(overrides)
        return GatewayConfig(**kwargs)

    def test_generation_rejects_aliased_candidate(self) -> None:
        from gateway.runtime.composition import build_generation
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY="sk-same-secret",
                  FI_GW_OPENROUTER_API_KEY="sk-same-secret",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None,
                  FI_GW_CREDENTIAL_HEALTH_FILE=None):
            with self.assertRaises(ManagedCredentialUnavailable):
                build_generation(self._config(), generation_number=1,
                                 source="test")

    def test_generation_accepts_isolated_candidate(self) -> None:
        from gateway.runtime.composition import build_generation
        with _env(FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_JEV_API_KEY="sk-jev-1",
                  FI_GW_OPENROUTER_API_KEY="sk-or-1",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None,
                  FI_GW_CREDENTIAL_HEALTH_FILE=None):
            gen = build_generation(self._config(), generation_number=1,
                                   source="test")
            self.assertIn("jev", gen.environments)


class LocusLauncherCredentialTests(unittest.TestCase):
    def test_dedicated_jev_key_is_required_even_with_general_openrouter_key(self):
        from ops.launch_locus import require_dedicated_jev_credential

        with _env(LOCUS_JEV_API_KEY="jev-specific-test-key",
                  LOCUS_OPENROUTER_API_KEY="general-openrouter-test-key",
                  LOCUS_SHARED_CREDENTIAL_POLICY=None):
            require_dedicated_jev_credential()
            self.assertEqual(os.environ["LOCUS_JEV_API_KEY"],
                             "jev-specific-test-key")
            self.assertEqual(os.environ.get(
                "LOCUS_SHARED_CREDENTIAL_POLICY"), None)

    def test_general_openrouter_key_never_falls_back_to_jev(self):
        from ops.launch_locus import require_dedicated_jev_credential

        with _env(LOCUS_JEV_API_KEY=None,
                  LOCUS_OPENROUTER_API_KEY="general-openrouter-test-key",
                  LOCUS_SHARED_CREDENTIAL_POLICY=None):
            with self.assertRaisesRegex(
                    RuntimeError,
                    "refusing to reuse LOCUS_OPENROUTER_API_KEY"):
                require_dedicated_jev_credential()
            self.assertNotIn("LOCUS_JEV_API_KEY", os.environ)
            self.assertIsNone(os.environ.get("LOCUS_SHARED_CREDENTIAL_POLICY"))

    def test_launcher_sets_provider_caps_only_when_operator_did_not(self):
        from ops.launch_locus import (
            DEFAULT_PROVIDER_LIMITS,
            configure_provider_limit_defaults,
        )

        with _env(LOCUS_PROVIDER_LIMITS=None,
                  FI_GW_PROVIDER_LIMITS=None,
                  FI_GATEWAY_PROVIDER_LIMITS=None):
            configure_provider_limit_defaults()
            self.assertEqual(os.environ["LOCUS_PROVIDER_LIMITS"],
                             DEFAULT_PROVIDER_LIMITS)

        with _env(LOCUS_PROVIDER_LIMITS="openrouter=24",
                  FI_GW_PROVIDER_LIMITS="freeinference=16"):
            configure_provider_limit_defaults()
            self.assertEqual(os.environ["LOCUS_PROVIDER_LIMITS"],
                             "openrouter=24")

        with _env(LOCUS_PROVIDER_LIMITS=None,
                  FI_GW_PROVIDER_LIMITS="freeinference=16"):
            configure_provider_limit_defaults()
            self.assertNotIn("LOCUS_PROVIDER_LIMITS", os.environ)

    def test_upgrade_key_map_accepts_a_jev_specific_entry(self):
        from ops.launch_locus import LABEL_MAP

        self.assertIn(("JevSlot", "LOCUS_JEV_API_KEY"), LABEL_MAP)
        self.assertIn(("openrouter1", "LOCUS_OPENROUTER_API_KEY"), LABEL_MAP)
        self.assertNotIn(("openrouter2", "LOCUS_OPENROUTER_API_KEY"), LABEL_MAP)
        self.assertNotIn(("openrouter1", "LOCUS_JEV_API_KEY"), LABEL_MAP)

    def test_jev_label_wins_and_openrouter1_cannot_shadow_it(self):
        import tempfile
        from pathlib import Path
        from unittest import mock
        import ops.launch_locus as launcher

        with tempfile.TemporaryDirectory() as tmp:
            key_file = Path(tmp) / "upgrade.txt"
            key_file.write_text(
                "wrong-openrouter1-placeholder openrouter1\n"
                "jev-placeholder-secret JEVSLOT\n"
                "wrong-openrouter2-placeholder openrouter2\n",
                encoding="utf-8")
            with _env(LOCUS_JEV_API_KEY=None,
                      LOCUS_OPENROUTER_API_KEY=None,
                      LOCUS_JEV_CREDENTIAL_SOURCE_LABEL=None,
                      LOCUS_JEV_CREDENTIAL_FINGERPRINT=None), \
                    mock.patch.object(launcher, "KEYS_FILE", str(key_file)):
                loaded = launcher.load_keys()
                self.assertEqual(os.environ["LOCUS_JEV_API_KEY"],
                                 "jev-placeholder-secret")
                self.assertEqual(os.environ["LOCUS_OPENROUTER_API_KEY"],
                                 "wrong-openrouter1-placeholder")
                self.assertEqual(
                    os.environ["LOCUS_JEV_CREDENTIAL_SOURCE_LABEL"],
                    "JevSlot")
                self.assertEqual(
                    os.environ["LOCUS_JEV_CREDENTIAL_FINGERPRINT"],
                    launcher._credential_fingerprint(
                        "jev-placeholder-secret"))
                self.assertEqual(set(loaded), {
                    "LOCUS_JEV_API_KEY", "LOCUS_OPENROUTER_API_KEY"})

    def test_conflicting_preexisting_jev_key_fails_without_leaking_values(self):
        import tempfile
        from pathlib import Path
        from unittest import mock
        import ops.launch_locus as launcher

        source_key = "authoritative-jev-secret"
        environment_key = "stale-openrouter-secret"
        with tempfile.TemporaryDirectory() as tmp:
            key_file = Path(tmp) / "upgrade.txt"
            key_file.write_text(source_key + " JevSlot\n", encoding="utf-8")
            with _env(LOCUS_JEV_API_KEY=environment_key,
                      LOCUS_JEV_CREDENTIAL_SOURCE_LABEL=None,
                      LOCUS_JEV_CREDENTIAL_FINGERPRINT=None), \
                    mock.patch.object(launcher, "KEYS_FILE", str(key_file)):
                with self.assertRaises(RuntimeError) as raised:
                    launcher.load_keys()
                message = str(raised.exception)
                self.assertIn("conflicts with the JevSlot", message)
                self.assertNotIn(source_key, message)
                self.assertNotIn(environment_key, message)

    def test_duplicate_conflicting_jev_source_entries_fail_closed(self):
        import tempfile
        from pathlib import Path
        from unittest import mock
        import ops.launch_locus as launcher

        with tempfile.TemporaryDirectory() as tmp:
            key_file = Path(tmp) / "upgrade.txt"
            key_file.write_text(
                "first-jev-secret JevSlot\n"
                "second-jev-secret JevSlot\n", encoding="utf-8")
            with _env(LOCUS_JEV_API_KEY=None), \
                    mock.patch.object(launcher, "KEYS_FILE", str(key_file)):
                with self.assertRaisesRegex(
                        RuntimeError, "conflicting JevSlot entries"):
                    launcher.load_keys()

    def test_runtime_credential_provenance_is_secret_free_and_generation_bound(self):
        from gateway.runtime.deployment_identity import (
            runtime_credential_provenance,
        )
        import ops.launch_locus as launcher

        secret = "jev-placeholder-secret"
        with _env(
                LOCUS_JEV_API_KEY=secret,
                LOCUS_JEV_CREDENTIAL_SOURCE_LABEL="JevSlot",
                LOCUS_JEV_CREDENTIAL_FINGERPRINT=(
                    launcher._credential_fingerprint(secret))):
            provenance = runtime_credential_provenance(17)
        self.assertEqual(provenance["environment"], "jev")
        self.assertEqual(provenance["source_label"], "JevSlot")
        self.assertEqual(provenance["configuration_generation"], 17)
        self.assertTrue(provenance["source_fingerprint_matches"])
        self.assertEqual(len(provenance["credential_fingerprint"]), 12)
        self.assertNotIn(secret, repr(provenance))

    def test_runtime_provenance_marks_a_mismatched_source_unverified(self):
        from gateway.runtime.deployment_identity import (
            runtime_credential_provenance,
        )
        with _env(
                LOCUS_JEV_API_KEY="actual-key",
                LOCUS_JEV_CREDENTIAL_SOURCE_LABEL="JevSlot",
                LOCUS_JEV_CREDENTIAL_FINGERPRINT="not-the-fingerprint"):
            provenance = runtime_credential_provenance(2)
        self.assertEqual(provenance["source_label"], "unverified")
        self.assertFalse(provenance["source_fingerprint_matches"])

    def test_status_secret_is_separate_stable_and_private(self):
        import stat
        import tempfile
        from pathlib import Path
        from ops.launch_locus import load_or_create_status_secret

        with tempfile.TemporaryDirectory() as tmp, _env(
                LOCUS_STATUS_API_KEY=None, FI_GW_STATUS_API_KEY=None):
            secret = load_or_create_status_secret(tmp)
            path = Path(tmp) / "status_secret"
            self.assertTrue(secret)
            self.assertEqual(path.read_text().strip(), secret)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(load_or_create_status_secret(tmp), secret)

    def test_explicit_status_key_is_preserved(self):
        import tempfile
        from ops.launch_locus import load_or_create_status_secret

        with tempfile.TemporaryDirectory() as tmp, _env(
                LOCUS_STATUS_API_KEY="configured-status-test-key",
                FI_GW_STATUS_API_KEY=None):
            self.assertEqual(load_or_create_status_secret(tmp),
                             "configured-status-test-key")
            self.assertFalse(os.path.exists(os.path.join(tmp, "status_secret")))


class DefaultPassthroughPolicyTests(unittest.TestCase):
    """B3: the allow_passthrough default is one explicit, tested decision."""

    def test_manager_configured_defaults_to_managed_required(self):
        self.assertFalse(default_credential_passthrough_policy(
            manager_configured=True, legacy_allowed=False))

    def test_no_manager_defaults_to_passthrough_allowed(self):
        # Trusted-local back-compat: env-key operation without a store.
        self.assertTrue(default_credential_passthrough_policy(
            manager_configured=False, legacy_allowed=False))

    def test_explicit_legacy_opt_in_allows_passthrough_with_manager(self):
        self.assertTrue(default_credential_passthrough_policy(
            manager_configured=True, legacy_allowed=True))

    def test_policy_description_names_managed_only_routes(self):
        policy = describe_credential_policy(
            manager_configured=True, legacy_allowed=False,
            managed_only_environments=("jev",))
        self.assertEqual(policy["managed_only_environments"], ["jev"])
        self.assertEqual(policy["default_with_manager"], "managed-required")
        self.assertFalse(policy["legacy_passthrough_allowed"])


if __name__ == "__main__":
    unittest.main()
