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
    effective_env_credentials,
    parse_shared_credential_policy,
    validate_candidate_credential_isolation,
    validate_credential_isolation,
)


@contextlib.contextmanager
def _env(**values):
    """Temporarily set env vars (None removes); restore afterwards."""
    saved = {}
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

        self.assertIn(("openrouter1", "LOCUS_JEV_API_KEY"), LABEL_MAP)
        self.assertIn(("Jev", "LOCUS_JEV_API_KEY"), LABEL_MAP)
        self.assertIn(("openrouter2", "LOCUS_OPENROUTER_API_KEY"), LABEL_MAP)

    def test_openrouter1_and_openrouter2_load_into_separate_identities(self):
        import tempfile
        from pathlib import Path
        from unittest import mock
        import ops.launch_locus as launcher

        with tempfile.TemporaryDirectory() as tmp:
            key_file = Path(tmp) / "upgrade.txt"
            key_file.write_text(
                "jev-placeholder-secret openrouter1\n"
                "openrouter-placeholder-secret openrouter2\n",
                encoding="utf-8")
            with _env(LOCUS_JEV_API_KEY=None,
                      LOCUS_OPENROUTER_API_KEY=None), \
                    mock.patch.object(launcher, "KEYS_FILE", str(key_file)):
                loaded = launcher.load_keys()
                self.assertEqual(os.environ["LOCUS_JEV_API_KEY"],
                                 "jev-placeholder-secret")
                self.assertEqual(os.environ["LOCUS_OPENROUTER_API_KEY"],
                                 "openrouter-placeholder-secret")
                self.assertEqual(set(loaded), {
                    "LOCUS_JEV_API_KEY", "LOCUS_OPENROUTER_API_KEY"})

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


if __name__ == "__main__":
    unittest.main()
