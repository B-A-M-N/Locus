"""P1-8 (Slice 2): credential-health persistence is readiness-grade.

- Load outcomes classify as ok/fresh/stale/corrupt/unconfigured.
- A corrupt snapshot in durable mode fails the generation candidate;
  a missing file (fresh start) does not.
- Candidate preparation never mutates the live process-global
  registry: a rejected candidate leaves path and state untouched.
- Activation restores durable exclusions; restart preserves them.
- Readiness exposes degradation without credential material and
  refuses ready only when durability is opted in and degraded.
"""
from __future__ import annotations

import contextlib
import json
import os
import threading
import unittest

from gateway.credentials.health import (
    LOAD_CORRUPT,
    LOAD_FRESH,
    LOAD_OK,
    LOAD_STALE,
    LOAD_UNCONFIGURED,
    CredentialHealthRegistry,
    activate_credential_health,
    classify_health_load,
    default_registry,
)


@contextlib.contextmanager
def _env(**values):
    saved = {key: os.environ.get(key) for key in values}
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


@contextlib.contextmanager
def _global_health():
    """Snapshot and restore the process-global registry state."""
    registry = default_registry()
    with registry._lock:
        saved = (registry._persist_path, dict(registry._states),
                 registry._rev, registry._applied_rev,
                 registry._written_rev, registry._persist_error,
                 registry._persist_error_at_wall,
                 registry._last_load_category, registry._last_load_error,
                 registry._last_load_at_wall)
    try:
        yield registry
    finally:
        with registry._lock:
            (registry._persist_path, states, registry._rev,
             registry._applied_rev, registry._written_rev,
             registry._persist_error, registry._persist_error_at_wall,
             registry._last_load_category, registry._last_load_error,
             registry._last_load_at_wall) = saved
            registry._states.clear()
            registry._states.update(states)


class ClassifyTests(unittest.TestCase):
    def test_mapping(self) -> None:
        self.assertEqual(classify_health_load(3, None), LOAD_OK)
        self.assertEqual(classify_health_load(0, None), LOAD_FRESH)
        self.assertEqual(classify_health_load(
            0, "stale snapshot: already applied a newer revision"),
            LOAD_STALE)
        self.assertEqual(classify_health_load(
            0, "unreadable snapshot: PermissionError"), LOAD_CORRUPT)
        self.assertEqual(classify_health_load(
            0, "unreadable snapshot: bad envelope"), LOAD_CORRUPT)
        self.assertEqual(classify_health_load(
            0, "no persistence path configured"), LOAD_UNCONFIGURED)


class LoadRecordTests(unittest.TestCase):
    def test_outcome_recorded_and_exposed(self) -> None:
        registry = CredentialHealthRegistry()
        category = registry.note_load_result(
            0, "unreadable snapshot: PermissionError")
        self.assertEqual(category, LOAD_CORRUPT)
        status = registry.persistence_status()
        self.assertEqual(status["last_load_category"], LOAD_CORRUPT)
        self.assertEqual(
            status["last_load_error"],
            "unreadable snapshot: PermissionError")
        # Error classes only: no paths, no file contents, no secrets.
        self.assertNotIn("/", status["last_load_error"])
        # Unconfigured path is not degraded.
        self.assertFalse(status["configured"])
        self.assertFalse(status["degraded"])


class CandidateValidationTests(unittest.TestCase):
    def _config(self, **overrides):
        from gateway.config import ClientCredential, GatewayConfig
        kwargs = dict(
            upstream="http://127.0.0.1:9",
            provider_id="test",
            status_api_key="s",
            client_credentials=(ClientCredential("ci", "secret-one"),),
            upstreams={"openrouter": "http://127.0.0.1:9"},
        )
        kwargs.update(overrides)
        return GatewayConfig(**kwargs)

    def test_missing_snapshot_is_fresh_start(self) -> None:
        import tempfile
        from gateway.runtime.composition import build_generation
        missing = os.path.join(
            tempfile.mkdtemp(prefix="fi-health-fresh-"), "health.json")
        with _env(FI_GW_CREDENTIAL_HEALTH_FILE=missing,
                  FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_OPENROUTER_API_KEY="sk-or-1",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            with _global_health():
                gen = build_generation(
                    self._config(), generation_number=1, source="test")
                self.assertIn("openrouter", gen.environments)

    def test_corrupt_snapshot_fails_candidate(self) -> None:
        import tempfile
        from gateway.runtime.composition import build_generation
        tmpdir = tempfile.mkdtemp(prefix="fi-health-corrupt-")
        bad = os.path.join(tmpdir, "health.json")
        with open(bad, "w") as handle:
            handle.write("{not valid json")
        with _env(FI_GW_CREDENTIAL_HEALTH_FILE=bad,
                  FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_OPENROUTER_API_KEY="sk-or-1",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            with _global_health() as registry:
                before_path = registry._persist_path
                with self.assertRaises(RuntimeError):
                    build_generation(
                        self._config(), generation_number=1, source="test")
                # Rejected candidate leaves the live registry alone:
                # no path redirect, no absorbed state.
                self.assertEqual(registry._persist_path, before_path)

    def test_inaccessible_path_fails_candidate(self) -> None:
        from gateway.runtime.composition import build_generation
        with _env(FI_GW_CREDENTIAL_HEALTH_FILE="/nonexistent-dir/nope.json",
                  FI_GW_TEST_API_KEY="sk-test-1",
                  FI_GW_OPENROUTER_API_KEY="sk-or-1",
                  FI_GW_SHARED_CREDENTIAL_POLICY=None):
            with _global_health():
                with self.assertRaises(RuntimeError):
                    build_generation(
                        self._config(), generation_number=1, source="test")


class ActivationTests(unittest.TestCase):
    def test_activate_restores_sticky_exclusions(self) -> None:
        import tempfile
        tmpdir = tempfile.mkdtemp(prefix="fi-health-restart-")
        path = os.path.join(tmpdir, "health.json")
        source = CredentialHealthRegistry()
        source.set_persistence_path(path)
        source.mark_exhausted("env:FI_GW_JEV_API_KEY", reason="quota")
        self.assertTrue(source.save())
        with _env(FI_GW_CREDENTIAL_HEALTH_FILE=path):
            with _global_health():
                loaded, error, category = activate_credential_health()
                self.assertEqual(category, LOAD_OK)
                self.assertIsNone(error)
                ok, state, _ = default_registry().dispatchable(
                    "env:FI_GW_JEV_API_KEY")
                self.assertFalse(ok)
                self.assertEqual(state, "quota_exhausted")
                # An unrelated identity is unaffected.
                ok, _, _ = default_registry().dispatchable(
                    "env:FI_GW_OPENROUTER_API_KEY")
                self.assertTrue(ok)

    def test_activate_corrupt_records_without_raising(self) -> None:
        import tempfile
        tmpdir = tempfile.mkdtemp(prefix="fi-health-bad-")
        path = os.path.join(tmpdir, "health.json")
        with open(path, "w") as handle:
            handle.write("[broken")
        with _env(FI_GW_CREDENTIAL_HEALTH_FILE=path):
            with _global_health():
                loaded, error, category = activate_credential_health()
                self.assertEqual(category, LOAD_CORRUPT)
                self.assertIsNotNone(error)
                status = default_registry().persistence_status()
                self.assertEqual(
                    status["last_load_category"], LOAD_CORRUPT)

    def test_activate_unconfigured_is_noop(self) -> None:
        with _env(FI_GW_CREDENTIAL_HEALTH_FILE=None):
            with _global_health():
                loaded, error, category = activate_credential_health()
                self.assertEqual((loaded, error, category),
                                 (0, None, LOAD_UNCONFIGURED))


class ReadinessTests(unittest.TestCase):
    def test_unconfigured_never_blocks(self) -> None:
        from gateway.observability.health import (
            credential_health_readiness)
        with _global_health() as registry:
            registry.set_persistence_path(None)
            result = credential_health_readiness()
            self.assertFalse(result["blocks_ready"])
            self.assertFalse(result["section"]["configured"])

    def test_degraded_durable_blocks_ready(self) -> None:
        import tempfile
        from gateway.observability.health import (
            credential_health_readiness)
        tmpdir = tempfile.mkdtemp(prefix="fi-health-ready-")
        path = os.path.join(tmpdir, "health.json")
        with _global_health() as registry:
            registry.set_persistence_path(path)
            registry.note_load_result(
                0, "unreadable snapshot: PermissionError")
            result = credential_health_readiness()
            self.assertTrue(result["section"]["configured"])
            self.assertTrue(result["section"]["degraded"])
            self.assertTrue(result["blocks_ready"])
            # No secret material in the exposed section.
            dumped = json.dumps(result["section"])
            self.assertNotIn("sk-", dumped)
            self.assertNotIn(tmpdir, dumped)

    def test_healthy_durable_does_not_block(self) -> None:
        import tempfile
        from gateway.observability.health import (
            credential_health_readiness)
        tmpdir = tempfile.mkdtemp(prefix="fi-health-ready-ok-")
        path = os.path.join(tmpdir, "health.json")
        source = CredentialHealthRegistry()
        source.set_persistence_path(path)
        source.mark_exhausted("env:FI_GW_JEV_API_KEY", reason="quota")
        self.assertTrue(source.save())
        with _env(FI_GW_CREDENTIAL_HEALTH_FILE=path):
            with _global_health():
                loaded, error, category = activate_credential_health()
                self.assertEqual(category, LOAD_OK)
                self.assertEqual(loaded, 1)
                result = credential_health_readiness()
                self.assertFalse(result["blocks_ready"])


class ConcurrencyTests(unittest.TestCase):
    def test_concurrent_mutations_and_snapshots(self) -> None:
        import tempfile
        tmpdir = tempfile.mkdtemp(prefix="fi-health-conc-")
        path = os.path.join(tmpdir, "health.json")
        registry = CredentialHealthRegistry()
        registry.set_persistence_path(path)
        errors = []

        def worker(n: int) -> None:
            try:
                for i in range(25):
                    identity = "key-%d-%d" % (n, i)
                    registry.mark_exhausted(identity, reason="quota")
                    registry.save()
                    registry.dispatchable(identity)
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(n,))
                   for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30.0)
        self.assertFalse([t for t in threads if t.is_alive()])
        self.assertEqual(errors, [])
        # The snapshot loads cleanly and revisions never regress.
        fresh = CredentialHealthRegistry()
        loaded, error = fresh.load(path)
        self.assertIsNone(error)
        self.assertEqual(loaded, 200)
        self.assertGreaterEqual(
            fresh.persistence_status()["applied_rev"], 200)


if __name__ == "__main__":
    unittest.main()
