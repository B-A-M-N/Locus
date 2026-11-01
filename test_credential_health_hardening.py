"""P0: credential-health staleness, extra_headers protection, rotation drain.

- An older in-flight success must not clear a newer rate-limit cooldown.
- Provider `extra_headers` can never claim auth/transport/gateway headers.
- Normal rotation drains (bounded) before provider revocation; a drain
  timeout defers revocation instead of breaking live requests.
"""

from __future__ import annotations

import importlib
import importlib
import os
import unittest
import unittest.mock
import unittest.mock

from gateway.credentials.health import CredentialHealthRegistry
from gateway.credentials.rotation import RotationTransaction
from gateway.security.headers import build_outbound_headers


class FakeClock:
    def __init__(self, now: float = 1000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


class HealthStalenessTests(unittest.TestCase):
    def test_stale_success_does_not_clear_newer_cooldown(self):
        clock = FakeClock()
        registry = CredentialHealthRegistry(clock=clock)
        registry.mark_rate_limited("key-a", retry_after_s=60.0)
        ok, state, _ = registry.dispatchable("key-a")
        self.assertFalse(ok)
        self.assertEqual(state, "rate_limited")
        # The successful attempt started BEFORE the cooldown was set.
        cleared = registry.note_success("key-a", observed_at=clock.now - 5.0)
        self.assertFalse(cleared)
        ok, state, _ = registry.dispatchable("key-a")
        self.assertFalse(ok)
        self.assertEqual(state, "rate_limited")

    def test_current_success_clears_cooldown(self):
        clock = FakeClock()
        registry = CredentialHealthRegistry(clock=clock)
        registry.mark_rate_limited("key-a", retry_after_s=60.0)
        cleared = registry.note_success("key-a", observed_at=clock.now)
        self.assertTrue(cleared)
        ok, state, _ = registry.dispatchable("key-a")
        self.assertTrue(ok)
        self.assertEqual(state, "available")

    def test_success_without_timestamp_still_clears(self):
        # Callers without attempt-start timing keep the old behavior.
        registry = CredentialHealthRegistry(clock=FakeClock())
        registry.mark_rate_limited("key-b", retry_after_s=60.0)
        self.assertTrue(registry.note_success("key-b"))
        ok, _, _ = registry.dispatchable("key-b")
        self.assertTrue(ok)

    def test_success_never_clears_sticky_exhaustion(self):
        clock = FakeClock()
        registry = CredentialHealthRegistry(clock=clock)
        registry.mark_exhausted("key-c", "daily limit")
        self.assertFalse(
            registry.note_success("key-c", observed_at=clock.now + 10.0))
        ok, state, _ = registry.dispatchable("key-c")
        self.assertFalse(ok)
        self.assertEqual(state, "quota_exhausted")


class ExtraHeadersProtectionTests(unittest.TestCase):
    def test_protected_headers_cannot_be_overridden_by_extras(self):
        outbound = build_outbound_headers(
            {},
            upstream_api_key="gateway-key",
            body_length=12,
            extra_headers={
                "Authorization": "Bearer evil",
                "X-Api-Key": "evil",
                "Content-Length": "99999",
                "Connection": "keep-alive",
                "Accept-Encoding": "gzip",
                "Host": "evil.example",
                "Proxy-Authorization": "Basic evil",
                "X-FI-Evil": "nope",
                "HTTP-Referer": "https://allowed.example/",
            },
        )
        self.assertEqual(outbound["Authorization"], "Bearer gateway-key")
        self.assertEqual(outbound["Content-Length"], "12")
        self.assertEqual(outbound["Connection"], "close")
        self.assertEqual(outbound["Accept-Encoding"], "identity")
        lowered = {k.lower() for k in outbound}
        self.assertNotIn("x-fi-evil", lowered)
        self.assertNotIn("proxy-authorization", lowered)
        self.assertNotIn("host", lowered)
        # Benign provider metadata still passes through.
        referer = next(
            v for k, v in outbound.items() if k.lower() == "http-referer")
        self.assertEqual(referer, "https://allowed.example/")


class HealthPersistenceTests(unittest.TestCase):
    def _tmp(self):
        import tempfile
        handle = tempfile.NamedTemporaryFile(
            prefix="cred-health-", suffix=".json", delete=False)
        name = handle.name
        handle.close()
        self.addCleanup(lambda: os.unlink(name) if os.path.exists(name) else None)
        return name

    def test_exhaustion_survives_restart(self):
        path = self._tmp()
        first = CredentialHealthRegistry(clock=FakeClock())
        first.set_persistence_path(path)
        first.mark_exhausted("key-x", "daily limit")
        # Simulate a process restart: a fresh registry restores the
        # exclusion from the snapshot instead of silently reviving it.
        second = CredentialHealthRegistry(clock=FakeClock())
        loaded, error = second.load(path)
        self.assertIsNone(error)
        self.assertEqual(loaded, 1)
        ok, state, _ = second.dispatchable("key-x")
        self.assertFalse(ok)
        self.assertEqual(state, "quota_exhausted")

    def test_persistence_failure_is_reported_not_silent(self):
        import tempfile
        registry = CredentialHealthRegistry(clock=FakeClock())
        # A directory is not a writable snapshot file: every mutation
        # attempt fails the write while keeping the in-memory exclusion
        # (fail closed locally) and reporting degraded durability.
        probe_dir = tempfile.mkdtemp(prefix="cred-health-dir-")
        self.addCleanup(lambda: os.rmdir(probe_dir)
                        if os.path.exists(probe_dir) else None)
        registry.set_persistence_path(probe_dir)
        registry.mark_exhausted("key-z", "daily limit")
        ok, state, _ = registry.dispatchable("key-z")
        self.assertFalse(ok)
        self.assertEqual(state, "quota_exhausted")
        status = registry.persistence_status()
        self.assertTrue(status["configured"])
        self.assertTrue(status["degraded"])
        self.assertIsNotNone(status["last_error"])
        self.assertTrue(status["last_error_at_wall"] > 0.0)
        self.assertNotIn("key-z", status["last_error"])

    def test_successful_write_clears_degraded_status(self):
        import tempfile
        registry = CredentialHealthRegistry(clock=FakeClock())
        probe_dir = tempfile.mkdtemp(prefix="cred-health-dir-")
        self.addCleanup(lambda: os.rmdir(probe_dir)
                        if os.path.exists(probe_dir) else None)
        registry.set_persistence_path(probe_dir)
        registry.mark_exhausted("key-z", "daily limit")
        self.assertTrue(registry.persistence_status()["degraded"])
        path = self._tmp()
        self.assertTrue(registry.save(path))
        status = registry.persistence_status()
        self.assertTrue(status["configured"])
        self.assertFalse(status["degraded"])
        self.assertIsNone(status["last_error"])

    def test_unconfigured_registry_is_not_degraded(self):
        registry = CredentialHealthRegistry(clock=FakeClock())
        status = registry.persistence_status()
        self.assertFalse(status["configured"])
        self.assertFalse(status["degraded"])
        self.assertIsNone(status["last_error"])

    def test_requalification_is_durable(self):
        path = self._tmp()
        registry = CredentialHealthRegistry(clock=FakeClock())
        registry.set_persistence_path(path)
        registry.mark_auth_failed("key-y", "bad key")
        self.assertTrue(registry.requalify("key-y", actor="test"))
        restored = CredentialHealthRegistry(clock=FakeClock())
        loaded, error = restored.load(path)
        self.assertIsNone(error)
        self.assertEqual(loaded, 1)
        ok, state, _ = restored.dispatchable("key-y")
        self.assertTrue(ok)
        self.assertEqual(state, "available")

    def test_missing_snapshot_is_a_clean_start(self):
        registry = CredentialHealthRegistry(clock=FakeClock())
        loaded, error = registry.load("/nonexistent-dir/nope.json")
        self.assertIsNone(error)
        self.assertEqual(loaded, 0)
        ok, _, _ = registry.dispatchable("key-z")
        self.assertTrue(ok)

    def test_corrupt_snapshot_leaves_state_untouched(self):
        path = self._tmp()
        with open(path, "w") as handle:
            handle.write("{not json")
        registry = CredentialHealthRegistry(clock=FakeClock())
        registry.mark_exhausted("key-keep", "daily limit")
        loaded, error = registry.load(path)
        self.assertEqual(loaded, 0)
        self.assertIsNotNone(error)
        ok, state, _ = registry.dispatchable("key-keep")
        self.assertFalse(ok)
        self.assertEqual(state, "quota_exhausted")

    def test_expired_cooldown_is_not_blocking_after_load(self):
        # Wall-clock expiry is authoritative: a deadline that passed
        # in wall time (e.g. during a long outage/reboot) does not
        # block, even when the monotonic reading looks fresh.
        import json
        import time
        path = self._tmp()
        first = CredentialHealthRegistry(clock=FakeClock())
        first.set_persistence_path(path)
        first.mark_rate_limited("key-w", retry_after_s=60.0)
        with open(path, "rb") as handle:
            data = json.loads(handle.read().decode("utf-8"))
        data["identities"]["key-w"]["wall_not_before"] = time.time() - 5.0
        with open(path, "wb") as handle:
            handle.write(json.dumps(data).encode("utf-8"))
        second = CredentialHealthRegistry(clock=FakeClock())
        loaded, error = second.load(path)
        self.assertIsNone(error)
        self.assertEqual(loaded, 1)
        ok, state, _ = second.dispatchable("key-w")
        self.assertTrue(ok)
        self.assertEqual(state, "available")

    def test_snapshot_carries_no_secret_material(self):
        import json
        path = self._tmp()
        registry = CredentialHealthRegistry(clock=FakeClock())
        registry.set_persistence_path(path)
        registry.mark_exhausted("opaque-id-123", "daily limit reached")
        registry.mark_rate_limited("opaque-id-456", retry_after_s=30.0)
        with open(path, "rb") as handle:
            raw = json.loads(handle.read().decode("utf-8"))
        self.assertEqual(
            set(raw.keys()), {"rev", "saved_at_wall", "identities"})
        self.assertGreaterEqual(raw["rev"], 2)
        for _identity, record in raw["identities"].items():
            self.assertTrue(
                {"state", "reason", "reset_hint", "updated_at",
                 "not_before", "wall_not_before"} <= set(record.keys()))

    def test_stale_snapshot_cannot_roll_back_newer_decisions(self):
        import json
        path = self._tmp()
        first = CredentialHealthRegistry(clock=FakeClock())
        first.set_persistence_path(path)
        first.mark_exhausted("key-s", "daily limit")
        with open(path, "rb") as handle:
            older = handle.read()
        first.requalify("key-s", actor="operator")
        with open(path, "rb") as handle:
            self.assertGreater(json.loads(handle.read())["rev"],
                               json.loads(older)["rev"])
        with open(path + ".older", "wb") as handle:
            handle.write(older)
        restored = CredentialHealthRegistry(clock=FakeClock())
        loaded, error = restored.load(path)
        self.assertIsNone(error)
        self.assertEqual(loaded, 1)
        ok, state, _ = restored.dispatchable("key-s")
        self.assertTrue(ok)
        # The older file (still exhausted) must not revive the block.
        loaded, error = restored.load(path + ".older")
        self.assertEqual(loaded, 0)
        self.assertIsNotNone(error)
        ok, _, _ = restored.dispatchable("key-s")
        self.assertTrue(ok)

    def test_reboot_reconstructs_cooldown_from_wall_clock(self):
        # Old boot: monotonic clock far ahead. New boot: monotonic
        # clock reset near zero. Trusting raw monotonic values would
        # block for hours; the wall deadline bounds it to ~60s.
        path = self._tmp()
        old = CredentialHealthRegistry(clock=FakeClock(now=100000.0))
        old.set_persistence_path(path)
        old.mark_rate_limited("key-r", retry_after_s=60.0)
        new = CredentialHealthRegistry(clock=FakeClock(now=5.0))
        loaded, error = new.load(path)
        self.assertIsNone(error)
        self.assertEqual(loaded, 1)
        ok, state, _ = new.dispatchable("key-r")
        self.assertFalse(ok)
        self.assertEqual(state, "rate_limited")
        remaining = (new._states["key-r"]["not_before"]
                     - new._clock())
        self.assertGreaterEqual(remaining, 0.0)
        self.assertLessEqual(remaining, 65.0)

    def test_concurrent_mutations_persist_cleanly(self):
        import json
        import threading
        path = self._tmp()
        registry = CredentialHealthRegistry(clock=FakeClock())
        registry.set_persistence_path(path)
        errors = []

        def hammer(n):
            try:
                for i in range(20):
                    registry.mark_rate_limited(
                        "key-t-%d" % (n % 4), retry_after_s=60.0)
                    registry.note_success("key-t-%d" % (n % 4),
                                          observed_at=10 ** 9)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=hammer, args=(n,))
                   for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        with open(path, "rb") as handle:
            raw = json.loads(handle.read().decode("utf-8"))
        self.assertIn("rev", raw)
        self.assertIn("identities", raw)
        fresh = CredentialHealthRegistry(clock=FakeClock())
        loaded, error = fresh.load(path)
        self.assertIsNone(error)
        self.assertGreater(loaded, 0)


class _StubManager:
    def __init__(self, inflight: int):
        self._inflight = inflight

    def inflight_count(self, credential_id: str, version: int) -> int:
        return self._inflight


class RotationDrainTests(unittest.TestCase):
    def test_drained_retired_version_reports_drained(self):
        tx = RotationTransaction(
            _StubManager(0), "openrouter", "acct",
            "new-secret", drain_timeout_s=5.0)
        retired = type("Retired", (), {
            "credential_id": "cred-1", "version": 3})()
        self.assertIn("drained", tx._drain_retired(retired))

    def test_busy_retired_version_times_out_without_raising(self):
        tx = RotationTransaction(
            _StubManager(2), "openrouter", "acct",
            "new-secret", drain_timeout_s=0.0)
        retired = type("Retired", (), {
            "credential_id": "cred-1", "version": 3})()
        detail = tx._drain_retired(retired)
        self.assertIn("timed out", detail)
        self.assertIn("2", detail)

    def test_invalid_negative_lease_count_does_not_prove_drain(self):
        tx = RotationTransaction(
            _StubManager(-1), "openrouter", "acct",
            "new-secret", drain_timeout_s=0.0)
        retired = type("Retired", (), {
            "credential_id": "cred-1", "version": 3})()
        detail = tx._drain_retired(retired)
        self.assertIn("invalid negative lease count", detail)
        self.assertIn("zero leases not confirmed", detail)


class RouteKillSwitchTests(unittest.TestCase):
    def test_disabled_jev_route_fails_before_dispatch(self):
        res = importlib.import_module("gateway.credentials.resolution")
        with unittest.mock.patch.dict(os.environ, {
                "FI_GW_JEV_API_KEY": "secret-jeh",
                "FI_GW_JEV_ENABLED": "0",
        }):
            with self.assertRaises(res.ManagedCredentialUnavailable):
                res.resolve_credential_binding(
                    None, "openrouter", "acct", "jev", "openrouter",
                    allow_passthrough=False)
            with self.assertRaises(res.ManagedCredentialUnavailable):
                res.resolve_strict_environment_credential("jev", "openrouter")

    def test_enabled_by_default(self):
        res = importlib.import_module("gateway.credentials.resolution")
        with unittest.mock.patch.dict(os.environ, {
                "FI_GW_JEV_API_KEY": "secret-jeh",
        }, clear=False):
            os.environ.pop("FI_GW_JEV_ENABLED", None)
            binding = res.resolve_credential_binding(
                None, "openrouter", "acct", "jev", "openrouter",
                allow_passthrough=False)
            self.assertEqual(binding.mode, "env")

    def test_explicit_enabled_values_keep_route_up(self):
        res = importlib.import_module("gateway.credentials.resolution")
        for value in ("1", "true", "yes", "on"):
            with unittest.mock.patch.dict(os.environ, {
                    "FI_GW_JEV_API_KEY": "secret-jeh",
                    "FI_GW_JEV_ENABLED": value,
            }, clear=False):
                res.assert_route_enabled("jev")

    def test_flag_name_follows_environment_convention(self):
        res = importlib.import_module("gateway.credentials.resolution")
        self.assertEqual(res.route_enabled_flag("jev"), "FI_GW_JEV_ENABLED")

    def test_jev_overrides_caller_passthrough_true_without_key(self):
        # MANAGED_ONLY is authoritative: even allow_passthrough=True
        # from the caller must not downgrade Jev to passthrough, and a
        # configured GENERAL key must not satisfy the Jev identity.
        res = importlib.import_module("gateway.credentials.resolution")
        with unittest.mock.patch.dict(os.environ, {
                "FI_GW_OPENROUTER_API_KEY": "general-key-present",
        }, clear=False):
            os.environ.pop("FI_GW_JEV_API_KEY", None)
            os.environ.pop("FI_GW_JEV_ENABLED", None)
            with self.assertRaises(res.ManagedCredentialUnavailable):
                res.resolve_credential_binding(
                    None, "openrouter", "acct", "jev", "openrouter",
                    allow_passthrough=True)

    def test_jev_exhaustion_is_key_scoped(self):
        # Exhausting the Jev credential blocks Jev with its own
        # identity and leaves the general OpenRouter identity usable.
        res = importlib.import_module("gateway.credentials.resolution")
        health_mod = importlib.import_module("gateway.credentials.health")
        registry = health_mod.default_registry()
        registry.reset()
        self.addCleanup(registry.reset)
        jev_identity = res.credential_identity_for("jev", "openrouter")
        registry.mark_exhausted(jev_identity, "test daily limit")
        with unittest.mock.patch.dict(os.environ, {
                "FI_GW_JEV_API_KEY": "secret-jev",
                "FI_GW_OPENROUTER_API_KEY": "secret-general",
        }, clear=False):
            os.environ.pop("FI_GW_JEV_ENABLED", None)
            with self.assertRaises(res.ManagedCredentialUnavailable) as ctx:
                res.resolve_credential_binding(
                    None, "openrouter", "acct", "jev", "openrouter",
                    allow_passthrough=True)
            self.assertIn("quota_exhausted", str(ctx.exception))
            self.assertIn(jev_identity, str(ctx.exception))
            ok, _state, _detail = registry.dispatchable(
                res.credential_identity_for("openrouter-general",
                                            "openrouter"))
            self.assertTrue(ok)


if __name__ == "__main__":
    unittest.main()
