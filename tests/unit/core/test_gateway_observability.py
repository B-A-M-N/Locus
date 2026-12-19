"""Focused unit tests for gateway.observability (Phase 5c / work package J).

Covers: liveness vs readiness (per-provider-degradable), the seven
independent operational views, client-view isolation, credential status
without secrets, durable audit records (rotation without secret, redacted
secret-shaped details, JSONL persistence, concurrent appends), and the
redaction helper's sensitive/benign split.
"""

from __future__ import annotations

import json
import tempfile
import threading
import os
import unittest
from unittest.mock import patch

from gateway.observability import (
    DEGRADED,
    HEALTHY,
    UNREADY,
    HealthService,
    OperationalAuditLog,
    OperationalViews,
    ROLE_CORE,
    ROLE_OPTIONAL,
    register_secret,
    scrub_structure,
    scrub_value,
)


class TempFileMixin(unittest.TestCase):
    def setUp(self) -> None:
        super().setUp()
        self._tmpdir = tempfile.TemporaryDirectory()

    def tearDown(self) -> None:
        self._tmpdir.cleanup()
        super().tearDown()

    def temp_path(self, name: str) -> str:
        return os.path.join(self._tmpdir.name, name)


class TestLivenessReadiness(unittest.TestCase):
    def test_admission_drain_overrides_provider_readiness(self) -> None:
        from gateway.observability.health import operational_health_snapshot

        health = HealthService()
        health.report_provider("core-a", ROLE_CORE, usable=True)

        class Controller:
            def get_status(self):
                return {"draining": True}

        snapshot = operational_health_snapshot(
            health, {"core-a": Controller()})
        readiness = snapshot["readiness"]
        self.assertFalse(readiness["ready"])
        self.assertEqual(readiness["status"], UNREADY)
        self.assertEqual(readiness["admission"], {
            "state": "draining",
            "draining_routes": ["core-a"],
            "shutting_down_routes": [],
            "unavailable_routes": [],
        })
        self.assertIn("gateway_draining", readiness["degraded_reasons"])

    def test_controller_shutdown_withdraws_readiness(self) -> None:
        from gateway.observability.health import operational_health_snapshot

        class Controller:
            def get_status(self):
                return {"draining": True, "shutting_down": True}

        snapshot = operational_health_snapshot(
            None, {"core-a": Controller()})
        readiness = snapshot["readiness"]
        self.assertFalse(readiness["ready"])
        self.assertEqual(readiness["admission"], {
            "state": "shutting_down",
            "draining_routes": ["core-a"],
            "shutting_down_routes": ["core-a"],
            "unavailable_routes": [],
        })
        self.assertIn("controller_shutdown", readiness["degraded_reasons"])

    def test_missing_admission_snapshot_fails_readiness_but_not_liveness(self) -> None:
        from gateway.observability.health import operational_health_snapshot

        health = HealthService()
        health.report_provider("core-a", ROLE_CORE, usable=True)

        for controllers in (None, {}):
            with self.subTest(controllers=controllers):
                snapshot = operational_health_snapshot(health, controllers)
                readiness = snapshot["readiness"]
                self.assertFalse(readiness["ready"])
                self.assertEqual(readiness["status"], UNREADY)
                self.assertEqual(readiness["admission"]["state"], "unavailable")
                self.assertEqual(readiness["admission"]["unavailable_routes"], ["*"])
                self.assertIn(
                    "admission_state_unavailable",
                    readiness["degraded_reasons"],
                )
                self.assertEqual(snapshot["liveness"]["status"], HEALTHY)

    def test_incomplete_admission_controller_snapshot_fails_readiness(self) -> None:
        from gateway.observability.health import operational_health_snapshot

        class Controller:
            def get_status(self):
                return {}

        snapshot = operational_health_snapshot(None, {"core-a": Controller()})
        self.assertFalse(snapshot["readiness"]["ready"])
        self.assertEqual(snapshot["readiness"]["admission"]["state"],
                         "unavailable")
        self.assertEqual(snapshot["readiness"]["admission"]["unavailable_routes"],
                         ["core-a"])

    def test_liveness_stays_healthy_while_provider_fails(self) -> None:
        health = HealthService()
        health.report_provider("openai", ROLE_OPTIONAL, usable=False)
        health.report_provider("anthropic", ROLE_CORE, usable=False)
        self.assertEqual(health.liveness()["status"], HEALTHY)

    def test_readiness_unready_when_core_routes_down(self) -> None:
        health = HealthService()
        health.report_provider("openai", ROLE_CORE, usable=False)
        readiness = health.readiness()
        self.assertEqual(readiness["status"], UNREADY)
        self.assertFalse(readiness["ready"])

    def test_readiness_degraded_but_ready_when_only_optional_down(self) -> None:
        health = HealthService()
        health.report_provider("core-a", ROLE_CORE, usable=True)
        health.report_provider("opt-b", ROLE_OPTIONAL, usable=False)
        readiness = health.readiness()
        self.assertEqual(readiness["status"], DEGRADED)
        self.assertTrue(readiness["ready"])
        self.assertIn("opt-b", readiness["degraded_providers"])
        self.assertIn("core-a", readiness["core_usable"])

    def test_readiness_lists_provider_availability_and_verification(self) -> None:
        health = HealthService()
        health.report_provider("core-a", ROLE_CORE, usable=True,
                               verified=False)
        health.report_provider("opt-b", ROLE_OPTIONAL, usable=False)
        providers = health.readiness()["providers"]
        self.assertEqual([(item["provider"], item["role"], item["usable"],
                           item["verified"]) for item in providers], [
            ("core-a", ROLE_CORE, True, False),
            ("opt-b", ROLE_OPTIONAL, False, True),
        ])
        self.assertEqual(providers[0]["verification_state"], "unverified")
        self.assertIsNone(providers[0]["last_observed_at"])
        self.assertEqual(providers[1]["verification_state"], "verified")
        self.assertIsInstance(providers[1]["last_observed_at"], float)

    def test_provider_metadata_probe_freshness_expires_without_changing_health(self):
        health = HealthService()
        health.report_provider("core-a", ROLE_CORE, usable=True,
                               verified=False)
        health.report_provider_probe(
            "core-a", "reachable", reason="metadata endpoint responded",
            last_observed_at=1_000, status_code=200,
            stale_after_seconds=120,
        )
        with patch("gateway.observability.health.time.time", return_value=1_119):
            fresh = health.readiness()["providers"][0]
        self.assertFalse(fresh["availability_probe"]["stale"])
        self.assertEqual(fresh["availability_probe"]["freshness_state"], "fresh")
        with patch("gateway.observability.health.time.time", return_value=1_121):
            stale = health.readiness()["providers"][0]
        self.assertTrue(stale["availability_probe"]["stale"])
        self.assertEqual(stale["availability_probe"]["freshness_state"], "stale")
        self.assertTrue(stale["usable"])
        self.assertFalse(stale["verified"])

    def test_operational_snapshot_explains_unverified_configured_routes(self):
        from gateway.observability.health import seed_provider_health
        health = HealthService()
        seed_provider_health(health, {"meta": object()}, "meta")
        snapshot = health.snapshot()
        route = snapshot["readiness"]["providers"][0]
        self.assertEqual(snapshot["schema_version"], 1)
        self.assertEqual(snapshot["liveness"]["status"], HEALTHY)
        self.assertTrue(snapshot["readiness"]["ready"])
        self.assertEqual(route["verification_state"], "unverified")
        self.assertEqual(route["evidence_source"], "configuration")
        self.assertIsNone(route["last_observed_at"])
        self.assertIn("no provider outcome", route["reason"])

    def test_one_optional_provider_down_does_not_degrade_other_routes(self) -> None:
        health = HealthService()
        health.report_provider("core-a", ROLE_CORE, usable=True)
        health.report_provider("core-b", ROLE_CORE, usable=True)
        health.report_provider("opt-b", ROLE_OPTIONAL, usable=False)
        readiness = health.readiness()
        self.assertTrue(readiness["ready"])
        # Only the failing provider's route is degraded.
        self.assertEqual(readiness["degraded_providers"], ["opt-b"])

    def test_liveness_healthy_but_readiness_unready_coexist(self) -> None:
        """The key distinction: process alive, no usable route."""
        health = HealthService()
        health.report_provider("core-a", ROLE_CORE, usable=False)
        self.assertEqual(health.liveness()["status"], HEALTHY)
        self.assertEqual(health.readiness()["status"], UNREADY)

    def test_explicit_process_stopping_fails_liveness_only(self) -> None:
        health = HealthService()
        health.report_provider("core-a", ROLE_CORE, usable=True)
        health.report_process_stopping()
        self.assertEqual(health.liveness()["status"], UNREADY)
        self.assertEqual(health.readiness()["status"], HEALTHY)


class TestOperationalViews(unittest.TestCase):
    def _views(self) -> OperationalViews:
        views = OperationalViews()
        views.record_provider_result("openai", ok=False, error="boom")
        views.record_provider_result("openai", ok=True)
        views.record_provider_result("anthropic", ok=True)
        views.set_credential_status("openai", "acct-1", "cred-9", 3, "active")
        views.set_route_capacity("route/openai/gpt-4o", admitted=5,
                                 in_flight=2, limit=8)
        views.record_client_request("alice", tokens=100, cost=0.5)
        views.record_client_request("alice", tokens=50, cost=0.25)
        views.record_client_request("bob", tokens=7, cost=0.01)
        views.record_stream_opened("s-1", "alice", "route/openai/gpt-4o")
        views.record_cost("openai", "acct-1", "alice", 0.75)
        views.record_cost("anthropic", "acct-2", "bob", 0.25)
        return views

    def test_views_are_independent(self) -> None:
        views = self._views()
        provider_view = views.provider_health_view()
        cred_view = views.credential_status_view()
        route_view = views.route_capacity_view()
        streams_view = views.active_streams_view()
        errors_view = views.errors_view()
        cost_view = views.cost_view()
        # Each view carries only its own data shape.
        self.assertEqual(provider_view["view"], "provider_health")
        self.assertNotIn("credentials", provider_view)
        self.assertEqual(cred_view["view"], "credential_status")
        self.assertNotIn("providers", cred_view)
        self.assertEqual(route_view["view"], "route_capacity")
        self.assertNotIn("streams", route_view)
        self.assertEqual(streams_view["view"], "active_streams")
        self.assertNotIn("cost", streams_view)
        self.assertEqual(errors_view["view"], "errors")
        self.assertNotIn("providers", errors_view)
        self.assertEqual(cost_view["view"], "cost")
        self.assertNotIn("errors", cost_view)
        # And each carries its own observed values.
        self.assertEqual(len(provider_view["providers"]), 2)
        self.assertEqual(len(cred_view["credentials"]), 1)
        self.assertEqual(len(route_view["routes"]), 1)
        self.assertEqual(streams_view["count"], 1)
        self.assertEqual(cost_view["total"], 1.0)

    def test_client_usage_view_is_isolated_per_client(self) -> None:
        views = self._views()
        alice = views.client_usage_view("alice")
        bob = views.client_usage_view("bob")
        self.assertEqual(alice["requests"], 2)
        self.assertEqual(alice["tokens"], 150)
        self.assertNotIn("bob", json.dumps(alice))
        self.assertEqual(bob["requests"], 1)
        self.assertEqual(bob["tokens"], 7)
        self.assertNotIn("alice", json.dumps(bob))
        # Unknown clients see nothing of anyone else's data.
        self.assertEqual(views.client_usage_view("mallory")["requests"], 0)

    def test_provider_health_reflects_state_error_rate_degradation(self) -> None:
        views = self._views()
        # In _views, openai reported failure then success: the LAST result
        # drives state/degraded, but the error_rate remembers the failure.
        openai = next(p for p in views.provider_health_view()["providers"]
                      if p["provider"] == "openai")
        self.assertEqual(openai["state"], "healthy")
        self.assertFalse(openai["degraded"])
        self.assertIsNone(openai["last_error"])
        self.assertEqual(openai["error_rate"], 0.5)
        # A provider whose last result failed is degraded with its error kept.
        views.record_provider_result("anthropic", ok=False, error="upstream 503")
        anthropic = next(p for p in views.provider_health_view()["providers"]
                         if p["provider"] == "anthropic")
        self.assertEqual(anthropic["state"], "failing")
        self.assertTrue(anthropic["degraded"])
        self.assertEqual(anthropic["last_error"], "upstream 503")

    def test_credential_view_exposes_id_version_status_never_secret(self) -> None:
        views = OperationalViews()
        secret = "sk-super-secret-value-9f8e7d6c"
        views.set_credential_status("openai", "acct-1", "cred-42", 7, "active")
        register_secret(secret)
        payload = json.dumps(views.credential_status_view())
        record = views.credential_status_view()["credentials"][0]
        self.assertEqual(record["credential_id"], "cred-42")
        self.assertEqual(record["version"], 7)
        self.assertEqual(record["status"], "active")
        self.assertNotIn(secret, payload)
        # Structural guarantee: no secret-shaped key exists in the payload.
        for key in ("secret", "api_key", "token", "password", "value"):
            self.assertNotIn(key, record)

    def test_error_view_never_writes_prompt_content(self) -> None:
        views = OperationalViews()
        prompt = "the client asked: tell me my secret nuclear launch code please"
        views.record_error("provider_error", "upstream returned 500",
                           detail={"messages": [{"role": "user",
                                                 "content": prompt}],
                                   "attempt": 1})
        snapshot = json.dumps(views.snapshot())
        scrubbed = json.dumps(views.errors_view())
        self.assertNotIn(prompt, scrubbed)
        self.assertNotIn(prompt, snapshot)
        self.assertNotIn("messages", scrubbed)


class TestDurableAudit(TempFileMixin):
    def test_credential_rotation_record_contains_no_secret(self) -> None:
        log = OperationalAuditLog(path=self.temp_path("audit.jsonl"))
        secret = "sk-rotate-me-abc1234567890"
        register_secret(secret)
        record = log.record_credential_rotation(
            actor="admin@corp",
            target="openai/acct-1/cred-9",
            detail={
                "from_version": 2,
                "to_version": 3,
                "new_secret": secret,
                "authorization": f"Bearer {secret}",
            },
        )
        serialized = json.dumps(record.to_dict())
        self.assertNotIn(secret, serialized)
        self.assertNotIn("Bearer", serialized)
        self.assertEqual(record.action, "credential.rotation")
        self.assertEqual(record.actor, "admin@corp")
        self.assertEqual(record.target, "openai/acct-1/cred-9")
        self.assertEqual(record.detail["from_version"], 2)
        self.assertEqual(record.detail["to_version"], 3)
        # The smuggled secret-shaped keys survived as keys, not as values.
        self.assertEqual(record.detail["new_secret"], "[redacted]")

    def test_secret_shaped_detail_is_redacted_before_storage(self) -> None:
        log = OperationalAuditLog(path=self.temp_path("audit2.jsonl"))
        api_key = "AIzaSyD-1234567890abcdef1234567890abcdef"
        record = log.record(
            "configuration.change",
            actor="deploy-bot",
            target="gateway/config.py",
            detail={"x-api-key": api_key, "max_requests": 42},
        )
        self.assertEqual(record.detail["x-api-key"], "[redacted]")
        self.assertEqual(record.detail["max_requests"], 42)
        on_disk = open(log.path, encoding="utf-8").read()
        self.assertNotIn(api_key, on_disk)

    def test_prompt_like_fields_are_dropped_not_redacted(self) -> None:
        log = OperationalAuditLog(path=self.temp_path("audit3.jsonl"))
        prompt = "please summarize this very private customer conversation"
        log.record("generic", actor="svc", target="t",
                   detail={"prompt": prompt, "attempt": 1})
        on_disk = open(log.path, encoding="utf-8").read()
        self.assertNotIn(prompt, on_disk)
        self.assertNotIn("prompt", on_disk)
        self.assertIn("attempt", on_disk)

    def test_records_survive_write_read_cycle_in_sequence_order(self) -> None:
        log = OperationalAuditLog(path=self.temp_path("audit4.jsonl"))
        log.record_configuration_change("ops", "routes", {"field": "a"})
        log.record_credential_rotation("ops", "openai/cred-1",
                                       {"from_version": 1, "to_version": 2})
        log.record_access_policy_update("secops", "perm:traffic",
                                        {"allowed": True})
        reopened = OperationalAuditLog(path=log.path)
        records = reopened.read_all()
        self.assertEqual([r.seq for r in records], [1, 2, 3])
        self.assertEqual(records[0].action, "configuration.change")
        self.assertEqual(records[1].action, "credential.rotation")
        self.assertEqual(records[2].action, "access_policy.update")
        # Sequence continues across reopen.
        nxt = reopened.record("generic", actor="ops", target="t")
        self.assertEqual(nxt.seq, 4)

    def test_concurrent_appends_do_not_corrupt_records(self) -> None:
        log = OperationalAuditLog(path=self.temp_path("audit5.jsonl"))
        errors: list = []

        def writer(n: int) -> None:
            try:
                for _ in range(20):
                    log.record("generic", actor=f"w{n}", target=f"t{n}",
                               detail={"i": n})
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        with open(log.path, encoding="utf-8") as fh:
            lines = [line for line in fh if line.strip()]
        self.assertEqual(len(lines), 160)
        seqs = []
        for line in lines:
            parsed = json.loads(line)  # every line is valid JSON
            seqs.append(parsed["seq"])
        self.assertEqual(sorted(seqs), list(range(1, 161)))


class TestRedactionHelper(unittest.TestCase):
    def test_input_policy_diagnostics_are_content_free_and_preserved(self) -> None:
        scrubbed = scrub_structure({
            "input_policy_limit": 128_000,
            "input_policy_limit_source": "global",
            "input_policy_estimate_basis": "serialized_json_bytes_conservative_2x_estimate",
            "messages": [{"role": "user", "content": "private prompt"}],
        })
        self.assertEqual(scrubbed["input_policy_limit"], 128_000)
        self.assertEqual(scrubbed["input_policy_limit_source"], "global")
        self.assertEqual(
            scrubbed["input_policy_estimate_basis"],
            "serialized_json_bytes_conservative_2x_estimate",
        )
        self.assertNotIn("messages", scrubbed)

    def test_removes_api_key_and_authorization_but_keeps_benign(self) -> None:
        api_key = "sk-gateway-test-key-7c3f9a2b"
        secret = "Bearer sk-gateway-test-key-7c3f9a2b"
        register_secret(api_key)
        structure = {
            "route": "route/openai/gpt-4o",
            "attempt": 2,
            "authorization": secret,
            "x-upstream-note": f"key={api_key} echo",
            "messages": [{"role": "user", "content": "hello world"}],
        }
        scrubbed = scrub_structure(structure)
        serialized = json.dumps(scrubbed)
        self.assertNotIn(api_key, serialized)
        self.assertNotIn("Bearer", serialized)
        self.assertNotIn("messages", serialized)
        self.assertEqual(scrubbed["route"], "route/openai/gpt-4o")
        self.assertEqual(scrubbed["attempt"], 2)
        self.assertEqual(scrubbed["x-upstream-note"], f"key={[ '[redacted]' ][0]} echo")

    def test_scrub_value_uses_upstream_minimum_length(self) -> None:
        from gateway.security.secrets import MIN_REDACTABLE_SECRET_LENGTH

        short = "abc"
        long = "longenoughsecret"
        register_secret(long)
        self.assertEqual(scrub_value(f"x {short} y"), f"x {short} y")
        self.assertIn("[redacted]", scrub_value(f"x {long} y"))
        self.assertGreaterEqual(MIN_REDACTABLE_SECRET_LENGTH, 8)


if __name__ == "__main__":
    unittest.main()
