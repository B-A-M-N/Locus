"""Review round 3 fixes: active-generation status gate, adapter fallback
exception hygiene.

Every test observes LIVE gateway behaviour (real GatewayHandler in process
over 127.0.0.1:0, real mock upstreams), reusing the round-2 fixture; never
source-text assertions. Stdlib-only, loopback-only.

Covers, per the round-3 review:

- the status endpoint's GATING DECISION follows the ACTIVE configuration
  generation: a gateway started cooperative that later reloads to
  authenticated must gate the status endpoint from that point on (401 with
  no credential, 200 with the credential); a cooperative gateway that never
  reloads still answers status ungated;
- the adapter auth-scheme fallback records only the exception TYPE NAME in
  both the warning log and the durable audit record — the exception MESSAGE
  (which could embed request-derived or credential material from a
  misbehaving adapter) never reaches either sink.
"""

import json
import os
import tempfile
import types
import unittest
import urllib.request

from gateway.config import (
    ClientCredential,
    ConfigManager,
)
from gateway.observability.audit import OperationalAuditLog
from fi_gateway import (
    GatewayHandler,
)
from test_gateway_review_round2 import (
    GatewayFixture,
    _base_config,
    _controllers_for,
)
from verify._harness import (
    pin_loopback_env,
    running_upstream,
)

STATUS_HEADER = "X-FI-Gateway-Status-Key"
STATUS_KEY = "status-key-round3"
LEAKED_SECRET = "leaked-secret-value-abc123"

STARTUP_CONFIG = {
    "client_identity_mode": "cooperative",
    "client_credentials": (ClientCredential("ci", "ci-secret-round3"),),
    "status_api_key": STATUS_KEY,
}


class StatusGateFollowsActiveGenerationTestCase(unittest.TestCase):
    """FIX A: the status gate takes the ACTIVE generation into account."""

    def setUp(self):
        env = pin_loopback_env()
        env.__enter__()
        self.addCleanup(lambda: env.__exit__(None, None, None))

    def _gateway(self):
        audit_path = os.path.join(
            tempfile.mkdtemp(prefix="fi-round3-audit-"), "audit.jsonl")
        upstream_cm = running_upstream()
        upstream = upstream_cm.__enter__()
        self.addCleanup(upstream_cm.__exit__, None, None, None)
        config = _base_config(upstream.url, **STARTUP_CONFIG)
        manager = ConfigManager(config, source="startup")
        audit_log = OperationalAuditLog(path=audit_path)
        gateway = GatewayFixture(
            config,
            controllers=_controllers_for(
                config, {config.provider_id: upstream.url}),
            config_manager=manager,
            audit_log=audit_log,
        ).start()
        self.addCleanup(gateway.stop)
        return gateway, manager

    def _reload_to_authenticated(self, gateway):
        body = json.dumps({
            "config": {"client_identity_mode": "authenticated"},
        }).encode()
        request = urllib.request.Request(
            gateway.url + "/__fi_gateway_reload", data=body, method="POST",
            headers={
                "Content-Type": "application/json",
                STATUS_HEADER: STATUS_KEY,
            },
        )
        with urllib.request.urlopen(request, timeout=10.0) as response:
            return response.status

    def test_reloaded_authenticated_generation_gates_status(self):
        gateway, manager = self._gateway()
        # Precondition: startup generation is cooperative, so status is
        # ungated before the reload.
        self.assertEqual(
            manager.snapshot.config.client_identity_mode, "cooperative")
        status, _body = gateway.get_text("/__fi_gateway_status")
        self.assertEqual(status, 200)
        # The admin promotes the ACTIVE generation to authenticated.
        self.assertEqual(self._reload_to_authenticated(gateway), 200)
        self.assertEqual(
            manager.snapshot.config.client_identity_mode, "authenticated")
        # The admission controllers still carry the STARTUP cooperative
        # config: the gate decision must read the ACTIVE generation, not the
        # stale controllers. No credential -> 401 with the fixed error code.
        status, body = gateway.get_text("/__fi_gateway_status")
        self.assertEqual(status, 401)
        self.assertEqual(
            json.loads(body)["error"]["code"], "gateway_authentication_required")
        # The correct credential is accepted.
        request = urllib.request.Request(
            gateway.url + "/__fi_gateway_status",
            headers={STATUS_HEADER: STATUS_KEY},
        )
        with urllib.request.urlopen(request, timeout=10.0) as response:
            request_status = response.status
            payload = json.loads(response.read().decode("utf-8"))
        self.assertEqual(request_status, 200)
        self.assertIn("environments", payload)

    def test_cooperative_gateway_without_reload_stays_ungated(self):
        gateway, _manager = self._gateway()
        status, body = gateway.get_text("/__fi_gateway_status")
        self.assertEqual(status, 200)
        self.assertIn("environments", json.loads(body))


class AdapterFallbackExceptionHygieneTestCase(unittest.TestCase):
    """FIX B: the fallback records only the exception TYPE NAME."""

    def test_reason_is_type_name_only_everywhere(self):
        audit_path = os.path.join(
            tempfile.mkdtemp(prefix="fi-round3-audit-"), "audit.jsonl")
        audit_log = OperationalAuditLog(path=audit_path)

        class _LeakyAdapter:
            def capabilities(self):
                raise RuntimeError(LEAKED_SECRET)

        probe = types.SimpleNamespace(
            provider_adapter=_LeakyAdapter(),
            operational_audit_log=audit_log,
        )
        with self.assertLogs("fi_gateway", level="WARNING") as captured:
            scheme = GatewayHandler._outbound_auth_scheme(probe)
        # The fallback behaviour is unchanged: bearer, request not blocked.
        self.assertEqual(scheme, "bearer")
        # The warning carries the exception TYPE NAME and the downgrade, but
        # NOT the exception message.
        self.assertTrue(
            any("downgraded to bearer" in m and "RuntimeError" in m
                for m in captured.output),
            captured.output,
        )
        for message in captured.output:
            self.assertNotIn(LEAKED_SECRET, message)
        # The durable audit record is likewise hygiene-scrubbed at the
        # source: reason is the type name only.
        records = [r for r in audit_log.read_all()
                   if r.action == "adapter.auth_scheme_fallback"]
        self.assertEqual(len(records), 1, [r.action for r in audit_log.read_all()])
        detail = records[0].detail
        self.assertEqual(detail["fallback_scheme"], "bearer")
        self.assertEqual(detail["adapter"], "_LeakyAdapter")
        self.assertIn("RuntimeError", detail["reason"])
        self.assertNotIn(LEAKED_SECRET, detail["reason"])
        # The message must not survive anywhere in the record either.
        serialized = json.dumps(records[0].to_dict())
        self.assertNotIn(LEAKED_SECRET, serialized)


if __name__ == "__main__":
    unittest.main()
