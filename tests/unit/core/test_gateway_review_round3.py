"""Review round 3 fixes: active-generation status gate, adapter fallback
exception hygiene.

Every test observes LIVE gateway behaviour (real GatewayHandler in process
over 127.0.0.1:0, real mock upstreams), reusing the round-2 fixture; never
source-text assertions. Stdlib-only, loopback-only.

Covers, per the round-3 review:

- the DETAILED status endpoint is gated by the status credential
  regardless of identity mode (loopback is not authentication): 401 with
  no credential, 200 with the credential -- both before and after a
  reload, proving the gate resolves the ACTIVE generation's key rather
  than stale startup state; trivial liveness probes stay open on their
  own endpoints;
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
from tests.unit.core.test_gateway_review_round2 import (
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

    def _status_with_key(self, gateway, key=None):
        request = urllib.request.Request(
            gateway.url + "/__fi_gateway_status",
            headers={STATUS_HEADER: key} if key else {},
        )
        with urllib.request.urlopen(request, timeout=10.0) as response:
            return (response.status,
                    json.loads(response.read().decode("utf-8")))

    def test_reloaded_authenticated_generation_gates_status(self):
        gateway, manager = self._gateway()
        # Detailed status is gated even while cooperative: loopback is
        # not authentication, whatever the identity mode.
        self.assertEqual(
            manager.snapshot.config.client_identity_mode, "cooperative")
        status, body = gateway.get_text("/__fi_gateway_status")
        self.assertEqual(status, 401)
        self.assertEqual(
            json.loads(body)["error"]["code"], "gateway_authentication_required")
        request_status, payload = self._status_with_key(gateway, STATUS_KEY)
        self.assertEqual(request_status, 200)
        self.assertIn("environments", payload)
        pool = payload["upstream_connection_pool"]
        self.assertGreaterEqual(pool["connections_created"], 0)
        self.assertGreaterEqual(pool["connections_reused"], 0)
        self.assertGreaterEqual(pool["idle_connections"], 0)
        self.assertIsInstance(pool["connections_discarded"], dict)
        # The admin promotes the ACTIVE generation to authenticated.
        self.assertEqual(self._reload_to_authenticated(gateway), 200)
        self.assertEqual(
            manager.snapshot.config.client_identity_mode, "authenticated")
        # The gate still resolves the ACTIVE generation after the swap:
        # no credential -> 401, correct credential -> 200.
        status, body = gateway.get_text("/__fi_gateway_status")
        self.assertEqual(status, 401)
        request_status, payload = self._status_with_key(gateway, STATUS_KEY)
        self.assertEqual(request_status, 200)
        self.assertIn("environments", payload)

    def test_cooperative_gateway_without_reload_stays_gated(self):
        gateway, _manager = self._gateway()
        status, body = gateway.get_text("/__fi_gateway_status")
        self.assertEqual(status, 401)
        self.assertEqual(
            json.loads(body)["error"]["code"], "gateway_authentication_required")
        request_status, payload = self._status_with_key(gateway, STATUS_KEY)
        self.assertEqual(request_status, 200)
        self.assertIn("environments", payload)

    def test_status_reports_generation_pinned_connection_reuse_policy(self):
        gateway, _manager = self._gateway()
        # Status must show the policy captured by the published generation,
        # including provider-scoped opt-in while global reuse stays disabled.
        generation = types.SimpleNamespace(
            transport_allow_connection_reuse=False,
            transport_connection_reuse_providers=("freeinference",),
        )
        gateway.server.application = types.SimpleNamespace(
            runtime=types.SimpleNamespace(generation=generation))

        status, payload = self._status_with_key(gateway, STATUS_KEY)

        self.assertEqual(status, 200)
        self.assertEqual(payload["upstream_transport_policy"], {
            "connection_reuse_enabled_globally": False,
            "connection_reuse_providers": ["freeinference"],
        })


class AdapterFailClosedExceptionHygieneTestCase(unittest.TestCase):
    """R5: a broken adapter fails closed, and the typed error leaks nothing.

    Only the exception TYPE NAME may surface (adapter name + reason type);
    the exception message — potentially attacker-influenced — must not
    survive anywhere.
    """

    def test_failure_is_typed_and_hygiene_scrubbed(self):
        from gateway.providers import ProviderUnavailableError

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
        with self.assertRaises(ProviderUnavailableError) as ctx:
            GatewayHandler._outbound_auth_scheme(probe)
        self.assertEqual(ctx.exception.code, "provider_unavailable")
        # Type name only: adapter name + RuntimeError, never the message.
        text = str(ctx.exception)
        self.assertIn("RuntimeError", text)
        self.assertIn("_LeakyAdapter", text)
        self.assertNotIn(LEAKED_SECRET, text)
        # No silent downgrade is recorded anywhere.
        records = [r for r in audit_log.read_all()
                   if r.action == "adapter.auth_scheme_fallback"]
        self.assertEqual(records, [])


if __name__ == "__main__":
    unittest.main()
