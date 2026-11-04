"""WP-A convergence regressions: identity/credential negative cases.

Each test pins a fail-closed property that the mandated audit requires:
a refused credential identity must never resolve to another identity's
secret, stale promotions must be refused with state unchanged, the
published identity snapshot must be secret-free, and pre-body rejections
must close the connection (the request body is unread at that point, so
keeping the connection alive would desynchronize the stream).

Secrets below are synthetic fixtures, never real credentials.
"""
from __future__ import annotations

import io
import json
import unittest
from dataclasses import replace

from gateway.config import GatewayConfig
from gateway.config_clients import ClientCredential
from gateway.credentials.manager import CredentialManager
from gateway.credentials.resolution import (
    ManagedCredentialUnavailable,
    resolve_credential_binding,
)
from gateway.credentials.credential_lifecycle import StaleCredentialCandidate
from gateway.security.identity import client_identity_snapshot

SECRET_A = "synthetic-conv-a-key-alpha-001"
SECRET_B = "synthetic-conv-a-key-beta-002"


def _manager_with(provider: str, account: str, secret: str) -> CredentialManager:
    manager = CredentialManager()
    manager.register(provider, account, secret, actor="test")
    return manager


class StalePromotionTests(unittest.TestCase):
    def test_stale_direct_promotion_is_refused_and_state_unchanged(self):
        manager = _manager_with("openrouter", "main", SECRET_A)
        record_v1 = manager.select("openrouter", "main")
        outcome = manager.rotate("openrouter", "main", SECRET_B, actor="test")
        self.assertTrue(outcome.success)
        self.assertEqual(outcome.promoted.version, record_v1.version + 1)
        with self.assertRaises(StaleCredentialCandidate):
            manager.activate(record_v1.credential_id, record_v1.version,
                             actor="test")
        # State unchanged: the newer version is still the assignable one,
        # the older version is still inactive (never reactivated).
        current = manager.select("openrouter", "main")
        self.assertIsNotNone(current)
        self.assertEqual(current.version, record_v1.version + 1)
        stale = manager.get_record(record_v1.credential_id,
                                   record_v1.version)
        self.assertEqual(stale.status, "inactive")


class UnassignableIdentityBindingTests(unittest.TestCase):
    def _two_identity_manager(self):
        manager = CredentialManager()
        manager.register("openrouter", "acct-a", SECRET_A, actor="test")
        record_b = manager.register("openrouter", "acct-b", SECRET_B,
                                    actor="test")
        return manager, record_b

    def test_revoked_identity_binding_fails_closed_without_substitution(self):
        manager, record_b = self._two_identity_manager()
        manager.revoke(record_b.credential_id, actor="test")
        self.assertIsNone(manager.select("openrouter", "acct-b"))
        self.assertIsNone(manager.lease_for_target("openrouter", "acct-b"))
        # The sibling identity still resolves; the revoked one must never
        # borrow its secret.
        self.assertIsNotNone(manager.select("openrouter", "acct-a"))
        with self.assertRaises(ManagedCredentialUnavailable):
            resolve_credential_binding(
                manager, "openrouter", "acct-b", "env-b", "openrouter",
                allow_passthrough=False,
            )

    def test_quarantined_identity_binding_fails_closed_without_substitution(self):
        manager, record_b = self._two_identity_manager()
        manager.quarantine(record_b.credential_id, reason="confirmed bad auth",
                           actor="test")
        self.assertIsNone(manager.select("openrouter", "acct-b"))
        self.assertIsNone(manager.lease_for_target("openrouter", "acct-b"))
        with self.assertRaises(ManagedCredentialUnavailable):
            resolve_credential_binding(
                manager, "openrouter", "acct-b", "env-b", "openrouter",
                allow_passthrough=False,
            )

    def test_expired_identity_binding_fails_closed_without_substitution(self):
        manager, record_b = self._two_identity_manager()
        manager.expire(record_b.credential_id, at=1.0)
        self.assertIsNone(manager.select("openrouter", "acct-b"))
        self.assertIsNone(manager.lease_for_target("openrouter", "acct-b"))
        with self.assertRaises(ManagedCredentialUnavailable):
            resolve_credential_binding(
                manager, "openrouter", "acct-b", "env-b", "openrouter",
                allow_passthrough=False,
            )


class IdentitySnapshotTests(unittest.TestCase):
    def test_client_identity_snapshot_is_secret_free_and_effective(self):
        credential = ClientCredential("ci", SECRET_A)
        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(credential,),
        )
        snapshot = client_identity_snapshot(config)
        blob = json.dumps(snapshot)
        self.assertNotIn(SECRET_A, blob)
        self.assertNotIn("ci", blob)
        self.assertEqual(snapshot["base_config"]["mode"], "authenticated")
        self.assertEqual(
            snapshot["base_config"]["configured_credential_count"], 1)
        self.assertTrue(
            snapshot["base_config"]["independently_authenticated"])

    def test_client_key_store_health_and_active_count_are_separate(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with TemporaryDirectory() as temp:
            path = Path(temp) / "keys.json"
            config = GatewayConfig(
                client_identity_mode="authenticated",
                client_key_store_path=str(path),
            )
            empty = client_identity_snapshot(config)["base_config"]
            self.assertEqual(empty["client_key_store"], {
                "configured": True, "health": "healthy",
                "active_key_count": 0,
            })
            self.assertFalse(empty["independently_authenticated"])

            ClientAPIKeyStore(path).create("muse", ["production"],
                                           ["production"])
            active = client_identity_snapshot(config)["base_config"]
            self.assertEqual(active["configured_credential_count"], 0)
            self.assertEqual(active["client_key_store"]["active_key_count"], 1)
            self.assertTrue(active["independently_authenticated"])

            path.write_text("corrupt", encoding="utf-8")
            unavailable = client_identity_snapshot(config)["base_config"]
            self.assertEqual(unavailable["client_key_store"], {
                "configured": True, "health": "unavailable",
                "active_key_count": None,
            })
            self.assertFalse(unavailable["independently_authenticated"])

    def test_client_identity_snapshot_honors_per_route_override(self):
        base = GatewayConfig(client_identity_mode="cooperative")
        strict = replace(
            base,
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("ci", SECRET_A),),
        )

        class _Controller:
            def __init__(self, config):
                self.config = config

        snapshot = client_identity_snapshot(
            base, {"production": _Controller(strict)})
        self.assertEqual(snapshot["base_config"]["mode"], "cooperative")
        self.assertEqual(
            snapshot["environments"]["production"]["mode"], "authenticated")
        self.assertTrue(
            snapshot["environments"]["production"]
            ["independently_authenticated"])
        self.assertNotIn(SECRET_A, json.dumps(snapshot))


class PreBodyRejectionConnectionTests(unittest.TestCase):
    def _handler(self):
        from gateway.runtime.handler_request import GatewayRequestMixin

        handler = GatewayRequestMixin.__new__(GatewayRequestMixin)
        handler.close_connection = False
        handler.wfile = io.BytesIO()
        handler._headers_sent = []

        def send_response(status, message=None):
            handler._headers_sent.append(("status", status))

        def send_header(name, value):
            handler._headers_sent.append((name, value))

        def end_headers():
            handler._headers_sent.append(("end", True))

        handler.send_response = send_response  # type: ignore[method-assign]
        handler.send_header = send_header  # type: ignore[method-assign]
        handler.end_headers = end_headers  # type: ignore[method-assign]
        return handler

    def _connection_header(self, handler):
        values = dict(
            item for item in handler._headers_sent if len(item) == 2)
        return values.get("Connection", "")

    def test_401_rejection_closes_connection(self):
        handler = self._handler()
        handler._send_client_error(
            401, "gateway_authentication_required", "credential required")
        self.assertTrue(handler.close_connection)
        self.assertEqual(self._connection_header(handler), "close")

    def test_403_rejection_closes_connection(self):
        handler = self._handler()
        handler._send_client_error(403, "gateway_forbidden", "denied")
        self.assertTrue(handler.close_connection)
        self.assertEqual(self._connection_header(handler), "close")

class RejectionMessageTests(unittest.TestCase):
    def _identity_host(self, presented: str):
        from gateway.security.auth import PrincipalResolver
        from gateway.security.identity import RequestIdentity

        credential = ClientCredential("ci", SECRET_A)
        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(credential,),
        )

        class Host(RequestIdentity):
            pass

        host = Host.__new__(Host)
        host.config = config
        host.headers = ({"X-FI-Gateway-Credential": presented}
                        if presented else {})
        host.principal_resolver = PrincipalResolver()
        host.route = type("_Route", (), {"environment": "production"})()
        host._ctl = lambda: type(
            "_Ctl", (), {"config": config})()
        return host

    def test_wrong_credential_401_message_echoes_no_secret(self):
        from gateway.security.auth import AuthenticationFailed

        host = self._identity_host("wrong-guess-secret-value")
        with self.assertRaises(AuthenticationFailed) as ctx:
            host._identify_client()
        self.assertNotIn("wrong-guess-secret-value", str(ctx.exception))
        self.assertNotIn(SECRET_A, str(ctx.exception))

    def test_missing_credential_401_message_echoes_no_secret(self):
        from gateway.security.auth import AuthenticationFailed

        host = self._identity_host("")
        with self.assertRaises(AuthenticationFailed) as ctx:
            host._identify_client()
        self.assertNotIn(SECRET_A, str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
