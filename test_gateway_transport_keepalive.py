"""Tests for opt-in direct HTTP connection reuse in provider transport."""
from __future__ import annotations

import http.server
import os
import ssl
import threading
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from gateway.providers.base import (
    ProviderRequest,
    _DIRECT_CONNECTION_POOL,
    pin_transport_policy,
    snapshot_transport_policy_from_env,
    unpin_transport_policy,
)
from gateway.providers.openai_compatible import OpenAICompatibleAdapter
from gateway.providers.transport_policy import pinned_transport_policy


class _State:
    def __init__(self):
        self.lock = threading.Lock()
        self.connection_count = 0
        self.auth_headers = []
        self.redirects = 0

    def opened(self):
        with self.lock:
            self.connection_count += 1


class _Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def setup(self):
        super().setup()
        self.server.state.opened()

    def do_GET(self):
        state = self.server.state
        with state.lock:
            state.auth_headers.append(self.headers.get("Authorization", ""))
        if self.path == "/redirect":
            with state.lock:
                state.redirects += 1
            self.send_response(302)
            self.send_header("Location", "https://other.example/private")
            self.send_header("Content-Length", "4")
            self.end_headers()
            self.wfile.write(b"nope")
            return
        body = b"ok"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        self.wfile.write(body)


class _Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.state = _State()


class TestOptInConnectionReuse(unittest.TestCase):
    def setUp(self):
        self.server = _Server()
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.adapter = OpenAICompatibleAdapter()
        self.url = "http://127.0.0.1:%d/models" % self.server.server_port
        self._saved_env = {
            name: os.environ.get(name)
            for name in (
                "FI_GW_ALLOW_LOOPBACK_HTTP",
                "FI_GW_UPSTREAM_CONNECTION_REUSE",
                "HTTP_PROXY",
                "http_proxy",
                "NO_PROXY",
                "no_proxy",
            )
        }

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        for name, value in self._saved_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value

    def _send(self, url=None, authorization="Bearer test",
              connection_scope=()):
        execution = self.adapter.send(ProviderRequest(
            method="GET", url=url or self.url,
            headers={"Authorization": authorization, "Connection": "close"},
            body=b"",
            connection_scope=connection_scope,
        ), timeout=2.0)
        body = execution.response.body
        if execution.response.stream is not None:
            try:
                body = execution.response.stream.read()
            finally:
                execution.response.stream.close()
        return execution.response, body

    def _pin(self, *, reuse):
        os.environ["FI_GW_ALLOW_LOOPBACK_HTTP"] = "1"
        os.environ["FI_GW_UPSTREAM_CONNECTION_REUSE"] = "1" if reuse else "0"
        return pin_transport_policy(snapshot_transport_policy_from_env())

    def test_default_keeps_connection_close_behavior(self):
        token = self._pin(reuse=False)
        try:
            self.assertEqual(self._send()[1], b"ok")
            self.assertEqual(self._send()[1], b"ok")
        finally:
            unpin_transport_policy(token)
        self.assertEqual(self.server.state.connection_count, 2)

    def test_opt_in_keeps_connections_separate_between_credentials(self):
        token = self._pin(reuse=True)
        try:
            self.assertEqual(self._send(authorization="Bearer client-a")[1], b"ok")
            self.assertEqual(self._send(authorization="Bearer client-b")[1], b"ok")
        finally:
            unpin_transport_policy(token)
        self.assertEqual(self.server.state.connection_count, 2)
        self.assertEqual(self.server.state.auth_headers, ["Bearer client-a", "Bearer client-b"])

    def test_opt_in_reuses_connection_for_same_credential(self):
        token = self._pin(reuse=True)
        try:
            self.assertEqual(self._send(authorization="Bearer client-a")[1], b"ok")
            self.assertEqual(self._send(authorization="Bearer client-a")[1], b"ok")
        finally:
            unpin_transport_policy(token)
        self.assertEqual(self.server.state.connection_count, 1)

    def test_opt_in_keeps_same_key_accounts_on_separate_connections(self):
        token = self._pin(reuse=True)
        try:
            self.assertEqual(self._send(
                authorization="Bearer shared-key",
                connection_scope=("openrouter", "jev"))[1], b"ok")
            self.assertEqual(self._send(
                authorization="Bearer shared-key",
                connection_scope=("openrouter", "general"))[1], b"ok")
        finally:
            unpin_transport_policy(token)
        self.assertEqual(self.server.state.connection_count, 2)

    def test_partial_read_discards_socket(self):
        token = self._pin(reuse=True)
        try:
            first = self.adapter.send(ProviderRequest(
                "GET", self.url, {"Connection": "close"}, b""), timeout=2.0)
            self.assertEqual(first.response.stream.read(1), b"o")
            first.response.stream.close()
            _response, body = self._send()
            self.assertEqual(body, b"ok")
        finally:
            unpin_transport_policy(token)
        self.assertEqual(self.server.state.connection_count, 2)

    def test_redirect_is_not_followed_or_exposed_and_socket_is_discarded(self):
        token = self._pin(reuse=True)
        try:
            redirect, body = self._send(url=self.url.rsplit("/", 1)[0] + "/redirect")
            self.assertEqual(redirect.status, 302)
            self.assertEqual(body, b"")
            self.assertNotIn("location", redirect.headers)
            self._send()
        finally:
            unpin_transport_policy(token)
        self.assertEqual(self.server.state.redirects, 1)
        self.assertEqual(self.server.state.connection_count, 2)

    def test_proxy_environment_is_ignored(self):
        token = self._pin(reuse=True)
        os.environ["HTTP_PROXY"] = "http://127.0.0.1:1"
        os.environ["http_proxy"] = "http://127.0.0.1:1"
        os.environ["NO_PROXY"] = ""
        os.environ["no_proxy"] = ""
        try:
            self.assertEqual(self._send()[1], b"ok")
        finally:
            unpin_transport_policy(token)

    def test_tls_pool_uses_verified_default_context(self):
        connection = _DIRECT_CONNECTION_POOL._new_connection(
            ("https", "localhost", 443), 2.0)
        context = connection._context
        self.assertTrue(context.check_hostname)
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        connection.close()


class TestHTTPTransportPolicyRequestScope(unittest.TestCase):
    def test_consecutive_http_lifecycles_repin_and_unpin_policy(self):
        from gateway.runtime.http_execution import execute_http_lifecycle

        observed = []

        class Coordinator:
            def __init__(self, fail=False):
                self.fail = fail

            def execute_logical_request(self, *_args, **_kwargs):
                observed.append(pinned_transport_policy())
                if self.fail:
                    raise RuntimeError("coordinator fault")
                return object()

        handler = SimpleNamespace(config=SimpleNamespace(
            retry_total_seconds=0, fuse_enabled=False,
            stub_retry_budget=0))

        def run(generation, coordinator):
            state = {"headers_status": 0, "bytes_relayed": 0,
                     "upstream_bytes": 0}
            log_entry = SimpleNamespace()
            return execute_http_lifecycle(
                handler=handler,
                coordinator=coordinator,
                plan=object(),
                generation=generation,
                resources=object(),
                request=object(),
                credential=object(),
                adapter=object(),
                target=SimpleNamespace(account="a"),
                base_url="https://upstream.example",
                target_provider="test",
                reservation=None,
                budget_ownership=None,
                credential_id="credential",
                credential_version="1",
                max_attempts=1,
                timeout=1.0,
                cancel_check=lambda: False,
                execute=lambda **_kwargs: None,
                retry_wait=lambda *_args, **_kwargs: None,
                deliver=lambda **_kwargs: None,
                admission=None,
                log_entry=log_entry,
                state=state,
                idempotent=False,
                downstream_may_emit_status=lambda _state: False,
            )

        allow = SimpleNamespace(
            transport_allow_loopback_plaintext=False,
            transport_allow_insecure_auth=False,
            transport_allow_connection_reuse=True)
        deny = SimpleNamespace(
            transport_allow_loopback_plaintext=False,
            transport_allow_insecure_auth=False,
            transport_allow_connection_reuse=False)
        run(allow, Coordinator())
        self.assertIsNone(pinned_transport_policy())
        run(deny, Coordinator())
        self.assertIsNone(pinned_transport_policy())
        with self.assertRaisesRegex(RuntimeError, "coordinator fault"):
            run(allow, Coordinator(fail=True))
        self.assertIsNone(pinned_transport_policy())
        self.assertEqual(len(observed), 3)
        self.assertTrue(observed[0].allow_upstream_connection_reuse)
        self.assertFalse(observed[1].allow_upstream_connection_reuse)
        self.assertTrue(observed[2].allow_upstream_connection_reuse)

    def test_generation_snapshot_defaults_off_and_reads_explicit_opt_in(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("FI_GW_UPSTREAM_CONNECTION_REUSE", None)
            self.assertFalse(snapshot_transport_policy_from_env().allow_upstream_connection_reuse)
            os.environ["FI_GW_UPSTREAM_CONNECTION_REUSE"] = "1"
            self.assertTrue(snapshot_transport_policy_from_env().allow_upstream_connection_reuse)


if __name__ == "__main__":
    unittest.main()
