"""Tests for opt-in direct HTTP connection reuse in provider transport."""
from __future__ import annotations

import http.server
import os
import ssl
import sys
import threading
import time
import unittest
import urllib.error
from unittest.mock import patch
from types import SimpleNamespace

from gateway.providers.base import (
    CanonicalRequest,
    ProviderCredential,
    ProviderRequest,
    ProviderTarget,
    _DIRECT_CONNECTION_POOL,
    pin_transport_policy,
    snapshot_transport_policy_from_env,
    unpin_transport_policy,
)
from gateway.providers.openai_compatible import OpenAICompatibleAdapter
from gateway.providers.freeinference import FreeInferenceAdapter
from gateway.providers.transport_policy import pinned_transport_policy


class _State:
    def __init__(self):
        self.lock = threading.Lock()
        self.connection_count = 0
        self.auth_headers = []
        self.redirects = 0
        self.post_requests = []
        self.server_errors = []
        self.request_paths = []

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
            state.request_paths.append(self.path)
        if self.path == "/redirect":
            with state.lock:
                state.redirects += 1
            self.send_response(302)
            self.send_header("Location", "https://other.example/private")
            self.send_header("Content-Length", "4")
            self.end_headers()
            self.wfile.write(b"nope")
            return
        if self.path == "/slow-headers":
            time.sleep(0.15)
        body = b"ok"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        self.wfile.write(body)
        self.wfile.flush()
        if self.path == "/close-after-response":
            # Simulate an upstream that closes an apparently reusable idle
            # socket after delivering a complete response. The client cannot
            # know whether a later request reached the provider, so it must
            # surface the stale-socket failure without replaying that request.
            self.close_connection = True
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
            self.connection.close()

    def do_POST(self):
        state = self.server.state
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        with state.lock:
            state.post_requests.append((self.path, body))
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        events = (
            b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
            b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
            b'data: [DONE]\n\n'
        )
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(events)))
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        self.wfile.write(events[:9])
        self.wfile.flush()
        self.wfile.write(events[9:41])
        self.wfile.flush()
        self.wfile.write(events[41:])
        self.wfile.flush()


class _Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.state = _State()

    def handle_error(self, _request, _client_address):
        error_type, _error, _traceback = sys.exc_info()
        self.state.server_errors.append(
            error_type.__name__ if error_type is not None else "unknown")


class TestOptInConnectionReuse(unittest.TestCase):
    def setUp(self):
        self.server = _Server()
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.adapter = OpenAICompatibleAdapter()
        self.url = "http://127.0.0.1:%d/models" % self.server.server_port
        self._saved_env = dict(os.environ)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        os.environ.clear()
        os.environ.update(self._saved_env)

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
        os.environ["LOCUS_ALLOW_LOOPBACK_HTTP"] = "1"
        os.environ["LOCUS_UPSTREAM_CONNECTION_REUSE"] = "1" if reuse else "0"
        return pin_transport_policy(snapshot_transport_policy_from_env())

    def _send_fi_stream(self):
        adapter = FreeInferenceAdapter()
        request = adapter.build_request(
            CanonicalRequest(
                endpoint="chat", model="test-model", stream=True,
                payload={
                    "model": "test-model",
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": True,
                },
            ),
            ProviderTarget(
                base_url="http://127.0.0.1:%d" % self.server.server_port,
                provider="freeinference", account="test-account"),
            ProviderCredential(
                secret="test-key", provider="freeinference",
                account="test-account"),
        )
        request = ProviderRequest(
            request.method, request.url, request.headers, request.body,
            connection_scope=("test-account",),
        )
        response = adapter.send(request, timeout=2.0).response
        data = bytearray()
        try:
            while True:
                chunk = response.stream.read(13)
                if not chunk:
                    break
                data.extend(chunk)
        finally:
            response.stream.close()
        return response, bytes(data)

    def test_default_keeps_connection_close_behavior(self):
        token = self._pin(reuse=False)
        try:
            response, body = self._send()
            self.assertEqual(body, b"ok")
            timings = response.transport_timings
            self.assertFalse(timings["connection_reused"])
            self.assertGreaterEqual(timings["connect_setup_ms"], 0)
            self.assertGreaterEqual(timings["request_write_ms"], 0)
            self.assertGreaterEqual(timings["response_headers_wait_ms"], 0)
            self.assertEqual(self._send()[1], b"ok")
        finally:
            unpin_transport_policy(token)
        self.assertEqual(self.server.state.connection_count, 2)

    def test_normal_transport_attributes_response_header_timeout_phase(self):
        token = self._pin(reuse=False)
        request = ProviderRequest(
            method="GET", url=self.url.replace("/models", "/slow-headers"),
            headers={"Authorization": "Bearer test", "Connection": "close"},
            body=b"",
        )
        try:
            with self.assertRaises(urllib.error.URLError) as caught:
                self.adapter.send(request, timeout=0.03)
        finally:
            unpin_transport_policy(token)
        diagnostic = getattr(
            caught.exception, "_gw_transport_diagnostic", {})
        self.assertEqual(diagnostic.get("phase"), "response_headers")
        self.assertEqual(diagnostic.get("category"), "timeout")
        self.assertFalse(diagnostic.get("reused"))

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
            first, body = self._send(authorization="Bearer client-a")
            self.assertEqual(body, b"ok")
            self.assertFalse(first.transport_timings["connection_reused"])
            second, body = self._send(authorization="Bearer client-a")
            self.assertEqual(body, b"ok")
            self.assertTrue(second.transport_timings["connection_reused"])
            self.assertNotIn("connect_setup_ms", second.transport_timings)
            self.assertGreaterEqual(
                second.transport_timings["response_headers_wait_ms"], 0)
        finally:
            unpin_transport_policy(token)
        self.assertEqual(self.server.state.connection_count, 1)

    def test_freeinference_streaming_post_reuses_after_clean_eof(self):
        pool_before = _DIRECT_CONNECTION_POOL.stats()
        os.environ["LOCUS_ALLOW_LOOPBACK_HTTP"] = "1"
        os.environ["LOCUS_UPSTREAM_CONNECTION_REUSE"] = "0"
        os.environ["LOCUS_UPSTREAM_CONNECTION_REUSE_PROVIDERS"] = "freeinference"
        token = pin_transport_policy(snapshot_transport_policy_from_env())
        try:
            first, first_body = self._send_fi_stream()
            second, second_body = self._send_fi_stream()
        finally:
            unpin_transport_policy(token)
        self.assertIn(b"data: [DONE]", first_body)
        self.assertIn(b"data: [DONE]", second_body)
        self.assertFalse(first.transport_timings["connection_reused"])
        self.assertTrue(second.transport_timings["connection_reused"])
        self.assertEqual(self.server.state.connection_count, 1)
        self.assertEqual(len(self.server.state.post_requests), 2)
        pool_after = _DIRECT_CONNECTION_POOL.stats()
        self.assertEqual(
            pool_after["connections_created"]
            - pool_before["connections_created"], 1)
        self.assertEqual(
            pool_after["connections_reused"]
            - pool_before["connections_reused"], 1)
        for path, request_body in self.server.state.post_requests:
            self.assertEqual(path, "/v1/chat/completions")
            self.assertIn(b'"stream":true', request_body)

    def test_provider_scoped_opt_in_does_not_reuse_other_adapters(self):
        os.environ["LOCUS_ALLOW_LOOPBACK_HTTP"] = "1"
        os.environ["LOCUS_UPSTREAM_CONNECTION_REUSE"] = "0"
        os.environ["LOCUS_UPSTREAM_CONNECTION_REUSE_PROVIDERS"] = (
            "freeinference")
        token = pin_transport_policy(snapshot_transport_policy_from_env())
        try:
            first, first_body = self._send(authorization="Bearer scoped-test")
            second, second_body = self._send(
                authorization="Bearer scoped-test")
        finally:
            unpin_transport_policy(token)

        self.assertEqual((first_body, second_body), (b"ok", b"ok"))
        self.assertFalse(first.transport_timings["connection_reused"])
        self.assertFalse(second.transport_timings["connection_reused"])
        self.assertEqual(self.server.state.connection_count, 2)

    def test_cancelled_freeinference_streaming_post_is_not_reused(self):
        pool_before = _DIRECT_CONNECTION_POOL.stats()
        adapter = FreeInferenceAdapter()
        request = adapter.build_request(
            CanonicalRequest(
                endpoint="chat", model="test-model", stream=True,
                payload={"model": "test-model", "messages": [],
                         "stream": True},
            ),
            ProviderTarget(
                base_url="http://127.0.0.1:%d" % self.server.server_port,
                provider="freeinference", account="test-account"),
            ProviderCredential(
                secret="test-key", provider="freeinference",
                account="test-account"),
        )
        request = ProviderRequest(
            request.method, request.url, request.headers, request.body,
            connection_scope=("test-account",),
        )
        token = self._pin(reuse=True)
        try:
            first = adapter.send(request, timeout=2.0).response
            self.assertTrue(first.stream.read(1))
            first.stream.close()
            _second, second_body = self._send_fi_stream()
        finally:
            unpin_transport_policy(token)
        self.assertIn(b"data: [DONE]", second_body)
        self.assertEqual(self.server.state.connection_count, 2)
        self.assertTrue(
            set(self.server.state.server_errors)
            <= {"ConnectionResetError", "BrokenPipeError"},
            self.server.state.server_errors,
        )
        pool_after = _DIRECT_CONNECTION_POOL.stats()
        self.assertGreaterEqual(
            pool_after["connections_discarded"].get(
                "response_closed_before_eof", 0),
            pool_before["connections_discarded"].get(
                "response_closed_before_eof", 0) + 1,
        )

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

    def test_stale_idle_socket_is_not_replayed_and_next_request_recovers(self):
        token = self._pin(reuse=True)
        stale_url = self.url.rsplit("/", 1)[0] + "/close-after-response"
        try:
            response, body = self._send(
                url=stale_url, authorization="Bearer stale-test")
            self.assertEqual(response.status, 200)
            self.assertEqual(body, b"ok")

            with self.assertRaises(urllib.error.URLError):
                self._send(authorization="Bearer stale-test")

            # A later, separate request receives a new socket and succeeds.
            response, body = self._send(
                authorization="Bearer stale-test")
            self.assertEqual(response.status, 200)
            self.assertEqual(body, b"ok")
        finally:
            unpin_transport_policy(token)

        self.assertEqual(
            self.server.state.request_paths,
            ["/close-after-response", "/models"],
        )
        self.assertEqual(self.server.state.connection_count, 2)
        self.assertGreaterEqual(
            _DIRECT_CONNECTION_POOL.stats()["connections_discarded"].get(
                "reused_transport_error", 0), 1)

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
                observed.append((pinned_transport_policy(),
                                 _kwargs.get("adapter_terminal_detection"),
                                 _kwargs.get("retry_total_seconds"),
                                 _kwargs.get("guard_fuse_enabled"),
                                 _kwargs.get("stub_retry_budget")))
                if self.fail:
                    raise RuntimeError("coordinator fault")
                return object()

        handler = SimpleNamespace(config=SimpleNamespace(
            retry_total_seconds=0, fuse_enabled=False,
            stub_retry_budget=0), adapter_terminal_detection=False)

        def run(generation, coordinator):
            state = {"headers_status": 0, "bytes_relayed": 0,
                     "upstream_bytes": 0}
            log_entry = SimpleNamespace()
            return execute_http_lifecycle(
                handler=handler,
                coordinator=coordinator,
                plan=SimpleNamespace(generation=generation),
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
            config=SimpleNamespace(retry_total_seconds=17.0,
                                   fuse_enabled=True, stub_retry_budget=4),
            transport_allow_loopback_plaintext=False,
            transport_allow_insecure_auth=False,
            transport_allow_connection_reuse=True,
            adapter_terminal_detection=True)
        deny = SimpleNamespace(
            config=SimpleNamespace(retry_total_seconds=23.0,
                                   fuse_enabled=False, stub_retry_budget=7),
            transport_allow_loopback_plaintext=False,
            transport_allow_insecure_auth=False,
            transport_allow_connection_reuse=False,
            adapter_terminal_detection=False)
        run(allow, Coordinator())
        self.assertIsNone(pinned_transport_policy())
        run(deny, Coordinator())
        self.assertIsNone(pinned_transport_policy())
        with self.assertRaisesRegex(RuntimeError, "coordinator fault"):
            run(allow, Coordinator(fail=True))
        self.assertIsNone(pinned_transport_policy())
        self.assertEqual(len(observed), 3)
        self.assertTrue(observed[0][0].allow_upstream_connection_reuse)
        self.assertFalse(observed[1][0].allow_upstream_connection_reuse)
        self.assertTrue(observed[2][0].allow_upstream_connection_reuse)
        self.assertTrue(observed[0][1])
        self.assertFalse(observed[1][1])
        self.assertTrue(observed[2][1])
        self.assertEqual(observed[0][2:], (17.0, True, 4))
        self.assertEqual(observed[1][2:], (23.0, False, 7))
        self.assertEqual(observed[2][2:], (17.0, True, 4))

    def test_generation_snapshot_defaults_off_and_reads_explicit_opt_in(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertFalse(snapshot_transport_policy_from_env().allow_upstream_connection_reuse)
            os.environ["LOCUS_UPSTREAM_CONNECTION_REUSE"] = "1"
            self.assertTrue(snapshot_transport_policy_from_env().allow_upstream_connection_reuse)

    def test_provider_scoped_reuse_is_pinned_and_does_not_enable_other_routes(self):
        from gateway.providers.base import _connection_reuse_enabled

        with patch.dict(os.environ, {
                "LOCUS_UPSTREAM_CONNECTION_REUSE": "0",
                "LOCUS_UPSTREAM_CONNECTION_REUSE_PROVIDERS": "FreeInference",
        }, clear=True):
            snapshot = snapshot_transport_policy_from_env()
            self.assertFalse(snapshot.allow_upstream_connection_reuse)
            self.assertEqual(
                snapshot.upstream_connection_reuse_providers,
                ("freeinference",))
            token = pin_transport_policy(snapshot)
            try:
                self.assertTrue(_connection_reuse_enabled("freeinference"))
                self.assertFalse(_connection_reuse_enabled("openrouter"))
                self.assertFalse(_connection_reuse_enabled("meta"))
            finally:
                unpin_transport_policy(token)


if __name__ == "__main__":
    unittest.main()
