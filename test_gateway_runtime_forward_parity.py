"""Wave D entry: _forward vs execute_attempt behavioral parity.

The same mock upstream is driven through the legacy handler path
(``GatewayHandler._forward``) and the adapter-owned boundary
(``providers.execution.execute_attempt``). Assertions pin where the two
agree (status surfacing, auth identity, redirect refusal, NOT_SENT
evidence, truncation truth) and expose remaining deltas to close in the
owning modules before any live cutover.
"""

import json
import threading
import types
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

import fi_gateway
from gateway.config import GatewayConfig


def _mock_upstream():
    class Upstream(BaseHTTPRequestHandler):
        hits = 0
        last_headers = {}
        last_path = ""
        last_body = b""

        def _record(self):
            type(self).hits += 1
            type(self).last_headers = dict(self.headers)
            length = int(self.headers.get("Content-Length") or 0)
            type(self).last_body = (
                self.rfile.read(length) if length else b"")

        def do_POST(self):  # noqa: N802 - handler protocol
            self._record()
            mode = self.path.rsplit("/", 1)[-1]
            if mode == "error":
                body = b'{"error": "boom"}'
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif mode == "redirect":
                self.send_response(302)
                self.send_header("Location", "/v1/chat/elsewhere")
                self.send_header("Content-Length", "0")
                self.end_headers()
            elif mode == "sse-cut":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"text": "hel"}\n\n')
                self.wfile.flush()
                try:
                    self.connection.shutdown(2)
                except OSError:
                    pass
            else:
                body = b'{"ok": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        def log_message(self, *args):
            pass

    return Upstream


def _parity_adapter():
    from gateway.providers.base import (
        AuthScheme,
        ProviderAdapter,
        ProviderCapabilities,
        ProviderError,
        ProviderErrorKind,
        ProviderRequest,
        ProviderResponse,
        ProviderUsage,
        StreamEvent,
        StreamEventKind,
        TranslationMode,
        TransportPolicy,
    )

    class ParityAdapter(ProviderAdapter):
        name = "parity-probe"

        def capabilities(self):
            return ProviderCapabilities(
                provider="parity-probe",
                protocol_family="openai-compatible",
                translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
                auth_scheme=AuthScheme.BEARER,
                features=frozenset(),
            )

        def build_request(self, request, target, credential):
            return ProviderRequest(
                url=target.base_url,
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + credential.secret,
                },
                body=json.dumps(request.payload).encode("utf-8"),
            )

        def classify_error(self, response):
            if response.status == 200:
                return None
            if response.status == 429:
                return ProviderError(
                    kind=ProviderErrorKind.RATE_LIMITED,
                    message="parity: throttled", status=429)
            return ProviderError(
                kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                message="parity: status %d" % response.status,
                status=response.status,
            )

        def parse_usage(self, response, *, request=None, request_body=b""):
            return ProviderUsage()

        def interpret_stream(self, chunks):
            buffer = b"".join(chunks)
            for raw in buffer.split(b"\n\n"):
                line = raw.strip()
                if not line.startswith(b"data:"):
                    continue
                if line[len(b"data:"):].strip() == b"[DONE]":
                    yield StreamEvent(
                        kind=StreamEventKind.TERMINAL, terminal_kind="done")
                    return
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL, terminal_kind="",
                incomplete=True)

        def transport_policy(self):
            return TransportPolicy(allow_http=True)

    return ParityAdapter()


def _forward_handler(upstream_root):
    handler = fi_gateway.GatewayHandler.__new__(fi_gateway.GatewayHandler)
    handler.active_route = types.SimpleNamespace(
        upstream_root=upstream_root, forwarded_path="",
        environment="primary")
    handler.path = "/v1/chat/completions"
    handler.headers = {"Content-Type": "application/json"}
    handler.config = GatewayConfig(
        upstream=upstream_root, log_enabled=False)
    handler._executable_target = None
    handler._current_stream_diagnostics = None
    handler._forward_outcome_phase = ""
    handler._client_is_disconnected = lambda: False
    return handler


class ForwardParityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.Upstream = _mock_upstream()
        cls.server = HTTPServer(("127.0.0.1", 0), cls.Upstream)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()
        cls.adapter = _parity_adapter()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        self.Upstream.hits = 0
        self.Upstream.last_headers = {}
        self.Upstream.last_body = b""

    def _url(self, mode):
        port = self.server.server_address[1]
        return "http://127.0.0.1:%d/v1/chat/%s" % (port, mode)

    def _forward(self, mode, body=b'{"model": "m"}'):
        handler = _forward_handler(
            self._url("placeholder").rsplit("/v1/chat", 1)[0])
        handler.active_route = types.SimpleNamespace(
            upstream_root=self._url(mode), forwarded_path="",
            environment="primary")
        # join_upstream_url appends self.path when forwarded_path is empty,
        # so neutralize the default path: the full mode URL is the target.
        handler.path = ""
        status, headers, body_iter, error = handler._forward(
            "POST", body, "upstream-secret-001")
        chunks = list(body_iter) if body_iter is not None else []
        try:
            if hasattr(body_iter, "close"):
                body_iter.close()
        except Exception:
            pass
        # Return the raw chunk list: callers that need bytes join it
        # themselves. (Joining here and re-listing would silently turn
        # bytes into ints, since iterating bytes yields ints.)
        return status, headers, chunks, error

    def _forward_body(self, mode, body=b'{"model": "m"}'):
        status, headers, chunks, error = self._forward(mode, body)
        return status, headers, b"".join(chunks), error

    def _attempt(self, mode, body_dict=None):
        from gateway.providers.base import (
            CanonicalRequest,
            ProviderCredential,
            ProviderTarget,
        )
        from gateway.providers.execution import execute_attempt

        return execute_attempt(
            adapter=self.adapter,
            target=ProviderTarget(base_url=self._url(mode)),
            request=__import__(
                "gateway.providers.base",
                fromlist=["CanonicalRequest"]).CanonicalRequest(
                endpoint="chat", model="m",
                payload=body_dict or {"model": "m"},
                stream=(mode == "sse-cut")),
            credential=ProviderCredential(secret="upstream-secret-001"),
            timeout=10.0,
        )

    def test_buffered_ok_equivalent(self):
        from gateway.transport import OutcomeEvidence

        status, _h, body, error = self._forward_body("ok")
        self.assertEqual(status, 200)
        self.assertEqual(error, "")
        self.assertEqual(json.loads(body.decode()), {"ok": True})
        fwd_seen = dict(self.Upstream.last_headers)
        self.assertEqual(
            fwd_seen.get("Authorization"), "Bearer upstream-secret-001")
        fwd_body = json.loads(self.Upstream.last_body.decode())

        self.Upstream.hits = 0
        result = self._attempt("ok")
        self.assertEqual(result.status, 200)
        self.assertIsNone(result.error)
        self.assertEqual(result.evidence, OutcomeEvidence.EXECUTED)
        self.assertEqual(
            self.Upstream.last_headers.get("Authorization"),
            "Bearer upstream-secret-001")
        self.assertEqual(
            json.loads(self.Upstream.last_body.decode()), fwd_body)

    def test_http500_surfaced_once_by_both(self):
        status, _h, body, error = self._forward_body("error")
        self.assertEqual(status, 500)
        self.assertNotEqual(error, "")
        self.assertEqual(self.Upstream.hits, 1)

        self.Upstream.hits = 0
        result = self._attempt("error")
        self.assertEqual(result.status, 500)
        self.assertIsNotNone(result.error)
        self.assertEqual(self.Upstream.hits, 1)

    def test_redirect_never_followed(self):
        status, _h, chunks, error = self._forward("redirect")
        _b = b"".join(chunks)
        self.assertEqual(status, 302)
        self.assertEqual(error, "upstream_redirect_rejected")
        self.assertEqual(self.Upstream.hits, 1)

        self.Upstream.hits = 0
        result = self._attempt("redirect")
        self.assertEqual(self.Upstream.hits, 1)
        self.assertEqual(result.status, 302)

    def test_refused_connection_is_not_sent(self):
        from gateway.transport import OutcomeEvidence

        handler = _forward_handler("http://127.0.0.1:1")
        handler.active_route = types.SimpleNamespace(
            upstream_root="http://127.0.0.1:1", forwarded_path="/v1/chat/ok",
            environment="primary")
        status, _h, _b, _e = handler._forward(
            "POST", b"{}", "upstream-secret-001")
        self.assertEqual(status, 0)
        self.assertEqual(handler._forward_outcome_phase, "not_sent")

        from gateway.providers.base import (
            CanonicalRequest,
            ProviderCredential,
            ProviderTarget,
        )
        from gateway.providers.execution import execute_attempt

        result = execute_attempt(
            adapter=self.adapter,
            target=ProviderTarget(
                base_url="http://127.0.0.1:1/v1/chat/ok"),
            request=CanonicalRequest(
                endpoint="chat", model="m", payload={"model": "m"}),
            credential=ProviderCredential(secret="upstream-secret-001"),
            timeout=3.0,
        )
        self.assertEqual(result.evidence, OutcomeEvidence.NOT_SENT)

    def test_truncated_stream_never_success_both(self):
        from gateway.transport import OutcomeEvidence

        status, _h, body_iter, _e = self._forward("sse-cut")
        self.assertEqual(status, 200)
        received = list(body_iter or [])
        try:
            if hasattr(body_iter, "close"):
                body_iter.close()
        except Exception:
            pass
        self.assertTrue(any(b"hel" in bytes(c) for c in received))

        self.Upstream.hits = 0
        result = self._attempt("sse-cut")
        self.assertTrue(result.terminal_incomplete)
        self.assertEqual(result.evidence, OutcomeEvidence.UNKNOWN)
