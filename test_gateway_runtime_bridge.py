"""Bridge parity: forward_via_adapter vs legacy _forward, same upstream.

No monolith edits: both paths are exercised through existing entry
points. A test adapter (allow_http) proves the bridge machinery matches
legacy byte-for-byte; the FI adapter is pinned at the build_request
level (URL join, auth, sanitized client-header merge). FI refuses
plain-http upstreams, so the bridge correctly declines those (None).
"""

import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace

import fi_gateway
from gateway.config import GatewayConfig
from gateway.providers.base import (
    AuthScheme,
    CanonicalRequest,
    ProviderAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderTarget,
    ProviderUsage,
    StreamEvent,
    StreamEventKind,
    TranslationMode,
    TransportPolicy,
)
from gateway.providers.execution import forward_via_adapter


class Upstream(BaseHTTPRequestHandler):
    hits = 0
    last_headers = {}
    last_body = b""

    def _record(self):
        type(self).hits += 1
        type(self).last_headers = dict(self.headers)
        length = int(self.headers.get("Content-Length") or 0)
        type(self).last_body = self.rfile.read(length) if length else b""

    def do_POST(self):  # noqa: N802 - handler protocol
        self._record()
        mode = self.path.rsplit("/", 1)[-1]
        if mode == "ok":
            body = b'{"ok": true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif mode == "error":
            body = b'{"error": "boom"}'
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif mode == "auth":
            body = b'{"error": "bad key"}'
            self.send_response(401)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif mode == "redirect":
            self.send_response(302)
            self.send_header("Location", "/v1/chat/elsewhere")
            self.send_header("Content-Length", "0")
            self.end_headers()

    def log_message(self, *args):
        pass


class EchoAdapter(ProviderAdapter):
    """Test adapter: native passthrough, http allowed for stubs."""
    name = "echo-probe"

    def capabilities(self):
        return ProviderCapabilities(
            provider="echo-probe",
            protocol_family="openai-compatible",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(),
        )

    def build_request(self, request, target, credential):
        from gateway.providers.base import sanitize_client_headers
        headers = sanitize_client_headers(request.client_headers)
        headers["Authorization"] = "Bearer " + credential.secret
        headers["Content-Type"] = "application/json"
        return ProviderRequest(
            url=target.base_url,
            method="POST",
            headers=headers,
            body=json.dumps(request.payload).encode("utf-8"),
        )

    def classify_error(self, response):
        if response.status == 200:
            return None
        return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                             message="echo: %d" % response.status,
                             status=response.status)

    def parse_usage(self, response, *, request=None, request_body=b""):
        return ProviderUsage()

    def interpret_stream(self, chunks):
        yield StreamEvent(kind=StreamEventKind.TERMINAL, terminal_kind="x")

    def transport_policy(self):
        return TransportPolicy(allow_http=True)


def _normalize_kwargs(handler):
    config = handler.config
    return {
        "max_body_size": config.max_body_size,
        "stream_overall_timeout": config.stream_overall_timeout,
        "upstream_timeout": config.upstream_timeout,
        "first_byte_timeout": config.first_byte_timeout,
        "read_idle_timeout": config.read_idle_timeout,
        "client_timeout": config.client_timeout,
        "sse_read_size": config.sse_read_size,
        "max_sse_event_size": config.max_sse_event_size,
        "disconnect_check": handler._client_is_disconnected,
    }


def _handler(upstream_root):
    handler = fi_gateway.GatewayHandler.__new__(fi_gateway.GatewayHandler)
    handler.active_route = SimpleNamespace(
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
    handler.provider_adapter = EchoAdapter()
    return handler


class BridgeParityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        Upstream.hits = 0
        Upstream.last_headers = {}
        Upstream.last_body = b""

    def _url(self, mode):
        port = self.server.server_address[1]
        return "http://127.0.0.1:%d/v1/chat/%s" % (port, mode)

    def _legacy(self, mode, body=b'{"model": "m"}'):
        handler = _handler(self._url("placeholder"))
        handler.active_route = SimpleNamespace(
            upstream_root=self._url(mode), forwarded_path="",
            environment="primary")
        handler.path = ""
        status, headers, chunks, error = handler._forward(
            "POST", body, "upstream-secret-001")
        out = list(chunks)
        try:
            if hasattr(chunks, "close"):
                chunks.close()
        except Exception:
            pass
        return status, headers, b"".join(out), error

    def _bridged(self, mode, body=b'{"model": "m"}', secret="k1"):
        handler = _handler(self._url("placeholder"))
        handler.active_route = SimpleNamespace(
            upstream_root=self._url(mode), forwarded_path="",
            environment="primary")
        handler.path = ""
        routed = forward_via_adapter(
            adapter=handler._route_adapter(),
            base_url=self._url(mode),
            raw_path="/v1/chat/completions",
            method="POST",
            body=body,
            model="m",
            stream_requested=False,
            client_headers={"Content-Type": "application/json"},
            credential_secret=secret,
            timeout=10.0,
            normalize_kwargs=_normalize_kwargs(handler),
        )
        assert routed is not None, "bridge declined a mappable request"
        status, headers, chunks, error, phase, _diag = routed
        out = list(chunks)
        try:
            if hasattr(chunks, "close"):
                chunks.close()
        except Exception:
            pass
        return status, headers, b"".join(out), error, phase

    def test_buffered_ok_matches_legacy(self):
        legacy = self._legacy("ok")
        Upstream.hits = 0
        bridged = self._bridged("ok")
        self.assertEqual(bridged[0], legacy[0])
        self.assertEqual(bridged[1], legacy[1])
        self.assertEqual(bridged[2], legacy[2])
        self.assertEqual(bridged[3], legacy[3])
        self.assertEqual(Upstream.hits, 1)
        self.assertEqual(Upstream.last_headers.get("Authorization"),
                         "Bearer " + "k1")

    def test_error_500_matches_legacy(self):
        self.assertEqual(self._bridged("error")[:4], self._legacy("error"))

    def test_auth_401_matches_legacy(self):
        self.assertEqual(self._bridged("auth")[:4], self._legacy("auth"))

    def test_redirect_matches_legacy(self):
        legacy = self._legacy("redirect")
        bridged = self._bridged("redirect")
        self.assertEqual(bridged[0], legacy[0])
        self.assertEqual(bridged[3], "upstream_redirect_rejected")
        self.assertEqual(legacy[3], "upstream_redirect_rejected")

    def test_refused_connection_proves_not_sent(self):
        routed = forward_via_adapter(
            adapter=EchoAdapter(),
            base_url="http://127.0.0.1:1/v1/chat",
            raw_path="/v1/chat/completions",
            method="POST",
            body=b'{"model": "m"}',
            credential_secret="k1",
            timeout=5.0,
            normalize_kwargs={},
        )
        self.assertIsNotNone(routed)
        status, _h, chunks, _e, phase, _d = routed
        list(chunks)
        self.assertEqual(status, 0)
        self.assertEqual(phase, "not_sent")

    def test_unmappable_path_declines(self):
        self.assertIsNone(forward_via_adapter(
            adapter=EchoAdapter(), base_url="http://127.0.0.1:9/x",
            raw_path="/v1/embeddings", method="POST",
            body=b'{"model": "m"}', credential_secret="k1",
            timeout=5.0, normalize_kwargs={}))

    def test_empty_payload_declines(self):
        self.assertIsNone(forward_via_adapter(
            adapter=EchoAdapter(), base_url="http://127.0.0.1:9/x",
            raw_path="/v1/chat/completions", method="POST", body=b"{}",
            credential_secret="k1", timeout=5.0, normalize_kwargs={}))

    def test_fi_build_request_merges_sanitized_headers(self):
        from gateway.providers.freeinference import FreeInferenceAdapter
        adapter = FreeInferenceAdapter()
        req = adapter.build_request(
            CanonicalRequest(
                endpoint="chat", model="m", payload={"model": "m"},
                client_headers={
                    "anthropic-version": "2023-06-01",
                    "x-fi-gateway-credential": "smuggle",
                    "authorization": "Bearer " + "client-key",
                    "cookie": "sess=1",
                }),
            ProviderTarget(base_url="https://fi.example/v1"),
            ProviderCredential(secret="managed-1"),
        )
        self.assertTrue(req.url.endswith("/v1/chat/completions"))
        self.assertEqual(req.headers["Authorization"], "Bearer managed-1")
        self.assertEqual(req.headers["anthropic-version"], "2023-06-01")
        self.assertNotIn("x-fi-gateway-credential", req.headers)
        self.assertNotIn("cookie", req.headers)
        # Managed credential wins over any client credential header.
        self.assertNotIn("client-key", json.dumps(req.headers))

    def test_fi_policy_refuses_plain_http(self):
        from gateway.providers.freeinference import FreeInferenceAdapter
        self.assertIsNone(forward_via_adapter(
            adapter=FreeInferenceAdapter(),
            base_url="http://127.0.0.1:9/v1",
            raw_path="/v1/chat/completions", method="POST",
            body=b'{"model": "m"}', credential_secret="k1",
            timeout=5.0, normalize_kwargs={}))


if __name__ == "__main__":
    unittest.main()
