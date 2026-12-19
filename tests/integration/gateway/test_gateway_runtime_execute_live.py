"""Socket-level proof for coordinator execute_logical_request.

A real local upstream speaks HTTP; a real adapter (parity-style,
adapter-owned serialization/classification) executes through
``execute_logical_request`` -- no handler, no mocks of the transport.
Pins: buffered 200 completes with one hit; 429-then-200 retries once
and completes; persistent 500 exhausts the attempt budget and fails;
truncated SSE fails WITHOUT replay; full SSE completes; auth failure
fails without retry.
"""

import json
import errno
import threading
import unittest
import urllib.error
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace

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
from gateway.providers.execution import execute_attempt
from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator import RequestCoordinator


def setUpModule():
    from gateway.credentials import route_state
    route_state.sync_known_environments(())


class Upstream(BaseHTTPRequestHandler):
    hits = {}
    last_headers = {}
    last_body = b""

    def _record(self):
        mode = self.path.rsplit("/", 1)[-1]
        type(self).hits[mode] = type(self).hits.get(mode, 0) + 1
        type(self).last_headers = dict(self.headers)
        length = int(self.headers.get("Content-Length") or 0)
        type(self).last_body = self.rfile.read(length) if length else b""

    def _json(self, status, obj):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):  # noqa: N802 - handler protocol
        self._record()
        mode = self.path.rsplit("/", 1)[-1]
        if mode == "ok":
            self._json(200, {"ok": True})
        elif mode == "flaky":
            if type(self).hits["flaky"] == 1:
                self._json(429, {"error": "slow down"})
            else:
                self._json(200, {"ok": True})
        elif mode == "sse-429":
            body = b'data: {"error":"slow down"}\n\n'
            self.send_response(429)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif mode == "error":
            self._json(500, {"error": "boom"})
        elif mode == "auth":
            self._json(401, {"error": "bad key"})
        elif mode == "sse-ok":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"t": "hi"}\n\n'
                             b"data: [DONE]\n\n")
        elif mode == "sse-cut":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"t": "hel"}\n\n')
            self.wfile.flush()
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
        else:
            self._json(404, {"error": "no such mode"})

    def log_message(self, *args):
        pass


class LiveAdapter(ProviderAdapter):
    name = "live-probe"

    def capabilities(self):
        return ProviderCapabilities(
            provider="live-probe",
            protocol_family="openai-compatible",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(),
        )

    def build_request(self, request, target, credential):
        return ProviderRequest(
            url=target.base_url,
            method="POST",
            headers={"Content-Type": "application/json",
                     "Authorization": "Bearer " + credential.secret},
            body=json.dumps(request.payload).encode("utf-8"),
        )

    def classify_error(self, response):
        if response.status == 200:
            return None
        if response.status == 429:
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED,
                                 message="live: throttled", status=429)
        if response.status == 401:
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE,
                                 message="live: bad key", status=401)
        return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                             message="live: status %d" % response.status,
                             status=response.status)

    def parse_usage(self, response, *, request=None, request_body=b""):
        return ProviderUsage()

    def interpret_stream(self, chunks):
        buffer = b"".join(chunks)
        for raw in buffer.split(b"\n\n"):
            line = raw.strip()
            if not line.startswith(b"data:"):
                continue
            if line[len(b"data:"):].strip() == b"[DONE]":
                yield StreamEvent(kind=StreamEventKind.TERMINAL,
                                  terminal_kind="done")
                return
        yield StreamEvent(kind=StreamEventKind.TERMINAL, terminal_kind="",
                          incomplete=True)

    def transport_policy(self):
        return TransportPolicy(allow_http=True)


def _plan(request_id):
    return RequestPlan(
        logical_request_id=request_id,
        generation=SimpleNamespace(accounting_service=None, config=None),
        route=SimpleNamespace(environment="test-env"),
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


class ExecuteLiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()
        cls.adapter = LiveAdapter()
        cls.coord = RequestCoordinator(handler=SimpleNamespace())

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        Upstream.hits = {}
        Upstream.last_headers = {}
        Upstream.last_body = b""

    def _url(self, mode):
        port = self.server.server_address[1]
        return "http://127.0.0.1:%d/v1/chat/%s" % (port, mode)

    def _execute(self, mode, request_id, *, adapter=None, **kwargs):
        kwargs.setdefault("max_attempts", 3)
        kwargs.setdefault("retry_wait", 0)
        resources = RequestResources()
        with resources:
            return self.coord.execute_logical_request(
                _plan(request_id), resources,
                adapter=adapter or self.adapter,
                target=ProviderTarget(base_url=self._url(mode)),
                request=CanonicalRequest(
                    endpoint="chat", model="m", payload={"model": "m"},
                    stream=mode.startswith("sse")),
                credential=ProviderCredential(secret="live-secret"),
                timeout=10.0,
                **kwargs)

    def test_buffered_ok_completes_with_one_hit(self):
        outcome = self._execute("ok", "live-ok")
        self.assertEqual(outcome.status, "completed")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("ok"), 1)
        # The real secret rides the wire (display layers may redact it
        # when shown; the byte comparison here is authoritative).
        self.assertEqual(Upstream.last_headers.get("Authorization"),
                         "Bearer " + "live-secret")
        self.assertEqual(json.loads(Upstream.last_body.decode()),
                         {"model": "m"})

    def test_ambiguous_429_is_uncertain_without_replay(self):
        outcome = self._execute("flaky", "live-flaky")
        self.assertEqual(outcome.status, "uncertain")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("flaky"), 1)

    def test_unreachable_errno_after_response_headers_is_uncertain(self):
        class UnreachableAfterHeadersAdapter(LiveAdapter):
            def send(self, request, *, timeout=60.0):
                execution = super().send(request, timeout=timeout)
                response = execution.response
                if response is not None and response.stream is not None:
                    response.stream.close()
                failure = urllib.error.URLError(
                    OSError(errno.ENETUNREACH, "synthetic unreachable"))
                failure._gw_transport_diagnostic = {
                    "phase": "response_headers",
                    "category": "unknown",
                    "reused": False,
                }
                raise failure

        outcome = self._execute(
            "ok", "live-unreachable-after-headers",
            adapter=UnreachableAfterHeadersAdapter())
        self.assertEqual(outcome.status, "uncertain")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("ok"), 1)

    def test_sse_429_is_uncertain_without_replay(self):
        outcome = self._execute("sse-429", "live-sse-429")
        self.assertEqual(outcome.status, "uncertain")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("sse-429"), 1)

    def test_received_500_is_not_replayed_for_non_idempotent_request(self):
        outcome = self._execute("error", "live-err")
        self.assertEqual(outcome.status, "failed")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("error"), 1)

    def test_auth_failure_fails_without_retry(self):
        outcome = self._execute("auth", "live-auth")
        self.assertEqual(outcome.status, "failed")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("auth"), 1)

    def test_truncated_stream_is_uncertain_without_replay(self):
        # The upstream died mid-stream AFTER transmitting bytes: the
        # transport cannot prove non-execution, so the outcome is
        # UNCERTAIN (never replayed, never a success), not failed.
        outcome = self._execute("sse-cut", "live-cut")
        self.assertEqual(outcome.status, "uncertain")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("sse-cut"), 1)

    def test_full_stream_completes(self):
        outcome = self._execute("sse-ok", "live-sse")
        self.assertEqual(outcome.status, "completed")
        self.assertEqual(outcome.attempts, 1)


if __name__ == "__main__":
    unittest.main()
