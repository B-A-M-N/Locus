"""Track C: compound streaming/retry correctness through the real path.

Integration evidence through ``execute_logical_request`` against a
synthetic loopback upstream (no mocks of the transport): every scenario
asserts exactly one terminal disposition, every attempt accounted
(``attempts == len(attempt_ids) == upstream hits`` for single-attempt
cases), and no retry of uncertain or committed work:

* truncated SSE mid-stream: ``uncertain``, one hit, never replayed;
* full SSE: ``completed``, one hit;
* 503-then-200 with idempotent semantics + provider retry support:
  ``completed`` with exactly two hits (one retry, then terminal);
* persistent 500 with idempotent semantics: ``failed`` with exactly
  ``max_attempts`` hits (budget respected, then terminal);
* cancel-during-backoff: ``cancelled`` with one hit and a prompt return;
* commit-vs-retry: a downstream-committed failure is never replayed.
"""

from __future__ import annotations

import json
import threading
import time
import unittest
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
from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator import RequestCoordinator


def setUpModule():
    from gateway.credentials import route_state
    route_state.sync_known_environments(())


class Upstream(BaseHTTPRequestHandler):
    hits = {}

    def _record(self):
        mode = self.path.rsplit("/", 1)[-1]
        type(self).hits[mode] = type(self).hits.get(mode, 0) + 1
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)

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
        elif mode == "flaky503":
            if type(self).hits["flaky503"] == 1:
                self._json(503, {"error": "overloaded"})
            else:
                self._json(200, {"ok": True})
        elif mode == "always500":
            self._json(500, {"error": "boom"})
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


class LoopAdapter(ProviderAdapter):
    name = "compound-probe"
    supports_retry = True

    def capabilities(self):
        return ProviderCapabilities(
            provider="compound-probe",
            protocol_family="openai-compatible",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(),
        )

    def build_request(self, request, target, credential):
        return ProviderRequest(
            url=target.base_url,
            method="POST",
            headers={"Content-Type": "application/json"},
            body=json.dumps(request.payload).encode("utf-8"),
        )

    def classify_error(self, response):
        if response.status == 200:
            return None
        if response.status == 429:
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED,
                                 message="throttled", status=429)
        return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                             message="status %d" % response.status,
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


class CompoundStreamingRetryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()
        cls.coord = RequestCoordinator(handler=SimpleNamespace())
        cls.adapter = LoopAdapter()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        Upstream.hits = {}

    def _url(self, mode):
        port = self.server.server_address[1]
        return "http://127.0.0.1:%d/v1/chat/%s" % (port, mode)

    def _execute(self, mode, request_id, **kwargs):
        kwargs.setdefault("max_attempts", 3)
        kwargs.setdefault("retry_wait", 0)
        resources = RequestResources()
        with resources:
            return self.coord.execute_logical_request(
                _plan(request_id), resources,
                adapter=self.adapter,
                target=ProviderTarget(base_url=self._url(mode)),
                request=CanonicalRequest(
                    endpoint="chat", model="m", payload={"model": "m"},
                    stream=mode.startswith("sse")),
                credential=ProviderCredential(secret="s"),
                timeout=10.0,
                **kwargs)

    def test_truncated_sse_is_uncertain_with_one_hit(self):
        outcome = self._execute("sse-cut", "compound-cut")
        self.assertEqual(outcome.status, "uncertain")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(len(outcome.attempt_ids), 1)
        self.assertEqual(Upstream.hits.get("sse-cut"), 1)
        self.assertTrue(outcome.reason)

    def test_full_sse_completes_with_one_hit(self):
        outcome = self._execute("sse-ok", "compound-sse")
        self.assertEqual(outcome.status, "completed")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("sse-ok"), 1)

    def test_retryable_503_then_200_completes_with_two_hits(self):
        outcome = self._execute(
            "flaky503", "compound-flaky",
            idempotent=True, provider_supports_retry=True)
        self.assertEqual(outcome.status, "completed")
        self.assertEqual(outcome.attempts, 2)
        self.assertEqual(len(outcome.attempt_ids), 2)
        self.assertEqual(len(set(outcome.attempt_ids)), 2)
        self.assertEqual(Upstream.hits.get("flaky503"), 2)

    def test_persistent_500_respects_attempt_budget_then_fails(self):
        outcome = self._execute(
            "always500", "compound-500",
            idempotent=True, provider_supports_retry=True,
            max_attempts=3)
        self.assertEqual(outcome.status, "failed")
        self.assertEqual(outcome.attempts, 3)
        self.assertEqual(len(outcome.attempt_ids), 3)
        self.assertEqual(Upstream.hits.get("always500"), 3)

    def test_cancel_during_backoff_with_one_hit(self):
        calls = []

        def cancel_check():
            calls.append(1)
            return len(calls) >= 2

        started = time.monotonic()
        outcome = self._execute(
            "flaky503", "compound-cancel",
            idempotent=True, provider_supports_retry=True,
            retry_wait=30.0, cancel_check=cancel_check)
        elapsed = time.monotonic() - started
        self.assertEqual(outcome.status, "cancelled")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("flaky503"), 1)
        self.assertLess(elapsed, 10.0)

    def test_committed_failure_is_never_replayed(self):
        outcome = self._execute(
            "flaky503", "compound-committed",
            idempotent=True, provider_supports_retry=True,
            output_committed=lambda: True)
        self.assertEqual(outcome.status, "failed")
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(Upstream.hits.get("flaky503"), 1)


if __name__ == "__main__":
    unittest.main()
