"""Live cutover proof: the real gateway serves through the coordinator.

Drives ``GatewayHandler`` over real HTTP with a runtime built by
``build_runtime()``. A spy on
``gateway.runtime.http.execute_coordinator_request`` proves ``_proxy``
delegated to the runtime executor (the executor's own wire behavior is
proven by ``test_gateway_runtime_coordinator_execute.py``); the
upstream-hit counts and response bytes prove the request really flowed
through the coordinator-owned path. A bodiless POST proves unmapped
traffic runs verbatim passthrough.
"""

import io
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest import mock

import fi_gateway
from fi_gateway import GatewayHandler
from gateway.providers.base import ProviderAdapter


class LiveCutoverAdapter(ProviderAdapter):
    """Loopback-capable stand-in for a registry adapter.

    Registry adapters refuse plain-HTTP upstreams by transport policy,
    so the loopback mock (plain HTTP) needs an adapter with the same
    ownership surface but ``allow_http``. Adapter-owned semantics are
    proven by the parity file; this module proves the live delegation.
    """

    name = "cutover-live"

    def capabilities(self):
        from gateway.providers.base import (
            AuthScheme,
            ProviderCapabilities,
            TranslationMode,
        )

        return ProviderCapabilities(
            provider=self.name,
            protocol_family="openai-compatible",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(),
        )

    def build_request(self, request, target, credential):
        import json

        from gateway.providers.base import ProviderRequest

        return ProviderRequest(
            url=target.base_url,
            method="POST",
            headers={"Content-Type": "application/json",
                     "Authorization": "Bearer " + credential.secret},
            body=json.dumps(request.payload).encode("utf-8"),
        )

    def classify_error(self, response):
        from gateway.providers.base import ProviderError, ProviderErrorKind

        if response.status == 200:
            return None
        return ProviderError(
            kind=ProviderErrorKind.UPSTREAM_OUTAGE,
            message="live: status %d" % response.status,
            status=response.status)

    def parse_usage(self, response, *, request=None, request_body=b""):
        from gateway.providers.base import ProviderUsage

        return ProviderUsage()

    def interpret_stream(self, chunks):
        from gateway.providers.base import StreamEvent, StreamEventKind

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
        from gateway.providers.base import TransportPolicy

        return TransportPolicy(allow_http=True)


class CutoverUpstream(BaseHTTPRequestHandler):
    hits = 0
    last_body = b""
    last_path = ""
    mode = "ok"

    def _json(self, status, obj, extra=()):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in extra:
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):  # noqa: N802 - handler protocol
        length = int(self.headers.get("Content-Length") or 0)
        type(self).last_body = self.rfile.read(length) if length else b""
        type(self).last_path = self.path
        type(self).hits += 1
        if type(self).mode == "error500":
            self._json(500, {"error": "boom"})
        elif type(self).mode == "flaky429":
            # First hit throttles with a short cooldown, later hits
            # succeed: the coordinator retry loop must converge on the
            # same final bytes the legacy loop used to serve.
            if type(self).hits == 1:
                self._json(429, {"error": "slow down"},
                           extra=[("Retry-After", "1")])
            else:
                self._json(200, {"ok": True, "model": "m"})
        else:
            self._json(200, {"ok": True, "model": "m"})

    def do_GET(self):  # noqa: N802 - handler protocol
        type(self).last_body = b""
        type(self).last_path = self.path
        type(self).hits += 1
        self._json(200, {"object": "list",
                         "data": [{"id": "m", "object": "model"}]})

    def log_message(self, *args):  # noqa: ANN001, ANN202
        pass


_PUBLISHED_ATTRS = (
    "runtime",
    "config",
    "config_manager",
    "operational_audit_log",
    "environments",
    "admission_controllers",
    "admission_controller",
    "principal_resolver",
    "credential_manager",
    "model_router",
    "provider_adapter",
    "environment_adapters",
    "adapter_terminal_detection",
    "operational_views",
    "health_service",
    "lifecycle_v2",
    "coordinator_execute",
    "accounting_service",
    "uncertain_attempts",
    "log_file_handle",
)


class CutoverLiveHarness(unittest.TestCase):
    """Shared live harness: real gateway over real HTTP."""
    @classmethod
    def setUpClass(cls):
        cls.upstream = HTTPServer(("127.0.0.1", 0), CutoverUpstream)
        thread = threading.Thread(target=cls.upstream.serve_forever)
        thread.daemon = True
        thread.start()
        cls.upstream_url = "http://127.0.0.1:%d" % (
            cls.upstream.server_address[1],)

    @classmethod
    def tearDownClass(cls):
        cls.upstream.shutdown()

    def setUp(self):
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        CutoverUpstream.hits = 0
        CutoverUpstream.last_body = b""
        CutoverUpstream.last_path = ""
        CutoverUpstream.mode = "ok"
        self._saved = {}
        for name in _PUBLISHED_ATTRS:
            self._saved[name] = getattr(GatewayHandler, name, None)

    def tearDown(self):
        try:
            controllers = getattr(
                GatewayHandler, "admission_controllers", None) or {}
            for controller in controllers.values():
                close = getattr(controller, "close", None)
                if callable(close):
                    try:
                        close()
                    except Exception:
                        pass
        finally:
            for name, value in self._saved.items():
                setattr(GatewayHandler, name, value)

    def _serve_runtime(self):
        import os

        os.environ["FI_GW_PROVIDER_ADAPTER"] = "openai_compatible"
        os.environ["FI_GW_ACCOUNTING_MODE"] = "memory"
        self.addCleanup(os.environ.pop, "FI_GW_PROVIDER_ADAPTER", None)
        self.addCleanup(os.environ.pop, "FI_GW_ACCOUNTING_MODE", None)
        from gateway.runtime.composition import (
            build_runtime,
            publish_runtime_to_handler,
        )

        config = fi_gateway.GatewayConfig(
            upstream=self.upstream_url, log_enabled=False,
            # Parity shapes need retries to exhaust without the
            # 5xx breaker opening mid-shape on either path; breaker
            # mediation itself is proven separately per path.
            long_failure_threshold=10,
            circuit_breaker_threshold=10)
        runtime = build_runtime(config, source="test")
        self.assertTrue(runtime.generation.coordinator_execute)
        self.assertIsNotNone(runtime.generation.provider_adapter)
        # The env-wired registry adapter refuses plain-HTTP upstreams
        # by policy; swap in the loopback-capable adapter while keeping
        # the built generation (controllers, resolver, accounting).
        import dataclasses

        from gateway.runtime.composition import Runtime

        swapped = dataclasses.replace(
            runtime.generation, provider_adapter=LiveCutoverAdapter())
        published_runtime = Runtime(
            generation=swapped, manager=runtime.manager,
            audit_log=runtime.audit_log)
        publish_runtime_to_handler(published_runtime, GatewayHandler)
        GatewayHandler.log_file_handle = io.StringIO()
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        from gateway.runtime.application import GatewayApplication
        server.application = GatewayApplication(runtime=published_runtime)
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()
        self.addCleanup(server.shutdown)
        return "http://127.0.0.1:%d" % (server.server_address[1],)

    def _post(self, base, path, body):
        import urllib.error
        import urllib.request

        request = urllib.request.Request(
            base + path, data=body, method="POST",
            headers={"Content-Type": "application/json",
                     "X-FI-Local-Client": "freeze-test"})
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return (response.status, response.read())
        except urllib.error.HTTPError as exc:
            return (exc.code, exc.read())

    def _get(self, base, path):
        import urllib.error
        import urllib.request

        request = urllib.request.Request(base + path, method="GET",
                                           headers={"X-FI-Local-Client": "freeze-test"})
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return (response.status, response.read())
        except urllib.error.HTTPError as exc:
            return (exc.code, exc.read())

def _await_spy_calls(records, count=1, timeout=15.0):
    # The gateway serves each request on a handler thread while the
    # test asserts on the client thread. The full response can be
    # read before the handler thread finishes post-response settle,
    # so a spy appended after the executor returns may not be
    # visible yet. Poll to a deadline: a genuine bypass still fails
    # (empty after the deadline), while scheduling jitter no longer
    # flakes the gate.
    import time as _time
    deadline = _time.monotonic() + timeout
    while len(records) < count and _time.monotonic() < deadline:
        _time.sleep(0.01)
    return list(records)


class CutoverLiveTests(CutoverLiveHarness):
    """Delegation proofs through the live gateway."""

    def test_buffered_chat_served_by_coordinator(self):
        base = self._serve_runtime()
        from gateway.runtime import http as runtime_http

        calls = []
        real = runtime_http.execute_coordinator_request

        def spy(*args, **kwargs):
            calls.append(kwargs.get("request_id"))
            return real(*args, **kwargs)

        with mock.patch.object(
                runtime_http, "execute_coordinator_request", spy):
            status, payload = self._post(
                base, "/v1/chat/completions",
                json.dumps({"model": "m"}).encode("utf-8"))
        # _proxy delegated exactly once; the adapter-owned path served
        # the request with exactly one upstream hit.
        self.assertEqual(len(_await_spy_calls(calls, 1)), 1)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(payload), {"ok": True, "model": "m"})
        self.assertEqual(CutoverUpstream.hits, 1)
        self.assertEqual(
            json.loads(CutoverUpstream.last_body.decode("utf-8"))["model"],
            "m")

    def test_bodiless_post_runs_verbatim_passthrough(self):
        base = self._serve_runtime()
        from gateway.runtime import http as runtime_http

        real = runtime_http.execute_coordinator_request
        results = []

        def spy(*args, **kwargs):
            outcome = real(*args, **kwargs)
            results.append(outcome)
            return outcome

        with mock.patch.object(
                runtime_http, "execute_coordinator_request", spy):
            status, payload = self._post(
                base, "/v1/chat/completions", b"")
        # No fallback: the executor forwards the empty body verbatim.
        self.assertEqual(_await_spy_calls(results, 1), [True])
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(payload), {"ok": True, "model": "m"})
        self.assertEqual(CutoverUpstream.hits, 1)
        self.assertEqual(CutoverUpstream.last_body, b"")
