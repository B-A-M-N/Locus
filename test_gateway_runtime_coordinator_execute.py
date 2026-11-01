"""Parity for the coordinator-executed proxy path (FI_GW_COORDINATOR_EXECUTE).

Drives gateway.runtime.http.execute_coordinator_request with a real
GatewayHandler (real relay/serialization helpers), a real
RequestCoordinator + lifecycle, and a mock upstream over real sockets.
Compares downstream status/bytes against the upstream truth (the same
oracle the legacy loop is held to): 200/500/429/401 relay, SSE
incremental bytes, truncated-stream close-without-second-status, and
zero-upstream budget denial. Anything outside the adapter endpoint set
falls back to the legacy loop untouched.
"""

from __future__ import annotations

import io
import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace
from unittest.mock import Mock

import fi_gateway
from gateway.config import GatewayConfig
from gateway.providers import (
    ProviderAdapter,
    ProviderCredential,
    ProviderErrorKind,
    ProviderTarget,
    TokenCount,
    UsageProvenance,
)
from gateway.providers.base import (
    AuthScheme,
    ProviderCapabilities,
    ProviderError,
    ProviderRequest,
    ProviderUsage,
    StreamEvent,
    StreamEventKind,
    TranslationMode,
    TransportPolicy,
)
from gateway.runtime import http as runtime_http
from gateway.runtime.context import RequestResources
from gateway.runtime.coordinator import RequestCoordinator
from gateway.runtime.coordinator_execution import (
    ExecutionState,
    _dispatch_one_attempt,
)
from gateway.accounting.service import SettlementOutcome
from gateway.admission import AdmissionController
from gateway.accounting import BudgetExceededError
from gateway.observability.logentry import RequestLogEntry
from gateway.observability.views import OperationalViews


def setUpModule():
    # Other live-runtime tests publish a closed route set process-wide.
    # These coordinator unit/live fixtures deliberately exercise pre-startup
    # plans, so begin them with the registry's documented permissive state.
    from gateway.credentials import route_state
    route_state.sync_known_environments(())


class CoordinatorExecutionUnitTests(unittest.TestCase):
    def test_one_attempt_marks_dispatch_before_adapter_invocation(self):
        events = []
        result = object()

        class Ownership:
            def mark_dispatched(self):
                events.append("ownership")

        dispatch = _dispatch_one_attempt(
            run_attempt=lambda **_kwargs: events.append("adapter") or result,
            eligibility=SimpleNamespace(route_generation=4),
            plan=SimpleNamespace(),
            physical=SimpleNamespace(number=1),
            adapter=object(),
            target=object(),
            request=object(),
            credential=object(),
            required_features=(),
            timeout=1.0,
            deadline_monotonic=None,
            max_body_bytes=None,
            max_stream_bytes=None,
            adapter_terminal_detection=False,
            adapter_name="test",
            reservation=object(),
            budget_ownership=Ownership(),
            record_dispatch=lambda *_args, **_kwargs: events.append("marker"),
        )

        self.assertIs(dispatch.result, result)
        self.assertEqual(events, ["marker", "ownership", "adapter"])

    def test_executor_exception_after_dispatch_settles_uncertain_once(self):
        coordinator = RequestCoordinator(handler=SimpleNamespace())
        dispatches = []
        settlements = []
        ownership_events = []

        class Ownership:
            def mark_dispatched(self):
                ownership_events.append("dispatch_possible")

            def mark_settled(self):
                ownership_events.append("settled")

        plan = SimpleNamespace(
            logical_request_id="executor-raises-after-dispatch",
            generation=SimpleNamespace(accounting_service=None),
            route=SimpleNamespace(environment="test-env"),
            target=SimpleNamespace(provider="probe", account="test-account"),
            target_model="m",
            upstream_model_id="m",
            principal=SimpleNamespace(
                name="client", permissions=(), credential_id="cred"),
        )

        def execute(**_kwargs):
            # The simulated provider operation began before the exception;
            # invoke_attempt must normalize this to UNKNOWN evidence.
            dispatches.append("provider-operation-started")
            raise RuntimeError("response adapter failed after send")

        coordinator.settle_budget = lambda _plan, _reservation, outcome=(
                "completed"): settlements.append(outcome)
        outcome = coordinator.execute_logical_request(
            plan,
            RequestResources(),
            adapter=SimpleNamespace(name="probe"),
            target=plan.target,
            request=SimpleNamespace(),
            credential=SimpleNamespace(),
            reservation=object(),
            budget_ownership=Ownership(),
            execute=execute,
            max_attempts=3,
        )

        self.assertEqual(dispatches, ["provider-operation-started"])
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "uncertain")
        self.assertEqual(
            getattr(getattr(outcome.result, "evidence", None), "name", None),
            "UNKNOWN",
        )
        self.assertEqual(settlements, [SettlementOutcome.UNCERTAIN_EXECUTION])
        self.assertEqual(
            ownership_events, ["dispatch_possible", "settled"])

    def test_terminal_finalizer_is_idempotent(self):
        coordinator = RequestCoordinator(handler=SimpleNamespace())
        coordinator._settlement_for = Mock(
            return_value=SettlementOutcome.COMPLETED)
        coordinator._money_is_resolved = Mock(return_value=True)
        coordinator.settle_budget = Mock()
        ownership = SimpleNamespace(mark_settled=Mock())
        state = ExecutionState(
            logical=None,
            current_reservation=object(),
            terminal_disposition="completed",
        )

        coordinator._finalize_execution(
            plan=SimpleNamespace(), state=state,
            budget_ownership=ownership)
        coordinator._finalize_execution(
            plan=SimpleNamespace(), state=state,
            budget_ownership=ownership)

        coordinator.settle_budget.assert_called_once()
        ownership.mark_settled.assert_called_once_with()
        self.assertTrue(state.settlement_started)


class Upstream(BaseHTTPRequestHandler):
    hits = {}
    last_headers = {}
    last_body = b""
    scenario = "ok"
    # Per-listener attribution for multi-provider proofs: the class-level
    # oracle above is shared by every mock upstream in the process, so
    # isolation tests also record (mode, port) hits plus the exact
    # headers/body each listener received. Additive only -- existing
    # single-upstream assertions keep reading hits/last_headers.
    hits_by_port = {}
    headers_by_port = {}
    body_by_port = {}

    def _record(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        type(self).last_body = body
        type(self).last_headers = dict(self.headers)
        type(self).last_path = self.path
        mode = type(self).scenario
        type(self).hits[mode] = type(self).hits.get(mode, 0) + 1
        port = self.server.server_address[1]
        key = (mode, port)
        type(self).hits_by_port[key] = (
            type(self).hits_by_port.get(key, 0) + 1)
        type(self).headers_by_port[port] = dict(self.headers)
        type(self).body_by_port[port] = body
        return mode

    def _json(self, status, obj, extra=()):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in extra:
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802 - handler protocol
        self._record()
        self._json(200, {"object": "list",
                         "data": [{"id": "m", "object": "model"}]})

    def do_POST(self):  # noqa: N802 - handler protocol
        mode = self._record()
        if mode == "ok":
            self._json(200, {"ok": True, "model": "m"})
        elif mode == "quota":
            self._json(403, {"error": "Key limit exceeded daily limit"})
        elif mode == "error":
            self._json(500, {"error": "boom"})
        elif mode == "auth":
            self._json(401, {"error": "bad key"})
        elif mode == "limited":
            self._json(429, {"error": "slow down"},
                       extra=[("Retry-After", "7")])
        elif mode == "flaky429":
            # First hit: model-scoped 429 with a short cooldown so the
            # retry waits on the controller; later hits succeed. The
            # model-scoped pause must not throttle OTHER models sharing
            # the same capacity-1 controller.
            if type(self).hits.get("flaky429", 0) > 1:
                self._json(200, {"ok": True, "model": "m"})
            else:
                self._json(
                    429, {"error": {"code": "rate_limited",
                                    "scope": "model-scoped"}},
                    extra=[("Retry-After", "1")])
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
        elif mode == "flaky-sse":
            # First hit fails retryably; later hits stream success, so
            # the retry-then-success path exercises per-attempt record
            # unity across a retry boundary.
            if type(self).hits.get("flaky-sse", 0) > 1:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"t": "hi"}\n\n'
                                 b"data: [DONE]\n\n")
            else:
                self._json(500, {"error": "flaky"})
        elif mode == "sse-slow":
            import time
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"t": "one"}\n\n')
            self.wfile.flush()
            time.sleep(0.3)
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
        else:
            self._json(404, {"error": "no such mode"})

    def log_message(self, *args):
        pass


class CutoverAdapter(ProviderAdapter):
    name = "cutover-probe"

    def capabilities(self):
        return ProviderCapabilities(
            provider="cutover-probe",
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
                                 message="cutover: throttled", status=429)
        if response.status == 403:
            return ProviderError(
                kind=ProviderErrorKind.QUOTA_EXHAUSTED,
                message="cutover: key daily limit exceeded", status=403)
        if response.status == 401:
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE,
                                 message="cutover: bad key", status=401)
        return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                             message="cutover: status %d" % response.status,
                             status=response.status)

    def parse_usage(self, response, *, request=None, request_body=b""):
        return ProviderUsage(
            input_tokens=TokenCount(5, UsageProvenance.REPORTED),
            output_tokens=TokenCount(7, UsageProvenance.REPORTED))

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


class FakeCtl:
    def __init__(self):
        self.calls = []

    def get_status(self):
        return {}

    def report_429(self, **kwargs):
        self.calls.append(("429", kwargs))

    def report_5xx(self, **kwargs):
        self.calls.append(("5xx", kwargs))

    def report_transport_error(self, *args, **kwargs):
        self.calls.append(("transport", args, kwargs))

    def report_success(self, **kwargs):
        self.calls.append(("success", kwargs))


def _log_entry():
    # Use the real request-log record, not a partial fake: the executor
    # reads and writes a growing set of fields (cancellation_cause,
    # downstream_outcome, retry_decision, ...), and a hand-built
    # namespace silently drops them. The dataclass defaults keep every
    # field present.
    from gateway.observability.logentry import RequestLogEntry
    return RequestLogEntry()


class CoordinatorExecuteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()
        # Second listener: the S17 isolation proofs address two
        # providers/accounts through two distinct upstreams so a
        # credential sent to the wrong destination is observable.
        cls.server2 = HTTPServer(("127.0.0.1", 0), Upstream)
        thread2 = threading.Thread(target=cls.server2.serve_forever)
        thread2.daemon = True
        thread2.start()
        cls.adapter = CutoverAdapter()
        cls.coord = RequestCoordinator(handler=SimpleNamespace())

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server2.shutdown()

    def setUp(self):
        Upstream.hits = {}
        Upstream.last_headers = {}
        Upstream.last_body = b""
        Upstream.last_path = ""
        Upstream.hits_by_port = {}
        Upstream.headers_by_port = {}
        Upstream.body_by_port = {}

    def _url(self):
        port = self.server.server_address[1]
        return "http://127.0.0.1:%d" % port

    def _url2(self):
        port = self.server2.server_address[1]
        return "http://127.0.0.1:%d" % port

    def _port(self, url):
        return int(url.rsplit(":", 1)[1])

    def _handler(self, **config_overrides):
        handler = fi_gateway.GatewayHandler.__new__(
            fi_gateway.GatewayHandler)
        handler.config = GatewayConfig(
            log_enabled=False, **config_overrides)
        handler.headers = {"Content-Type": "application/json"}
        handler.path = "/v1/chat/completions"
        handler.requestline = "POST /v1/chat/completions HTTP/1.1"
        handler.command = "POST"
        handler.request_version = "HTTP/1.1"
        handler.wfile = io.BytesIO()
        handler.connection = SimpleNamespace(
            settimeout=lambda *a, **k: None)
        handler._headers_buffer = []
        handler.close_connection = False
        handler.operational_views = None
        handler._client_is_disconnected = lambda: False
        handler._client_disconnect_kind = lambda: "connected"
        handler._report_provider_health_calls = []
        orig_report = fi_gateway.GatewayHandler._report_provider_health

        def spy(env, status):
            handler._report_provider_health_calls.append((env, status))

        handler._report_provider_health = spy
        handler._orig_report_provider_health = orig_report
        ctl = FakeCtl()
        handler._ctl = lambda: ctl
        handler._fake_ctl = ctl
        return handler

    def _generation(self, url, service=None, views=None):
        return SimpleNamespace(
            coordinator_execute=True,
            provider_adapters={"probe": self.adapter},
            environment_adapters={},
            accounting_service=service,
            operational_views=views,
            config=None,
        )

    def _plan(self, url, service=None, logical_id="cutover-req",
                views=None):
        return SimpleNamespace(
            logical_request_id=logical_id,
            generation=self._generation(url, service, views),
            route=SimpleNamespace(environment="test-env",
                                  upstream_root=url, forwarded_path=""),
            target_model="m",
            upstream_model_id="m",
            principal=SimpleNamespace(name="client-a", permissions=(),
                                      credential_id="cred-1"),
            target=SimpleNamespace(provider="probe", account="a",
                                   upstream_root=url, forwarded_path="",
                                   model_id="m"),
        )

    def _run(self, mode, body=b'{"model": "m", "stream": false}',
             service=None, generation=None, principal=None,
             binding=None,
             **config_overrides):
        handler = self._handler(**config_overrides)
        Upstream.scenario = mode
        url = self._url()
        plan = self._plan(url, service)
        if generation is not None:
            plan.generation = generation
        if principal is not None:
            plan.principal = principal
        if binding is None:
            binding = SimpleNamespace(secret="upstream-secret-001",
                                      lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=body, route_model="m",
            route_model_resolved="m",
            downstream_secrets=[], log_entry=_log_entry(),
            request_id="cutover-%s" % mode, client="client-a",
            est_tokens=10, size_bucket="small",
        )
        return handler, outcome

    def test_managed_credential_quota_is_recorded_and_blocks_only_that_key(self):
        import uuid

        from gateway.credentials.health import default_registry

        tag = uuid.uuid4().hex
        credential_a = "managed-http-a-" + tag
        credential_b = "managed-http-b-" + tag
        binding_a = SimpleNamespace(
            secret="synthetic-managed-upstream-key-a",
            lease=None,
            credential_health_identity=credential_a,
        )
        binding_b = SimpleNamespace(
            secret="synthetic-managed-upstream-key-b",
            lease=None,
            credential_health_identity=credential_b,
        )

        Upstream.scenario = "quota"
        first_handler, first_handled = self._run("quota", binding=binding_a)
        self.assertTrue(first_handled)
        self.assertEqual(self._downstream(first_handler)[0], 403)
        self.assertEqual(Upstream.hits.get("quota"), 1)
        dispatchable, state, _reason = default_registry().dispatchable(
            credential_a)
        self.assertFalse(dispatchable)
        self.assertEqual(state, "quota_exhausted")

        # This is the live execute_coordinator_request path: it must reject
        # the same exact identity before calling the adapter again.
        repeated_handler, repeated_handled = self._run(
            "quota", binding=binding_a)
        self.assertTrue(repeated_handled)
        self.assertNotEqual(self._downstream(repeated_handler)[0], 200)
        self.assertEqual(Upstream.hits.get("quota"), 1)

        # A different managed key for the same provider remains dispatchable.
        Upstream.scenario = "ok"
        sibling_handler, sibling_handled = self._run("ok", binding=binding_b)
        self.assertTrue(sibling_handled)
        self.assertEqual(self._downstream(sibling_handler)[0], 200)
        self.assertEqual(Upstream.hits.get("ok"), 1)
        self.assertTrue(default_registry().dispatchable(credential_b)[0])

    def _downstream(self, handler):
        raw = handler.wfile.getvalue()
        head, _, downstream_body = raw.partition(b"\r\n\r\n")
        status_line = head.split(b"\r\n", 1)[0]
        status = int(status_line.split(b" ", 2)[1])
        if b"chunked" in head.lower():
            downstream_body = self._dechunk(downstream_body)
        return status, head, downstream_body

    @staticmethod
    def _dechunk(raw):
        out = bytearray()
        pos = 0
        while True:
            line_end = raw.find(b"\r\n", pos)
            if line_end < 0:
                break
            size = int(raw[pos:line_end].split(b";", 1)[0].strip(), 16)
            pos = line_end + 2
            if size == 0:
                break
            out += raw[pos:pos + size]
            pos += size + 2
        return bytes(out)

    def test_buffered_ok_relays_upstream_bytes(self):
        handler, outcome = self._run("ok")
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(downstream_body),
                         {"ok": True, "model": "m"})
        self.assertEqual(Upstream.hits.get("ok"), 1)
        self.assertEqual(Upstream.last_headers.get("Authorization"),
                         "Bearer upstream-secret-001")
        self.assertEqual(handler._fake_ctl.calls[-1][0], "success")

    def test_upstream_500_relays_with_status(self):
        # Inference POSTs are non-idempotent: relay a returned 500 without
        # repeating a potentially billable generation.
        handler, outcome = self._run(
            "error", retry_base_seconds=0.01, retry_max_seconds=0.02)
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 500)
        self.assertEqual(json.loads(downstream_body), {"error": "boom"})
        self.assertEqual(Upstream.hits.get("error"), 1)
        kinds = [call[0] for call in handler._fake_ctl.calls]
        self.assertEqual(kinds.count("5xx"), 1)

    def test_upstream_429_is_uncertain_without_adapter_replay_evidence(self):
        # Generic 429 status does not prove that inference did not execute;
        # the gateway must not replay it on status alone.
        handler, outcome = self._run(
            "limited", retry_base_seconds=0.01, retry_max_seconds=0.02,
            max_retries_small=4)
        self.assertTrue(outcome)
        status, head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 504)
        self.assertEqual(json.loads(downstream_body)["error_code"],
                         "UPSTREAM_OUTCOME_UNCERTAIN")
        reports = [call for call in handler._fake_ctl.calls
                   if call[0] == "429"]
        self.assertEqual(Upstream.hits.get("limited"), 1)
        self.assertEqual(len(reports), 1)
        self.assertEqual(reports[0][1].get("retry_after"), "7")

    def test_upstream_401_fails_without_retry(self):
        # Authentication failures are not retryable: exactly one
        # upstream hit, one terminal 401 relay, no controller reports.
        handler, outcome = self._run("auth")
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 401)
        self.assertEqual(json.loads(downstream_body), {"error": "bad key"})
        self.assertEqual(Upstream.hits.get("auth"), 1)
        kinds = [call[0] for call in handler._fake_ctl.calls]
        self.assertNotIn("429", kinds)
        self.assertNotIn("5xx", kinds)

    def test_sse_relays_incremental_bytes(self):
        handler, outcome = self._run(
            "sse-ok", body=b'{"model": "m", "stream": true}')
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 200)
        self.assertIn(b'data: {"t": "hi"}', downstream_body)
        self.assertIn(b"data: [DONE]", downstream_body)
        self.assertEqual(Upstream.hits.get("sse-ok"), 1)

    def test_headers_and_terminal_share_one_attempt_record(self):
        # P0-3: one authoritative logical ID and one attempt-ID
        # constructor. The headers-phase and terminal observations for
        # a single attempt update ONE record (same attempt_id), so
        # telemetry/ledger can never split them across two IDs.
        handler = self._handler()

        class Views:
            def __init__(self):
                self.calls = []

            def record_provider_result(self, *args, **kwargs):
                self.calls.append((args, kwargs))

            def record_stream_opened(self, *args, **kwargs):
                pass

            def record_stream_closed(self, *args, **kwargs):
                pass

        handler.operational_views = Views()
        Upstream.scenario = "sse-ok"
        url = self._url()
        plan = self._plan(url, logical_id="cutover-one-id")
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=b'{"model": "m", "stream": true}',
            route_model="m", route_model_resolved="m",
            downstream_secrets=[], log_entry=_log_entry(),
            request_id="cutover-one-id", client="client-a",
            est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        calls = handler.operational_views.calls
        self.assertEqual([kwargs.get("phase") for _a, kwargs in calls],
                         ["headers", "completed"])
        self.assertEqual([kwargs.get("ok") for _a, kwargs in calls],
                         [True, True])
        attempt_ids = {kwargs.get("attempt_id") for _a, kwargs in calls}
        self.assertEqual(attempt_ids, {"cutover-one-id#a1"})

    def test_client_disconnect_closes_without_replay(self):
        # The downstream goes away mid-stream: exactly one upstream
        # hit (no replay of committed output), one committed 200,
        # and the connection closed. Provider health keeps only the
        # headers-accepted report -- the downstream cancel never
        # becomes a completed provider failure.
        handler = self._handler()
        handler._client_is_disconnected = (
            lambda: b"data:" in handler.wfile.getvalue())

        class Views:
            def __init__(self):
                self.calls = []

            def record_provider_result(self, *args, **kwargs):
                self.calls.append((args, kwargs))

            def record_stream_opened(self, *args, **kwargs):
                pass

            def record_stream_closed(self, *args, **kwargs):
                pass

        handler.operational_views = Views()
        Upstream.scenario = "sse-slow"
        url = self._url()
        plan = self._plan(url, logical_id="cutover-disc")
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=b'{"model": "m", "stream": true}',
            route_model="m", route_model_resolved="m",
            downstream_secrets=[], log_entry=_log_entry(),
            request_id="cutover-disc", client="client-a",
            est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        raw = handler.wfile.getvalue()
        statuses = [line for line in raw.split(b"\r\n")
                    if line.startswith(b"HTTP/")]
        self.assertEqual(len(statuses), 1)
        self.assertIn(b" 200 ", statuses[0])
        self.assertTrue(handler.close_connection)
        self.assertEqual(Upstream.hits.get("sse-slow"), 1)
        phases = [kwargs.get("phase") for _a, kwargs in
                  handler.operational_views.calls]
        oks = [kwargs.get("ok") for _a, kwargs in
               handler.operational_views.calls]
        self.assertEqual(phases, ["headers"])
        self.assertEqual(oks, [True])
        attempt_ids = [kwargs.get("attempt_id") for _a, kwargs in
                       handler.operational_views.calls]
        self.assertEqual(attempt_ids, ["cutover-disc#a1"])

    def test_truncated_sse_closes_without_second_status(self):
        handler, outcome = self._run(
            "sse-cut", body=b'{"model": "m", "stream": true}')
        self.assertTrue(outcome)
        raw = handler.wfile.getvalue()
        # Exactly one HTTP status line: the committed 200. The
        # truncation closes the connection instead of writing 502.
        # (Count status lines, not the substring: header VALUES such
        # as `Server: BaseHTTP/...` also contain "HTTP/".)
        statuses = [line for line in raw.split(b"\r\n")
                    if line.startswith(b"HTTP/")]
        self.assertEqual(len(statuses), 1)
        self.assertIn(b" 200 ", statuses[0])
        self.assertTrue(handler.close_connection)

    def test_global_provider_adapter_avoids_fallback(self):
        # Legacy precedence is per-environment table, then the single
        # global FI_GW_PROVIDER_ADAPTER binding: with only the global
        # adapter present the coordinator path must serve, not fall back.
        generation = SimpleNamespace(
            coordinator_execute=True,
            provider_adapters={},
            environment_adapters={},
            provider_adapter=self.adapter,
            accounting_service=None,
            config=None,
        )
        handler = self._handler()
        Upstream.scenario = "ok"
        url = self._url()
        plan = self._plan(url)
        plan.generation = generation
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=b'{"model": "m"}', route_model="m",
            route_model_resolved="m", downstream_secrets=[],
            log_entry=_log_entry(), request_id="cutover-global",
            client="client-a", est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(downstream_body),
                         {"ok": True, "model": "m"})
        self.assertEqual(Upstream.hits.get("ok"), 1)

    def test_unmapped_path_runs_verbatim_passthrough(self):
        Upstream.scenario = "ok"
        handler2 = self._handler()
        url = self._url()
        # H.path is /v1/chat/completions (mapped); force unmapped by
        # pointing the effective path elsewhere.
        handler2.path = "/v1/embeddings"
        plan2 = SimpleNamespace(
            logical_request_id="cutover-fb2",
            generation=self._generation(url),
            route=SimpleNamespace(environment="test-env",
                                  upstream_root=url, forwarded_path=""),
            principal=self._plan(url).principal, target=None)
        binding = SimpleNamespace(secret="s", lease=None)
        outcome2 = runtime_http.execute_coordinator_request(
            handler2, self.coord, plan2, RequestResources(), binding,
            method="POST", body=b'{"model": "m"}', route_model="m",
            route_model_resolved="m", downstream_secrets=[],
            log_entry=_log_entry(), request_id="cutover-fb2",
            client="client-a", est_tokens=10, size_bucket="small")
        # No fallback: the verbatim path serves unmapped endpoints.
        self.assertTrue(outcome2)
        status, _head, downstream_body = self._downstream(handler2)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(downstream_body),
                         {"ok": True, "model": "m"})
        # Verbatim: the client's path, body and credential crossed.
        self.assertEqual(Upstream.last_path, "/v1/embeddings")
        self.assertEqual(Upstream.last_body, b'{"model": "m"}')
        self.assertEqual(Upstream.last_headers.get("Authorization"),
                         "Bearer s")

    def test_empty_body_runs_verbatim_passthrough(self):
        Upstream.scenario = "ok"
        handler = self._handler()
        url = self._url()
        plan = self._plan(url)
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="GET", body=b"", route_model="m",
            route_model_resolved="m", downstream_secrets=[],
            log_entry=_log_entry(), request_id="cutover-empty",
            client="client-a", est_tokens=0, size_bucket="small")
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(downstream_body),
                         {"object": "list",
                          "data": [{"id": "m", "object": "model"}]})
        self.assertEqual(Upstream.hits.get("ok"), 1)
        self.assertEqual(Upstream.last_path, "/v1/chat/completions")

    def test_refused_upstream_synthesizes_502_without_second_status(self):
        # Proven pre-dispatch refusal (nothing listening): the terminal
        # error branch must synthesize one 502, never raise, and never
        # emit a second status.
        handler = self._handler(
            retry_base_seconds=0.01, retry_max_seconds=0.02)
        plan = self._plan(self._url())
        plan.target = SimpleNamespace(
            provider="probe", account="a",
            upstream_root="http://127.0.0.1:1/", forwarded_path="")
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=b'{"model": "m"}', route_model="m",
            route_model_resolved="m", downstream_secrets=[],
            log_entry=_log_entry(), request_id="cutover-refused",
            client="client-a", est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 502)
        self.assertIn(b"UPSTREAM_TRANSPORT_ERROR", downstream_body)

    def test_enforced_accounting_settles_completed_spend(self):
        # End-to-end through the executor with a real enforced service:
        # preflight reserves, the attempt dispatches once, and the
        # completed charge settles under the request's identity.
        from decimal import Decimal
        from gateway.accounting import (
            AccountingService, BudgetGuard, BudgetPeriod, BudgetScope,
            PriceTable, SpendLedger)
        from gateway.accounting.budgets import _Limit
        from gateway.accounting.pricing import ModelPrice
        ledger = SpendLedger()
        guard = BudgetGuard(ledger, (
            _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                   Decimal("10.00")),
            _Limit(BudgetScope.CLIENT, BudgetPeriod.DAILY,
                   Decimal("10.00"), client_identity="client-a"),
        ))
        service = AccountingService(
            ledger, guard,
            PriceTable(provider="probe", version="t1", rates={
                "m": ModelPrice(input_rate=Decimal("0.001"),
                                output_rate=Decimal("0.002"))}))
        # C1-04: the enforced path requires a bounded output exposure,
        # so the request declares its cap; the settle assertions below
        # are unchanged.
        handler, outcome = self._run(
            "ok", service=service,
            body=b'{"model": "m", "stream": false, "max_tokens": 50}')
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 200)
        self.assertEqual(Upstream.hits.get("ok"), 1)
        self.assertEqual(len(ledger), 1)
        from gateway.accounting import SpendQuery
        rows = ledger.entries(SpendQuery(
            client_identity="client-a", provider="probe", model="m"))
        self.assertEqual(len(rows), 1)

    def test_daily_input_token_quota_denies_at_live_http_preflight(self):
        # Exercise the configured quota through the composed HTTP executor:
        # the first physical attempt consumes its estimated input, and the
        # next request gets a gateway 429 before a second upstream dispatch.
        import os
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from gateway.config import GatewayConfig
        from gateway.config_clients import ClientCredential
        from gateway.runtime.generation_accounting import (
            _build_accounting_service,
        )

        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("client-a", "x" * 40),),
            client_quotas={"client-a": {"max_input_tokens_per_day": 10}},
        )
        Upstream.scenario = "ok"
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(os.environ, {
                    "LOCUS_ACCOUNTING_MODE": "durable",
                    "LOCUS_BUDGET_MODE": "observe",
                    "LOCUS_LEDGER_PATH": str(Path(tmp) / "ledger.sqlite3"),
                    "LOCUS_PROCESS_COUNT": "1",
            }, clear=True):
                service, _ = _build_accounting_service(config)
            try:
                def run(logical_id):
                    handler = self._handler()
                    plan = self._plan(
                        self._url(), service=service, logical_id=logical_id)
                    handled = runtime_http.execute_coordinator_request(
                        handler, self.coord, plan, RequestResources(),
                        SimpleNamespace(secret="s", lease=None),
                        method="POST", body=b'{"model": "m"}',
                        route_model="m", route_model_resolved="m",
                        downstream_secrets=[], log_entry=_log_entry(),
                        request_id=logical_id, client="client-a",
                        est_tokens=10, size_bucket="small")
                    return handled, self._downstream(handler)

                first_handled, first_response = run("quota-live-1")
                self.assertTrue(first_handled)
                self.assertEqual(first_response[0], 200)
                self.assertEqual(Upstream.hits.get("ok"), 1)

                second_handled, second_response = run("quota-live-2")
                self.assertTrue(second_handled)
                self.assertEqual(second_response[0], 429)
                self.assertIn(b"input token", second_response[2].lower())
                self.assertEqual(Upstream.hits.get("ok"), 1)
            finally:
                service.ledger.close()

    def test_budget_denial_sends_429_with_zero_upstream_calls(self):
        from decimal import Decimal
        from gateway.accounting import (
            BudgetDecision, BudgetExceededError, BudgetPeriod, BudgetScope)

        class DenyingService:
            def estimate_for(self, observation):
                return Decimal("0.40")

            def preflight(self, **kwargs):
                raise BudgetExceededError(BudgetDecision(
                    allowed=False, scope=BudgetScope.CLIENT,
                    period=BudgetPeriod.DAILY, limit=Decimal("1"),
                    spend_so_far=Decimal("1"), projected_spend=Decimal("2"),
                    client_identity="client-a",
                    reason="client daily cap exceeded"))

        handler = self._handler()
        url = self._url()
        log = _log_entry()
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, self._plan(url, DenyingService()),
            RequestResources(),
            SimpleNamespace(secret="s", lease=None),
            method="POST", body=b'{"model": "m"}', route_model="m",
            route_model_resolved="m", downstream_secrets=[],
            log_entry=log, request_id="cutover-deny",
            client="client-a", est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 429)
        self.assertIn(b"GATEWAY_BUDGET_EXCEEDED", downstream_body)
        self.assertEqual(Upstream.hits.get("ok"), None)
        self.assertEqual(log.gateway_error_code, "GATEWAY_BUDGET_EXCEEDED")
        self.assertEqual(log.failure_category, "gateway_capacity")

    def test_unbounded_output_denied_with_zero_upstream_calls(self):
        # C1-04: a request declaring no output cap, with no adapter
        # model maximum and no operator default, has UNBOUNDED output
        # exposure. Under enforced spending it is denied before
        # dispatch: 429 with zero upstream contact. The same body with
        # a declared cap proceeds (proved by the enforced-settle test
        # above).
        from decimal import Decimal
        from gateway.accounting import (
            AccountingService, BudgetGuard, BudgetPeriod, BudgetScope,
            PriceTable, SpendLedger)
        from gateway.accounting.budgets import _Limit
        from gateway.accounting.pricing import ModelPrice
        ledger = SpendLedger()
        guard = BudgetGuard(ledger, (
            _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                   Decimal("10.00")),
        ))
        service = AccountingService(
            ledger, guard,
            PriceTable(provider="probe", version="t1", rates={
                "m": ModelPrice(input_rate=Decimal("0.001"),
                                output_rate=Decimal("0.002"))}))
        handler, outcome = self._run("ok", service=service)
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 429)
        self.assertIn(b"GATEWAY_BUDGET_EXCEEDED", downstream_body)
        self.assertEqual(Upstream.hits.get("ok"), None)


    # -- S17 legacy-removal proofs -------------------------------------
    # The coordinator path must enforce the same executable-target
    # identity the legacy loop is held to: two providers/accounts with
    # overlapping model names and distinct secrets, and a pinned
    # request must be unaffected by a mid-flight generation swap.

    @staticmethod
    def _named_adapter(name):
        return type("NamedCutoverAdapter", (CutoverAdapter,),
                    {"name": name})()

    def _run_targeted(self, provider, account, url, secret, adapter,
                      mode="ok", body=b'{"model": "m", "stream": false}',
                      request_id="cutover-s17", service=None):
        handler = self._handler()
        Upstream.scenario = mode
        generation = SimpleNamespace(
            coordinator_execute=True,
            provider_adapters={provider: adapter},
            environment_adapters={},
            accounting_service=service,
            operational_views=None,
            config=None,
        )
        plan = SimpleNamespace(
            logical_request_id=request_id,
            generation=generation,
            route=SimpleNamespace(environment="test-env",
                                  upstream_root=url, forwarded_path=""),
            target_model="m",
            upstream_model_id="m",
            principal=SimpleNamespace(name="client-a", permissions=(),
                                      credential_id="cred-1"),
            target=SimpleNamespace(provider=provider, account=account,
                                   upstream_root=url, forwarded_path="",
                                   model_id="m"),
        )
        binding = SimpleNamespace(secret=secret, lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=body, route_model="m",
            route_model_resolved="m",
            downstream_secrets=[], log_entry=_log_entry(),
            request_id=request_id, client="client-a",
            est_tokens=10, size_bucket="small",
        )
        return handler, outcome, plan

    def _auth_of(self, port):
        return Upstream.headers_by_port[port].get("Authorization")

    def test_two_providers_receive_only_their_own_secret(self):
        # Two environments/providers, same model name, distinct
        # secrets: every observed destination, credential and model
        # matches the same authorized target.
        url1, url2 = self._url(), self._url2()
        port1, port2 = self._port(url1), self._port(url2)
        handler_a, outcome_a, _plan_a = self._run_targeted(
            "probe-a", "acct-a", url1, "secret-AAA",
            self._named_adapter("probe-a"), request_id="s17-a")
        handler_b, outcome_b, _plan_b = self._run_targeted(
            "probe-b", "acct-b", url2, "secret-BBB",
            self._named_adapter("probe-b"), request_id="s17-b")
        self.assertTrue(outcome_a)
        self.assertTrue(outcome_b)
        self.assertEqual(self._downstream(handler_a)[0], 200)
        self.assertEqual(self._downstream(handler_b)[0], 200)
        self.assertEqual(Upstream.hits_by_port.get(("ok", port1)), 1)
        self.assertEqual(Upstream.hits_by_port.get(("ok", port2)), 1)
        # Exact credential identity per destination ...
        self.assertEqual(self._auth_of(port1), "Bearer secret-AAA")
        self.assertEqual(self._auth_of(port2), "Bearer secret-BBB")
        # ... and no cross-provider substitution anywhere observable:
        # neither the other's headers nor its body carries our secret.
        for port, own, other in ((port1, "secret-AAA", "secret-BBB"),
                                 (port2, "secret-BBB", "secret-AAA")):
            headers = Upstream.headers_by_port[port]
            self.assertNotIn(other, " ".join(
                "%s: %s" % (k, v) for k, v in headers.items()))
            self.assertNotIn(other.encode("utf-8"),
                             Upstream.body_by_port[port])
            self.assertIn(b'"model": "m"', Upstream.body_by_port[port])

    def test_same_provider_accounts_are_credential_isolated(self):
        # Same provider name, two accounts, two secrets: no managed
        # credential may be forwarded to another account.
        url1, url2 = self._url(), self._url2()
        port1, port2 = self._port(url1), self._port(url2)
        adapter = self._named_adapter("probe")
        handler_1, outcome_1, _p1 = self._run_targeted(
            "probe", "acct-1", url1, "secret-ONE", adapter,
            request_id="s17-acct1")
        handler_2, outcome_2, _p2 = self._run_targeted(
            "probe", "acct-2", url2, "secret-TWO", adapter,
            request_id="s17-acct2")
        self.assertTrue(outcome_1)
        self.assertTrue(outcome_2)
        self.assertEqual(self._auth_of(port1), "Bearer secret-ONE")
        self.assertEqual(self._auth_of(port2), "Bearer secret-TWO")
        self.assertNotIn("secret-TWO", " ".join(
            "%s: %s" % (k, v)
            for k, v in Upstream.headers_by_port[port1].items()))
        self.assertNotIn("secret-ONE", " ".join(
            "%s: %s" % (k, v)
            for k, v in Upstream.headers_by_port[port2].items()))

    def test_midflight_reload_does_not_move_pinned_request(self):
        # Generation pinning: a request accepted on generation N
        # completes against N's upstream/credential even when a reload
        # installs generation N+1 mid-stream. The executor reads
        # plan.generation once at entry; nothing later re-resolves it.
        import time
        url_old, url_new = self._url(), self._url2()
        port_old, port_new = self._port(url_old), self._port(url_new)
        Upstream.scenario = "sse-slow"
        adapter_old = self._named_adapter("probe-old")
        adapter_new = self._named_adapter("probe-new")
        old = {}

        def _run_old():
            _handler, _outcome, _plan = self._run_targeted(
                "probe-old", "acct-old", url_old, "secret-OLD",
                adapter_old, mode="sse-slow",
                body=b'{"model": "m", "stream": true}',
                request_id="s17-old")
            old["handler"] = _handler
            old["outcome"] = _outcome
            old["plan"] = _plan

        thread = threading.Thread(target=_run_old)
        thread.daemon = True
        thread.start()
        # Wait for the old upstream to be hit before "reloading".
        deadline = time.time() + 10
        while Upstream.hits_by_port.get(("sse-slow", port_old)) is None:
            self.assertLess(time.time(), deadline)
            time.sleep(0.01)
        # The reload: a new generation serving the new upstream. New
        # work immediately uses it ...
        Upstream.scenario = "ok"
        handler_new, outcome_new, plan_new = self._run_targeted(
            "probe-new", "acct-new", url_new, "secret-NEW",
            adapter_new, request_id="s17-new")
        self.assertTrue(outcome_new)
        self.assertEqual(self._downstream(handler_new)[0], 200)
        self.assertEqual(self._auth_of(port_new), "Bearer secret-NEW")
        # ... while the pinned request still completes on the OLD
        # upstream with the OLD credential: exactly one hit each, no
        # replay, no migration.
        thread.join(timeout=15)
        self.assertFalse(thread.is_alive())
        self.assertTrue(old["outcome"])
        status, _head, downstream_body = self._downstream(
            old["handler"])
        self.assertEqual(status, 200)
        self.assertIn(b'"t": "one"', downstream_body)
        self.assertEqual(self._auth_of(port_old), "Bearer secret-OLD")
        self.assertEqual(
            Upstream.hits_by_port.get(("sse-slow", port_old)), 1)
        self.assertEqual(Upstream.hits_by_port.get(("ok", port_new)), 1)
        self.assertIsNot(old["plan"].generation, plan_new.generation)

    # -- P1-01a: explicit downstream commit-state flags ---------------
    def test_commit_state_tracks_four_explicit_flags(self):
        # The per-response commit state names its four flags
        # explicitly: header_committed, bytes_committed (count),
        # write_failed, downstream_disconnected. All start clear;
        # any header or body byte flips the committed reading.
        from gateway.runtime.coordinator import (
            downstream_output_committed,
            new_downstream_commit_state,
        )
        state = new_downstream_commit_state()
        self.assertFalse(state["header_committed"])
        self.assertEqual(state["bytes_committed"], 0)
        self.assertFalse(state["write_failed"])
        self.assertFalse(state["downstream_disconnected"])
        self.assertFalse(downstream_output_committed(state))
        state["bytes_committed"] = 12
        self.assertTrue(downstream_output_committed(state))
        state["bytes_committed"] = 0
        state["header_committed"] = True
        self.assertTrue(downstream_output_committed(state))
        # Delivery failure / disconnect alone never reads as
        # committed output: they describe HOW delivery ended, not
        # THAT bytes went out.
        failed = new_downstream_commit_state()
        failed["write_failed"] = True
        failed["downstream_disconnected"] = True
        self.assertFalse(downstream_output_committed(failed))

    def test_status_emit_guard_blocks_second_line_after_commit(self):
        # Once any header or byte is committed, a second status line
        # can never be emitted: the emit guard closes instead.
        from gateway.runtime.coordinator import (
            new_downstream_commit_state,
        )
        state = new_downstream_commit_state()
        self.assertTrue(runtime_http.downstream_may_emit_status(state))
        # Partial header write committed downstream ...
        state["header_committed"] = True
        self.assertFalse(
            runtime_http.downstream_may_emit_status(state))
        # ... as does any committed body byte, header or not.
        state = new_downstream_commit_state()
        state["bytes_committed"] = 7
        self.assertFalse(
            runtime_http.downstream_may_emit_status(state))

    def test_partial_commit_error_path_emits_single_status(self):
        # Partial header write, then the error path runs: exactly one
        # HTTP status line (the committed 200) -- the terminal error
        # closes the connection instead of writing a second status.
        handler, outcome = self._run(
            "sse-cut", body=b'{"model": "m", "stream": true}')
        self.assertTrue(outcome)
        raw = handler.wfile.getvalue()
        statuses = [line for line in raw.split(b"\r\n")
                    if line.startswith(b"HTTP/")]
        self.assertEqual(len(statuses), 1)
        self.assertIn(b" 200 ", statuses[0])
        self.assertTrue(handler.close_connection)

    # -- P1-01b: commit-state telemetry ordering ----------------------
    # Terminal SUCCESS telemetry must follow actual buffered delivery,
    # with upstream completion and downstream delivery completion as
    # distinct observations; uncertain commitment never replays.

    def test_failed_body_write_records_no_success_telemetry(self):
        # Buffered 200 whose body write dies mid-relay: headers went
        # out, the body did not. The terminal observation must be a
        # delivery failure -- never a success -- and no
        # provider-healthy flip may follow undelivered bytes.
        handler = self._handler()

        class Views:
            def __init__(self):
                self.calls = []

            def record_provider_result(self, *args, **kwargs):
                self.calls.append((args, kwargs))

            def record_stream_opened(self, *args, **kwargs):
                pass

            def record_stream_closed(self, *args, **kwargs):
                pass

        handler.operational_views = Views()
        buf = io.BytesIO()

        def _write(data):
            if b'"ok"' in bytes(data):
                raise OSError("simulated body write failure")
            return buf.write(data)

        handler.wfile = SimpleNamespace(
            write=_write, flush=lambda: None, getvalue=buf.getvalue)
        Upstream.scenario = "ok"
        url = self._url()
        plan = self._plan(url, logical_id="cutover-writefail")
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=b'{"model": "m", "stream": false}',
            route_model="m", route_model_resolved="m",
            downstream_secrets=[], log_entry=_log_entry(),
            request_id="cutover-writefail", client="client-a",
            est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        # Headers went out, the body did not: one 200, then close.
        raw = buf.getvalue()
        statuses = [line for line in raw.split(b"\r\n")
                    if line.startswith(b"HTTP/")]
        self.assertEqual(len(statuses), 1)
        self.assertIn(b" 200 ", statuses[0])
        self.assertTrue(handler.close_connection)
        # The delivery failure is observed as terminal failure, and
        # no success is ever recorded ...
        completed = [kwargs for _a, kwargs in
                     handler.operational_views.calls
                     if kwargs.get("phase") == "completed"]
        self.assertTrue(completed)
        self.assertFalse(
            any(kwargs.get("ok") for kwargs in completed))
        # ... nor does the provider flip healthy on undelivered bytes.
        self.assertEqual(handler._report_provider_health_calls, [])

    def test_disconnect_after_first_sse_chunk_records_no_success(self):
        # Fast SSE upstream, client gone after the first chunk: the
        # committed 200 stands exactly once, the connection closes,
        # nothing replays -- and no completed observation (success or
        # failure) may touch the provider counters.
        handler = self._handler()
        handler._client_is_disconnected = (
            lambda: b"data:" in handler.wfile.getvalue())

        class Views:
            def __init__(self):
                self.calls = []

            def record_provider_result(self, *args, **kwargs):
                self.calls.append((args, kwargs))

            def record_stream_opened(self, *args, **kwargs):
                pass

            def record_stream_closed(self, *args, **kwargs):
                pass

        handler.operational_views = Views()
        Upstream.scenario = "sse-ok"
        url = self._url()
        plan = self._plan(url, logical_id="cutover-disc1")
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=b'{"model": "m", "stream": true}',
            route_model="m", route_model_resolved="m",
            downstream_secrets=[], log_entry=_log_entry(),
            request_id="cutover-disc1", client="client-a",
            est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        raw = handler.wfile.getvalue()
        statuses = [line for line in raw.split(b"\r\n")
                    if line.startswith(b"HTTP/")]
        self.assertEqual(len(statuses), 1)
        self.assertIn(b" 200 ", statuses[0])
        self.assertTrue(handler.close_connection)
        self.assertEqual(Upstream.hits.get("sse-ok"), 1)
        phases = [kwargs.get("phase") for _a, kwargs in
                  handler.operational_views.calls]
        self.assertEqual(phases, ["headers"])
        self.assertFalse(any(kwargs.get("ok") and kwargs.get("phase")
                             == "completed"
                             for _a, kwargs in
                             handler.operational_views.calls))

    def test_truncated_stream_records_no_success_telemetry(self):
        # Truncated SSE: the committed 200 stands exactly once and
        # the connection closes. The terminal observation must be a
        # failure -- a truncated stream is never a recorded success.
        handler = self._handler()

        class Views:
            def __init__(self):
                self.calls = []

            def record_provider_result(self, *args, **kwargs):
                self.calls.append((args, kwargs))

            def record_stream_opened(self, *args, **kwargs):
                pass

            def record_stream_closed(self, *args, **kwargs):
                pass

        handler.operational_views = Views()
        Upstream.scenario = "sse-cut"
        url = self._url()
        plan = self._plan(url, logical_id="cutover-trunc")
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=b'{"model": "m", "stream": true}',
            route_model="m", route_model_resolved="m",
            downstream_secrets=[], log_entry=_log_entry(),
            request_id="cutover-trunc", client="client-a",
            est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        raw = handler.wfile.getvalue()
        statuses = [line for line in raw.split(b"\r\n")
                    if line.startswith(b"HTTP/")]
        self.assertEqual(len(statuses), 1)
        self.assertIn(b" 200 ", statuses[0])
        self.assertTrue(handler.close_connection)
        completed = [kwargs for _a, kwargs in
                     handler.operational_views.calls
                     if kwargs.get("phase") == "completed"]
        self.assertTrue(completed)
        self.assertFalse(
            any(kwargs.get("ok") for kwargs in completed))

    def test_telemetry_exception_never_fails_delivery(self):
        # Every operational-views sink raising: the request must still
        # deliver. Telemetry is lossy by design; delivery is not.
        handler = self._handler()

        class RaisingViews:
            def record_provider_result(self, *args, **kwargs):
                raise RuntimeError("views down")

            def record_stream_opened(self, *args, **kwargs):
                raise RuntimeError("views down")

            def record_stream_closed(self, *args, **kwargs):
                raise RuntimeError("views down")

        handler.operational_views = RaisingViews()
        Upstream.scenario = "ok"
        url = self._url()
        plan = self._plan(url, logical_id="cutover-viewsdown")
        binding = SimpleNamespace(secret="s", lease=None)
        outcome = runtime_http.execute_coordinator_request(
            handler, self.coord, plan, RequestResources(), binding,
            method="POST", body=b'{"model": "m", "stream": false}',
            route_model="m", route_model_resolved="m",
            downstream_secrets=[], log_entry=_log_entry(),
            request_id="cutover-viewsdown", client="client-a",
            est_tokens=10, size_bucket="small")
        self.assertTrue(outcome)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(downstream_body),
                         {"ok": True, "model": "m"})
        self.assertEqual(Upstream.hits.get("ok"), 1)

    def test_commit_probe_exception_blocks_replay(self):
        # The wire-commitment probe itself fails: commitment is
        # UNCERTAIN, and uncertain commitment never permits replay --
        # exactly one physical attempt dispatches even though a
        # transient 500 would otherwise be retried.
        from gateway.providers.base import ProviderError
        from gateway.providers.execution import AttemptResult
        from gateway.transport import OutcomeEvidence

        dispatches = {"n": 0}

        def failing_execute(**kwargs):
            dispatches["n"] += 1
            return AttemptResult(
                adapter_name="probe-stub",
                target=kwargs.get("target"),
                request=kwargs.get("request"),
                status=500,
                headers={},
                body=b'{"error": "boom"}',
                error=ProviderError(
                    kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                    message="boom",
                    status=500,
                ),
                evidence=OutcomeEvidence.UNKNOWN,
            )

        def raising_probe():
            raise RuntimeError("commit observation unavailable")

        plan = SimpleNamespace(
            logical_request_id="cutover-probeexc",
            generation=SimpleNamespace(accounting_service=None),
            route=SimpleNamespace(environment="test-env"),
            target=SimpleNamespace(provider="probe", account="a"),
            target_model="m",
            upstream_model_id="m",
            principal=SimpleNamespace(name="client-a", permissions=(),
                                      credential_id="cred-1"),
        )
        outcome = self.coord.execute_logical_request(
            plan,
            RequestResources(),
            adapter=SimpleNamespace(name="probe-stub"),
            target=SimpleNamespace(provider="probe", account="a"),
            request=SimpleNamespace(),
            credential=SimpleNamespace(),
            execute=failing_execute,
            deliver=None,
            output_committed=raising_probe,
            max_attempts=3,
        )
        self.assertEqual(dispatches["n"], 1)
        self.assertEqual(outcome.attempts, 1)


class CoordinatorReadmitAdversarialTests(unittest.TestCase):
    """Row-76 adversarial suite: real limit-1 controller, real sockets.

    Every test attaches a REAL admission holder (``admission is not
    None``) so the coordinator retry loop actually releases the
    physical ticket before backoff/cooldown and re-admits after. The
    pre-existing suite never does this (it passes ``admission=None``),
    so none of it exercises the release/re-admit path.
    """

    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()
        cls.server2 = HTTPServer(("127.0.0.1", 0), Upstream)
        thread2 = threading.Thread(target=cls.server2.serve_forever)
        thread2.daemon = True
        thread2.start()
        cls.adapter = CutoverAdapter()
        # These scheduler tests explicitly model an adapter that supports
        # replay of their idempotent synthetic operations.
        cls.adapter.supports_retry = True

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server2.shutdown()

    def setUp(self):
        Upstream.hits = {}
        Upstream.last_headers = {}
        Upstream.last_body = b""
        Upstream.last_path = ""
        Upstream.hits_by_port = {}
        Upstream.headers_by_port = {}
        Upstream.body_by_port = {}

    # -- live harness -------------------------------------------------
    def _url(self):
        port = self.server.server_address[1]
        return "http://127.0.0.1:%d" % port

    def _url2(self):
        port = self.server2.server_address[1]
        return "http://127.0.0.1:%d" % port

    def _live(self, queue_wait=25.0, **overrides):
        """A handler whose ``_ctl()`` is a REAL limit-1 controller."""
        base = CoordinatorExecuteTests.__new__(CoordinatorExecuteTests)
        params = dict(max_concurrent_global=1,
                      retry_base_seconds=0.02,
                      retry_max_seconds=0.05,
                      max_queue_wait_seconds=queue_wait)
        params.update(overrides)
        handler = CoordinatorExecuteTests._handler(base, **params)
        ctl = AdmissionController(handler.config)
        handler._ctl = lambda: ctl
        handler._client_is_disconnected = lambda: False
        handler._client_disconnect_kind = lambda: "connected"
        return handler, ctl

    @staticmethod
    def _entry(request_id, client="client-a"):
        entry = RequestLogEntry()
        entry.request_id = request_id
        entry.logical_request_id = request_id
        entry.incoming_request_id = "inbound-%s" % request_id
        entry.client = client
        entry.endpoint = "/v1/chat/completions"
        entry.resolved_model = "m"
        entry.request_kind = "foreground"
        entry.request_priority = 0
        entry.request_size_bucket = "small"
        return entry

    def _plan(self, url, logical_id, service=None, views=None):
        return SimpleNamespace(
            logical_request_id=logical_id,
            generation=SimpleNamespace(
                coordinator_execute=True,
                provider_adapters={"probe": self.adapter},
                environment_adapters={},
                accounting_service=service,
                operational_views=views,
                config=None,
            ),
            route=SimpleNamespace(environment="test-env",
                                  upstream_root=url, forwarded_path=""),
            target_model="m",
            upstream_model_id="m",
            principal=SimpleNamespace(name="client-a", permissions=(),
                                      credential_id="cred-1"),
            target=SimpleNamespace(provider="probe", account="a",
                                   upstream_root=url, forwarded_path="",
                                   model_id="m"),
        )

    def _admit_and_run(self, handler, ctl, plan, model, client,
                       entry, timeout=10.0,
                       body=b'{"model": "m", "stream": false}',
                       secret="upstream-secret-001", idempotent=True):
        """Replicates the _proxy delegation: admit, attach, execute."""
        coord = RequestCoordinator(handler=handler)
        holder = RequestCoordinator.AdmissionHolder(
            handler, client=client, route_model=model, priority=0)
        ticket = handler._admit_request(
            entry, client, 0, model, timeout=timeout)
        self.assertIsNotNone(
            ticket, "initial admission must succeed on a free controller")
        holder.attach(ticket)
        # P0-3: one authoritative identity. Production _proxy passes
        # _plan.logical_request_id as the sole request_id; the headers
        # and terminal observations share it, so they update one
        # attempt record, not two.
        request_id = plan.logical_request_id
        resources = RequestResources()
        binding = SimpleNamespace(secret=secret, lease=None)
        try:
            outcome = runtime_http.execute_coordinator_request(
                handler, coord, plan, resources, binding,
                method="POST", body=body, route_model=model,
                route_model_resolved=model,
                downstream_secrets=[], log_entry=entry,
                request_id=request_id, client=client,
                est_tokens=10, size_bucket="small",
                admission_holder=holder,
                # This scheduler-focused fixture opts into idempotent
                # semantics to exercise retry/re-admission mechanics. The
                # live inference handler keeps the safe non-idempotent default.
                idempotent=idempotent)
        finally:
            coord.settle_delegation(holder, resources, entry)
        return outcome, holder, entry

    def test_transport_policy_pin_failure_prevents_upstream_dispatch(self):
        from unittest import mock

        handler, ctl = self._live()
        Upstream.scenario = "ok"
        plan = self._plan(self._url(), "transport-pin-failure")
        entry = self._entry("transport-pin-failure")
        with mock.patch(
                "gateway.providers.base.pin_transport_policy",
                side_effect=RuntimeError("pin failure")):
            with self.assertRaisesRegex(RuntimeError, "pin failure"):
                self._admit_and_run(
                    handler, ctl, plan, "m", "client-a", entry)
        self.assertEqual(Upstream.hits.get("ok", 0), 0)
        self.assertEqual(entry.failure_category, "gateway_error")
        self.assertEqual(entry.final_gateway_outcome, "gateway_error")

    @staticmethod
    def _dechunk(raw):
        out = bytearray()
        pos = 0
        while True:
            line_end = raw.find(b"\r\n", pos)
            if line_end < 0:
                break
            size = int(raw[pos:line_end].split(b";", 1)[0].strip(), 16)
            pos = line_end + 2
            if size == 0:
                break
            out += raw[pos:pos + size]
            pos += size + 2
        return bytes(out)

    def _downstream(self, handler):
        raw = handler.wfile.getvalue()
        head, _, downstream_body = raw.partition(b"\r\n\r\n")
        status_line = head.split(b"\r\n", 1)[0]
        status = int(status_line.split(b" ", 2)[1])
        if b"chunked" in head.lower():
            downstream_body = self._dechunk(downstream_body)
        return status, head, downstream_body

    @staticmethod
    def _wait_for(predicate, timeout=15.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.01)
        return predicate()

    def _active(self, ctl):
        return ctl.get_status().get("active_upstream", -1)

    # -- T1: ambiguous 429 releases capacity without replaying --------
    def test_429_releases_capacity_and_other_model_can_proceed(self):
        Upstream.scenario = "flaky429"
        # A's 429 does not prove non-execution. It settles uncertain after
        # releasing its slot, and an unrelated model can use that capacity.
        handler, ctl = self._live(retry_total_seconds=0.05)
        url = self._url()
        results = {}

        def run_a():
            plan = self._plan(url, "adv-a")
            entry = self._entry("adv-a", "client-a")
            results["a"] = self._admit_and_run(
                handler, ctl, plan, "m-a", "client-a",
            entry, idempotent=False)

        thread_a = threading.Thread(target=run_a)
        thread_a.start()
        # A receives one 429 and releases its slot before cooldown handling.
        self.assertTrue(self._wait_for(
            lambda: Upstream.hits.get("flaky429", 0) >= 1))
        self.assertTrue(self._wait_for(
            lambda: self._active(ctl) == 0))
        # B uses another model and the same capacity-one controller.
        handler_b, _ = self._live()
        handler_b._ctl = handler._ctl
        plan_b = self._plan(url, "adv-b")
        entry_b = self._entry("adv-b", "client-b")
        outcome_b, holder_b, _ = self._admit_and_run(
            handler_b, ctl, plan_b, "m-b", "client-b",
            entry_b)
        done_b = time.monotonic()
        thread_a.join(timeout=25)
        done_a = time.monotonic()
        self.assertFalse(thread_a.is_alive())
        handled_a, holder_a, entry_a = results["a"]
        self.assertTrue(handled_a)
        self.assertTrue(outcome_b)
        self.assertEqual(self._downstream(handler)[0], 504)
        self.assertEqual(self._downstream(handler_b)[0], 200)
        # One 429 plus B's success; there was no hidden second A dispatch.
        self.assertEqual(Upstream.hits.get("flaky429"), 2)
        self.assertEqual(entry_a.physical_attempt_count, 1)
        self.assertEqual(entry_b.physical_attempt_count, 1)
        # A has no retry reservation; B used the normal initial priority.
        self.assertEqual(holder_a.priority, 0)
        self.assertEqual(holder_b.priority, 0)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T2a: no dispatch without admission ---------------------------
    def test_no_dispatch_without_admission(self):
        Upstream.scenario = "error"
        handler, ctl = self._live(long_failure_threshold=10,
                      circuit_breaker_threshold=10)
        url = self._url()
        # Occupy the only ticket directly at the controller.
        squatter = ctl.request_admission(
            client="client-c", priority=0, timeout=5.0, model="m")
        self.assertIsNotNone(squatter)
        self.assertTrue(ctl.wait_for_admission(squatter, timeout=5.0))
        results = {}

        def run_a():
            plan = self._plan(url, "adv-noadm")
            entry = self._entry("adv-noadm")
            results["a"] = self._admit_and_run(
                handler, ctl, plan, "m", "client-a",
                entry)

        thread_a = threading.Thread(target=run_a)
        thread_a.start()
        # A is queued behind the squatter: zero upstream contact.
        time.sleep(1.0)
        self.assertEqual(Upstream.hits.get("error", 0), 0)
        ctl.release("client-c", 0, "m", ticket=squatter)
        thread_a.join(timeout=25)
        self.assertFalse(thread_a.is_alive())
        handled_a, _holder_a, entry_a = results["a"]
        self.assertTrue(handled_a)
        self.assertEqual(self._downstream(handler)[0], 500)
        self.assertEqual(entry_a.http_status, 500)
        self.assertEqual(entry_a.physical_attempt_count, 5)
        self.assertEqual(entry_a.final_gateway_outcome, "upstream_error")
        # Always-500 exhausts all 5 small-budget attempts, then fails.
        self.assertEqual(Upstream.hits.get("error"), 5)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T2b: no retry dispatch before re-admission -------------------
    def test_no_retry_dispatch_before_readmission(self):
        Upstream.scenario = "error"
        handler, ctl = self._live(retry_base_seconds=1.0,
                                  retry_max_seconds=1.0,
                                  long_failure_threshold=10,
                                  circuit_breaker_threshold=10)
        url = self._url()
        results = {}

        def run_a():
            plan = self._plan(url, "adv-noretry")
            entry = self._entry("adv-noretry")
            results["a"] = self._admit_and_run(
                handler, ctl, plan, "m", "client-a",
                entry)

        thread_a = threading.Thread(target=run_a)
        thread_a.start()
        # Attempt 1 dispatches and fails; A releases, then backs off.
        self.assertTrue(self._wait_for(
            lambda: Upstream.hits.get("error", 0) >= 1))
        self.assertTrue(self._wait_for(
            lambda: self._active(ctl) == 0))
        # Steal the only ticket during A's backoff.
        squatter = ctl.request_admission(
            client="client-c", priority=0, timeout=5.0, model="m")
        self.assertIsNotNone(squatter)
        self.assertTrue(ctl.wait_for_admission(squatter, timeout=5.0))
        # A's retry must not dispatch while the ticket is stolen.
        time.sleep(1.5)
        self.assertEqual(Upstream.hits.get("error"), 1)
        ctl.release("client-c", 0, "m", ticket=squatter)
        thread_a.join(timeout=30)
        self.assertFalse(thread_a.is_alive())
        handled_a, _holder_a, entry_a = results["a"]
        self.assertTrue(handled_a)
        self.assertEqual(entry_a.physical_attempt_count,
                         Upstream.hits.get("error"))
        self.assertGreaterEqual(Upstream.hits.get("error"), 2)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T3: failed re-admission dispatches nothing -------------------
    def test_readmit_failure_dispatches_nothing(self):
        Upstream.scenario = "error"
        handler, ctl = self._live(queue_wait=0.2,
                                  retry_base_seconds=0.5,
                                  retry_max_seconds=0.5)
        url = self._url()
        results = {}

        def run_a():
            plan = self._plan(url, "adv-abandon")
            entry = self._entry("adv-abandon")
            results["a"] = self._admit_and_run(
                handler, ctl, plan, "m", "client-a",
                entry)

        thread_a = threading.Thread(target=run_a)
        thread_a.start()
        self.assertTrue(self._wait_for(
            lambda: Upstream.hits.get("error", 0) >= 1))
        self.assertTrue(self._wait_for(
            lambda: self._active(ctl) == 0))
        # Steal the only ticket so A's re-admit times out (0.2s).
        squatter = ctl.request_admission(
            client="client-c", priority=0, timeout=5.0, model="m")
        self.assertIsNotNone(squatter)
        self.assertTrue(ctl.wait_for_admission(squatter, timeout=5.0))
        thread_a.join(timeout=25)
        self.assertFalse(thread_a.is_alive())
        ctl.release("client-c", 0, "m", ticket=squatter)
        handled_a, holder_a, entry_a = results["a"]
        self.assertTrue(handled_a)
        self.assertEqual(
            entry_a.gateway_error_code, "GATEWAY_RETRY_ADMISSION_TIMEOUT")
        self.assertEqual(entry_a.physical_attempt_count, 1)
        self.assertFalse(holder_a.held)
        # Exactly one physical attempt: zero additional upstream calls.
        self.assertEqual(Upstream.hits.get("error"), 1)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 503)
        payload = json.loads(downstream_body.decode("utf-8"))
        self.assertEqual(payload.get("error_code"),
                         "GATEWAY_RETRY_ADMISSION_TIMEOUT")
        self.assertEqual(payload.get("physical_attempt_count"), 1)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T4: cancel during backoff ------------------------------------
    def test_cancel_during_backoff(self):
        Upstream.scenario = "error"
        handler, ctl = self._live(retry_base_seconds=1.0,
                                  retry_max_seconds=1.0)
        gone = {"flag": False}
        handler._client_is_disconnected = lambda: gone["flag"]
        url = self._url()
        results = {}

        def run_a():
            plan = self._plan(url, "adv-cancelbo")
            entry = self._entry("adv-cancelbo")
            results["a"] = self._admit_and_run(
                handler, ctl, plan, "m", "client-a",
                entry)

        thread_a = threading.Thread(target=run_a)
        thread_a.start()
        self.assertTrue(self._wait_for(
            lambda: Upstream.hits.get("error", 0) >= 1))
        # Disconnect mid-backoff: the retry must die, not dispatch.
        gone["flag"] = True
        thread_a.join(timeout=25)
        self.assertFalse(thread_a.is_alive())
        handled_a, holder_a, entry_a = results["a"]
        self.assertTrue(handled_a)
        self.assertEqual(entry_a.final_gateway_outcome,
                         "client_disconnected")
        # Cancelled: nothing is written downstream on a dead socket.
        self.assertEqual(handler.wfile.getvalue(), b"")
        self.assertEqual(Upstream.hits.get("error"), 1)
        self.assertFalse(holder_a.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T5: cancel during re-admit queue wait ------------------------
    def test_cancel_during_readmit_queue_wait(self):
        Upstream.scenario = "error"
        handler, ctl = self._live(retry_base_seconds=0.5,
                                  retry_max_seconds=0.5)
        gone = {"flag": False}
        handler._client_is_disconnected = lambda: gone["flag"]
        url = self._url()
        results = {}

        def run_a():
            plan = self._plan(url, "adv-cancelq")
            entry = self._entry("adv-cancelq")
            results["a"] = self._admit_and_run(
                handler, ctl, plan, "m", "client-a",
                entry)

        thread_a = threading.Thread(target=run_a)
        thread_a.start()
        self.assertTrue(self._wait_for(
            lambda: Upstream.hits.get("error", 0) >= 1))
        self.assertTrue(self._wait_for(
            lambda: self._active(ctl) == 0))
        # Steal the ticket, then wait until A is queued for re-admit.
        squatter = ctl.request_admission(
            client="client-c", priority=0, timeout=5.0, model="m")
        self.assertIsNotNone(squatter)
        self.assertTrue(ctl.wait_for_admission(squatter, timeout=5.0))
        self.assertTrue(self._wait_for(
            lambda: ctl.get_status().get("queued", 0) >= 1,
            timeout=15.0))
        gone["flag"] = True
        thread_a.join(timeout=25)
        self.assertFalse(thread_a.is_alive())
        ctl.release("client-c", 0, "m", ticket=squatter)
        handled_a, holder_a, entry_a = results["a"]
        self.assertTrue(handled_a)
        self.assertEqual(entry_a.final_gateway_outcome,
                         "client_disconnected")
        self.assertEqual(handler.wfile.getvalue(), b"")
        self.assertEqual(Upstream.hits.get("error"), 1)
        self.assertFalse(holder_a.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T6: reload during retry wait pins the old generation --------
    def test_reload_during_retry_wait_pins_generation(self):
        Upstream.scenario = "error"
        handler, ctl_old = self._live(retry_base_seconds=1.0,
                                      retry_max_seconds=1.0,
                                      long_failure_threshold=10,
                                      circuit_breaker_threshold=10)
        url_old = self._url()
        url_new = self._url2()
        port_old = self.server.server_address[1]
        port_new = self.server2.server_address[1]
        admissions = {"old": 0, "new": 0}
        releases = {"old": 0, "new": 0}
        orig_old_req = ctl_old.request_admission
        orig_old_rel = ctl_old.release

        def old_req(*args, **kwargs):
            admissions["old"] += 1
            return orig_old_req(*args, **kwargs)

        def old_rel(*args, **kwargs):
            releases["old"] += 1
            return orig_old_rel(*args, **kwargs)

        ctl_old.request_admission = old_req
        ctl_old.release = old_rel
        results = {}

        def run_a():
            plan = self._plan(url_old, "adv-reload")
            entry = self._entry("adv-reload")
            results["a"] = self._admit_and_run(
                handler, ctl_old, plan, "m", "client-a",
                entry,
                secret="upstream-secret-OLD")

        thread_a = threading.Thread(target=run_a)
        thread_a.start()
        self.assertTrue(self._wait_for(
            lambda: Upstream.hits_by_port.get(
                ("error", port_old), 0) >= 1))
        self.assertTrue(self._wait_for(
            lambda: self._active(ctl_old) == 0))
        # Reload: a new admission generation is installed. The pinned
        # plan must keep the OLD url, OLD secret, and re-admit through
        # the NEW controller only for capacity accounting.
        ctl_new = AdmissionController(handler.config)
        orig_new_req = ctl_new.request_admission
        orig_new_rel = ctl_new.release

        def new_req(*args, **kwargs):
            admissions["new"] += 1
            return orig_new_req(*args, **kwargs)

        def new_rel(*args, **kwargs):
            releases["new"] += 1
            return orig_new_rel(*args, **kwargs)

        ctl_new.request_admission = new_req
        ctl_new.release = new_rel
        handler._ctl = lambda: ctl_new
        thread_a.join(timeout=30)
        self.assertFalse(thread_a.is_alive())
        handled_a, holder_a, entry_a = results["a"]
        self.assertTrue(handled_a)
        self.assertEqual(entry_a.physical_attempt_count, 5)
        # Every physical attempt hit the OLD upstream: no migration.
        self.assertEqual(
            Upstream.hits_by_port.get(("error", port_old)), 5)
        self.assertEqual(
            Upstream.hits_by_port.get(("error", port_new), 0), 0)
        # ... with the OLD credential ...
        self.assertEqual(
            Upstream.headers_by_port[port_old].get("Authorization"),
            "Bearer upstream-secret-OLD")
        # ... and the retry re-admitted through the NEW controller at
        # the retry priority while the old one balanced exactly.
        self.assertEqual(holder_a.priority, 1)
        self.assertGreaterEqual(admissions["new"], 1)
        self.assertEqual(admissions["new"], releases["new"])
        self.assertEqual(admissions["old"], releases["old"])
        self.assertEqual(self._active(ctl_old), 0)
        self.assertEqual(self._active(ctl_new), 0)
        self.assertEqual(ctl_old._accounting_anomalies, 0)
        self.assertEqual(ctl_new._accounting_anomalies, 0)

    # -- T8: open circuit stops retries with a typed abandon --------
    def test_open_circuit_stops_retries(self):
        # Default long_failure_threshold=2: two consecutive 500s open
        # the circuit, so the re-admit for attempt 3 is rejected and
        # the logical request abandons with TIMEOUT (legacy parity:
        # the non-429 re-admit failure always maps to TIMEOUT/503).
        Upstream.scenario = "error"
        handler, ctl = self._live()
        url = self._url()
        plan = self._plan(url, "adv-circuit")
        entry = self._entry("adv-circuit")
        handled, holder, entry = self._admit_and_run(
            handler, ctl, plan, "m", "client-a",
            entry)
        self.assertTrue(handled)
        # No dispatch after the circuit opened: exactly two attempts.
        self.assertEqual(Upstream.hits.get("error"), 2)
        self.assertEqual(entry.physical_attempt_count, 2)
        self.assertEqual(
            entry.gateway_error_code, "GATEWAY_RETRY_ADMISSION_TIMEOUT")
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 503)
        payload = json.loads(downstream_body.decode("utf-8"))
        self.assertEqual(payload.get("error_code"),
                         "GATEWAY_RETRY_ADMISSION_TIMEOUT")
        self.assertEqual(payload.get("physical_attempt_count"), 2)
        self.assertFalse(holder.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- P0-1: 100 sequential limit-1 requests, zero leak ------------
    def test_100_sequential_limit1_no_leak(self):
        Upstream.scenario = "ok"
        handler, ctl = self._live()
        admissions = {"n": 0}
        releases = {"n": 0}
        orig_req = ctl.request_admission
        orig_rel = ctl.release

        def counting_req(*args, **kwargs):
            admissions["n"] += 1
            return orig_req(*args, **kwargs)

        def counting_rel(*args, **kwargs):
            releases["n"] += 1
            return orig_rel(*args, **kwargs)

        ctl.request_admission = counting_req
        ctl.release = counting_rel
        url = self._url()
        for i in range(100):
            request_id = "leak-%03d" % i
            plan = self._plan(url, request_id)
            entry = self._entry(request_id)
            handled, holder, entry = self._admit_and_run(
                handler, ctl, plan, "m", "client-a",
                entry)
            self.assertTrue(handled, "request %d not handled" % i)
            self.assertEqual(entry.http_status, 200)
            self.assertEqual(entry.physical_attempt_count, 1)
            self.assertTrue(entry.timestamp_completed > 0)
            self.assertFalse(holder.held)
            # Fresh handler buffer per request keeps this black-box:
            # reset the socket capture the harness owns.
            handler.wfile = io.BytesIO()
        self.assertEqual(Upstream.hits.get("ok"), 100)
        self.assertEqual(admissions["n"], 100)
        self.assertEqual(releases["n"], 100)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)
        self.assertEqual(ctl.get_status().get("queued", -1), 0)

    # -- P0-1: transport failure leaves nothing held ------------------
    def test_transport_failure_no_leak(self):
        import socket as _socket
        probe = _socket.socket()
        probe.bind(("127.0.0.1", 0))
        dead_port = probe.getsockname()[1]
        probe.close()
        Upstream.scenario = "ok"
        handler, ctl = self._live()
        url = "http://127.0.0.1:%d" % dead_port
        plan = self._plan(url, "leak-transport")
        entry = self._entry("leak-transport")
        handled, holder, entry = self._admit_and_run(
            handler, ctl, plan, "m", "client-a",
            entry)
        self.assertTrue(handled)
        # No upstream existed, so nothing could have been sent; the
        # request still terminates and releases everything.
        self.assertFalse(holder.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)
        self.assertTrue(entry.timestamp_completed > 0)

    # -- P0-1: budget denial dispatches nothing and releases ---------
    def test_budget_denial_zero_dispatch_releases(self):
        Upstream.scenario = "ok"
        handler, ctl = self._live()

        from decimal import Decimal

        from gateway.accounting.budgets import (
            BudgetDecision,
            BudgetPeriod,
            BudgetScope,
        )

        class _DenyAllBudgets:
            def estimate_for(self, obs):
                return object()

            def preflight(self, **kwargs):
                raise BudgetExceededError(BudgetDecision(
                    allowed=False,
                    scope=BudgetScope.GLOBAL,
                    period=BudgetPeriod.DAILY,
                    limit=Decimal("0"),
                    spend_so_far=Decimal("0"),
                    projected_spend=Decimal("1"),
                    reason="deny for leak proof"))

        url = self._url()
        plan = self._plan(url, "leak-budget",
                          service=_DenyAllBudgets())
        entry = self._entry("leak-budget")
        handled, holder, entry = self._admit_and_run(
            handler, ctl, plan, "m", "client-a",
            entry)
        self.assertTrue(handled)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 429)
        payload = json.loads(downstream_body.decode("utf-8"))
        self.assertEqual(payload["error"]["code"],
                         "GATEWAY_BUDGET_EXCEEDED")
        self.assertEqual(Upstream.hits.get("ok", 0), 0)
        self.assertFalse(holder.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- P0-1: disconnect before admission dispatches nothing --------
    def test_disconnect_before_admission(self):
        Upstream.scenario = "ok"
        handler, ctl = self._live()
        handler._client_is_disconnected = lambda: True
        entry = self._entry("leak-pregone")
        ticket = handler._admit_request(
            entry, "client-a", 0, "m", timeout=5.0)
        self.assertIsNone(ticket)
        self.assertEqual(Upstream.hits.get("ok", 0), 0)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T9: truncated 200 is never a completed success ------------
    def test_truncated_stream_never_completed_success(self):
        Upstream.scenario = "sse-cut"
        handler, ctl = self._live()
        views = OperationalViews()
        handler.operational_views = views
        url = self._url()
        plan = self._plan(url, "adv-cut", views=views)
        entry = self._entry("adv-cut")
        handled, holder, entry = self._admit_and_run(
            handler, ctl, plan, "m", "client-a",
            entry,
            body=b'{"model": "m", "stream": true}')
        self.assertTrue(handled)
        # Committed downstream output cannot retry: one attempt total.
        self.assertEqual(Upstream.hits.get("sse-cut"), 1)
        self.assertEqual(entry.physical_attempt_count, 1)
        providers = {
            p["provider"]: p
            for p in views.provider_health_view()["providers"]
        }
        counters = providers["test-env"]
        # Headers accepted, body truncated: one attempt, one failure,
        # zero lingering accepted, zero recorded success.
        self.assertEqual(counters["requests"], 1)
        self.assertEqual(counters["errors"], 1)
        self.assertEqual(counters["accepted"], 0)
        self.assertFalse(holder.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T10: headers+terminal update one record per attempt ---------
    def test_views_count_each_attempt_once(self):
        Upstream.scenario = "error"
        handler, ctl = self._live(long_failure_threshold=10,
                                  circuit_breaker_threshold=10)
        views = OperationalViews()
        handler.operational_views = views
        url = self._url()
        plan = self._plan(url, "adv-views", views=views)
        entry = self._entry("adv-views")
        handled, holder, entry = self._admit_and_run(
            handler, ctl, plan, "m", "client-a",
            entry)
        self.assertTrue(handled)
        self.assertEqual(Upstream.hits.get("error"), 5)
        providers = {
            p["provider"]: p
            for p in views.provider_health_view()["providers"]
        }
        counters = providers["test-env"]
        # Five physical attempts, each observed twice (headers +
        # terminal with the same attempt id): five records, not ten.
        self.assertEqual(counters["requests"], 5)
        self.assertEqual(counters["errors"], 5)
        self.assertEqual(counters["accepted"], 0)
        self.assertEqual(entry.physical_attempt_count, 5)
        self.assertFalse(holder.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T11: retry-then-success SSE keeps one record per attempt -----
    def test_retry_then_sse_success_keeps_one_record_per_attempt(self):
        # C2-04: attempt 1 fails retryably, attempt 2 streams to
        # success. Headers-phase and terminal observations must share
        # one record per attempt (same physical ID), and the views
        # counters must reconcile: two attempts, one error, one
        # success, nothing left accepted-but-incomplete.
        Upstream.scenario = "flaky-sse"
        handler, ctl = self._live()
        views = OperationalViews()
        handler.operational_views = views
        url = self._url()
        plan = self._plan(url, "adv-flakysse", views=views)
        entry = self._entry("adv-flakysse")
        handled, holder, entry = self._admit_and_run(
            handler, ctl, plan, "m", "client-a", entry,
            body=b'{"model": "m", "stream": true}')
        self.assertTrue(handled)
        self.assertEqual(Upstream.hits.get("flaky-sse"), 2)
        status, _head, downstream_body = self._downstream(handler)
        self.assertEqual(status, 200)
        self.assertIn(b'data: {"t": "hi"}', downstream_body)
        self.assertEqual(entry.physical_attempt_count, 2)
        ids = [attempt["request_id"]
               for attempt in entry.physical_attempts]
        self.assertEqual(ids, ["adv-flakysse#a1", "adv-flakysse#a2"])
        providers = {
            p["provider"]: p
            for p in views.provider_health_view()["providers"]
        }
        counters = providers["test-env"]
        self.assertEqual(counters["requests"], 2)
        self.assertEqual(counters["errors"], 1)
        self.assertEqual(counters["accepted"], 0)
        self.assertFalse(holder.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    # -- T7: repeated retries hold exactly one ticket -----------------
    def test_repeated_retry_single_ticket_no_double_release(self):
        Upstream.scenario = "error"
        handler, ctl = self._live(long_failure_threshold=10,
                      circuit_breaker_threshold=10)
        admissions = {"n": 0}
        releases = {"n": 0}
        orig_req = ctl.request_admission
        orig_rel = ctl.release

        def counting_req(*args, **kwargs):
            admissions["n"] += 1
            return orig_req(*args, **kwargs)

        def counting_rel(*args, **kwargs):
            releases["n"] += 1
            return orig_rel(*args, **kwargs)

        ctl.request_admission = counting_req
        ctl.release = counting_rel
        url = self._url()
        plan = self._plan(url, "adv-repeat")
        entry = self._entry("adv-repeat")
        handled, holder, entry = self._admit_and_run(
            handler, ctl, plan, "m", "client-a",
            entry)
        self.assertTrue(handled)
        self.assertEqual(Upstream.hits.get("error"), 5)
        self.assertEqual(entry.physical_attempt_count, 5)
        # Initial + 4 re-admits, each released exactly once.
        self.assertEqual(admissions["n"], 5)
        self.assertEqual(releases["n"], 5)
        self.assertEqual(holder.priority, 1)
        self.assertFalse(holder.held)
        self.assertEqual(self._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)
        # The request log was finalized exactly once by settlement.
        self.assertTrue(entry.timestamp_completed > 0)

    # -- P0-03: pre-handoff faults cannot leak the preflight hold --
    def _owned_service(self):
        from decimal import Decimal
        from gateway.accounting import (
            AccountingService, BudgetGuard, BudgetPeriod, BudgetScope,
            PriceTable, SpendLedger)
        from gateway.accounting.budgets import _Limit
        from gateway.accounting.pricing import ModelPrice
        ledger = SpendLedger()
        guard = BudgetGuard(ledger, (
            _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                   Decimal("10.00")),
            _Limit(BudgetScope.CLIENT, BudgetPeriod.DAILY,
                   Decimal("10.00"), client_identity="client-a"),
        ))
        service = AccountingService(
            ledger, guard,
            PriceTable(provider="probe", version="t1", rates={
                "m": ModelPrice(input_rate=Decimal("0.001"),
                                output_rate=Decimal("0.002"))}))
        return service, guard

    def _outstanding(self, guard):
        return [h for h in guard._holds if not h.released]

    def test_redactor_fault_releases_preflight_hold(self):
        # P0-03: the hold is owned from preflight. A fault between
        # preflight and coordinator handoff settles
        # CONFIRMED_NOT_EXECUTED instead of leaking.
        from unittest import mock
        Upstream.scenario = "ok"
        handler, ctl = self._live()
        service, guard = self._owned_service()
        url = self._url()
        plan = self._plan(url, "adv-own-redact", service=service)
        entry = self._entry("adv-own-redact")
        body = b'{"model": "m", "stream": false, "max_tokens": 50}'
        with mock.patch(
                "gateway.security.secrets.StreamingRedactor",
                side_effect=RuntimeError("redactor fault")):
            with self.assertRaises(RuntimeError):
                self._admit_and_run(
                    handler, ctl, plan, "m", "client-a", entry,
                    body=body)
        self.assertEqual(Upstream.hits.get("ok", 0), 0)
        self.assertEqual(self._outstanding(guard), [])

    def test_handoff_fault_releases_preflight_hold(self):
        # P0-03: the coordinator raising before any dispatch leaves
        # the hold provably unexecuted, never outstanding.
        from unittest import mock
        Upstream.scenario = "ok"
        handler, ctl = self._live()
        service, guard = self._owned_service()
        url = self._url()
        plan = self._plan(url, "adv-own-handoff", service=service)
        entry = self._entry("adv-own-handoff")
        body = b'{"model": "m", "stream": false, "max_tokens": 50}'
        with mock.patch(
                "gateway.runtime.coordinator.RequestCoordinator"
                ".execute_logical_request",
                side_effect=RuntimeError("handoff fault")):
            with self.assertRaises(RuntimeError):
                self._admit_and_run(
                    handler, ctl, plan, "m", "client-a", entry,
                    body=body)
        self.assertEqual(Upstream.hits.get("ok", 0), 0)
        self.assertEqual(self._outstanding(guard), [])


class AdmissionHolderReleaseFailureTests(unittest.TestCase):
    """P1-02: a failed controller release must not mark the ticket freed.

    The holder reports ``released`` only after the controller confirms.
    An unconfirmed release keeps the ticket attached (fail closed) so a
    later cleanup retries the SAME ticket; the controller's ticket-once
    guard turns a retried-after-success into a counted no-op, never a
    double decrement.
    """

    def _holder(self, handler, client="client-a", model="m"):
        holder = RequestCoordinator.AdmissionHolder(
            handler, client=client, route_model=model, priority=0)
        return holder

    def _admit(self, handler, entry, client="client-a", model="m"):
        ticket = handler._admit_request(entry, client, 0, model,
                                        timeout=10.0)
        self.assertIsNotNone(ticket)
        return ticket

    def test_release_failure_before_counter_keeps_ticket_held(self):
        # Fault BEFORE the controller touches capacity: the holder must
        # stay held, keep the ticket, and record the error -- never
        # silently report the slot as free.
        handler_ctl = CoordinatorReadmitAdversarialTests(
            "test_no_dispatch_without_admission")
        handler, ctl = handler_ctl._live()
        entry = handler_ctl._entry("p102-pre")
        holder = self._holder(handler)
        ticket = self._admit(handler, entry)
        holder.attach(ticket)
        fault = RuntimeError("release fault (pre-counter)")
        orig_rel = ctl.release
        calls = {"n": 0}

        def failing_rel(*args, **kwargs):
            calls["n"] += 1
            raise fault

        ctl.release = failing_rel
        try:
            with self.assertRaises(RuntimeError):
                holder.release()
        finally:
            ctl.release = orig_rel
        self.assertIs(holder.ticket, ticket)
        self.assertTrue(holder.held)
        self.assertFalse(holder.released)
        self.assertIs(holder.release_error, fault)
        self.assertEqual(holder.release_attempts, 1)
        self.assertEqual(calls["n"], 1)
        # Fail closed: capacity is still accounted occupied.
        self.assertEqual(handler_ctl._active(ctl), 1)
        # A later cleanup retries the SAME ticket and frees exactly
        # one slot: no leak, no double decrement.
        holder.release()
        self.assertTrue(holder.released)
        self.assertFalse(holder.held)
        self.assertIsNone(holder.release_error)
        self.assertEqual(holder.release_attempts, 2)
        self.assertEqual(handler_ctl._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    def test_release_failure_after_counter_retries_without_double_decrement(
            self):
        # Fault AFTER the controller freed the slot: the holder still
        # reports held (correctness unknown), and the retry hits the
        # controller's ticket-once guard -- one decrement total, never
        # two, with the duplicate counted as an anomaly.
        handler_ctl = CoordinatorReadmitAdversarialTests(
            "test_no_dispatch_without_admission")
        handler, ctl = handler_ctl._live()
        entry = handler_ctl._entry("p102-post")
        holder = self._holder(handler)
        holder.attach(self._admit(handler, entry))
        orig_rel = ctl.release

        def flaky_rel(*args, **kwargs):
            orig_rel(*args, **kwargs)
            raise RuntimeError("release fault (post-counter)")

        ctl.release = flaky_rel
        try:
            with self.assertRaises(RuntimeError):
                holder.release()
        finally:
            ctl.release = orig_rel
        self.assertTrue(holder.held)
        self.assertIsNotNone(holder.release_error)
        self.assertEqual(handler_ctl._active(ctl), 0)
        # Retry the same ticket: guard absorbs it, capacity untouched.
        holder.release()
        self.assertTrue(holder.released)
        self.assertEqual(handler_ctl._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 1)

    def test_already_released_release_is_noop_not_failure(self):
        # An idempotent already-released outcome makes zero controller
        # calls and records no error -- distinguishable from a failure.
        handler_ctl = CoordinatorReadmitAdversarialTests(
            "test_no_dispatch_without_admission")
        handler, ctl = handler_ctl._live()
        holder = self._holder(handler)
        calls = {"n": 0}
        orig_rel = ctl.release

        def counting_rel(*args, **kwargs):
            calls["n"] += 1
            return orig_rel(*args, **kwargs)

        ctl.release = counting_rel
        try:
            holder.release()  # never attached: no-op
            self.assertEqual(calls["n"], 0)
            self.assertEqual(holder.release_attempts, 0)
            self.assertIsNone(holder.release_error)
            entry = handler_ctl._entry("p102-noop")
            holder.attach(self._admit(handler, entry))
            holder.release()
            self.assertEqual(calls["n"], 1)
            holder.release()  # already released: no-op, not a failure
            self.assertEqual(calls["n"], 1)
            self.assertEqual(holder.release_attempts, 1)
            self.assertIsNone(holder.release_error)
        finally:
            ctl.release = orig_rel
        self.assertEqual(handler_ctl._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    def test_settle_delegation_completes_log_despite_release_failure(self):
        # Cleanup failure must not suppress subsequent cleanup: the
        # scope still closes and the log still finalizes exactly once,
        # while the release error propagates as fail-closed evidence.
        handler_ctl = CoordinatorReadmitAdversarialTests(
            "test_no_dispatch_without_admission")
        handler, ctl = handler_ctl._live()
        entry = handler_ctl._entry("p102-settle")
        holder = self._holder(handler)
        holder.attach(self._admit(handler, entry))
        resources = RequestResources()
        coord = RequestCoordinator(handler=handler)
        orig_rel = ctl.release

        def failing_rel(*args, **kwargs):
            raise RuntimeError("release fault (settle)")

        ctl.release = failing_rel
        try:
            with self.assertRaises(RuntimeError):
                coord.settle_delegation(holder, resources, entry)
        finally:
            ctl.release = orig_rel
        self.assertTrue(resources._closed)
        self.assertGreater(entry.timestamp_completed, 0)
        # Fail closed: the ticket is still held, capacity occupied.
        self.assertTrue(holder.held)
        self.assertIsNotNone(holder.release_error)
        self.assertEqual(handler_ctl._active(ctl), 1)
        # A later cleanup with a healthy controller frees the slot.
        coord.settle_delegation(holder, RequestResources(), entry)
        self.assertTrue(holder.released)
        self.assertEqual(handler_ctl._active(ctl), 0)

    def test_retry_reentry_release_failure_dispatches_no_second_attempt(
            self):
        # A failed ticket release aborts the retry instead of silently
        # continuing to re-admit and dispatch: exactly one upstream
        # attempt, and the final settle frees the slot once.
        handler_ctl = CoordinatorReadmitAdversarialTests(
            "test_no_dispatch_without_admission")
        # This class has no setUp scrubbing the shared socket oracle:
        # reset it explicitly so earlier "error"-scenario tests in the
        # file cannot leak hits into the exact-one-dispatch assertion.
        Upstream.hits = {}
        Upstream.last_headers = {}
        Upstream.last_body = b""
        Upstream.last_path = ""
        Upstream.hits_by_port = {}
        Upstream.headers_by_port = {}
        Upstream.body_by_port = {}
        Upstream.scenario = "error"
        handler, ctl = handler_ctl._live(
            long_failure_threshold=10, circuit_breaker_threshold=10)
        # Self-owned socket upstream: this class has no setUpClass
        # servers of its own, so serve Upstream locally.
        server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()
        try:
            url = "http://127.0.0.1:%d" % server.server_address[1]
            # _plan reads self.adapter, which only exists after the
            # other class's setUpClass: supply our own instance.
            handler_ctl.adapter = CutoverAdapter()
            handler_ctl.adapter.supports_retry = True
            plan = handler_ctl._plan(url, "p102-live")
            entry = handler_ctl._entry("p102-live")
            orig_rel = ctl.release
            state = {"fails_left": 1}

            def flaky_rel(*args, **kwargs):
                if state["fails_left"] > 0:
                    state["fails_left"] -= 1
                    raise RuntimeError("release fault (retry re-entry)")
                return orig_rel(*args, **kwargs)

            ctl.release = flaky_rel
            try:
                with self.assertRaises(RuntimeError):
                    handler_ctl._admit_and_run(
                        handler, ctl, plan, "m", "client-a", entry)
            finally:
                ctl.release = orig_rel
            # One dispatch only: the failed release never became a
            # silent re-admit, and settle retried the same ticket
            # exactly once.
            self.assertEqual(Upstream.hits.get("error"), 1)
            self.assertEqual(handler_ctl._active(ctl), 0)
            self.assertEqual(ctl._accounting_anomalies, 0)
        finally:
            server.shutdown()


class DeliveryFailureLiveTests(unittest.TestCase):
    """P1-03 live proofs: an upstream 200 the client never received is
    not end-to-end success. Upstream truth (attempt record, usage,
    spend, provider-health) stands; the logical outcome and the request
    log carry the downstream loss separately, with no second attempt
    and no second status line."""

    def _helper(self):
        return CoordinatorReadmitAdversarialTests(
            "test_no_dispatch_without_admission")

    def _reset_oracle(self, scenario):
        Upstream.hits = {}
        Upstream.last_headers = {}
        Upstream.last_body = b""
        Upstream.last_path = ""
        Upstream.hits_by_port = {}
        Upstream.headers_by_port = {}
        Upstream.body_by_port = {}
        Upstream.scenario = scenario

    def _run(self, helper, handler, ctl, plan, entry):
        return helper._admit_and_run(
            handler, ctl, plan, "m", "client-a", entry)

    def test_downstream_reset_after_upstream_success_is_not_success(self):
        # Every downstream write raises (client reset): the 200 was
        # produced upstream but never delivered. Exactly one upstream
        # attempt, provider usage preserved, log shows upstream
        # success versus downstream loss -- never "success".
        import io as _io

        helper = self._helper()
        self._reset_oracle("ok")
        handler, ctl = helper._live()
        helper.adapter = CutoverAdapter()

        class _ResetWFile(_io.BytesIO):
            writes = 0

            def write(self, b):
                type(self).writes += 1
                raise BrokenPipeError("downstream reset")

            def flush(self):
                pass

        handler.wfile = _ResetWFile()
        handler._client_is_disconnected = (
            lambda: handler.wfile.writes > 0)
        # Self-owned socket upstream (no setUpClass servers here).
        server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()
        try:
            url = "http://127.0.0.1:%d" % server.server_address[1]
            plan = helper._plan(url, "p103-reset")
            entry = helper._entry("p103-reset")
            handled, holder, entry = self._run(
                helper, handler, ctl, plan, entry)
        finally:
            server.shutdown()
        self.assertTrue(handled)
        self.assertEqual(Upstream.hits.get("ok"), 1)
        # End-to-end truth: the client never got the response.
        self.assertNotEqual(entry.final_gateway_outcome, "success")
        self.assertEqual(entry.upstream_outcome, "success")
        self.assertEqual(entry.downstream_outcome, "disconnected")
        self.assertEqual(entry.cancellation_cause, "client_disconnected")
        # Provider truth stands: the 200 attempt and its spend kept.
        self.assertEqual(entry.physical_attempt_count, 1)
        record = entry.physical_attempts[0]
        self.assertEqual(record["upstream_status"], 200)
        self.assertEqual(entry.actual_output_tokens, 7)
        self.assertEqual(entry.actual_input_tokens, 5)
        self.assertEqual(self._active_or_zero(helper, ctl), 0)

    def _active_or_zero(self, helper, ctl):
        try:
            return helper._active(ctl)
        except Exception:
            return 0

    def test_partial_body_write_closes_without_second_status(self):
        # Headers land, the body write dies mid-relay: the committed
        # wire owns the connection, so settle closes without a second
        # status line and reports delivery failure, not success.
        import io as _io

        helper = self._helper()
        self._reset_oracle("ok")
        handler, ctl = helper._live()
        helper.adapter = CutoverAdapter()
        server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()
        try:
            url = "http://127.0.0.1:%d" % server.server_address[1]
            # Phase 1: healthy baseline, so the header length is
            # measured, not guessed.
            plan = helper._plan(url, "p103-base")
            entry = helper._entry("p103-base")
            handled, _, entry = self._run(
                helper, handler, ctl, plan, entry)
            self.assertTrue(handled)
            self.assertEqual(entry.final_gateway_outcome, "success")
            raw_healthy = handler.wfile.getvalue()
            header_len = raw_healthy.index(b"\r\n\r\n") + 4

            # Phase 2: die a few body bytes after the headers.
            handler2, ctl2 = helper._live()

            class _DieMidBody(_io.BytesIO):
                failed = False

                def write(self, b):
                    if self.tell() >= header_len + 5:
                        type(self).failed = True
                        raise BrokenPipeError("mid-body reset")
                    return super().write(b)

                def flush(self):
                    pass

            handler2.wfile = _DieMidBody()
            handler2._client_is_disconnected = (
                lambda: _DieMidBody.failed)
            plan2 = helper._plan(url, "p103-partial")
            entry2 = helper._entry("p103-partial")
            handled2, _, entry2 = self._run(
                helper, handler2, ctl2, plan2, entry2)
        finally:
            server.shutdown()
        self.assertTrue(handled2)
        self.assertEqual(Upstream.hits.get("ok"), 2)
        raw = handler2.wfile.getvalue()
        # Exactly one status line on the wire: no second status after
        # commitment, and fewer body bytes than the healthy run.
        self.assertEqual(raw.count(b"HTTP/1.1 200"), 1)
        self.assertLess(len(raw), len(raw_healthy))
        self.assertNotEqual(entry2.final_gateway_outcome, "success")
        self.assertEqual(entry2.upstream_outcome, "success")
        self.assertEqual(entry2.downstream_outcome, "disconnected")
        self.assertEqual(entry2.physical_attempts[0]["upstream_status"],
                         200)
        self.assertEqual(entry2.actual_output_tokens, 7)

    def test_coordinator_delivery_error_without_commit_still_delivers(self):
        # The coordinator saw the delivery callback raise before
        # anything committed: the wire is clean, so settle gets one
        # delivery chance. The client receives the full body (truthful
        # downstream 200) while the log still records that the first
        # delivery failed -- coordinator truth and wire truth agree.
        from types import SimpleNamespace
        from unittest import mock

        helper = self._helper()
        self._reset_oracle("ok")
        handler, ctl = helper._live()
        helper.adapter = CutoverAdapter()
        server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()
        try:
            url = "http://127.0.0.1:%d" % server.server_address[1]
            plan = helper._plan(url, "p103-redeliver")
            entry = helper._entry("p103-redeliver")
            ok_result = SimpleNamespace(
                status=200, headers={}, body=b'{"ok": true}',
                error=None, terminal_incomplete=False, events=())
            outcome = SimpleNamespace(
                status="failed",
                reason=("delivery failed: RuntimeError: relay blew up "
                        "before commit (upstream 200 accepted)"),
                result=ok_result, attempts=1,
                attempt_ids=("p103-redeliver#a1",))
            with mock.patch.object(
                    RequestCoordinator, "execute_logical_request",
                    return_value=outcome):
                handled, _, entry = self._run(
                    helper, handler, ctl, plan, entry)
        finally:
            server.shutdown()
        self.assertTrue(handled)
        _status, _head, downstream_body = helper._downstream(handler)
        self.assertEqual(_status, 200)
        self.assertEqual(downstream_body, b'{"ok": true}')
        # Wire truth: the bytes landed. Log truth: the first delivery
        # failed but upstream succeeded.
        self.assertEqual(entry.upstream_outcome, "success")
        self.assertEqual(entry.downstream_outcome, "delivery_failed")
        self.assertEqual(entry.downstream_status, 200)


class OutputExposureLiveTests(unittest.TestCase):
    """P1-04 live proofs: a priced output ceiling must be enforced.

    A missing client cap is propagated into the translated provider
    request (so the provider enforces what accounting reserved);
    verbatim traffic cannot carry a propagated cap, so an
    unenforceable operator default prices as unbounded (strict
    denies); the routed adapter's maximum -- not another account's --
    prices and bounds each request."""

    def _helper(self):
        return CoordinatorReadmitAdversarialTests(
            "test_no_dispatch_without_admission")

    def _reset_oracle(self, scenario):
        Upstream.hits = {}
        Upstream.last_headers = {}
        Upstream.last_body = b""
        Upstream.last_path = ""
        Upstream.hits_by_port = {}
        Upstream.headers_by_port = {}
        Upstream.body_by_port = {}
        Upstream.scenario = scenario

    def _serve(self):
        server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()
        return server

    def _capped_adapter(self, max_output_tokens):
        helper = self._helper()
        helper.adapter = CutoverAdapter()
        base_caps = helper.adapter.capabilities()

        class _Capped(CutoverAdapter):
            def capabilities(self):
                caps = base_caps
                return caps.__class__(
                    **{**caps.__dict__,
                       "extras": {"max_output_tokens": max_output_tokens}})

        return _Capped()

    def test_missing_client_cap_injects_operator_default_upstream(self):
        # No client cap, operator default 100, strict enforcement: the
        # provider request must carry max_tokens=100 (the same number
        # that priced the reservation) -- otherwise the provider could
        # generate past the reservation unbounded.
        helper = self._helper()
        self._reset_oracle("ok")
        service, _guard = helper._owned_service()
        handler, ctl = helper._live(default_max_output_tokens=100)
        helper.adapter = CutoverAdapter()
        server = self._serve()
        try:
            url = "http://127.0.0.1:%d" % server.server_address[1]
            plan = helper._plan(url, "p104-inject", service=service)
            entry = helper._entry("p104-inject")
            handled, _, entry = helper._admit_and_run(
                handler, ctl, plan, "m", "client-a", entry)
        finally:
            server.shutdown()
        self.assertTrue(handled)
        self.assertEqual(
            self._status(handler), 200)
        sent = json.loads(Upstream.last_body.decode("utf-8"))
        # Pre-fix the provider request carried no cap at all.
        self.assertEqual(sent.get("max_tokens"), 100)

    def test_passthrough_unenforceable_default_denies_with_zero_dispatch(
            self):
        # Verbatim traffic cannot carry a propagated cap: an operator
        # default prices as unbounded, and strict enforcement denies
        # before dispatch with zero upstream contact. (Pre-fix the
        # request dispatched under-reserved.)
        helper = self._helper()
        self._reset_oracle("ok")
        service, _guard = helper._owned_service()
        handler, ctl = helper._live(default_max_output_tokens=100)
        helper.adapter = CutoverAdapter()
        handler.path = "/v1/embeddings"
        handler.requestline = "POST /v1/embeddings HTTP/1.1"
        server = self._serve()
        try:
            url = "http://127.0.0.1:%d" % server.server_address[1]
            plan = helper._plan(url, "p104-verbatim", service=service)
            entry = helper._entry("p104-verbatim")
            handled, holder, entry = helper._admit_and_run(
                handler, ctl, plan, "m", "client-a", entry,
                body=b'{"model": "m", "input": "hi"}')
        finally:
            server.shutdown()
        self.assertTrue(handled)
        self.assertEqual(self._status(handler), 429)
        payload = json.loads(
            self._body(handler).decode("utf-8"))
        self.assertEqual(payload["error"]["code"],
                         "GATEWAY_BUDGET_EXCEEDED")
        self.assertEqual(sum(Upstream.hits.values()), 0)
        self.assertFalse(holder.held)

    def test_declared_cap_never_overwritten_by_priced_alias(self):
        # Conflicting aliases price the largest (500) but the
        # provider-enforced field keeps the client's own max_tokens=10
        # -- the gateway must never widen a client declaration.
        helper = self._helper()
        self._reset_oracle("ok")
        service, _guard = helper._owned_service()
        handler, ctl = helper._live(default_max_output_tokens=100)
        helper.adapter = self._capped_adapter(4000)
        server = self._serve()
        try:
            url = "http://127.0.0.1:%d" % server.server_address[1]
            plan = helper._plan(url, "p104-declared", service=service)
            entry = helper._entry("p104-declared")
            body = (b'{"model": "m", "stream": false, '
                    b'"max_tokens": 10, "max_completion_tokens": 500}')
            handled, _, entry = helper._admit_and_run(
                handler, ctl, plan, "m", "client-a", entry, body=body)
        finally:
            server.shutdown()
        self.assertTrue(handled)
        self.assertEqual(self._status(handler), 200)
        sent = json.loads(Upstream.last_body.decode("utf-8"))
        self.assertEqual(sent.get("max_tokens"), 10)

    def test_routed_adapter_max_prices_and_bounds_request(self):
        # The routed adapter's hard maximum (250), not the operator
        # default (100) and not the other account's maximum (4000),
        # prices the reservation AND bounds the provider request.
        # (Pre-fix the provider request carried no cap at all.)
        helper = self._helper()
        self._reset_oracle("ok")
        service, _guard = helper._owned_service()
        handler, ctl = helper._live(default_max_output_tokens=100)
        adapter_a = self._capped_adapter(4000)
        adapter_b = self._capped_adapter(250)
        server = self._serve()
        try:
            url = "http://127.0.0.1:%d" % server.server_address[1]
            helper.adapter = adapter_a
            plan = helper._plan(url, "p104-routed", service=service)
            plan.generation.provider_adapters = {
                "a": adapter_a, "b": adapter_b}
            plan.target.provider = "b"
            plan.target.account = "b"
            entry = helper._entry("p104-routed")
            handled, _, entry = helper._admit_and_run(
                handler, ctl, plan, "m", "client-a", entry)
        finally:
            server.shutdown()
        self.assertTrue(handled)
        self.assertEqual(self._status(handler), 200)
        sent = json.loads(Upstream.last_body.decode("utf-8"))
        self.assertEqual(sent.get("max_tokens"), 250)

    @staticmethod
    def _status(handler):
        raw = handler.wfile.getvalue()
        head, _, _ = raw.partition(b"\r\n\r\n")
        return int(head.split(b"\r\n", 1)[0].split(b" ", 2)[1])

    @staticmethod
    def _body(handler):
        raw = handler.wfile.getvalue()
        _, _, body = raw.partition(b"\r\n\r\n")
        if b"chunked" in raw.split(b"\r\n\r\n", 1)[0].lower():
            out, pos = bytearray(), 0
            while True:
                end = body.index(b"\r\n", pos)
                size = int(body[pos:end].split(b";", 1)[0].strip(), 16)
                pos = end + 2
                if size == 0:
                    break
                out += body[pos:pos + size]
                pos += size + 2
            return bytes(out)
        return body


class RouteDisableDispatchTests(unittest.TestCase):
    """Dispatch-boundary fencing for operator route disable.

    A disable acknowledged while a request is already admitted must deny
    the physical upstream dispatch (zero upstream contact), even though
    credential binding and admission already succeeded.

    Composition (not inheritance): reuses the live-harness helpers of
    CoordinatorReadmitAdversarialTests without re-running its suite.
    """

    @classmethod
    def setUpClass(cls):
        CoordinatorReadmitAdversarialTests.setUpClass()

    @classmethod
    def tearDownClass(cls):
        CoordinatorReadmitAdversarialTests.tearDownClass()

    def setUp(self):
        from gateway.credentials import route_state
        with route_state._lock:
            self._route_snap = (
                route_state._known,
                dict(route_state._disabled),
                dict(route_state._versions))

    def tearDown(self):
        from gateway.credentials import route_state
        known, disabled, versions = self._route_snap
        with route_state._lock:
            route_state._known = known
            route_state._disabled.clear()
            route_state._disabled.update(disabled)
            route_state._versions.clear()
            route_state._versions.update(versions)

    def _h(self):
        helper = CoordinatorReadmitAdversarialTests()
        helper.setUp()
        return helper

    def test_disable_mid_flight_denies_dispatch(self):
        helper = self._h()
        from gateway.credentials import route_state
        Upstream.scenario = "ok"
        handler, ctl = helper._live()
        route_state.register_known_environments(["test-env"])
        self.addCleanup(route_state.enable_route, "test-env")
        fired = []

        def _disable_once():
            if not fired:
                fired.append(True)
                route_state.disable_route("test-env")
            return False

        handler._client_is_disconnected = _disable_once
        url = helper._url()
        plan = helper._plan(url, "leak-disable-midflight")
        entry = helper._entry("leak-disable-midflight")
        handled, holder, entry = helper._admit_and_run(
            handler, ctl, plan, "m", "client-a",
            entry)
        self.assertTrue(handled)
        self.assertTrue(fired, "disable hook must fire during execution")
        status, _head, downstream_body = helper._downstream(handler)
        self.assertEqual(status, 503)
        payload = json.loads(downstream_body.decode("utf-8"))
        self.assertEqual(payload["error"]["code"],
                         "GATEWAY_ROUTE_DISABLED")
        self.assertEqual(Upstream.hits.get("ok", 0), 0)
        self.assertFalse(holder.held)
        self.assertEqual(helper._active(ctl), 0)
        self.assertEqual(ctl._accounting_anomalies, 0)

    def test_disable_unknown_route_rejected(self):
        from gateway.credentials import route_state
        from gateway.credentials.route_state import UnknownRouteError
        # Once the process publishes its closed environment set (as
        # production startup does), typos are refused, not silently
        # administered.
        route_state.register_known_environments(["test-env"])
        with self.assertRaises(UnknownRouteError):
            route_state.disable_route("no-such-route-xyz")
        with self.assertRaises(UnknownRouteError):
            route_state.enable_route("no-such-route-xyz")

    def test_registry_failure_fails_closed(self):
        from unittest import mock
        from gateway.credentials import route_state
        from gateway.credentials.route_state import RouteDisabledError
        # A corrupted registry mapping must deny the route (raising),
        # never read as "not disabled".
        with mock.patch.object(route_state, "_disabled", None):
            with self.assertRaises(RouteDisabledError):
                route_state.require_route_enabled("test-env")


if __name__ == "__main__":
    unittest.main()
