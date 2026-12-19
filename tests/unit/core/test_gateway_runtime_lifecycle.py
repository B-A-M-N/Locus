"""Wave 4 R6: deterministic execution -- lifecycle as sole retry authority.

Proves the transport never invents execution certainty (only DNS/refused
paths prove NOT_SENT; timeouts, resets, broken pipes and TLS failures are
UNKNOWN), the coordinator replays only lifecycle-authorized attempts
(UNKNOWN terminates UNCERTAIN exactly once, committed output is never
replayed), and fault-injected live failures show no unsafe replay, one
logical terminal outcome and balanced leases.
"""

from __future__ import annotations

import errno
import socket
import struct
import threading
import unittest
import urllib.error
import urllib.request
from http.server import HTTPServer
from pathlib import Path
from types import SimpleNamespace
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

import fi_gateway
from fi_gateway import GatewayConfig, GatewayHandler
from gateway.credentials.manager import CredentialManager
from gateway.lifecycle import (
    ExecutionOutcome,
    LogicalRequest,
    RequestState,
    RetryDecision,
    TerminalAlreadyRecorded,
)
from gateway.runtime.coordinator import RequestCoordinator
from gateway.transport import (
    OutcomeEvidence, classify_dispatch_url_error, classify_url_error_reason,
)


SECRET = "managed-secret-r6-001"


def closed_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class ClassifyUrlErrorTests(unittest.TestCase):
    """Only provably pre-dispatch failures are NOT_SENT."""

    def test_dns_and_refused_prove_not_sent(self):
        self.assertIs(
            classify_url_error_reason(socket.gaierror("nodename nor servname")),
            OutcomeEvidence.NOT_SENT)
        self.assertIs(
            classify_url_error_reason(ConnectionRefusedError("refused")),
            OutcomeEvidence.NOT_SENT)
        for code in (errno.ECONNREFUSED, errno.EHOSTUNREACH,
                     errno.ENETUNREACH, errno.EHOSTDOWN, errno.ENETDOWN):
            with self.subTest(errno=code):
                self.assertIs(
                    classify_url_error_reason(OSError(code, "down")),
                    OutcomeEvidence.NOT_SENT)

    def test_post_send_failures_are_unknown(self):
        import ssl

        ambiguous = [
            TimeoutError("timed out"),
            socket.timeout("timed out"),
            ConnectionResetError("rst"),
            BrokenPipeError("pipe"),
            ConnectionAbortedError("aborted"),
            ssl.SSLError("tls failed"),
            OSError(errno.ETIMEDOUT, "timeout"),
            OSError(errno.ECONNRESET, "reset"),
            OSError(errno.EPIPE, "pipe"),
            ValueError("weird"),
            "a string reason",
            None,
        ]
        for reason in ambiguous:
            with self.subTest(reason=repr(reason)):
                self.assertIs(
                    classify_url_error_reason(reason),
                    OutcomeEvidence.UNKNOWN)

    def test_dispatch_phase_overrides_pre_dispatch_errno(self):
        unreachable = OSError(errno.ENETUNREACH, "network unreachable")
        for phase in ("request_write", "response_headers", "mid_body"):
            with self.subTest(phase=phase):
                self.assertIs(
                    classify_dispatch_url_error(unreachable, phase=phase),
                    OutcomeEvidence.UNKNOWN)
        self.assertIs(
            classify_dispatch_url_error(unreachable, phase="connect_tls"),
            OutcomeEvidence.NOT_SENT)
        self.assertIs(
            classify_dispatch_url_error(unreachable, phase="unknown"),
            OutcomeEvidence.UNKNOWN)
        # DNS lookup is known to precede any socket write even when a
        # transport cannot supply the finer-grained phase.
        self.assertIs(
            classify_dispatch_url_error(
                socket.gaierror("nodename nor servname"), phase="unknown"),
            OutcomeEvidence.NOT_SENT)

    def test_lifecycle_shares_the_transport_vocabulary(self):
        self.assertIs(ExecutionOutcome, OutcomeEvidence)


def drive_to_admitted(logical: LogicalRequest,
                      attempt_number: int = 1):
    logical.transition(RequestState.AUTHORIZED, "t")
    logical.transition(RequestState.ROUTED, "t")
    logical.pin_selection("freeinference", "cred-1", "1")
    logical.transition(RequestState.QUEUED, "t")
    logical.transition(RequestState.ADMITTED, "t")
    attempt = logical.begin_attempt()
    assert attempt.number == attempt_number
    return attempt


class CoordinatorDecideTests(unittest.TestCase):
    """The coordinator executes only lifecycle-authorized attempts."""

    def setUp(self):
        self.coordinator = RequestCoordinator(SimpleNamespace())

    def test_unknown_outcome_terminates_uncertain_exactly_once(self):
        # v2 contract: an unobserved dispatch is never replayed. The
        # legacy path (lifecycle_v2=False) retries UNKNOWN per the old
        # transient policy; this test pins the safe default explicitly.
        logical = LogicalRequest()
        attempt = drive_to_admitted(logical)
        logical.complete_attempt(
            attempt, status=0, outcome_category="transport",
            execution_outcome=ExecutionOutcome.UNKNOWN)
        verdict, decision = self.coordinator.decide_after_failure(
            logical, attempt, lifecycle_v2=True)
        self.assertEqual(verdict, "uncertain")
        self.assertEqual(decision.action, RetryDecision.UNCERTAIN_OUTCOME)
        self.assertIs(logical.terminal_state, RequestState.UNCERTAIN)
        # A second verdict after the terminal outcome refuses -- it never
        # re-records, never replays, never raises.
        verdict2, decision2 = self.coordinator.decide_after_failure(
            logical, attempt)
        self.assertEqual(verdict2, "refuse")
        self.assertIs(logical.terminal_state, RequestState.UNCERTAIN)
        with self.assertRaises(TerminalAlreadyRecorded):
            logical.transition(RequestState.FAILED, "late")

    def test_retryable_not_sent_is_retried(self):
        logical = LogicalRequest()
        attempt = drive_to_admitted(logical)
        logical.complete_attempt(
            attempt, status=0, outcome_category="connection",
            execution_outcome=ExecutionOutcome.NOT_SENT)
        verdict, decision = self.coordinator.decide_after_failure(
            logical, attempt)
        self.assertEqual(verdict, "retry")
        self.assertTrue(decision.allowed)

    def test_committed_output_is_never_replayed(self):
        logical = LogicalRequest()
        attempt = drive_to_admitted(logical)
        logical.commit_output("headers sent")
        logical.complete_attempt(
            attempt, status=0, outcome_category="connection",
            execution_outcome=ExecutionOutcome.NOT_SENT)
        verdict, _ = self.coordinator.decide_after_failure(logical, attempt)
        self.assertEqual(verdict, "refuse")

    def test_non_idempotent_operation_retries_when_proven_not_sent(self):
        logical = LogicalRequest()
        attempt = drive_to_admitted(logical)
        logical.complete_attempt(
            attempt, status=0, outcome_category="connection",
            execution_outcome=ExecutionOutcome.NOT_SENT)
        verdict, decision = self.coordinator.decide_after_failure(
            logical, attempt, idempotent=False)
        self.assertEqual(verdict, "retry")
        self.assertEqual(decision.action, RetryDecision.RETRY_ALLOWED)

    def test_exhausted_budget_refuses(self):
        logical = LogicalRequest()
        attempt = drive_to_admitted(logical)
        logical.complete_attempt(
            attempt, status=429, outcome_category=None,
            execution_outcome=ExecutionOutcome.NOT_SENT)
        verdict, _ = self.coordinator.decide_after_failure(
            logical, attempt, max_attempts=1)
        self.assertEqual(verdict, "refuse")


class RawUpstream:
    """Minimal fault-injecting TCP upstream: counts connections."""

    def __init__(self, behavior):
        self.behavior = behavior  # fn(conn) -> None
        self.hits = 0
        self._stop = threading.Event()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.thread = threading.Thread(target=self._serve, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def _serve(self):
        self.sock.settimeout(0.2)
        while not self._stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            self.hits += 1
            try:
                self.behavior(conn)
            except OSError:
                pass
            finally:
                try:
                    conn.close()
                except OSError:
                    pass

    def stop(self):
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass


def read_http_request(conn: socket.socket) -> bytes:
    conn.settimeout(5)
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(65536)
        if not chunk:
            break
        data += chunk
    head, _, rest = data.partition(b"\r\n\r\n")
    length = 0
    for line in head.split(b"\r\n"):
        if line.lower().startswith(b"content-length:"):
            length += int(line.split(b":", 1)[1].strip() or 0)
    while len(rest) < length:
        chunk = conn.recv(65536)
        if not chunk:
            break
        rest += chunk
    return head + b"\r\n\r\n" + rest


def rst_close(conn: socket.socket) -> None:
    conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                    struct.pack("ii", 1, 0))
    try:
        conn.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


class LiveDeterministicExecutionTests(unittest.TestCase):
    """Fault injection through the real gateway: no unsafe replay, one
    terminal outcome, balanced leases."""

    def setUp(self):
        self.saved = {
            name: getattr(GatewayHandler, name, None)
            for name in (
                "config", "admission_controller", "admission_controllers",
                "environments", "credential_manager", "model_router",
                "provider_adapter", "environment_adapters",
                "principal_resolver", "operational_views", "health_service",
                "config_manager", "log_file_handle", "runtime",
                "lifecycle_v2",
            )
        }
        self.upstreams = []
        self.manager = CredentialManager()
        self.record = self.manager.register(
            "freeinference", "freeinference", SECRET, actor="op")
        GatewayHandler.credential_manager = self.manager
        GatewayHandler.model_router = None
        GatewayHandler.provider_adapter = None
        GatewayHandler.environment_adapters = None
        GatewayHandler.operational_views = None
        GatewayHandler.health_service = None
        GatewayHandler.config_manager = None
        GatewayHandler.log_file_handle = None
        GatewayHandler.runtime = None
        GatewayHandler.lifecycle_v2 = True
        from gateway.security import PrincipalResolver

        GatewayHandler.principal_resolver = PrincipalResolver()

    def start_gateway(self, upstream_url: str, **config_kw):
        config_kw.setdefault("log_enabled", False)
        config = GatewayConfig(upstream=upstream_url, **config_kw)
        from fi_gateway import build_controllers
        from gateway.config import resolve_environments

        controllers = build_controllers(config)
        GatewayHandler.config = config
        GatewayHandler.admission_controller = controllers.get("freeinference")
        GatewayHandler.admission_controllers = controllers
        GatewayHandler.environments = resolve_environments(config)
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.server = server
        self.port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()
        return self

    def tearDown(self):
        for upstream in self.upstreams:
            upstream.stop()
        try:
            self.server.shutdown()
        except AttributeError:
            pass
        for controller in GatewayHandler.admission_controllers.values():
            try:
                controller.close()
            except Exception:
                pass
        for name, value in self.saved.items():
            try:
                setattr(GatewayHandler, name, value)
            except Exception:
                pass
        self.assertEqual(
            self.manager.inflight_count(
                self.record.credential_id, self.record.version), 0)

    def _post(self, payload: bytes):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/v1/chat/completions",
            data=payload, method="POST",
            headers={"Content-Type": "application/json",
                     "X-FI-Local-Client": "freeze-test"},
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    @staticmethod
    def _body(model: str = "code-fast") -> bytes:
        import json

        return json.dumps(
            {"model": model, "messages": [{"role": "user",
                                           "content": "hi"}]}).encode()

    def test_refused_connection_is_not_sent_and_retried(self):
        self.start_gateway(f"http://127.0.0.1:{closed_port()}")
        status, body = self._post(self._body())
        # A connect-phase failure is retried per policy, then surfaces as a
        # gateway-side transport error -- never as an uncertain outcome.
        self.assertIn(status, (502, 503))
        self.assertNotIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)

    def test_timeout_after_send_is_uncertain_not_replayed(self):
        def stall(conn):
            read_http_request(conn)
            conn.settimeout(10)
            try:
                conn.recv(1)
            except socket.timeout:
                pass

        upstream = RawUpstream(stall).start()
        self.upstreams.append(upstream)
        self.start_gateway(f"http://127.0.0.1:{upstream.port}",
                           response_header_timeout=2.0)
        status, body = self._post(self._body())
        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)
        # No replay: exactly one dispatch reached the upstream.
        self.assertEqual(upstream.hits, 1)

    def test_reset_after_send_is_uncertain_not_replayed(self):
        def reset(conn):
            read_http_request(conn)
            rst_close(conn)

        upstream = RawUpstream(reset).start()
        self.upstreams.append(upstream)
        self.start_gateway(f"http://127.0.0.1:{upstream.port}")
        status, body = self._post(self._body())
        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)
        self.assertEqual(upstream.hits, 1)

    def test_truncated_200_is_an_error_never_a_success(self):
        # The upstream promised 200 bytes and delivered a fragment. The
        # execution outcome is KNOWN (200 headers arrived) and nothing was
        # committed downstream, so policy permits a retry of the
        # idempotent attempt -- but the logical request must never report
        # the fragment as a completed success.
        partial = b'{"id":"x","content":"half'

        def truncate(conn):
            read_http_request(conn)
            conn.sendall(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                b"Content-Length: 200\r\nConnection: close\r\n\r\n")
            conn.sendall(partial)
            rst_close(conn)

        upstream = RawUpstream(truncate).start()
        self.upstreams.append(upstream)
        self.start_gateway(f"http://127.0.0.1:{upstream.port}")
        status, body = self._post(self._body())
        self.assertIn(status, (502, 503, 504))
        self.assertIn(b"error", body)
        self.assertNotIn(b'"content":"ok"', body)

    def test_sse_truncation_after_commit_is_not_replayed(self):
        # Once SSE bytes are committed downstream, no failure may trigger
        # another physical attempt: the client already owns a prefix of the
        # stream and a replay would duplicate it.
        first_event = b'data: {"content":"a"}\n\n'

        def truncate_stream(conn):
            read_http_request(conn)
            conn.sendall(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                b"Connection: close\r\n\r\n")
            conn.sendall(first_event)
            rst_close(conn)

        upstream = RawUpstream(truncate_stream).start()
        self.upstreams.append(upstream)
        self.start_gateway(f"http://127.0.0.1:{upstream.port}")
        import json as _json

        payload = _json.dumps(
            {"model": "code-fast", "messages": [{"role": "user",
                                                 "content": "hi"}],
             "stream": True}).encode()
        status, body = self._post(payload)
        self.assertEqual(status, 200)
        self.assertIn(b'"content":"a"', body)
        self.assertEqual(upstream.hits, 1)


if __name__ == "__main__":
    unittest.main()
