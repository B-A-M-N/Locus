"""Wave C (streaming): wire-frame bound, terminal truth, no-replay, release.

Failing-first regressions for the streaming workstream. Each defect test
below was written to FAIL against the pre-fix code for the stated reason;
verification/characterization tests that pass pre-fix are labeled as such.
All evidence classes here are synthetic (in-process fakes and loopback
fixtures); nothing here exercises a live provider.
"""

from __future__ import annotations

import io
import json
import os
import sys
import time
import unittest
from types import SimpleNamespace
from unittest import mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from verify._harness import running_upstream
from tests.integration.gateway.test_gateway_integration_phase25 import (
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)

from gateway.credentials.manager import CredentialManager


UPSTREAM_SECRET = "upstream-secret-wp-c-stream-001"
ENV = "freeinference"

WIRE_CAP_DEFAULT = 1024 * 1024


def _wire_writer(wfile, *, sse=True, cap=None, disconnected=False):
    from gateway.runtime.http_wire_delivery import (
        HTTPWireContext, HTTPWireWriter,
    )
    state = {
        "bytes_relayed": 0, "bytes_committed": 0,
        "downstream_write_block_ms": 0.0,
        "downstream_write_count": 0,
        "downstream_write_attempt_bytes": 0,
        "downstream_first_write_monotonic": None,
        "downstream_last_write_monotonic": None,
        "upstream_is_sse": sse,
        "write_failed": False,
        "downstream_disconnected": False,
        "streamed_raw": False,
    }
    handler = mock.Mock()
    handler.wfile = wfile
    handler.connection = None
    handler._client_is_disconnected.return_value = disconnected
    if cap is None:
        handler.config = mock.Mock()
        handler.config.max_sse_event_size = mock.Mock()  # unusable -> default
    else:
        handler.config = SimpleNamespace(
            max_sse_event_size=cap, downstream_write_timeout=30.0)
    context = HTTPWireContext(
        handler=handler, state=state, downstream_secrets=None,
        route_model="m", request_id="r", client="c",
        environment="e", views=None, observe=lambda *a, **k: None,
        downstream_may_emit_status=lambda s: True, log_entry=None)
    return HTTPWireWriter(context), state


class LiveWireBoundTests(unittest.TestCase):
    """Composed P1: released prefix + unterminated oversized frame.

    Loopback upstream, real gateway path. The valid prefix releases
    precommit (live relay); the boundary-free blob that follows must
    fail bounded: prompt interruption terminal, complete prefix kept,
    invalid tail never relayed, no [DONE], one dispatch, admission and
    credential lease released. The upstream-cancellation assertion
    (accepted chunk count) fails pre-fix because the unbounded wire
    buffer drains the whole blob instead of aborting it.
    """

    def _start(self, upstream, **config_overrides):
        config = _base_config(upstream.url, **_AUTH, **config_overrides)
        controllers = _controllers_for(config, {ENV: upstream.url})
        self.manager = CredentialManager()
        self.record = self.manager.register(
            ENV, ENV, UPSTREAM_SECRET, actor="op")
        from gateway.providers.freeinference import FreeInferenceAdapter
        gateway = GatewayFixture(
            config, controllers=controllers, manager=self.manager,
            adapter=FreeInferenceAdapter(),
            adapter_terminal_detection=True).start()
        self.addCleanup(gateway.stop)
        self.gateway = gateway
        return gateway

    def tearDown(self):
        if not hasattr(self, "manager"):
            return
        self.assertEqual(
            self.manager.inflight_count(
                self.record.credential_id, self.record.version), 0)

    def test_released_prefix_then_unbounded_frame_fails_truthfully(self):
        created = (
            b'event: response.created\ndata: {"type":"response.created",'
            b'"response":{"id":"r-wp-c","status":"in_progress"}}\n\n')
        delta = (
            b'event: response.output_text.delta\ndata: '
            b'{"type":"response.output_text.delta","output_index":0,'
            b'"content_index":0,"delta":"OK"}\n\n')
        total_chunks = 192
        accepted = {"count": 0}

        def created_then_unbounded(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(created + delta)
            handler.wfile.flush()
            blob = b"z" * 32768
            try:
                for _ in range(total_chunks):
                    handler.wfile.write(blob)
                    handler.wfile.flush()
                    accepted["count"] += 1
                    time.sleep(0.005)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            return None

        with mock.patch.dict(os.environ, {"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
            with running_upstream(created_then_unbounded) as upstream:
                gateway = self._start(upstream)
                status, _headers, body = gateway.post(
                    "/v1/responses", json.dumps({
                        "model": "MiniMax-M3.1-Flash", "input": "Reply OK.",
                        "stream": True,
                    }).encode(),
                    {"Accept": "text/event-stream",
                     "X-Request-ID": "wp-c-wire-bound"})
                self.assertEqual(status, 200, body[:400])
                # Complete prefix preserved, exactly one truthful
                # terminal, invalid tail never relayed.
                self.assertIn(b'"status":"in_progress"', body)
                self.assertIn(b'"delta":"OK"', body)
                self.assertIn(b"upstream_stream_interrupted", body)
                self.assertNotIn(b"[DONE]", body)
                self.assertNotIn(b"z" * 4096, body)
                self.assertLess(
                    len(body), WIRE_CAP_DEFAULT + 65536,
                    "client received more than one bounded frame + marker")
                # The gateway must abort the unbounded upstream instead
                # of draining it into the wire buffer: pre-fix the
                # responder writes every chunk successfully.
                self.assertLess(
                    accepted["count"], total_chunks,
                    "gateway drained the unbounded frame instead of "
                    "failing bounded")
                self.assertEqual(upstream.hit_count(), 1)
                self.assertEqual(
                    gateway.controllers[ENV].get_status()["active_upstream"],
                    0)


class WireFrameBoundTests(unittest.TestCase):
    """P1: the SSE wire-boundary buffer must be explicitly bounded.

    Pre-fix behavior: write_stream_bytes extends sse_wire_pending with
    every raw chunk and only compacts it on a complete SSE boundary, so
    a boundary-free upstream grows the buffer without bound (only the
    far larger total-stream bound stops it). These tests fail pre-fix
    because no wire-level cap exists.
    """

    def test_wire_pending_bounded_without_boundary(self):
        wfile = mock.Mock()
        writer, state = _wire_writer(wfile)
        chunk = b"x" * (64 * 1024)
        peak = 0
        breached = False
        for _ in range(20):  # 1.25 MiB total, no SSE boundary anywhere
            ok = writer.write_stream_bytes(chunk)
            peak = max(peak, len(state.get("sse_wire_pending") or b""))
            if not ok:
                breached = True
                break
        self.assertTrue(
            breached,
            "wire writer never stopped an unterminated 1.25 MiB SSE frame")
        self.assertLessEqual(
            peak, WIRE_CAP_DEFAULT,
            "wire pending buffer exceeded the event-size bound")

    def test_wire_cap_derives_from_configured_max_sse_event_size(self):
        wfile = mock.Mock()
        writer, state = _wire_writer(wfile, cap=64 * 1024)
        chunk = b"y" * 4096
        peak = 0
        breached = False
        for _ in range(32):  # 128 KiB total, no boundary
            ok = writer.write_stream_bytes(chunk)
            peak = max(peak, len(state.get("sse_wire_pending") or b""))
            if not ok:
                breached = True
                break
        self.assertTrue(
            breached, "wire writer ignored the configured 64 KiB event bound")
        self.assertLessEqual(
            peak, 64 * 1024,
            "wire pending buffer exceeded the configured event bound")

    def test_wire_breach_keeps_prefix_discards_tail_writes_single_marker(self):
        from gateway.runtime.http_wire_delivery import (
            UPSTREAM_STREAM_INTERRUPTED_EVENT,
        )
        wfile = io.BytesIO()
        writer, state = _wire_writer(wfile)
        prefix = b'data: {"content":"answer"}\n\n'
        self.assertTrue(writer.write_stream_bytes(prefix))
        tail = b"z" * (WIRE_CAP_DEFAULT + 64 * 1024)  # no boundary
        self.assertFalse(
            writer.write_stream_bytes(tail),
            "oversized unterminated frame must fail the wire write")
        # The invalid tail must never reach the client, must never be
        # concatenated with the terminal marker, and must not count as
        # relayed bytes.
        on_wire = wfile.getvalue()
        self.assertEqual(on_wire, prefix)
        self.assertNotIn(b"z" * 64, on_wire)
        self.assertNotIn(b"[DONE]", on_wire)
        self.assertEqual(state["bytes_relayed"], len(prefix))
        self.assertEqual(state["bytes_committed"], len(prefix))
        # One truthful terminal: the incomplete tail is discarded, the
        # marker is written exactly once.
        self.assertTrue(writer.write_interruption_marker())
        on_wire = wfile.getvalue()
        self.assertEqual(on_wire, prefix + UPSTREAM_STREAM_INTERRUPTED_EVENT)
        self.assertEqual(on_wire.count(UPSTREAM_STREAM_INTERRUPTED_EVENT), 1)
        self.assertEqual(
            state["bytes_relayed"],
            len(prefix) + len(UPSTREAM_STREAM_INTERRUPTED_EVENT))

    def test_wire_breach_marks_truthful_state_flags(self):
        wfile = mock.Mock()
        writer, state = _wire_writer(wfile)
        self.assertFalse(
            writer.write_stream_bytes(b"q" * (WIRE_CAP_DEFAULT + 1)))
        self.assertTrue(
            state.get("sse_wire_frame_too_large"),
            "breach must record its reason for the delivery/terminal path")
        self.assertTrue(
            state.get("write_failed"),
            "breach must fail the wire like a failed downstream write so "
            "a completed attempt cannot settle as success")


class TimedWriteRobustnessTests(unittest.TestCase):
    """P1 (matrix item g): transport failure during a timed downstream
    write cancels/ends the upstream and fails closed.

    A reset surfacing as a non-listed OSError (for example a TLS
    failure mid-write) must be contained exactly like the listed
    disconnect errors: no exception escapes the wire layer, the breach
    flags fail the attempt, and nothing is presented as success. The
    TLS variant failed pre-fix (SSLError propagated); the reset
    variant locked the already-correct containment.
    """

    def test_tls_error_during_timed_write_is_contained(self):
        import ssl as _ssl
        wfile = mock.Mock()
        wfile.write.side_effect = _ssl.SSLError("tls reset mid-write")
        writer, state = _wire_writer(wfile, cap=1024 * 1024)
        state["upstream_is_sse"] = True
        handler = writer.context.handler
        handler.connection = mock.Mock()
        handler.connection.gettimeout.return_value = 5.0
        handler._client_is_disconnected.return_value = False
        self.assertFalse(writer.write_stream_bytes(b"data: x\n\n"))
        self.assertTrue(state.get("write_failed"))
        # The failure must read as a downstream disconnect (the socket
        # is unusable), never as a timeout, and nothing was relayed.
        self.assertTrue(state.get("downstream_disconnected"))
        self.assertEqual(state["bytes_relayed"], 0)

    def test_reset_during_timed_write_is_contained(self):
        wfile = mock.Mock()
        wfile.write.side_effect = ConnectionResetError("rst mid-write")
        writer, state = _wire_writer(wfile, cap=1024 * 1024)
        state["upstream_is_sse"] = True
        handler = writer.context.handler
        handler.connection = mock.Mock()
        handler.connection.gettimeout.return_value = 5.0
        handler._client_is_disconnected.return_value = False
        self.assertFalse(writer.write_stream_bytes(b"data: x\n\n"))
        self.assertTrue(state.get("write_failed"))
        self.assertTrue(state.get("downstream_disconnected"))
        self.assertEqual(state["bytes_relayed"], 0)


class TerminalReleaseMatrixTests(unittest.TestCase):
    """P1 verification (item 4): every terminal path releases exactly once.

    Sequential success / truncated / uncertain requests through one
    live gateway: exactly one upstream dispatch and one log row per
    request, admission and credential lease at zero afterwards. Single
    terminal paths are covered elsewhere; this locks the accumulation
    behavior (a leak or double-free in any one path would surface in
    the shared counters). Passes on the current code.
    """

    def _start(self, upstream, **config_overrides):
        config = _base_config(upstream.url, **_AUTH, **config_overrides)
        controllers = _controllers_for(config, {ENV: upstream.url})
        self.manager = CredentialManager()
        self.record = self.manager.register(
            ENV, ENV, UPSTREAM_SECRET, actor="op")
        gateway = GatewayFixture(
            config, controllers=controllers,
            manager=self.manager).start()
        self.addCleanup(gateway.stop)
        self.gateway = gateway
        return gateway

    def tearDown(self):
        if not hasattr(self, "manager"):
            return
        self.assertEqual(
            self.manager.inflight_count(
                self.record.credential_id, self.record.version), 0)

    def test_success_truncated_uncertain_release_exactly_once(self):
        complete = (
            b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
            b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
            b"data: [DONE]\n\n")
        prefix = b'data: {"choices":[{"delta":{"content":"kept"}}]}\n\n'
        partial = b'data: {"choices":[{"delta":{"content":"lost"'

        def matrix(hit, handler):
            idx = hit["index"]
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            if idx == 0:
                handler.wfile.write(complete)
                handler.wfile.flush()
                return None
            if idx == 1:
                handler.wfile.write(prefix)
                handler.wfile.flush()
                handler.wfile.write(partial)
                handler.wfile.flush()
                handler.close_connection = True
                try:
                    handler.connection.shutdown(2)
                except OSError:
                    pass
                return None
            time.sleep(2.0)
            return None

        with running_upstream(matrix) as upstream:
            gateway = self._start(
                upstream, response_header_timeout=2.0,
                first_byte_timeout=0.2, read_idle_timeout=1.0)
            bodies = {
                "wp-c-m-0": json.dumps(
                    {"model": "m", "messages": [
                        {"role": "user", "content": "hi"}],
                     "stream": True}).encode(),
                "wp-c-m-1": json.dumps(
                    {"model": "m", "messages": [
                        {"role": "user", "content": "hi"}],
                     "stream": True}).encode(),
                "wp-c-m-2": json.dumps(
                    {"model": "m", "messages": [
                        {"role": "user", "content": "hi"}],
                     "stream": True}).encode(),
            }
            statuses = {}
            for request_id, payload in bodies.items():
                status, _headers, body = gateway.post(
                    "/v1/chat/completions", payload,
                    {"Accept": "text/event-stream",
                     "X-Request-ID": request_id})
                statuses[request_id] = (status, body)
            self.assertEqual(upstream.hit_count(), 3)
            ok_status, ok_body = statuses["wp-c-m-0"]
            self.assertEqual(ok_status, 200, ok_body[:300])
            self.assertIn(b"[DONE]", ok_body)
            trunc_status, trunc_body = statuses["wp-c-m-1"]
            self.assertEqual(trunc_status, 200, trunc_body[:300])
            self.assertIn(b'"content":"kept"', trunc_body)
            self.assertIn(b"upstream_stream_interrupted", trunc_body)
            self.assertNotIn(b"[DONE]", trunc_body)
            un_status, un_body = statuses["wp-c-m-2"]
            self.assertEqual(un_status, 504, un_body[:300])
            self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", un_body)
            rows = gateway.wait_for_log_entries(count=3, timeout=5.0,
                                                settle=0.0)
            self.assertEqual(len(rows), 3)
            for request_id in bodies:
                mine = [row for row in rows
                        if row.get("incoming_request_id") == request_id]
                self.assertEqual(len(mine), 1,
                                 "terminal disposition not exactly once: %s"
                                 % (request_id,))
                self.assertEqual(len(mine[0].get("physical_attempts", ())),
                                 1, "more than one dispatch: %s"
                                 % (request_id,))
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)


class NoReplayCharacterizationTests(unittest.TestCase):
    """P0 verification: one logical request never dispatches twice.

    These characterization tests PASS on the current code; they lock
    the verified-correct behavior rather than fixing a defect: an
    UNKNOWN execution outcome is never replayed, a 429/5xx alone never
    proves non-execution, phase-aware errno classification gates
    NOT_SENT, the adapter's explicit supports_retry declaration is the
    only replay authority (default false), and committed output is
    never replayed.
    """

    def _admitted(self):
        from gateway.lifecycle_request import LogicalRequest
        from gateway.lifecycle import RequestState
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p1", "cred-1", "v1")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        return req

    def test_unknown_with_429_never_replays(self):
        from gateway.lifecycle_types import (
            ExecutionOutcome, RetryDecision,
        )
        req = self._admitted()
        attempt = req.begin_attempt()
        req.complete_attempt(
            attempt, status=429, outcome_category="transport",
            execution_outcome=ExecutionOutcome.UNKNOWN)
        decision = req.evaluate_retry(
            attempt, status=429, category="transport",
            idempotent=True, provider_supports_retry=True,
            policy="default", max_attempts=3)
        self.assertEqual(decision.action, RetryDecision.UNCERTAIN_OUTCOME)

    def test_unknown_with_5xx_never_replays(self):
        from gateway.lifecycle_types import ExecutionOutcome, RetryDecision
        req = self._admitted()
        attempt = req.begin_attempt()
        req.complete_attempt(
            attempt, status=503, outcome_category="upstream_5xx",
            execution_outcome=ExecutionOutcome.UNKNOWN)
        decision = req.evaluate_retry(
            attempt, status=503, category="upstream_5xx",
            idempotent=True, provider_supports_retry=True,
            policy="default", max_attempts=3)
        self.assertEqual(decision.action, RetryDecision.UNCERTAIN_OUTCOME)

    def test_executed_5xx_never_replays_for_non_idempotent_inference(self):
        from gateway.lifecycle_types import ExecutionOutcome, RetryDecision
        req = self._admitted()
        attempt = req.begin_attempt()
        req.complete_attempt(
            attempt, status=500, outcome_category="upstream_5xx",
            execution_outcome=ExecutionOutcome.EXECUTED)
        decision = req.evaluate_retry(
            attempt, status=500, category="upstream_5xx",
            idempotent=False, provider_supports_retry=True,
            policy="default", max_attempts=3)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)

    def test_proven_not_sent_replays_only_when_transient(self):
        # Positive proof of non-dispatch is itself the replay
        # authority for idempotent operations (no byte could have
        # reached the provider); a non-transient status still refuses.
        from gateway.lifecycle_types import ExecutionOutcome, RetryDecision
        for status, category, expected in (
                (429, "transport", RetryDecision.RETRY_ALLOWED),
                (400, "client_error", RetryDecision.RETRY_REFUSED)):
            req = self._admitted()
            attempt = req.begin_attempt()
            req.complete_attempt(
                attempt, status=status, outcome_category=category,
                execution_outcome=ExecutionOutcome.NOT_SENT)
            decision = req.evaluate_retry(
                attempt, status=status, category=category,
                idempotent=True, provider_supports_retry=False,
                policy="default", max_attempts=3)
            self.assertEqual(decision.action, expected,
                             "status=%r" % (status,))

    def test_executed_outcome_replays_only_with_explicit_support(self):
        # For a possibly-executed attempt the adapter's explicit
        # supports_retry declaration is the only replay authority: no
        # hardcoded status-code table overrides a false default.
        from gateway.lifecycle_types import ExecutionOutcome, RetryDecision
        for supports, expected in ((True, RetryDecision.RETRY_ALLOWED),
                                   (False, RetryDecision.RETRY_REFUSED)):
            req = self._admitted()
            attempt = req.begin_attempt()
            req.complete_attempt(
                attempt, status=500, outcome_category="upstream_5xx",
                execution_outcome=ExecutionOutcome.EXECUTED)
            decision = req.evaluate_retry(
                attempt, status=500, category="upstream_5xx",
                idempotent=True, provider_supports_retry=supports,
                policy="default", max_attempts=3)
            self.assertEqual(decision.action, expected,
                             "supports_retry=%r" % (supports,))

    def test_committed_output_never_replays(self):
        from gateway.lifecycle_types import ExecutionOutcome, RetryDecision
        req = self._admitted()
        attempt = req.begin_attempt()
        req.complete_attempt(
            attempt, status=429, outcome_category="transport",
            execution_outcome=ExecutionOutcome.NOT_SENT)
        req.commit_output(reason="headers sent")
        decision = req.evaluate_retry(
            attempt, status=429, category="transport",
            idempotent=True, provider_supports_retry=True,
            policy="default", max_attempts=3)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)

    def test_attempt_budget_bounds_proven_replays(self):
        from gateway.lifecycle_types import ExecutionOutcome, RetryDecision
        req = self._admitted()
        attempt = req.begin_attempt()
        req.complete_attempt(
            attempt, status=429, outcome_category="transport",
            execution_outcome=ExecutionOutcome.NOT_SENT)
        decision = req.evaluate_retry(
            attempt, status=429, category="transport",
            idempotent=True, provider_supports_retry=True,
            policy="default", max_attempts=1)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)

    def test_supports_retry_defaults_to_false(self):
        from gateway.providers.base import ProviderAdapter
        self.assertFalse(ProviderAdapter.supports_retry)
        from gateway.providers.freeinference import FreeInferenceAdapter
        self.assertFalse(FreeInferenceAdapter.supports_retry)

    def test_429_buffered_body_is_unknown_never_not_sent(self):
        from gateway.providers.base import (
            CanonicalRequest, ProviderCredential, ProviderTarget,
        )
        from gateway.providers.response_buffered import _finish_buffered
        from gateway.transport import OutcomeEvidence
        adapter = mock.Mock()
        adapter.name = "fake"
        adapter.classify_error.return_value = None
        adapter.parse_usage.return_value = None
        response = mock.Mock()
        response.status = 429
        response.headers = {}
        response.body = b'{"error": "rate limited"}'
        response.stream = None
        result = _finish_buffered(
            adapter,
            ProviderTarget(base_url="http://127.0.0.1:9", provider="p",
                           account="a"),
            mock.Mock(body=b"{}"), mock.Mock(), mock.Mock(),
            response, mock.Mock(), 1024 * 1024)
        self.assertIs(result.evidence, OutcomeEvidence.UNKNOWN)

    def test_errno_classification_is_phase_aware(self):
        import errno as _errno
        from gateway.transport import (
            OutcomeEvidence, classify_dispatch_url_error,
        )
        refused = OSError(_errno.ECONNREFUSED, "refused")
        self.assertIs(classify_dispatch_url_error(
            refused, phase="connect_tls"), OutcomeEvidence.NOT_SENT)
        for phase in ("request_write", "response_headers", "mid_body",
                      "unknown"):
            self.assertIs(classify_dispatch_url_error(
                refused, phase=phase), OutcomeEvidence.UNKNOWN,
                "phase=%s" % (phase,))


class CleanupRobustnessTests(unittest.TestCase):
    """P1 verification (matrix item f): cleanup close() raising never
    masks an already-observed completion.

    These tests PASS on the current code: every close in the pump and
    stream-finalization paths is already best-effort. They lock the
    behavior against regressions.
    """

    def test_pump_close_raising_still_reports_completed(self):
        from gateway.providers.stream_pump import pump_stream

        class _CloseExplodes:
            def __init__(self):
                self.close_called = False
                self._sent = False

            def read(self, size):
                if not self._sent:
                    self._sent = True
                    return b"data: ok\n\n"
                return b""

            def close(self):
                self.close_called = True
                raise RuntimeError("cleanup close exploded")

        raw = _CloseExplodes()
        seen = []
        result = pump_stream(
            raw, on_chunk=seen.append, max_bytes=1024 * 1024)
        self.assertEqual(result.outcome, "completed")
        self.assertEqual(result.bytes_read, len(b"data: ok\n\n"))
        self.assertEqual(seen, [b"data: ok\n\n"])
        self.assertTrue(raw.close_called)

    def test_finish_stream_close_raising_does_not_mask_completion(self):
        from gateway.providers.base import StreamEvent, StreamEventKind
        from gateway.providers.response_stream import _finish_stream

        class _EventsWithExplodingClose:
            def __init__(self, events):
                self._events = list(events)
                self.close_called = False

            def __iter__(self):
                return self

            def __next__(self):
                if not self._events:
                    raise StopIteration
                return self._events.pop(0)

            def close(self):
                self.close_called = True
                raise RuntimeError("event stream close exploded")

        class _RawEOFWithExplodingClose:
            def __init__(self):
                self.raw_close_called = False

            def read(self, size):
                return b""

            def close(self):
                # The pump closes whatever handle it pulled; the
                # finalized result must stand regardless.
                self.raw_close_called = True

        terminal = StreamEvent(kind=StreamEventKind.TERMINAL,
                               incomplete=False)
        events = _EventsWithExplodingClose([terminal])
        adapter = mock.Mock()
        adapter.name = "fake-complete"
        adapter.interpret_stream.return_value = events
        response = mock.Mock()
        response.status = 200
        response.headers = {"content-type": "text/event-stream"}
        response.stream = _RawEOFWithExplodingClose()
        response.body = b""
        target = mock.Mock()
        result = _finish_stream(
            adapter, target, mock.Mock(), response, mock.Mock(),
            65536, 64 * 1024 * 1024,
            adapter_terminal_detection=True, expect_terminal=True)
        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)
        self.assertTrue(events.close_called)
