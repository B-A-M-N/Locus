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

sys.path.insert(0, str(Path(__file__).parent))

from verify._harness import running_upstream
from test_gateway_integration_phase25 import (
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
