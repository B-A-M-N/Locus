"""Track C: downstream SSE wire framing across partial/interrupted writes.

Adversarial tests for ``gateway/runtime/http_wire_delivery.py``:

* SSE event boundaries split across transport reads (including a CRLF
  separator split across calls) are reassembled: no partial frame ever
  hits the wire before its terminating blank line;
* multiple complete events in one chunk are relayed together, in order;
* an oversized/unterminated wire frame fails closed: the incomplete
  frame is discarded (never relayed, never concatenated with the
  gateway interruption marker), the pending buffer is provably bounded,
  and the result amends to terminal-incomplete;
* the interruption marker is appended only to a committed truncated
  stream -- never to a clean completion, never to an uncommitted relay.
"""

from __future__ import annotations

import io
import unittest
from types import SimpleNamespace

from gateway.providers.attempt_result import AttemptResult
from gateway.providers.base import ProviderError, ProviderErrorKind
from gateway.runtime.http_wire_delivery import (
    HTTPWireContext,
    HTTPWireWriter,
    amend_wire_frame_breach,
    append_sse_truncation_marker,
    relay_buffered_response,
)
from gateway.runtime.http_adapter_binding import route_adapter_for_context


class _Handler:
    """Minimal wire surface used by HTTPWireWriter."""

    def __init__(self, max_sse_event_size=1024 * 1024):
        self.wfile = io.BytesIO()
        self.connection = None
        self.config = SimpleNamespace(
            max_sse_event_size=max_sse_event_size,
            downstream_write_timeout=30.0,
        )
        self.close_connection = False
        self._gone = False

    def _client_is_disconnected(self):
        return self._gone


def _writer(handler, upstream_is_sse=True, config=None, controller=None):
    state = {
        "headers": {},
        "headers_sent": False,
        "header_committed": False,
        "bytes_relayed": 0,
        "bytes_committed": 0,
        "upstream_is_sse": upstream_is_sse,
    }
    context = HTTPWireContext(
        handler=handler,
        state=state,
        downstream_secrets=(),
        route_model="m",
        request_id="r1",
        client="c",
        environment="test",
        views=None,
        observe=lambda *a: None,
        downstream_may_emit_status=lambda s: True,
        log_entry=SimpleNamespace(),
        config=config,
        controller=controller,
    )
    return HTTPWireWriter(context), state


def _ok_result():
    return AttemptResult(
        adapter_name="fake",
        target=SimpleNamespace(provider="p1"),
        request=SimpleNamespace(kind="fake"),
        status=200,
        body=b"{}",
    )


class PartialFrameTest(unittest.TestCase):
    def test_http_context_uses_pinned_adapter_without_handler_lookup(self):
        handler = _Handler()
        handler._route_adapter = lambda: self.fail(
            "production HTTP context consulted handler adapter mirror")
        adapter = object()
        writer, _state = _writer(handler)
        writer.context.route_adapter = adapter
        writer.context.route_adapter_pinned = True

        self.assertIs(route_adapter_for_context(writer.context), adapter)

    def test_direct_fixture_http_context_keeps_handler_adapter_fallback(self):
        handler = _Handler()
        adapter = object()
        handler._route_adapter = lambda: adapter
        writer, _state = _writer(handler)

        self.assertIs(route_adapter_for_context(writer.context), adapter)

    def test_buffered_stream_forwards_pinned_terminal_policy(self):
        handler = _Handler()
        captured = {}
        route_adapter = object()
        handler._gateway_response_headers = lambda *_args, **_kwargs: {}
        handler._send_stream_response = (
            lambda *_args, **kwargs: (
                captured.update(kwargs)
                or ({"headers_committed": True, "bytes_sent": 2}, None, False)))
        writer, state = _writer(handler)
        writer.context.terminal_policy = (True, route_adapter)
        state.update({"attempt_no": 1, "headers_status": 200})

        relay_buffered_response(writer.context, 200, b"{}")

        self.assertEqual(
            captured.get("terminal_policy"), (True, route_adapter))

    def test_streamed_and_buffered_headers_receive_pinned_controller(self):
        handler = _Handler()
        pinned_controller = object()
        seen_controllers = []
        handler._gateway_response_headers = (
            lambda _model, _attempt, request_id="", *, controller=None: (
                seen_controllers.append(controller) or {}))
        handler.send_response = lambda *_args, **_kwargs: None
        handler.send_header = lambda *_args, **_kwargs: None
        handler.end_headers = lambda: None
        handler._send_stream_response = lambda *_args, **_kwargs: (
            {"headers_committed": True, "bytes_sent": 2}, None, False)
        writer, state = _writer(
            handler, controller=pinned_controller)
        state.update({"attempt_no": 1, "headers_status": 200})

        writer.send_stream_headers(200)
        relay_buffered_response(writer.context, 200, b"{}")

        self.assertEqual(
            seen_controllers,
            [pinned_controller, pinned_controller])

    def test_wire_cap_uses_pinned_config_over_stale_handler(self):
        handler = _Handler(max_sse_event_size=4)
        pinned = SimpleNamespace(
            max_sse_event_size=64, downstream_write_timeout=30.0)
        writer, state = _writer(handler, config=pinned)

        self.assertTrue(writer.write_stream_bytes(b"data: one"))
        self.assertNotIn("sse_wire_frame_too_large", state)
        self.assertEqual(state["sse_wire_frame_cap_bytes"], 64)
        self.assertEqual(bytes(state["sse_wire_pending"]), b"data: one")

    def test_downstream_timeout_uses_pinned_config_over_stale_handler(self):
        handler = _Handler()
        calls = []

        class Connection:
            def gettimeout(self):
                return 7.0

            def settimeout(self, value):
                calls.append(value)

        handler.connection = Connection()
        pinned = SimpleNamespace(
            max_sse_event_size=1024, downstream_write_timeout=0.25)
        writer, _state = _writer(handler, config=pinned)

        writer._write_with_timeout(b"chunk")

        self.assertEqual(calls, [0.25, 7.0])

    def test_split_event_is_buffered_until_terminated(self):
        handler = _Handler()
        writer, state = _writer(handler)
        self.assertTrue(writer.write_stream_bytes(b'data: {"a":1}\n'))
        # No terminating blank line yet: nothing may hit the wire.
        self.assertEqual(handler.wfile.getvalue(), b"")
        self.assertTrue(writer.write_stream_bytes(b"\n"))
        self.assertEqual(handler.wfile.getvalue(), b'data: {"a":1}\n\n')

    def test_crlf_separator_split_across_writes(self):
        handler = _Handler()
        writer, _state = _writer(handler)
        self.assertTrue(writer.write_stream_bytes(b"data: x\r"))
        self.assertEqual(handler.wfile.getvalue(), b"")
        self.assertTrue(writer.write_stream_bytes(b"\n\n"))
        self.assertEqual(handler.wfile.getvalue(), b"data: x\r\n\n")

    def test_lone_cr_at_end_waits_for_more_data(self):
        handler = _Handler()
        writer, _state = _writer(handler)
        self.assertTrue(writer.write_stream_bytes(b"data: x\r"))
        self.assertEqual(handler.wfile.getvalue(), b"")
        # A following CR completes the CRLFCRLF boundary.
        self.assertTrue(writer.write_stream_bytes(b"\r\n\n"))
        self.assertEqual(handler.wfile.getvalue(), b"data: x\r\r\n\n")

    def test_multiple_complete_events_relayed_together_in_order(self):
        handler = _Handler()
        writer, _state = _writer(handler)
        self.assertTrue(writer.write_stream_bytes(
            b"data: a\n\ndata: b\n\n"))
        self.assertEqual(handler.wfile.getvalue(),
                         b"data: a\n\ndata: b\n\n")

    def test_complete_then_partial_keeps_only_complete_on_wire(self):
        handler = _Handler()
        writer, _state = _writer(handler)
        self.assertTrue(writer.write_stream_bytes(
            b"data: a\n\ndata: par"))
        self.assertEqual(handler.wfile.getvalue(), b"data: a\n\n")
        self.assertTrue(writer.write_stream_bytes(b"tial\n\n"))
        self.assertEqual(handler.wfile.getvalue(),
                         b"data: a\n\ndata: partial\n\n")


class OversizedFrameTest(unittest.TestCase):
    def test_breach_discards_frame_and_fails_closed(self):
        handler = _Handler(max_sse_event_size=16)
        writer, state = _writer(handler)
        self.assertFalse(writer.write_stream_bytes(
            b"data: this frame never terminates in time"))
        # The incomplete frame is discarded, never relayed ...
        self.assertEqual(handler.wfile.getvalue(), b"")
        # ... and the pending buffer is provably bounded (empty).
        pending = state.get("sse_wire_pending")
        self.assertTrue(isinstance(pending, bytearray) and len(pending) == 0)
        self.assertTrue(state.get("write_failed"))
        self.assertTrue(state.get("sse_wire_frame_too_large"))

    def test_breach_amends_result_to_terminal_incomplete(self):
        handler = _Handler(max_sse_event_size=16)
        writer, state = _writer(handler)
        writer.write_stream_bytes(b"data: this frame never ends")
        amended = amend_wire_frame_breach(state, _ok_result())
        self.assertTrue(amended.terminal_incomplete)
        self.assertIsNotNone(amended.error)
        self.assertEqual(amended.error.kind,
                         ProviderErrorKind.PROTOCOL_VIOLATION)
        from gateway.transport import OutcomeEvidence
        self.assertEqual(amended.evidence, OutcomeEvidence.UNKNOWN)

    def test_no_breach_leaves_result_untouched(self):
        _handler = _Handler()
        _writer_obj, state = _writer(_handler)
        result = _ok_result()
        self.assertIs(amend_wire_frame_breach(state, result), result)


class TruncationMarkerTest(unittest.TestCase):
    def _marker_state(self, headers_sent=True):
        handler = _Handler()
        writer, state = _writer(handler, upstream_is_sse=True)
        state["headers_sent"] = headers_sent
        state["sse_wire_pending"] = bytearray(b"leftover")
        return handler, writer, state

    def _truncated(self):
        return SimpleNamespace(
            status=200, error=None, terminal_incomplete=True, events=())

    def test_marker_appended_only_to_committed_truncated_stream(self):
        handler, writer, state = self._marker_state(headers_sent=True)
        self.assertTrue(append_sse_truncation_marker(
            wire_writer=writer, state=state, result=self._truncated(),
            wants_stream=True, response_is_sse=lambda r: True))
        body = handler.wfile.getvalue()
        self.assertIn(b"upstream_stream_interrupted", body)
        # The partial tail is dropped, never concatenated with the marker.
        self.assertNotIn(b"leftover", body)

    def test_no_marker_for_clean_completion(self):
        handler, writer, state = self._marker_state(headers_sent=True)
        result = SimpleNamespace(
            status=200, error=None, terminal_incomplete=False, events=())
        self.assertFalse(append_sse_truncation_marker(
            wire_writer=writer, state=state, result=result,
            wants_stream=True, response_is_sse=lambda r: True))
        self.assertEqual(handler.wfile.getvalue(), b"")

    def test_no_marker_when_nothing_committed(self):
        handler, writer, state = self._marker_state(headers_sent=False)
        self.assertFalse(append_sse_truncation_marker(
            wire_writer=writer, state=state, result=self._truncated(),
            wants_stream=False, response_is_sse=lambda r: False))
        self.assertEqual(handler.wfile.getvalue(), b"")


if __name__ == "__main__":
    unittest.main()
