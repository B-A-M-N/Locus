"""Deterministic downstream-shutdown classification at settle time.

An orderly FIN after a clean, terminal-complete relay is completed
delivery with post-delivery teardown (success is kept and annotated);
an RST, a missing terminal, a failed write, or a disconnect observed
before completion keeps the legacy client_disconnected verdict. Uses
real socketpairs so the FIN-vs-RST distinction is observed, not mocked.
"""
from __future__ import annotations

import socket
import struct
import time
import unittest
from types import MethodType, SimpleNamespace

from gateway.observability.logentry import RequestLogEntry
from gateway.runtime import proxy_transport
from gateway.runtime.http_response import (
    HTTPResponseContext,
    _delivered_then_closed,
    finalize_coordinator_response,
)


def _bind_probe(holder):
    holder._client_is_disconnected = MethodType(
        proxy_transport.ProxyTransportMixin._client_is_disconnected, holder)
    holder._client_disconnect_kind = MethodType(
        proxy_transport.ProxyTransportMixin._client_disconnect_kind, holder)
    return holder


def _result(**overrides):
    fields = {"status": 200, "error": None, "terminal_incomplete": False}
    fields.update(overrides)
    return SimpleNamespace(**fields)


def _outcome(status="completed", result=None):
    return SimpleNamespace(
        status=status, attempts=1, reason="",
        result=result if result is not None else _result())


def _state():
    return {"bytes_relayed": 29897, "upstream_bytes": 30112,
            "downstream_disconnected": False,
            "write_failed": False, "streamed_raw": True,
            "request_deadline_exceeded": False}


def _tcp_pair():
    """Real loopback TCP pair: only real TCP delivers an observable RST
    (socketpair abortive close reads back as EOF, not ECONNRESET)."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    peer = socket.create_connection(listener.getsockname())
    server, _ = listener.accept()
    listener.close()
    return server, peer


def _entry(**overrides):
    entry = RequestLogEntry()
    entry.terminal_event_present = True
    entry.body_finished = True
    entry.upstream_service_ms = 2984.0
    entry.actual_output_tokens = 3
    for key, value in overrides.items():
        setattr(entry, key, value)
    return entry


def _handler(sock, reported=None):
    holder = SimpleNamespace(connection=sock, close_connection=False)
    _bind_probe(holder)
    controller = SimpleNamespace(
        report_success=lambda **kwargs: reported.append(kwargs)
        if reported is not None else None)
    holder._ctl = lambda: controller
    return holder


def _context(handler, outcome, state, entry):
    return HTTPResponseContext(
        handler=handler, wire_writer=None, outcome=outcome,
        route_model="glm-5.3-flash", state=state, log_entry=entry,
        record_request_views=lambda: None, relay_buffered=None,
        wants_stream=True, response_is_sse=True,
        downstream_may_emit_status=lambda _state: True)


def _await_kind(handler, want, timeout_s=2.0):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if handler._client_disconnect_kind() == want:
            return True
        time.sleep(0.005)
    return handler._client_disconnect_kind() == want


def _await_readable(sock, timeout_s=2.0):
    """Wait until the peer's shutdown arrives without peeking.

    A disconnect indication is one-shot: the first recv consumes an
    RST, so this waits on readability only and leaves the single
    observation for the settle path under test.
    """
    import select
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        readable, _, _ = select.select([sock], [], [], 0.05)
        if readable:
            return True
    return False


class DisconnectKindTests(unittest.TestCase):
    def test_connected_socket_reads_connected(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        holder = _bind_probe(SimpleNamespace(connection=server))
        self.assertEqual(holder._client_disconnect_kind(), "connected")
        self.assertFalse(holder._client_is_disconnected())

    def test_peer_data_reads_connected(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        peer.send(b"x")
        holder = _bind_probe(SimpleNamespace(connection=server))
        self.assertEqual(holder._client_disconnect_kind(), "connected")

    def test_orderly_fin_reads_orderly_close(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        holder = _bind_probe(SimpleNamespace(connection=server))
        peer.shutdown(socket.SHUT_WR)
        self.addCleanup(peer.close)
        self.assertTrue(_await_kind(holder, "orderly_close"))
        self.assertTrue(holder._client_is_disconnected())

    def test_reset_reads_reset_or_error(self):
        server, peer = _tcp_pair()
        self.addCleanup(server.close)
        holder = _bind_probe(SimpleNamespace(connection=server))
        peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                        struct.pack("ii", 1, 0))
        peer.close()
        self.assertTrue(_await_kind(holder, "reset_or_error"))
        self.assertTrue(holder._client_is_disconnected())

    def test_missing_connection_is_unknown_but_disconnected(self):
        holder = _bind_probe(SimpleNamespace(connection=None))
        self.assertEqual(holder._client_disconnect_kind(), "unknown")
        self.assertTrue(holder._client_is_disconnected())

    def test_nonselectable_connection_is_unknown_but_disconnected(self):
        holder = _bind_probe(SimpleNamespace(connection=object()))
        self.assertEqual(holder._client_disconnect_kind(), "unknown")
        self.assertTrue(holder._client_is_disconnected())


class DeliveredThenClosedTests(unittest.TestCase):
    def _settle(self, server, *, terminal=True, write_failed=False,
                sse=True, result=None, expect_kind=None):
        reported = []
        handler = _handler(server, reported)
        if expect_kind is not None:
            self.assertTrue(
                _await_kind(handler, expect_kind),
                "peer shutdown not observed before settle")
        outcome = _outcome(result=result)
        state = _state()
        state["write_failed"] = write_failed
        entry = _entry(terminal_event_present=terminal if sse else None,
                       body_finished=True)
        context = HTTPResponseContext(
            handler=handler, wire_writer=None, outcome=outcome,
            route_model="glm-5.3-flash", state=state, log_entry=entry,
            record_request_views=lambda: None, relay_buffered=None,
            wants_stream=sse, response_is_sse=sse,
            downstream_may_emit_status=lambda _state: True)
        self.assertTrue(finalize_coordinator_response(context))
        return entry, state, reported

    def test_orderly_fin_after_delivery_keeps_success(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        peer.shutdown(socket.SHUT_WR)
        entry, _state, reported = self._settle(
            server, expect_kind="orderly_close")
        self.assertEqual(entry.final_gateway_outcome, "success")
        self.assertEqual(entry.http_status, 200)
        self.assertEqual(entry.downstream_status, 200)
        self.assertEqual(entry.cancellation_cause,
                         "client_closed_after_delivery")
        self.assertEqual(entry.downstream_outcome, "closed_after_delivery")
        self.assertEqual(len(reported), 1)

    def test_buffered_fin_after_delivery_keeps_success(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        peer.shutdown(socket.SHUT_WR)
        entry, _state, reported = self._settle(
            server, sse=False, expect_kind="orderly_close")
        self.assertEqual(entry.final_gateway_outcome, "success")
        self.assertEqual(entry.http_status, 200)
        self.assertEqual(entry.downstream_status, 200)
        self.assertEqual(entry.cancellation_cause,
                         "client_closed_after_delivery")
        self.assertEqual(entry.downstream_outcome, "closed_after_delivery")
        self.assertEqual(len(reported), 1)

    def test_buffered_predicate_fin_after_delivery_keeps_success(self):
        # Production wires the response_is_sse PREDICATE (not a bool)
        # into the response context; the classifier must call it
        # against the attempt result. Wrapping it in bool() is always
        # True and misroutes every buffered relay into the SSE branch,
        # turning an orderly post-delivery FIN into client_disconnected.
        from gateway.providers.response_io import (
            response_is_sse as _predicate)
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        peer.shutdown(socket.SHUT_WR)
        reported = []
        handler = _handler(server, reported)
        self.assertTrue(
            _await_kind(handler, "orderly_close"),
            "peer shutdown not observed before settle")
        outcome = _outcome(result=_result())
        state = _state()
        entry = _entry(terminal_event_present=None, body_finished=True)
        context = HTTPResponseContext(
            handler=handler, wire_writer=None, outcome=outcome,
            route_model="glm-5.3-flash", state=state, log_entry=entry,
            record_request_views=lambda: None, relay_buffered=None,
            wants_stream=False, response_is_sse=_predicate,
            downstream_may_emit_status=lambda _state: True)
        self.assertTrue(finalize_coordinator_response(context))
        self.assertEqual(entry.final_gateway_outcome, "success")
        self.assertEqual(entry.downstream_outcome, "closed_after_delivery")
        self.assertEqual(len(reported), 1)

    def test_reset_after_delivery_stays_disconnected(self):
        server, peer = _tcp_pair()
        self.addCleanup(server.close)
        peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                        struct.pack("ii", 1, 0))
        peer.close()
        # Only an RST is ever sent here, so readability proves the
        # reset arrived; the settle probe below takes the single
        # ECONNRESET observation itself.
        self.assertTrue(_await_readable(server))
        entry, _state, _reported = self._settle(server)
        self.assertEqual(entry.final_gateway_outcome, "client_disconnected")
        self.assertEqual(entry.cancellation_cause, "client_disconnected")
        self.assertEqual(entry.downstream_outcome, "disconnected")

    def test_connected_client_keeps_clean_success(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        entry, _state, reported = self._settle(server)
        self.assertEqual(entry.final_gateway_outcome, "success")
        self.assertFalse(entry.cancellation_cause)
        self.assertEqual(len(reported), 1)

    def test_missing_terminal_stays_disconnected(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        peer.shutdown(socket.SHUT_WR)
        entry, _state, _reported = self._settle(
            server, terminal=False, expect_kind="orderly_close")
        self.assertEqual(entry.final_gateway_outcome, "client_disconnected")

    def test_failed_write_stays_disconnected(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        peer.shutdown(socket.SHUT_WR)
        entry, _state, _reported = self._settle(
            server, write_failed=True, expect_kind="orderly_close")
        # A failed write diverts before the completed branch; the
        # disconnect is still recorded, never upgraded to success.
        self.assertEqual(entry.final_gateway_outcome, "client_disconnected")

    def test_disconnect_before_completion_stays_disconnected(self):
        server, peer = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(peer.close)
        peer.shutdown(socket.SHUT_WR)
        reported = []
        handler = _handler(server, reported)
        outcome = _outcome(status="failed")
        state = _state()
        entry = _entry()
        context = HTTPResponseContext(
            handler=handler, wire_writer=None, outcome=outcome,
            route_model="glm-5.3-flash", state=state, log_entry=entry,
            record_request_views=lambda: None, relay_buffered=None,
            wants_stream=True, response_is_sse=True,
            downstream_may_emit_status=lambda _state: True)
        self.assertTrue(finalize_coordinator_response(context))
        self.assertEqual(entry.final_gateway_outcome, "client_disconnected")
        self.assertEqual(entry.cancellation_cause, "client_disconnected")


class DeliveredThenClosedRuleTests(unittest.TestCase):
    def _args(self, **overrides):
        params = {"state": _state(), "log_entry": _entry(),
                  "result": _result(),
                  "disconnect_kind": "orderly_close",
                  "response_is_sse": True}
        params.update(overrides)
        return params

    def test_clean_orderly_close_qualifies(self):
        self.assertTrue(_delivered_then_closed(**self._args()))

    def test_rejects_connected(self):
        self.assertFalse(_delivered_then_closed(
            **self._args(disconnect_kind="connected")))

    def test_rejects_reset(self):
        self.assertFalse(_delivered_then_closed(
            **self._args(disconnect_kind="reset_or_error")))

    def test_rejects_unknown(self):
        self.assertFalse(_delivered_then_closed(
            **self._args(disconnect_kind="unknown")))

    def test_rejects_terminal_incomplete(self):
        args = self._args(result=_result(terminal_incomplete=True))
        self.assertFalse(_delivered_then_closed(**args))

    def test_rejects_upstream_error(self):
        args = self._args(result=_result(status=502))
        self.assertFalse(_delivered_then_closed(**args))

    def test_rejects_recorded_disconnect(self):
        state = _state()
        state["downstream_disconnected"] = True
        self.assertFalse(_delivered_then_closed(**self._args(state=state)))

    def test_rejects_failed_write(self):
        state = _state()
        state["write_failed"] = True
        self.assertFalse(_delivered_then_closed(**self._args(state=state)))

    def test_buffered_complete_body_qualifies(self):
        entry = _entry(terminal_event_present=None, body_finished=True)
        self.assertTrue(_delivered_then_closed(
            **self._args(response_is_sse=False, log_entry=entry)))

    def test_buffered_incomplete_body_rejected(self):
        entry = _entry(terminal_event_present=None, body_finished=False)
        self.assertFalse(_delivered_then_closed(
            **self._args(response_is_sse=False, log_entry=entry)))


if __name__ == "__main__":
    unittest.main()
