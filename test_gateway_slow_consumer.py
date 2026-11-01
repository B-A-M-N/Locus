"""Socket-level slow-reader proof for bounded SSE delivery and cancellation."""

from __future__ import annotations

import json
import os
import socket
import threading
import time
import unittest
from unittest import mock

from verify._harness import running_upstream
from test_gateway_integration_phase25 import (
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)
from gateway.credentials.manager import CredentialManager


ENV = "freeinference"
UPSTREAM_SECRET = "upstream-secret-slow-consumer-001"
CHUNK_BYTES = 8 * 1024
TOTAL_CHUNKS = 4096
TOTAL_STREAM_BYTES = CHUNK_BYTES * TOTAL_CHUNKS


class SlowConsumerTests(unittest.TestCase):
    def test_sse_backpressures_upstream_and_disconnect_releases_resources(self):
        produced = 0
        produced_lock = threading.Lock()
        producer_progress = threading.Event()
        producer_stopped = threading.Event()
        producer_completed = threading.Event()

        def note_progress(size):
            nonlocal produced
            with produced_lock:
                produced += size
                if produced >= 64 * 1024:
                    producer_progress.set()

        def responder(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Cache-Control", "no-cache")
            handler.send_header("Connection", "close")
            handler.end_headers()
            try:
                prefix = b'event: message_start\ndata: {"type":"message_start"}\n\n'
                handler.wfile.write(prefix)
                handler.wfile.flush()
                note_progress(len(prefix))
                # Establish an explicitly qualified answer before the
                # deliberately high-volume body. Repetitive filler alone
                # must remain behind the fail-closed precommit gate, so it
                # cannot serve as a valid backpressure fixture.
                qualified = (
                    b'event: content_block_delta\ndata: '
                    b'{"delta":{"text":"Here is a useful response with '
                    b'several distinct words and concrete details."}}\n\n'
                )
                handler.wfile.write(qualified)
                handler.wfile.flush()
                note_progress(len(qualified))
                payload = b"x" * CHUNK_BYTES
                frame_prefix = b'event: content_block_delta\ndata: {"delta":{"text":"'
                frame_suffix = b'"}}\n\n'
                for _ in range(TOTAL_CHUNKS):
                    frame = frame_prefix + payload + frame_suffix
                    handler.wfile.write(frame)
                    handler.wfile.flush()
                    note_progress(len(frame))
                handler.wfile.write(
                    b'event: message_stop\ndata: {"type":"message_stop"}\n\n'
                )
                handler.wfile.flush()
                producer_completed.set()
            except (BrokenPipeError, ConnectionResetError, OSError):
                producer_stopped.set()
            finally:
                handler.close_connection = True
            return None

        with mock.patch.dict(os.environ, {"FI_GW_PRECOMMIT_BEST_EFFORT": "1"}):
            with running_upstream(responder) as upstream:
                config = _base_config(
                    upstream.url,
                    **_AUTH,
                    request_header_timeout=1.0,
                    request_body_timeout=3.0,
                    response_header_timeout=2.0,
                )
                controllers = _controllers_for(config, {ENV: upstream.url})
                manager = CredentialManager()
                record = manager.register(
                    ENV, ENV, UPSTREAM_SECRET, actor="slow-consumer-test")
                gateway = GatewayFixture(
                    config, controllers=controllers, manager=manager).start()
                client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
                client.settimeout(5.0)
                client.connect(("127.0.0.1", gateway.port))
                body = json.dumps({
                    "model": "m",
                    "messages": [{"role": "user", "content": "hi"}],
                    "stream": True,
                }).encode()
                request = (
                    b"POST /v1/chat/completions HTTP/1.1\r\n"
                    b"Host: localhost\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Accept: text/event-stream\r\n"
                    b"X-FI-Gateway-Credential: " + CLIENT_SECRET.encode() + b"\r\n"
                    b"Content-Length: " + str(len(body)).encode() + b"\r\n"
                    b"Connection: close\r\n\r\n" + body
                )
                try:
                    client.sendall(request)
                    header_bytes = bytearray()
                    while b"\r\n\r\n" not in header_bytes:
                        chunk = client.recv(4096)
                        self.assertTrue(chunk, "gateway closed before response headers")
                        header_bytes.extend(chunk)
                    headers, body_already_read = bytes(header_bytes).split(
                        b"\r\n\r\n", 1)
                    self.assertIn(b"200", headers.split(b"\r\n", 1)[0])
                    # Any body bytes coalesced with the headers are retained
                    # by the client and never read again during this test.
                    self.assertLess(len(body_already_read), 64 * 1024)
                    self.assertTrue(producer_progress.wait(3.0))

                    # The client stops draining its small receive window. A
                    # healthy relay must backpressure the upstream instead of
                    # buffering the 32 MiB scripted response in application
                    # memory. Allow ample kernel/socket buffering variance.
                    time.sleep(0.25)
                    with produced_lock:
                        observed_bytes = produced
                    self.assertFalse(producer_completed.is_set())
                    self.assertLess(observed_bytes, 8 * 1024 * 1024)
                    self.assertLess(observed_bytes, TOTAL_STREAM_BYTES)
                    self.assertEqual(upstream.hit_count(), 1)
                    self.assertEqual(
                        manager.inflight_count(
                            record.credential_id, record.version), 1)
                    self.assertEqual(controllers[ENV]._active_count, 1)

                    client.close()
                    self.assertTrue(
                        producer_stopped.wait(5.0)
                        or producer_completed.wait(0.1),
                        "upstream writer did not observe cancellation or close",
                    )
                    deadline = time.monotonic() + 5.0
                    while time.monotonic() < deadline and (
                        manager.inflight_count(
                            record.credential_id, record.version) != 0
                        or controllers[ENV]._active_count != 0
                    ):
                        time.sleep(0.02)
                    self.assertEqual(
                        manager.inflight_count(
                            record.credential_id, record.version), 0)
                    self.assertEqual(controllers[ENV]._active_count, 0)
                    self.assertEqual(upstream.hit_count(), 1)
                    self.assertLess(observed_bytes, TOTAL_STREAM_BYTES)
                finally:
                    client.close()
                    gateway.stop()

    def test_downstream_write_timeout_cancels_and_releases_real_stream(self):
        producer_stopped = threading.Event()
        producer_completed = threading.Event()

        def responder(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            try:
                handler.wfile.write(
                    b'event: message_start\ndata: {"type":"message_start"}\n\n'
                    b'event: content_block_delta\ndata: '
                    b'{"delta":{"text":"qualified answer"}}\n\n'
                )
                handler.wfile.flush()
                frame = (
                    b'event: content_block_delta\ndata: '
                    b'{"delta":{"text":"' + b"x" * 8192 + b'"}}\n\n'
                )
                for _ in range(1024):
                    handler.wfile.write(frame)
                    handler.wfile.flush()
                producer_completed.set()
            except (BrokenPipeError, ConnectionResetError, OSError):
                producer_stopped.set()
            finally:
                handler.close_connection = True
            return None

        with mock.patch.dict(os.environ, {"FI_GW_PRECOMMIT_BEST_EFFORT": "1"}):
            with running_upstream(responder) as upstream:
                config = _base_config(
                    upstream.url, **_AUTH,
                    response_header_timeout=2.0,
                    downstream_write_timeout=0.2,
                )
                controllers = _controllers_for(config, {ENV: upstream.url})
                manager = CredentialManager()
                record = manager.register(
                    ENV, ENV, UPSTREAM_SECRET, actor="write-timeout-test")
                gateway = GatewayFixture(
                    config, controllers=controllers, manager=manager).start()
                client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
                client.settimeout(5.0)
                client.connect(("127.0.0.1", gateway.port))
                body = json.dumps({
                    "model": "m", "messages": [{"role": "user", "content": "hi"}],
                    "stream": True,
                }).encode()
                request = (
                    b"POST /v1/chat/completions HTTP/1.1\r\n"
                    b"Host: localhost\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Accept: text/event-stream\r\n"
                    b"X-FI-Gateway-Credential: " + CLIENT_SECRET.encode() + b"\r\n"
                    b"Content-Length: " + str(len(body)).encode() + b"\r\n"
                    b"Connection: close\r\n\r\n" + body
                )
                try:
                    client.sendall(request)
                    headers = bytearray()
                    while b"\r\n\r\n" not in headers:
                        chunk = client.recv(4096)
                        self.assertTrue(chunk, "gateway closed before response headers")
                        headers.extend(chunk)
                    self.assertIn(b"200", headers.split(b"\r\n", 1)[0])

                    self.assertTrue(
                        producer_stopped.wait(5.0)
                        or producer_completed.is_set(),
                        "upstream did not stop or finish after downstream stalled",
                    )
                    self.assertFalse(
                        producer_completed.is_set(),
                        "upstream completed despite the non-reading client",
                    )
                    deadline = time.monotonic() + 5.0
                    while time.monotonic() < deadline and (
                        manager.inflight_count(
                            record.credential_id, record.version) != 0
                        or controllers[ENV]._active_count != 0
                    ):
                        time.sleep(0.02)
                    self.assertEqual(
                        manager.inflight_count(
                            record.credential_id, record.version), 0)
                    self.assertEqual(controllers[ENV]._active_count, 0)
                    self.assertEqual(upstream.hit_count(), 1)
                finally:
                    client.close()
                    gateway.stop()


class WriteStreamFlushTests(unittest.TestCase):
    def _writer(self, wfile, disconnected=False):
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
        }
        handler = mock.Mock()
        handler.wfile = wfile
        handler.connection = None
        handler._client_is_disconnected.return_value = disconnected
        context = HTTPWireContext(
            handler=handler, state=state, downstream_secrets=None,
            route_model="m", request_id="r", client="c",
            environment="e", views=None, observe=lambda *a, **k: None,
            downstream_may_emit_status=lambda s: True, log_entry=None)
        return HTTPWireWriter(context), state

    def test_write_stream_bytes_flushes_each_chunk(self):
        wfile = mock.Mock()
        writer, state = self._writer(wfile)
        self.assertTrue(writer.write_stream_bytes(b"hello"))
        wfile.write.assert_called_once_with(b"hello")
        wfile.flush.assert_called_once_with()
        self.assertEqual(state["bytes_relayed"], 5)
        self.assertEqual(state["downstream_write_count"], 1)
        self.assertEqual(state["downstream_write_attempt_bytes"], 5)

    def test_sse_wire_writer_preserves_frames_split_at_every_byte(self):
        wfile = mock.Mock()
        writer, state = self._writer(wfile)
        state["upstream_is_sse"] = True
        frames = (b"data: one\r\n\r\n" b"data: two\n\n"
                  b"data: three\r\rdata: four\r\n\r\n")

        for byte in frames:
            self.assertTrue(writer.write_stream_bytes(bytes([byte])))

        written = b"".join(call.args[0] for call in wfile.write.call_args_list)
        self.assertEqual(written, frames)
        self.assertEqual(state["sse_wire_pending"], bytearray())
        self.assertEqual(state["sse_wire_scan_from"], 0)
        self.assertEqual(state["bytes_relayed"], len(frames))
        self.assertEqual(state["downstream_write_count"], 4)
        self.assertEqual(state["downstream_write_attempt_bytes"],
                         len(frames))

    def test_sse_wire_writer_scans_large_multi_frame_chunk_with_cursor(self):
        from gateway.runtime import http_wire_delivery

        wfile = mock.Mock()
        writer, state = self._writer(wfile)
        state["upstream_is_sse"] = True
        frames = b"data: x\n\n" * 2048
        starts = []
        buffer_types = []
        original = http_wire_delivery._find_sse_boundary

        def track_scan(buf, start=0, eof=False):
            starts.append(start)
            buffer_types.append(type(buf))
            return original(buf, start=start, eof=eof)

        with mock.patch.object(
                http_wire_delivery, "_find_sse_boundary",
                side_effect=track_scan):
            self.assertTrue(writer.write_stream_bytes(frames))

        self.assertEqual(wfile.write.call_count, 1)
        self.assertEqual(wfile.write.call_args.args[0], frames)
        self.assertEqual(len(starts), 2048)
        self.assertEqual(starts, sorted(starts))
        self.assertGreater(starts[-1], starts[0])
        self.assertTrue(all(kind is bytearray for kind in buffer_types))
        self.assertEqual(state["sse_wire_pending"], bytearray())

    def test_flush_disconnect_fails_closed(self):
        wfile = mock.Mock()
        wfile.flush.side_effect = BrokenPipeError("closed")
        writer, state = self._writer(wfile)
        self.assertFalse(writer.write_stream_bytes(b"hello"))
        self.assertTrue(state["downstream_disconnected"])
        self.assertEqual(state["downstream_write_count"], 1)
        self.assertEqual(state["downstream_write_attempt_bytes"], 5)
        self.assertEqual(state["bytes_relayed"], 0)

    def test_write_timeout_is_bounded_and_not_misreported_as_disconnect(self):
        from types import SimpleNamespace
        wfile = mock.Mock()
        wfile.flush.side_effect = TimeoutError("slow reader")
        writer, state = self._writer(wfile)
        connection = mock.Mock()
        connection.gettimeout.return_value = 7.0
        writer.handler.connection = connection
        writer.handler.config = SimpleNamespace(downstream_write_timeout=0.25)

        self.assertFalse(writer.write_stream_bytes(b"hello"))

        self.assertTrue(state["write_failed"])
        self.assertFalse(state["downstream_disconnected"])
        self.assertEqual(connection.settimeout.call_args_list,
                         [mock.call(0.25), mock.call(7.0)])
        self.assertEqual(state["downstream_write_count"], 1)
        self.assertEqual(state["downstream_write_attempt_bytes"], 5)

    def test_interruption_marker_is_included_in_write_measurements(self):
        from gateway.runtime.http_wire_delivery import (
            UPSTREAM_STREAM_INTERRUPTED_EVENT,
        )
        wfile = mock.Mock()
        writer, state = self._writer(wfile)

        self.assertTrue(writer.write_interruption_marker())

        self.assertEqual(state["downstream_write_count"], 1)
        self.assertEqual(state["downstream_write_attempt_bytes"],
                         len(UPSTREAM_STREAM_INTERRUPTED_EVENT))
        self.assertEqual(state["bytes_relayed"],
                         len(UPSTREAM_STREAM_INTERRUPTED_EVENT))

    def test_disconnect_probe_error_fails_closed(self):
        wfile = mock.Mock()
        writer, state = self._writer(wfile)
        writer.handler._client_is_disconnected.side_effect = RuntimeError(
            "probe failed")

        self.assertFalse(writer.write_stream_bytes(b"hello"))

        self.assertTrue(state["downstream_disconnected"])


if __name__ == "__main__":
    unittest.main()
