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


if __name__ == "__main__":
    unittest.main()
