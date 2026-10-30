"""Wave 6 R9/R10: SSE integrity, disconnects, timeouts, truncation.

Proves through the real gateway: streamed events arrive intact and in
order; a mid-stream downstream disconnect terminates the relay without a
replay and without leaking the credential lease; an idle upstream fails
closed with exactly one dispatch; a truncated SSE stream after commit
delivers the prefix and never replays.
"""

from __future__ import annotations

import http.client
import json
import threading
import time
import unittest
import sys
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

from fi_gateway import GatewayHandler
from gateway.credentials.manager import CredentialManager


UPSTREAM_SECRET = "upstream-secret-r9-stream-001"
ENV = "freeinference"

EVENTS = [
    b'event: message_start\ndata: {"type":"message_start"}\n\n',
    b'event: content_block_delta\ndata: {"delta":{"text":"hel"}}\n\n',
    b'event: content_block_delta\ndata: {"delta":{"text":"lo"}}\n\n',
    b'event: message_stop\ndata: {"type":"message_stop"}\n\n',
]


def sse_responder(hit, handler):
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Cache-Control", "no-cache")
    handler.end_headers()
    for event in EVENTS:
        handler.wfile.write(event)
    handler.wfile.flush()
    return None


class LiveStreamingTests(unittest.TestCase):
    def _start(self, upstream, **config_overrides):
        config = _base_config(upstream.url, **_AUTH, **config_overrides)
        controllers = _controllers_for(config, {ENV: upstream.url})
        self.manager = CredentialManager()
        self.record = self.manager.register(
            ENV, ENV, UPSTREAM_SECRET, actor="op")
        gateway = GatewayFixture(
            config, controllers=controllers, manager=self.manager).start()
        self.addCleanup(gateway.stop)
        self.gateway = gateway
        return gateway

    def tearDown(self):
        self.assertEqual(
            self.manager.inflight_count(
                self.record.credential_id, self.record.version), 0)

    def _stream_body(self):
        return json.dumps(
            {"model": "m", "messages": [{"role": "user", "content": "hi"}],
             "stream": True}).encode()

    def test_sse_events_arrive_intact_and_in_order(self):
        with running_upstream(sse_responder) as upstream:
            gateway = self._start(upstream)
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 200, body[:300])
            positions = [body.index(event) for event in EVENTS]
            self.assertEqual(positions, sorted(positions))
            for event in EVENTS:
                self.assertIn(event, body)
            self.assertEqual(upstream.hit_count(), 1)

    def test_downstream_disconnect_terminates_without_replay(self):
        # Best-effort precommit forwarding is explicitly opted in here:
        # this test's purpose is disconnect-without-replay (leases,
        # no second dispatch, probe liveness), not stall suppression.
        # The fail-closed default would withhold the unclassified
        # message_start prefix until the stall deadline and terminate
        # 504 pre-commit instead of relaying 200 + prefix promptly.
        # P0-01.4 documents this trade-off; the opt-in selects the
        # legitimate-slow-stream policy for this fixture only.
        import os as _os
        from unittest import mock as _mock
        release = threading.Event()

        def slow_responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(EVENTS[0])
            handler.wfile.flush()
            release.wait(timeout=15)
            handler.wfile.write(EVENTS[1])
            handler.wfile.flush()
            return None

        with _mock.patch.dict(
                _os.environ, {"FI_GW_PRECOMMIT_BEST_EFFORT": "1"}), _mock.patch(
                    "gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05):
            with running_upstream(slow_responder) as upstream:
                gateway = self._start(upstream)
                conn = http.client.HTTPConnection(
                    "127.0.0.1", gateway.port, timeout=10)
                conn.request(
                    "POST", "/v1/chat/completions",
                    body=self._stream_body(),
                    headers={"Content-Type": "application/json",
                             "X-FI-Gateway-Credential": CLIENT_SECRET,
                             "Accept": "text/event-stream"},
                )
                response = conn.getresponse()
                self.assertEqual(response.status, 200)
                first = response.read(len(EVENTS[0]))
                self.assertEqual(first, EVENTS[0])
                conn.close()  # downstream goes away mid-stream
                release.set()
                time.sleep(1.0)  # let the relay observe the disconnect
                # The gateway is alive, the upstream saw exactly one
                # dispatch (no replay of the half-delivered stream),
                # leases balanced.
                status, _, body = gateway.post(
                    "/v1/chat/completions",
                    json.dumps(
                        {"model": "m", "messages": []}).encode())
                self.assertEqual(status, 200, body[:200])
                self.assertEqual(
                    upstream.hit_count(), 2)  # 1 stream + 1 probe

    def test_idle_upstream_fails_closed_with_one_dispatch(self):
        def stall(hit, handler):
            time.sleep(10)

        with running_upstream(stall) as upstream:
            gateway = self._start(upstream, response_header_timeout=2.0)
            status, _, _ = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertIn(status, (502, 503, 504))
            self.assertEqual(upstream.hit_count(), 1)

    def test_truncated_sse_after_commit_delivers_prefix_no_replay(self):
        def truncate(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(EVENTS[0] + EVENTS[1])
            handler.wfile.flush()
            handler.close_connection = True
            try:
                handler.connection.shutdown(2)  # socket.SHUT_RDWR
            except OSError:
                pass
            return None

        with running_upstream(truncate) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            # Headers committed: the client owns the prefix it received.
            self.assertEqual(status, 200)
            self.assertIn(b'"text":"hel"', body)
            self.assertNotIn(b"message_stop", body)
            self.assertEqual(upstream.hit_count(), 1)


if __name__ == "__main__":
    unittest.main()
