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
import os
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
        if not hasattr(self, "manager"):
            return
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

    def test_slow_provider_stream_does_not_stall_other_provider(self):
        """A held SSE on FI must not block OpenRouter's independent slot."""
        from concurrent.futures import ThreadPoolExecutor
        from unittest import mock

        from gateway.admission import SharedAdmissionBudget
        from gateway.credentials.manager import MemoryCredentialStore
        from gateway.providers.binding import bind_provider_adapters
        from gateway.runtime.composition_helpers import (
            build_controllers_for_config, shared_admission_policy_config,
        )

        slow_started = threading.Event()
        release_slow = threading.Event()

        def slow_provider(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"slow"}}]}\n\n')
            handler.wfile.flush()
            slow_started.set()
            release_slow.wait(timeout=8)
            handler.wfile.write(
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b'data: [DONE]\n\n')
            handler.wfile.flush()
            return None

        fast_body = json.dumps({
            "choices": [{"message": {"role": "assistant", "content": "fast"},
                         "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 2, "completion_tokens": 1},
        }).encode()

        def fast_provider(_hit, _handler):
            return (200, {"Content-Type": "application/json",
                          "Content-Length": str(len(fast_body))}, fast_body)

        with running_upstream(slow_provider) as slow_upstream, \
                running_upstream(fast_provider) as fast_upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            config = _base_config(
                slow_upstream.url,
                upstreams={"openrouter": fast_upstream.url},
                **_AUTH,
                max_concurrent_global=2,
                provider_limits={"freeinference": 1, "openrouter": 1},
                environment_providers={
                    "freeinference": "freeinference",
                    "openrouter": "openrouter",
                },
            )
            controllers = build_controllers_for_config(config)
            budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = budget
                budget.register_controller(controller)
            manager = CredentialManager(store=MemoryCredentialStore())
            self.record = manager.register(
                "freeinference", "freeinference", "slow-provider-key")
            self.fast_record = manager.register(
                "openrouter", "openrouter", "fast-provider-key")
            # Keep the shared class teardown assertion active for this
            # multi-provider case as well.
            self.manager = manager
            gateway = GatewayFixture(
                config, controllers=controllers, manager=manager).start()
            self.addCleanup(gateway.stop)
            bind_provider_adapters(GatewayHandler, config)

            slow_payload = self._stream_body()
            fast_payload = json.dumps({
                "model": "m", "messages": [{"role": "user", "content": "hi"}],
            }).encode()
            with ThreadPoolExecutor(max_workers=2) as pool:
                slow_future = pool.submit(
                    gateway.post, "/v1/chat/completions", slow_payload,
                    {"Accept": "text/event-stream"}, 8.0)
                if not slow_started.wait(timeout=3):
                    status, _headers, body = slow_future.result(timeout=6)
                    self.fail(
                        "slow provider never entered its stream: "
                        "status=%s body=%r" % (status, body[:500]))
                fast_future = pool.submit(
                    gateway.post, "/openrouter/v1/chat/completions",
                    fast_payload, None, 3.0)
                fast_status, _headers, fast_response = fast_future.result(timeout=3)
                self.assertEqual(fast_status, 200, fast_response[:300])
                self.assertFalse(slow_future.done(),
                                 "slow stream should still hold its provider slot")
                release_slow.set()
                slow_status, _slow_headers, slow_response = slow_future.result(timeout=5)
                self.assertEqual(slow_status, 200, slow_response[:300])
            self.assertEqual(slow_upstream.hit_count(), 1)
            self.assertEqual(fast_upstream.hit_count(), 1)
            for controller in controllers.values():
                self.assertEqual(controller.get_status()["active_upstream"], 0)
            for record in (self.record, self.fast_record):
                self.assertEqual(manager.inflight_count(
                    record.credential_id, record.version), 0)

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
