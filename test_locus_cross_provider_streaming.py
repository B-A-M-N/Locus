"""Cross-provider streaming isolation and disconnect cleanup regression."""

from __future__ import annotations

import http.client
import json
import os
import select
import socket
import struct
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
)

from fi_gateway import GatewayHandler
from gateway.credentials.manager import CredentialManager, MemoryCredentialStore
from gateway.config import ClientCredential
from gateway.providers.binding import bind_provider_adapters
from gateway.runtime.composition_helpers import (
    build_controllers_for_config,
    shared_admission_policy_config,
)
from gateway.admission import SharedAdmissionBudget


class CrossProviderStreamingTests(unittest.TestCase):
    def test_slow_stream_does_not_block_other_provider_and_disconnect_drains(self):
        slow_started = threading.Event()
        slow_observed_close = threading.Event()
        release_slow = threading.Event()
        slow_finished = threading.Event()

        def slow_provider(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"slow"}}]}\n\n')
            handler.wfile.flush()
            slow_started.set()
            try:
                # Keep the mock upstream blocked until the gateway closes its
                # socket after the downstream client disconnects. This proves
                # cancellation propagates while the provider is still stalled.
                while not release_slow.is_set():
                    readable, _, _ = select.select(
                        [handler.connection], [], [], 0.05)
                    if readable:
                        try:
                            if not handler.connection.recv(
                                    1, socket.MSG_PEEK):
                                slow_observed_close.set()
                                break
                        except OSError:
                            slow_observed_close.set()
                            break
                if release_slow.is_set():
                    handler.wfile.write(
                        b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                        b'data: [DONE]\n\n')
                    handler.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                slow_finished.set()
            return None

        def fast_provider(_hit, _handler):
            _handler.send_response(200)
            _handler.send_header("Content-Type", "text/event-stream")
            _handler.end_headers()
            for frame in (
                b'data: {"choices":[{"delta":{"role":"assistant"},"finish_reason":null}]}\n\n',
                b'data: {"choices":[{"delta":{"content":"fast"},"finish_reason":null}]}\n\n',
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n',
                b'data: [DONE]\n\n',
            ):
                _handler.wfile.write(frame)
                _handler.wfile.flush()
            return None

        with running_upstream(slow_provider) as slow_upstream, \
                running_upstream(fast_provider) as fast_upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            auth = dict(_AUTH)
            auth["client_credentials"] = (
                ClientCredential("slow-client", "slow-client-secret"),
                ClientCredential("fast-client", "fast-client-secret"),
            )
            config = _base_config(
                slow_upstream.url,
                upstreams={"openrouter": fast_upstream.url},
                **auth,
                max_concurrent_global=2,
                provider_limits={"freeinference": 1, "openrouter": 1},
                environment_providers={
                    "freeinference": "freeinference",
                    "openrouter": "openrouter",
                },
            )
            controllers = build_controllers_for_config(config)
            shared_budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = shared_budget
                shared_budget.register_controller(controller)

            credentials = CredentialManager(store=MemoryCredentialStore())
            slow_credential = credentials.register(
                "freeinference", "freeinference", "slow-provider-key")
            fast_credential = credentials.register(
                "openrouter", "openrouter", "fast-provider-key")
            gateway = GatewayFixture(
                config, controllers=controllers, manager=credentials).start()
            self.addCleanup(gateway.stop)
            bind_provider_adapters(GatewayHandler, config)

            slow_payload = json.dumps({
                "model": "m-slow",
                "messages": [{"role": "user", "content": "hold this stream"}],
                "stream": True,
            }).encode()
            conn = http.client.HTTPConnection(
                "127.0.0.1", gateway.port, timeout=8)
            try:
                conn.request(
                    "POST", "/v1/chat/completions", body=slow_payload,
                    headers={
                        "Content-Type": "application/json",
                        "X-FI-Gateway-Credential": "slow-client-secret",
                        "Accept": "text/event-stream",
                    },
                )
                response = conn.getresponse()
                self.assertEqual(response.status, 200)
                first = response.read(
                    len(b'data: {"choices":[{"delta":{"content":"slow"}}]}\n\n'))
                self.assertIn(b'"slow"', first)
                self.assertTrue(slow_started.wait(timeout=3))

                # Keep a second stream active on another provider and model.
                fast_payload = json.dumps({
                    "model": "m-fast",
                    "messages": [{"role": "user", "content": "independent"}],
                    "stream": True,
                }).encode()
                fast_conn = http.client.HTTPConnection(
                    "127.0.0.1", gateway.port, timeout=5)
                fast_conn.request(
                    "POST", "/openrouter/v1/chat/completions",
                    body=fast_payload,
                    headers={
                        "Content-Type": "application/json",
                        "X-FI-Gateway-Credential": "fast-client-secret",
                        "Accept": "text/event-stream",
                    })
                fast_response = fast_conn.getresponse()
                self.assertEqual(fast_response.status, 200)
                fast_body = fast_response.read()
                fast_conn.close()
                self.assertIn(b'"content":"fast"', fast_body)
                self.assertFalse(slow_finished.is_set())
                self.assertEqual(slow_upstream.hit_count(), 1)
                self.assertEqual(fast_upstream.hit_count(), 1)

                # Drop the downstream while the upstream is held, then release
                # it so the relay observes the cancellation on its next write.
                # HTTPConnection transfers socket ownership to HTTPResponse
                # after getresponse(), so close the response-owned socket.
                downstream_sock = conn.sock
                if response.fp is not None:
                    downstream_sock = getattr(
                        getattr(response.fp, "raw", None), "_sock", None
                    ) or downstream_sock
                if downstream_sock is not None:
                    downstream_sock.setsockopt(
                        socket.SOL_SOCKET,
                        socket.SO_LINGER,
                        struct.pack("ii", 1, 0),
                    )
                response.close()
                conn.close()
                self.assertTrue(
                    slow_observed_close.wait(timeout=3),
                    "gateway left provider stream open after client disconnect")
                self.assertTrue(slow_finished.wait(timeout=5))
            finally:
                release_slow.set()
                conn.close()

            deadline = time.monotonic() + 5
            active = inflight = []
            entries = []
            while time.monotonic() < deadline:
                active = [c.get_status()["active_upstream"]
                          for c in controllers.values()]
                inflight = [credentials.inflight_count(
                    r.credential_id, r.version)
                    for r in (slow_credential, fast_credential)]
                entries = gateway.log_entries()
                if (not any(active) and not any(inflight)
                        and any(e.get("cancellation_cause") ==
                                "client_disconnected" for e in entries)):
                    break
                time.sleep(0.05)
            self.assertEqual(active, [0, 0])
            self.assertEqual(inflight, [0, 0])
            self.assertTrue(any(
                e.get("cancellation_cause") == "client_disconnected"
                for e in entries),
                "gateway did not record client cancellation: %r" % [
                    {k: e.get(k) for k in (
                        "downstream_status", "downstream_outcome",
                        "final_gateway_outcome", "cancellation_cause",
                        "gateway_error_code", "stream_requested",
                    )} for e in entries
                ])
    def test_absolute_request_budget_closes_an_active_stream(self):
        upstream_closed = threading.Event()

        def long_stream(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"started"},'
                b'"finish_reason":null}]}\n\n')
            handler.wfile.flush()
            try:
                while True:
                    readable, _, _ = select.select(
                        [handler.connection], [], [], 0.05)
                    if readable:
                        try:
                            if not handler.connection.recv(
                                    1, socket.MSG_PEEK):
                                upstream_closed.set()
                                break
                        except OSError:
                            upstream_closed.set()
                            break
            finally:
                upstream_closed.set()
            return None

        with running_upstream(long_stream) as upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            config = _base_config(
                upstream.url, **_AUTH,
                retry_total_seconds=1.0,
                max_concurrent_global=1,
                environment_providers={"freeinference": "freeinference"},
            )
            controllers = build_controllers_for_config(config)
            shared_budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = shared_budget
                shared_budget.register_controller(controller)
            credentials = CredentialManager(store=MemoryCredentialStore())
            credentials.register(
                "freeinference", "freeinference", "deadline-upstream-key")
            gateway = GatewayFixture(
                config, controllers=controllers, manager=credentials).start()
            self.addCleanup(gateway.stop)
            bind_provider_adapters(GatewayHandler, config)

            payload = json.dumps({
                "model": "m-deadline",
                "messages": [{"role": "user", "content": "long"}],
                "stream": True,
            }).encode()
            conn = http.client.HTTPConnection(
                "127.0.0.1", gateway.port, timeout=5)
            conn.request(
                "POST", "/v1/chat/completions", body=payload,
                headers={
                    "Content-Type": "application/json",
                    "X-FI-Gateway-Credential": CLIENT_SECRET,
                    "Accept": "text/event-stream",
                })
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            prefix = response.read1(4096)
            self.assertIn(b"started", prefix)
            self.assertTrue(
                upstream_closed.wait(timeout=3),
                "absolute logical-request deadline did not close upstream")
            try:
                tail = response.read()
            except http.client.IncompleteRead as exc:
                tail = exc.partial
            self.assertNotIn(b"[DONE]", prefix + tail)
            response.close()
            conn.close()

            deadline = time.monotonic() + 3
            entries = []
            while time.monotonic() < deadline:
                entries = gateway.log_entries()
                if entries:
                    break
                time.sleep(0.05)
            self.assertTrue(entries)
            self.assertEqual(entries[-1]["downstream_status"], 200)
            self.assertIs(entries[-1]["terminal_event_present"], False)
            self.assertEqual(entries[-1]["cancellation_cause"],
                             "request_deadline")


if __name__ == "__main__":
    unittest.main()
