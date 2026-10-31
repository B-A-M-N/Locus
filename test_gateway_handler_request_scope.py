from __future__ import annotations

import unittest
import http.client
import threading
from types import SimpleNamespace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway.runtime.handler_request import GatewayRequestMixin
from gateway.runtime.application import GatewayApplication
from gateway.runtime.coordinator import RequestCoordinator


class RequestScopeHandler(GatewayRequestMixin):
    def __init__(self):
        self.seen = []

    def _handle_one_request(self):
        self.seen.append((
            self.active_route,
            self.route_error,
            self.guard_bridge,
            self._executable_target,
            self._gateway_request_id,
            self.path,
            self.headers,
        ))
        self.active_route = object()
        self.route_error = object()
        self.guard_bridge = object()
        self._executable_target = object()
        self._gateway_request_id = "request-id"
        self.path = "/v1/chat/completions"
        self.headers = object()
        self.config = SimpleNamespace(provider_id="pinned-request-config")


class HandlerRequestScopeTests(unittest.TestCase):
    def test_keep_alive_requests_start_clean_and_restore_bindings(self):
        handler = RequestScopeHandler()
        original_config = SimpleNamespace(provider_id="fixture-config")
        handler.config = original_config

        handler.handle_one_request()
        handler.handle_one_request()

        self.assertEqual(handler.seen, [(None, None, None, None, "", "", None)] * 2)
        self.assertIs(handler.config, original_config)
        self.assertIsNone(handler.active_route)
        self.assertIsNone(handler.route_error)
        self.assertIsNone(handler.guard_bridge)
        self.assertIsNone(handler._executable_target)
        self.assertEqual(handler._gateway_request_id, "")
        self.assertEqual(handler.path, "")
        self.assertIsNone(handler.headers)

    def test_real_persistent_connection_resets_request_state(self):
        class KeepAliveHandler(GatewayRequestMixin, BaseHTTPRequestHandler):
            config = SimpleNamespace(request_header_timeout=2.0)
            protocol_version = "HTTP/1.1"
            seen = []

            def log_message(self, *args):
                pass

            def do_GET(self):
                type(self).seen.append((
                    self.active_route,
                    self.route_error,
                    self.guard_bridge,
                    self._executable_target,
                    self._gateway_request_id,
                ))
                # Leave dirty per-request values behind. The next keep-alive
                # request must begin with the wrapper's clean request scope.
                self.active_route = object()
                self.route_error = object()
                self.guard_bridge = object()
                self._executable_target = object()
                self._gateway_request_id = "stale-request-id"
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

        KeepAliveHandler.seen = []
        server = ThreadingHTTPServer(("127.0.0.1", 0), KeepAliveHandler)
        server.daemon_threads = True
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        connection = http.client.HTTPConnection(
            "127.0.0.1", server.server_port, timeout=5.0)
        try:
            for _ in range(2):
                connection.request("GET", "/", headers={
                    "Connection": "keep-alive",
                })
                response = connection.getresponse()
                self.assertEqual(response.status, 200)
                self.assertEqual(response.read(), b"ok")
            self.assertEqual(
                KeepAliveHandler.seen,
                [(None, None, None, None, "")] * 2,
            )
        finally:
            connection.close()
            server.shutdown()
            server.server_close()
            thread.join(timeout=5.0)

    def test_request_pins_generation_from_server_application(self):
        manager = object()
        generation = SimpleNamespace(
            generation=7,
            config=SimpleNamespace(provider_id="current"),
            controllers={},
            adapter_terminal_detection=True,
        )
        runtime = SimpleNamespace(manager=manager, generation=generation)
        handler = SimpleNamespace(
            server=SimpleNamespace(
                application=GatewayApplication(runtime=runtime)),
            config_manager=manager,
            runtime=SimpleNamespace(
                generation=SimpleNamespace(generation=2)),
        )

        pinned = RequestCoordinator(handler).prepare_request()

        self.assertIs(pinned, generation)
        self.assertIs(handler.config, generation.config)
        self.assertTrue(handler.adapter_terminal_detection)


if __name__ == "__main__":
    unittest.main()
