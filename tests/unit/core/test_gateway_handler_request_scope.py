from __future__ import annotations

import unittest
import http.client
import threading
from types import SimpleNamespace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from gateway.runtime.handler_request import GatewayRequestMixin
from gateway.runtime.application import GatewayApplication
from gateway.runtime.coordinator import RequestCoordinator


class RequestScopeHandler(GatewayRequestMixin):
    def __init__(self):
        self.seen = []

    def _handle_one_request(self):
        self.seen.append((
            self.active_route,
            self._request_generation,
            self.route_error,
            self.guard_bridge,
            self.path,
            self.headers,
        ))
        self.active_route = object()
        self.route_error = object()
        self.guard_bridge = object()
        self.path = "/v1/chat/completions"
        self.headers = object()
        self.config = SimpleNamespace(provider_id="pinned-request-config")


class HandlerRequestScopeTests(unittest.TestCase):
    def test_downstream_redaction_secrets_use_pinned_generation_config(self):
        from types import SimpleNamespace

        from gateway.runtime.proxy_transport import ProxyTransportMixin

        stale_config = SimpleNamespace(
            client_credentials=(SimpleNamespace(secret="stale-client"),),
            status_api_key="stale-status")
        pinned_config = SimpleNamespace(
            client_credentials=(SimpleNamespace(secret="pinned-client"),),
            status_api_key="pinned-status")
        handler = SimpleNamespace(headers={}, config=stale_config)

        secrets = ProxyTransportMixin._collect_downstream_secrets(
            handler, "upstream-secret", config=pinned_config)

        self.assertEqual(secrets, (
            "upstream-secret", "pinned-client", "pinned-status"))

    def test_proxy_body_limits_use_the_plan_generation_config(self):
        from types import SimpleNamespace

        from gateway.runtime.proxy_request import (
            ProxyRequestBodyUnavailable,
            prepare_proxy_request,
        )
        from gateway.runtime.proxy_transport import ProxyTransportMixin

        pinned_config = SimpleNamespace(
            max_body_size=3, request_body_timeout=5.0,
            request_header_timeout=2.0)
        stale_config = SimpleNamespace(
            max_body_size=100, request_body_timeout=30.0,
            request_header_timeout=10.0)
        errors = []
        handler = SimpleNamespace(
            headers={"Content-Length": "4"},
            config=stale_config,
            close_connection=False,
            send_error=lambda status, message: errors.append((status, message)),
            connection=SimpleNamespace(settimeout=lambda _timeout: None),
            rfile=SimpleNamespace(read=lambda _length: self.fail(
                "oversized body must be rejected before reading")),
        )
        handler._read_body = lambda *, config: ProxyTransportMixin._read_body(
            handler, config=config)
        plan = SimpleNamespace(generation=SimpleNamespace(config=pinned_config))

        result = prepare_proxy_request(handler, object(), plan, "POST")

        self.assertIsInstance(result, ProxyRequestBodyUnavailable)
        self.assertEqual(errors, [(413, "request body too large")])
        self.assertTrue(handler.close_connection)

    def test_header_deadline_uses_active_serving_generation_config(self):
        timers = []

        class CapturingTimer:
            def __init__(self, interval, _callback):
                self.interval = interval
                self.daemon = False
                timers.append(self)

            def start(self):
                pass

            def cancel(self):
                pass

        handler = GatewayRequestMixin()
        handler.config = SimpleNamespace(request_header_timeout=0.1)
        handler.server = SimpleNamespace(application=SimpleNamespace(
            generation=SimpleNamespace(config=SimpleNamespace(
                request_header_timeout=7.5))))
        handler.rfile = SimpleNamespace(readline=lambda _limit: b"")
        handler.connection = SimpleNamespace(shutdown=lambda *_args: None)
        handler.close_connection = False

        with patch("gateway.runtime.handler_request.threading.Timer", CapturingTimer):
            handler._handle_one_request()

        self.assertEqual([timer.interval for timer in timers], [7.5])

    def test_keep_alive_requests_start_clean_and_restore_bindings(self):
        handler = RequestScopeHandler()
        original_config = SimpleNamespace(provider_id="fixture-config")
        handler.config = original_config

        handler.handle_one_request()
        handler.handle_one_request()

        self.assertEqual(handler.seen, [(None, None, None, None, "", None)] * 2)
        self.assertIs(handler.config, original_config)
        self.assertIsNone(handler.active_route)
        self.assertIsNone(handler.route_error)
        self.assertIsNone(handler.guard_bridge)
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
                ))
                # Leave dirty per-request values behind. The next keep-alive
                # request must begin with the wrapper's clean request scope.
                self.active_route = object()
                self.route_error = object()
                self.guard_bridge = object()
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
                [(None, None, None)] * 2,
            )
        finally:
            connection.close()
            server.shutdown()
            server.server_close()
            thread.join(timeout=5.0)

    def test_request_pins_generation_from_server_application(self):
        manager = object()
        generation_credential_manager = object()
        stale_handler_credential_manager = object()
        generation_accounting_service = object()
        stale_handler_accounting_service = object()
        generation_uncertain_attempts = ("current-attempt",)
        stale_handler_uncertain_attempts = ("stale-attempt",)
        generation = SimpleNamespace(
            generation=7,
            config=SimpleNamespace(provider_id="current"),
            controllers={"current": object()},
            credential_manager=generation_credential_manager,
            provider_adapter=object(),
            environment_adapters={},
            adapter_terminal_detection=True,
            lifecycle_v2=True,
            accounting_service=generation_accounting_service,
            uncertain_attempts=generation_uncertain_attempts,
        )
        runtime = SimpleNamespace(manager=manager, generation=generation)
        stale_handler_config = SimpleNamespace(provider_id="stale-handler")
        stale_handler_views = object()
        stale_handler_environments = {"stale": "http://stale.invalid"}
        handler = SimpleNamespace(
            server=SimpleNamespace(
                application=GatewayApplication(runtime=runtime)),
            config_manager=manager,
            config=stale_handler_config,
            operational_views=stale_handler_views,
            environments=stale_handler_environments,
            coordinator_execute=False,
            runtime=SimpleNamespace(
                generation=SimpleNamespace(generation=2)),
            credential_manager=stale_handler_credential_manager,
            admission_controller=object(),
            admission_controllers={"stale": object()},
            provider_adapter=object(),
            environment_adapters={"stale": object()},
            adapter_terminal_detection=False,
            lifecycle_v2=False,
            accounting_service=stale_handler_accounting_service,
            uncertain_attempts=stale_handler_uncertain_attempts,
        )
        stale_controller = handler.admission_controller
        stale_controllers = handler.admission_controllers
        stale_provider_adapter = handler.provider_adapter
        stale_environment_adapters = handler.environment_adapters

        pinned = RequestCoordinator(
            handler, application=handler.server.application).prepare_request()

        self.assertIs(pinned, generation)
        self.assertIs(handler.config, stale_handler_config)
        self.assertIs(handler.operational_views, stale_handler_views)
        self.assertIs(handler.environments, stale_handler_environments)
        self.assertFalse(handler.coordinator_execute)
        self.assertFalse(handler.adapter_terminal_detection)
        self.assertTrue(pinned.adapter_terminal_detection)
        self.assertFalse(handler.lifecycle_v2)
        self.assertTrue(pinned.lifecycle_v2)
        # Production request services consume the manager from this pinned
        # generation; request preparation no longer mutates a handler mirror.
        self.assertIs(handler.credential_manager,
                      stale_handler_credential_manager)
        self.assertIs(pinned.credential_manager,
                      generation_credential_manager)
        self.assertIs(handler.admission_controller, stale_controller)
        self.assertIs(handler.admission_controllers, stale_controllers)
        # Existing handler mirrors stay untouched and are not authoritative.
        self.assertIs(handler.provider_adapter, stale_provider_adapter)
        self.assertIs(handler.environment_adapters, stale_environment_adapters)
        self.assertIs(handler.accounting_service,
                      stale_handler_accounting_service)
        self.assertEqual(handler.uncertain_attempts,
                         stale_handler_uncertain_attempts)
        self.assertIs(pinned.accounting_service,
                      generation_accounting_service)
        self.assertEqual(pinned.uncertain_attempts,
                         generation_uncertain_attempts)
        self.assertFalse(handler.adapter_terminal_detection)
        handler.active_route = SimpleNamespace(environment="current")
        self.assertIs(GatewayRequestMixin._ctl(handler),
                      generation.controllers["current"])
        self.assertIs(GatewayRequestMixin._controller_for_route(
            handler, handler.active_route), generation.controllers["current"])

    def test_request_admission_binding_preserves_legacy_fallbacks(self):
        from gateway.runtime.request_admission_binding import active_controller

        primary = object()
        handler = SimpleNamespace(
            active_route=None,
            _request_generation=None,
            admission_controllers={"primary": primary},
            admission_controller=object(),
            config=SimpleNamespace(provider_id="primary"),
        )
        self.assertIs(active_controller(handler), primary)
        singleton = object()
        handler._request_generation = SimpleNamespace(
            controllers={"only": singleton},
            config=SimpleNamespace(provider_id="absent"),
        )
        self.assertIs(active_controller(handler), singleton)
        configured_primary = object()
        handler._request_generation = SimpleNamespace(
            controllers={"primary": configured_primary, "secondary": object()},
            config=SimpleNamespace(provider_id="primary"),
        )
        self.assertIs(active_controller(handler), configured_primary)
        handler._request_generation = None
        handler.admission_controllers = {}
        self.assertIs(active_controller(handler), handler.admission_controller)

    def test_pinned_generation_does_not_fall_back_to_stale_controller(self):
        handler = SimpleNamespace(
            active_route=SimpleNamespace(environment="missing"),
            _request_generation=SimpleNamespace(
                controllers={}, config=SimpleNamespace(provider_id="old")),
            admission_controllers={"missing": object()},
            admission_controller=object(),
            config=SimpleNamespace(provider_id="old"),
        )
        with self.assertRaisesRegex(RuntimeError, "request generation"):
            GatewayRequestMixin._ctl(handler)
        with self.assertRaisesRegex(RuntimeError, "request generation"):
            GatewayRequestMixin._controller_for_route(
                handler, handler.active_route)

    def test_bound_route_does_not_fall_back_to_single_or_primary_controller(self):
        for controllers, provider_id in (
                ({"primary": object()}, "other"),
                ({"primary": object(), "other": object()}, "primary")):
            handler = SimpleNamespace(
                active_route=SimpleNamespace(environment="missing"),
                _request_generation=SimpleNamespace(
                    controllers=controllers,
                    config=SimpleNamespace(provider_id=provider_id),
                ),
                admission_controllers={},
                admission_controller=object(),
                config=SimpleNamespace(provider_id=provider_id),
            )
            with self.subTest(controller_count=len(controllers)):
                with self.assertRaisesRegex(RuntimeError,
                                            "request generation"):
                    GatewayRequestMixin._ctl(handler)


if __name__ == "__main__":
    unittest.main()
