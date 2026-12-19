"""Lifecycle checks for opt-in services owned by the gateway serve loop."""
from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import patch

from gateway.runtime.serve import serve_gateway


class _Parser:
    def error(self, message):
        raise RuntimeError(message)


class _Server:
    def __init__(self, events):
        self.events = events

    def serve_forever(self):
        self.events.append("serve")
        raise KeyboardInterrupt

    def server_close(self):
        self.events.append("server_close")


class _Control:
    def __init__(self, events):
        self.events = events

    def stop(self):
        self.events.append("control_stop")


class RuntimeServeProbeTests(unittest.TestCase):
    def _config(self):
        return SimpleNamespace(
            log_enabled=False, log_file="", bind="127.0.0.1", port=0,
            upstream="https://provider.example", max_inbound_connections=2,
            request_header_timeout=1,
        )

    def test_enabled_probe_starts_and_stops_before_credential_store_close(self):
        events = []

        class CredentialManager:
            def __init__(self, event):
                self.event = event

            def close(self):
                events.append(self.event)

        generation_manager = CredentialManager("credential_close")
        stale_handler_manager = CredentialManager("stale_credential_close")
        runtime = SimpleNamespace(generation=SimpleNamespace(
            health_service=object(), credential_manager=generation_manager))

        handler = SimpleNamespace(
            # The stale compatibility mirror must not choose the process
            # runtime or the application attached to the serving server.
            runtime=SimpleNamespace(generation=SimpleNamespace()),
            credential_manager=stale_handler_manager,
            admission_controllers={}, log_file_handle=None,
        )

        class Scheduler:
            def __init__(self, received_runtime, interval):
                self.received_runtime = received_runtime
                self.interval = interval
                events.append("scheduler_construct")

            def start(self):
                events.append("scheduler_start")

            def stop(self):
                events.append("scheduler_stop")

        server = _Server(events)
        with patch("gateway.runtime.serve.configured_probe_interval", return_value=60), \
                patch("gateway.runtime.serve.ProviderProbeScheduler", Scheduler), \
                patch("gateway.runtime.serve.start_operator_control",
                      return_value=_Control(events)):
            serve_gateway(
                self._config(), handler, _Parser(), runtime=runtime,
                credential_receiver=None,
                stop_receipt=None,
                server_factory=lambda *_args, **_kwargs: server,
                log_file_factory=lambda _path: None,
            )

        self.assertLess(events.index("scheduler_start"), events.index("serve"))
        self.assertLess(events.index("serve"), events.index("scheduler_stop"))
        self.assertLess(events.index("scheduler_stop"),
                        events.index("credential_close"))
        self.assertNotIn("stale_credential_close", events)
        self.assertIs(server.application.runtime, runtime)

    def test_probe_setting_requires_operational_health_at_startup(self):
        events = []
        runtime = SimpleNamespace(generation=SimpleNamespace(health_service=None))
        handler = SimpleNamespace(
            runtime=runtime, credential_manager=None,
            admission_controllers={}, log_file_handle=None,
        )
        with patch("gateway.runtime.serve.configured_probe_interval", return_value=60):
            with self.assertRaisesRegex(RuntimeError, "LOCUS_OPERATIONAL_VIEWS=1"):
                serve_gateway(
                    self._config(), handler, _Parser(), runtime=runtime,
                    credential_receiver=None,
                    stop_receipt=None,
                    server_factory=lambda *_args, **_kwargs: events.append("server"),
                    log_file_factory=lambda _path: None,
                )
        self.assertEqual(events, [])

    def test_shutdown_closes_active_generation_controllers_only(self):
        events = []

        class Controller:
            def __init__(self, name):
                self.name = name

            def close(self):
                events.append(self.name)

        startup = Controller("startup_generation_controller_close")
        active = Controller("active_generation_controller_close")
        stale = Controller("stale_controller_close")
        runtime = SimpleNamespace(generation=SimpleNamespace(
            health_service=None, credential_manager=None,
            controllers={"startup": startup}))
        handler = SimpleNamespace(
            runtime=runtime, credential_manager=None,
            admission_controllers={"stale": stale}, log_file_handle=None,
        )

        class ReloadingServer(_Server):
            def serve_forever(self):
                events.append("serve")
                runtime.generation = SimpleNamespace(
                    health_service=None, credential_manager=None,
                    controllers={"active": active})
                raise KeyboardInterrupt

        server = ReloadingServer(events)
        with patch("gateway.runtime.serve.configured_probe_interval",
                   return_value=0), \
                patch("gateway.runtime.serve.start_operator_control",
                      return_value=_Control(events)):
            serve_gateway(
                self._config(), handler, _Parser(), runtime=runtime,
                credential_receiver=None,
                stop_receipt=None,
                server_factory=lambda *_args, **_kwargs: server,
                log_file_factory=lambda _path: None,
            )

        self.assertIn("active_generation_controller_close", events)
        self.assertNotIn("startup_generation_controller_close", events)
        self.assertNotIn("stale_controller_close", events)

    def test_request_log_sink_belongs_to_runtime_and_closes_at_shutdown(self):
        events = []

        class LogSink:
            def __init__(self, name):
                self.name = name

            def close(self):
                events.append(self.name + "_close")

        runtime = SimpleNamespace(
            generation=SimpleNamespace(health_service=None,
                                       credential_manager=None,
                                       controllers={}),
            request_log_sink=None,
        )
        active_sink = LogSink("active_log")
        stale_sink = LogSink("stale_log")
        handler = SimpleNamespace(
            runtime=runtime, credential_manager=None,
            admission_controllers={}, log_file_handle=stale_sink,
        )
        config = self._config()
        config.log_enabled = True
        config.log_file = "requests.jsonl"
        server = _Server(events)

        with patch("gateway.runtime.serve.configured_probe_interval",
                   return_value=0), \
                patch("gateway.runtime.serve.start_operator_control",
                      return_value=_Control(events)):
            serve_gateway(
                config, handler, _Parser(), runtime=runtime,
                credential_receiver=None, stop_receipt=None,
                server_factory=lambda *_args, **_kwargs: server,
                log_file_factory=lambda _path: active_sink,
            )

        self.assertIs(runtime.request_log_sink, active_sink)
        self.assertIs(handler.log_file_handle, stale_sink)
        self.assertIn("active_log_close", events)
        self.assertNotIn("stale_log_close", events)

    def test_legacy_serve_without_runtime_keeps_handler_log_fallback(self):
        events = []

        class LogSink:
            def close(self):
                events.append("legacy_log_close")

        handler = SimpleNamespace(
            credential_manager=None, admission_controllers={},
            log_file_handle=None,
        )
        config = self._config()
        config.log_enabled = True
        config.log_file = "requests.jsonl"
        sink = LogSink()
        server = _Server(events)

        with patch("gateway.runtime.serve.configured_probe_interval",
                   return_value=0), \
                patch("gateway.runtime.serve.start_operator_control",
                      return_value=_Control(events)):
            serve_gateway(
                config, handler, _Parser(), runtime=None,
                credential_receiver=None, stop_receipt=None,
                server_factory=lambda *_args, **_kwargs: server,
                log_file_factory=lambda _path: sink,
            )

        self.assertIs(handler.log_file_handle, sink)
        self.assertIn("legacy_log_close", events)


if __name__ == "__main__":
    unittest.main()
