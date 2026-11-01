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
        runtime = SimpleNamespace(generation=SimpleNamespace(
            health_service=object()))

        class CredentialManager:
            def close(self):
                events.append("credential_close")

        handler = SimpleNamespace(
            runtime=runtime, credential_manager=CredentialManager(),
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
                self._config(), handler, _Parser(), credential_receiver=None,
                stop_receipt=None,
                server_factory=lambda *_args, **_kwargs: server,
                log_file_factory=lambda _path: None,
            )

        self.assertLess(events.index("scheduler_start"), events.index("serve"))
        self.assertLess(events.index("serve"), events.index("scheduler_stop"))
        self.assertLess(events.index("scheduler_stop"),
                        events.index("credential_close"))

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
                    self._config(), handler, _Parser(), credential_receiver=None,
                    stop_receipt=None,
                    server_factory=lambda *_args, **_kwargs: events.append("server"),
                    log_file_factory=lambda _path: None,
                )
        self.assertEqual(events, [])


if __name__ == "__main__":
    unittest.main()
