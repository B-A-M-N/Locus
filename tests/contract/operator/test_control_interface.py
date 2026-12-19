"""Operator control plane: route disable authority, drain, socket auth.

- A runtime-disabled route fails before credential resolution or
  upstream dispatch, with no fallback/passthrough bypass.
- Managed-only environments (jev) stay strict even when the caller
  passes allow_passthrough=True.
- Graceful drain rejects new admissions with gateway_draining while
  in-flight work completes; undrain resumes.
- The Unix-socket interface requires the operator credential and
  exposes status/drain/undrain/disable/enable/stop.
"""

from __future__ import annotations

import json
import os
import socket
import stat
import unittest
import unittest.mock

from gateway.admission import AdmissionController
from gateway.config import GatewayConfig
from gateway.control.handlers import ControlHandlers
from gateway.control.server import ControlError, ControlServer
from gateway.credentials import route_state


def _send(path: str, payload: dict) -> dict:
    """Send one newline-delimited command WITHOUT half-closing.

    Proves the server parses the frame at the newline instead of
    waiting for EOF: a client that sends a complete command and
    waits for the response must not stall.
    """
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(5.0)
    try:
        client.connect(path)
        client.sendall(json.dumps(payload).encode("utf-8") + b"\n")
        chunks = bytearray()
        while True:
            block = client.recv(4096)
            if not block:
                break
            chunks.extend(block)
        return json.loads(bytes(chunks).decode("utf-8"))
    finally:
        client.close()


def _send_halfclose(path: str, payload: dict) -> dict:
    """Legacy shape: no newline, half-close to delimit the frame."""
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(5.0)
    try:
        client.connect(path)
        client.sendall(json.dumps(payload).encode("utf-8"))
        client.shutdown(socket.SHUT_WR)
        chunks = bytearray()
        while True:
            block = client.recv(4096)
            if not block:
                break
            chunks.extend(block)
        return json.loads(bytes(chunks).decode("utf-8"))
    finally:
        client.close()


class RouteStateTests(unittest.TestCase):
    def test_disable_enable_roundtrip(self):
        self.assertFalse(route_state.route_disabled("ctl-test-env")[0])
        first = route_state.disable_route("ctl-test-env", "quota")
        second = route_state.disable_route("ctl-test-env", "quota")
        self.assertTrue(first["changed"])
        self.assertFalse(second["changed"])
        self.assertGreater(second["version"], first["version"])
        self.assertGreaterEqual(second["policy_version"],
                                first["policy_version"] + 1)
        is_off, reason, version = route_state.route_disabled("ctl-test-env")
        self.assertTrue(is_off)
        self.assertEqual(reason, "quota")
        self.assertEqual(version, second["version"])
        try:
            status = route_state.enable_route("ctl-test-env")
            self.assertTrue(status["changed"])
            self.assertTrue(status["effective_enabled"])
            status = route_state.enable_route("ctl-test-env")
            self.assertFalse(status["changed"])
            self.assertFalse(route_state.route_disabled("ctl-test-env")[0])
        finally:
            route_state.enable_route("ctl-test-env")

    def test_empty_environment_rejected(self):
        with self.assertRaises(ValueError):
            route_state.disable_route("")
        with self.assertRaises(ValueError):
            route_state.enable_route("  ")

    def test_unknown_route_rejected_once_registered(self):
        previous = route_state.known_environments()
        route_state.register_known_environments({"ctl-known-env"})
        try:
            route_state.disable_route("ctl-known-env", "ok")
            route_state.enable_route("ctl-known-env")
            with self.assertRaises(route_state.UnknownRouteError):
                route_state.disable_route("ctl-typo-env", "typo")
            with self.assertRaises(route_state.UnknownRouteError):
                route_state.enable_route("ctl-typo-env")
        finally:
            route_state.enable_route("ctl-known-env")
            route_state.register_known_environments(previous)

    def test_enable_reports_static_disable(self):
        previous = route_state.known_environments()
        route_state.register_known_environments({"ctl-static-env"})
        try:
            with unittest.mock.patch.dict(os.environ, {
                    "FI_GW_CTL_STATIC_ENV_ENABLED": "0",
            }):
                status = route_state.enable_route("ctl-static-env")
                self.assertFalse(status["changed"])
                self.assertTrue(status["static_disabled"])
                self.assertFalse(status["effective_enabled"])
                readback = route_state.route_status("ctl-static-env")
                self.assertTrue(readback["static_disabled"])
                self.assertFalse(readback["runtime_disabled"])
                self.assertFalse(readback["effective_enabled"])
        finally:
            route_state.register_known_environments(previous)

    def test_enable_and_status_use_canonical_static_route_flag(self):
        previous = route_state.known_environments()
        route_state.register_known_environments({"ctl-canonical-env"})
        try:
            with unittest.mock.patch.dict(os.environ, {
                    "LOCUS_CTL_CANONICAL_ENV_ENABLED": "0",
                    "FI_GW_CTL_CANONICAL_ENV_ENABLED": "1",
            }):
                enabled = route_state.enable_route("ctl-canonical-env")
                status = route_state.route_status("ctl-canonical-env")
                self.assertTrue(enabled["static_disabled"])
                self.assertFalse(enabled["effective_enabled"])
                self.assertTrue(status["static_disabled"])
                self.assertFalse(status["effective_enabled"])
            with unittest.mock.patch.dict(os.environ, {
                    "LOCUS_CTL_CANONICAL_ENV_ENABLED": "1",
                    "FI_GW_CTL_CANONICAL_ENV_ENABLED": "0",
            }):
                enabled = route_state.enable_route("ctl-canonical-env")
                status = route_state.route_status("ctl-canonical-env")
                self.assertFalse(enabled["static_disabled"])
                self.assertTrue(enabled["effective_enabled"])
                self.assertFalse(status["static_disabled"])
                self.assertTrue(status["effective_enabled"])
        finally:
            route_state.register_known_environments(previous)

    def test_enable_and_status_preserve_legacy_route_flag_fallback(self):
        previous = route_state.known_environments()
        route_state.register_known_environments({"ctl-legacy-env"})
        try:
            with unittest.mock.patch.dict(os.environ, {
                    "FI_GW_CTL_LEGACY_ENV_ENABLED": "0",
            }, clear=True):
                enabled = route_state.enable_route("ctl-legacy-env")
                status = route_state.route_status("ctl-legacy-env")
                self.assertTrue(enabled["static_disabled"])
                self.assertFalse(enabled["effective_enabled"])
                self.assertTrue(status["static_disabled"])
                self.assertFalse(status["effective_enabled"])
        finally:
            route_state.register_known_environments(previous)

    def test_snapshot_has_no_secrets(self):
        route_state.disable_route("ctl-snap-env", "budget spent")
        try:
            snap = route_state.disabled_snapshot()
            self.assertIn("ctl-snap-env", snap)
            blob = json.dumps(snap)
            self.assertNotIn("sk-", blob)
        finally:
            route_state.enable_route("ctl-snap-env")


class ResolutionAuthorityTests(unittest.TestCase):
    def test_disabled_route_fails_before_resolution(self):
        from gateway.credentials.resolution import (
            ManagedCredentialUnavailable,
            resolve_credential_binding,
        )
        route_state.disable_route("freeinference", "operator hold")
        try:
            with unittest.mock.patch.dict(os.environ, {
                    "FI_GW_FREEINFERENCE_API_KEY": "secret-x",
            }):
                with self.assertRaises(ManagedCredentialUnavailable):
                    resolve_credential_binding(
                        None, "freeinference", "acct", "freeinference",
                        "freeinference", allow_passthrough=True)
        finally:
            route_state.enable_route("freeinference")

    def test_managed_only_ignores_explicit_passthrough(self):
        from gateway.credentials.resolution import (
            ManagedCredentialUnavailable,
            resolve_credential_binding,
        )
        with unittest.mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("FI_GW_JEV_API_KEY", None)
            # No Jev key: even explicit allow_passthrough=True must
            # not downgrade to caller passthrough.
            with self.assertRaises(ManagedCredentialUnavailable):
                resolve_credential_binding(
                    None, "openrouter", "acct", "jev", "openrouter",
                    allow_passthrough=True)

    def test_reenable_restores_resolution(self):
        from gateway.credentials.resolution import resolve_credential_binding
        route_state.disable_route("freeinference", "hold")
        route_state.enable_route("freeinference")
        with unittest.mock.patch.dict(os.environ, {
                "FI_GW_FREEINFERENCE_API_KEY": "secret-x",
        }):
            binding = resolve_credential_binding(
                None, "freeinference", "acct", "freeinference",
                "freeinference", allow_passthrough=True)
            self.assertEqual(binding.mode, "env")
            self.assertEqual(binding.secret, "secret-x")


class AdmissionDrainTests(unittest.TestCase):
    def _controller(self):
        return AdmissionController(GatewayConfig(log_enabled=False))

    def test_drain_rejects_new_with_typed_reason(self):
        controller = self._controller()
        try:
            diagnostic: dict = {}
            entry = controller.request_admission(
                "op", result_diagnostic=diagnostic)
            self.assertIsNotNone(entry)
            controller.set_draining(True)
            self.assertTrue(controller.is_draining())
            blocked: dict = {}
            self.assertIsNone(controller.request_admission(
                "op", result_diagnostic=blocked))
            self.assertEqual(
                blocked.get("rejection_reason"), "gateway_draining")
            status = controller.get_status()
            self.assertTrue(status["draining"])
        finally:
            controller.close()

    def test_undrain_resumes_admission(self):
        controller = self._controller()
        try:
            controller.set_draining(True)
            controller.set_draining(False)
            self.assertFalse(controller.is_draining())
            entry = controller.request_admission("op")
            self.assertIsNotNone(entry)
            self.assertFalse(controller.get_status()["draining"])
        finally:
            controller.close()

    def test_gateway_wide_drain_survives_new_controllers(self):
        from gateway.admission import (
            is_gateway_draining, set_gateway_draining)
        self.assertFalse(is_gateway_draining())
        set_gateway_draining(True)
        try:
            # A controller built during a drain starts drained: a
            # config-generation reload cannot clear the gate.
            fresh = self._controller()
            try:
                self.assertTrue(fresh.is_draining())
                self.assertIsNone(fresh.request_admission("op"))
                self.assertTrue(fresh.get_status()["draining"])
            finally:
                fresh.close()
        finally:
            set_gateway_draining(False)
        self.assertFalse(is_gateway_draining())


class ShutdownTransactionTests(unittest.TestCase):
    """Control stop uses the one lifecycle-aware shutdown transaction:
    admission closed first, listener shut down, bounded drain, and a
    drained/incomplete distinction -- never a parallel drain algorithm.
    """

    def _fake_server(self, record, active=0):
        class FakeServer:
            active_requests = active

            def shutdown(self):
                record.append("shutdown")

            def server_close(self):
                record.append("server_close")

        return FakeServer()

    def _fake_controller(self, record, name):
        class FakeController:
            def close(self):
                record.append(("close", name))

        return FakeController()

    def test_order_and_drained(self):
        from gateway.runtime.lifecycle_shutdown import shutdown_runtime
        record = []
        server = self._fake_server(record, active=0)
        controllers = [self._fake_controller(record, "a"),
                       self._fake_controller(record, "b")]
        drained = shutdown_runtime(
            server, timeout=5.0, controllers=controllers)
        self.assertTrue(drained)
        # Admission closes BEFORE the listener shuts down.
        self.assertEqual(
            record,
            [("close", "a"), ("close", "b"),
             "shutdown", "server_close"])

    def test_incomplete_drain_still_closes_listener(self):
        from gateway.runtime.server import shutdown_runtime
        record = []
        server = self._fake_server(record, active=3)
        drained = shutdown_runtime(
            server, timeout=0.1,
            controllers=[self._fake_controller(record, "a")])
        self.assertFalse(drained)
        # Either way the listening socket is closed.
        self.assertIn("shutdown", record)
        self.assertIn("server_close", record)


class ControlServerTests(unittest.TestCase):
    def _handlers(self, record):
        def status():
            record.append("status")
            return {"marker": "up"}

        def drain():
            record.append("drain")
            return {"draining": True}

        def undrain():
            record.append("undrain")
            return {"draining": False}

        def stop(grace_s):
            record.append(("stop", grace_s))
            return {"stopping": True, "grace_seconds": grace_s}

        def credential_list():
            record.append("credentials")
            return {"available": True, "credentials": [
                {"provider": "opencode_go", "account": "primary"}]}

        return ControlHandlers(
            status_fn=status, drain_fn=drain,
            undrain_fn=undrain, stop_fn=stop,
            credential_list_fn=credential_list)

    def _server(self, tmpdir, record, token="opaque-token"):
        path = os.path.join(tmpdir, "control.sock")
        server = ControlServer(path, token, self._handlers(record))
        server.start()
        return server, path

    def test_status_roundtrip_and_commands(self):
        import tempfile
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                mode = stat.S_IMODE(os.stat(path).st_mode)
                self.assertEqual(mode, 0o600)
                reply = _send(path, {
                    "token": "opaque-token", "command": "status",
                    "arguments": {}})
                self.assertTrue(reply["ok"])
                self.assertEqual(reply["marker"], "up")
                self.assertIn("disabled_routes", reply)
                reply = _send(path, {
                    "token": "opaque-token", "command": "drain",
                    "arguments": {}})
                self.assertTrue(reply["ok"])
                reply = _send(path, {
                    "token": "opaque-token", "command": "stop",
                    "arguments": {"grace_seconds": 7}})
                self.assertTrue(reply["ok"])
                self.assertEqual(
                    record, ["status", "drain", ("stop", 7.0)])
                # Half-close without a newline still parses (compat).
                reply = _send_halfclose(path, {
                    "token": "opaque-token", "command": "status",
                    "arguments": {}})
                self.assertTrue(reply["ok"])
                self.assertEqual(reply["marker"], "up")
            finally:
                server.stop()

    def test_status_accepts_authenticated_shadow_window_baseline(self):
        import tempfile
        seen = []
        def status(qualification_baseline=None):
            seen.append(qualification_baseline)
            return {"shadow_comparison": {"qualification_window": {
                "preview_integration_ready": True,
                "decision_parity_ready": False,
            }}}

        handlers = ControlHandlers(
            status_fn=status, drain_fn=lambda: {}, undrain_fn=lambda: {},
            stop_fn=lambda _grace: {})
        with tempfile.TemporaryDirectory() as tmpdir:
            server = ControlServer(os.path.join(tmpdir, "control.sock"),
                                   "opaque-token", handlers)
            server.start()
            try:
                baseline = {
                    "mirror_instance_id": "fixture-instance",
                    "process_id": 42,
                    "captured_monotonic": 1.0,
                    "counters": {"observed": 0},
                }
                reply = _send(server.socket_path, {
                    "token": "opaque-token", "command": "status",
                    "arguments": {
                        "shadow_qualification_baseline": baseline,
                    },
                })
                self.assertTrue(reply["ok"])
                self.assertEqual(seen, [baseline])
                window = reply["shadow_comparison"]["qualification_window"]
                self.assertTrue(window["preview_integration_ready"])
                self.assertFalse(window["decision_parity_ready"])

                malformed = _send(server.socket_path, {
                    "token": "opaque-token", "command": "status",
                    "arguments": {"shadow_qualification_baseline": []},
                })
                self.assertFalse(malformed["ok"])
                self.assertEqual(malformed["error"], "bad_request")
                self.assertEqual(seen, [baseline])
            finally:
                server.stop()

    def test_credentials_command_is_authenticated_and_read_only(self):
        import tempfile
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                denied = _send(path, {
                    "token": "wrong", "command": "credentials",
                    "arguments": {}})
                self.assertFalse(denied["ok"])
                self.assertEqual(denied["error"], "unauthorized")
                self.assertEqual(record, [])

                reply = _send(path, {
                    "token": "opaque-token", "command": "credentials",
                    "arguments": {}})
                self.assertTrue(reply["ok"])
                self.assertEqual(reply["credentials"], [
                    {"provider": "opencode_go", "account": "primary"}])
                self.assertEqual(record, ["credentials"])
            finally:
                server.stop()

    def test_drain_arguments_are_forwarded_and_zero_arg_fakes_still_work(self):
        """drain/undrain carry reason_code/operator_action_id to the owner.

        The control protocol forwards bounded drain provenance to the
        drain authority; handlers whose fakes take no arguments must
        keep working through the compat branch when no provenance is
        supplied (the shared fake above has exactly that shape).
        """
        import tempfile
        record = []

        def status():
            return {"marker": "up"}

        def drain(**kwargs):
            record.append(("drain", kwargs))
            return {"draining": True}

        def undrain(operator_action_id=""):
            record.append(("undrain", operator_action_id))
            return {"draining": False}

        def stop(grace_s):
            return {"stopping": True}

        with tempfile.TemporaryDirectory() as tmpdir:
            server = ControlServer(
                os.path.join(tmpdir, "control.sock"), "opaque-token",
                ControlHandlers(status_fn=status, drain_fn=drain,
                                undrain_fn=undrain, stop_fn=stop))
            server.start()
            path = os.path.join(tmpdir, "control.sock")
            try:
                # Provenance arguments reach the drain authority verbatim.
                reply = _send(path, {
                    "token": "opaque-token", "command": "drain",
                    "arguments": {"reason_code": "operator_pause",
                                  "operator_action_id": "op-123"}})
                self.assertTrue(reply["ok"])
                self.assertEqual(record[-1], (
                    "drain", {"reason_code": "operator_pause",
                              "operator_action_id": "op-123"}))

                # Undrain forwards the operator action id.
                reply = _send(path, {
                    "token": "opaque-token", "command": "undrain",
                    "arguments": {"operator_action_id": "op-123"}})
                self.assertTrue(reply["ok"])
                self.assertEqual(record[-1], ("undrain", "op-123"))

                # WITHOUT arguments: the compat branch calls the zero-arg
                # shape (the class-level fake in _handlers proves this via
                # test_status_roundtrip_and_commands); here the kwargs
                # fake must receive EMPTY strings, not a crash.
                reply = _send(path, {
                    "token": "opaque-token", "command": "drain",
                    "arguments": {}})
                self.assertTrue(reply["ok"])
                self.assertEqual(record[-1], ("drain", {}))
            finally:
                server.stop()

    def test_wrong_token_rejected_without_touching_state(self):
        import tempfile
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                reply = _send(path, {
                    "token": "wrong", "command": "status",
                    "arguments": {}})
                self.assertFalse(reply["ok"])
                self.assertEqual(reply["error"], "unauthorized")
                self.assertEqual(record, [])
            finally:
                server.stop()

    def test_capacity_controls_are_authenticated_and_forwarded(self):
        import tempfile
        calls = []
        handlers = ControlHandlers(
            status_fn=lambda: {}, drain_fn=lambda: {}, undrain_fn=lambda: {},
            stop_fn=lambda _grace: {},
            capacity_freeze_fn=lambda frozen, reason, generation: calls.append(("freeze", frozen, reason, generation)) or {"adaptive_frozen": frozen},
            capacity_override_fn=lambda target, model, limit, ttl, reason, generation: calls.append(("override", target, model, limit, ttl, reason, generation)) or {"limit": limit},
            capacity_override_clear_fn=lambda target, reason, generation: calls.append(("clear", target, reason, generation)) or {"cleared": True},
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "control.sock")
            server = ControlServer(path, "opaque-token", handlers)
            server.start()
            try:
                unauthorized = _send(path, {
                    "token": "wrong", "command": "capacity_freeze",
                    "arguments": {"frozen": True},
                })
                self.assertEqual(unauthorized["error"], "unauthorized")
                frozen = _send(path, {
                    "token": "opaque-token", "command": "capacity_freeze",
                    "arguments": {"frozen": True, "reason": "incident review", "expected_generation": 7},
                })
                self.assertTrue(frozen["ok"])
                override = _send(path, {
                    "token": "opaque-token", "command": "capacity_override",
                    "arguments": {"target_key": "p:a:staging:m:/v1", "model": "m",
                                  "limit": 2, "ttl_seconds": 60, "reason": "bounded probe", "expected_generation": 7},
                })
                self.assertTrue(override["ok"])
                cleared = _send(path, {
                    "token": "opaque-token", "command": "capacity_override_clear",
                    "arguments": {"target_key": "p:a:staging:m:/v1", "reason": "done", "expected_generation": 7},
                })
                self.assertTrue(cleared["ok"])
                self.assertEqual(calls, [
                    ("freeze", True, "incident review", 7),
                    ("override", "p:a:staging:m:/v1", "m", 2, 60.0, "bounded probe", 7),
                    ("clear", "p:a:staging:m:/v1", "done", 7),
                ])
            finally:
                server.stop()

    def test_unknown_command_and_bad_envelope(self):
        import tempfile
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                reply = _send(path, {
                    "token": "opaque-token", "command": "launch",
                    "arguments": {}})
                self.assertFalse(reply["ok"])
                self.assertEqual(reply["error"], "unknown_command")
                reply = _send(path, {
                    "token": "opaque-token", "command": "start",
                    "arguments": {}})
                self.assertFalse(reply["ok"])
                self.assertEqual(reply["error"], "unsupported")
                client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                client.settimeout(5.0)
                try:
                    client.connect(path)
                    client.sendall(b"not json{{{")
                    client.shutdown(socket.SHUT_WR)
                    raw = b""
                    while True:
                        block = client.recv(4096)
                        if not block:
                            break
                        raw += block
                    reply = json.loads(raw.decode("utf-8"))
                finally:
                    client.close()
                self.assertFalse(reply["ok"])
                self.assertEqual(reply["error"], "bad_request")
            finally:
                server.stop()

    def test_route_disable_enable_through_socket(self):
        import tempfile
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                reply = _send(path, {
                    "token": "opaque-token", "command": "disable_route",
                    "arguments": {"environment": "ctl-sock-env",
                                  "reason": "quota"}})
                self.assertTrue(reply["ok"])
                self.assertTrue(reply["disabled"])
                self.assertIn("version", reply)
                is_off, _reason, version = route_state.route_disabled(
                    "ctl-sock-env")
                self.assertTrue(is_off)
                self.assertEqual(version, reply["version"])
                reply = _send(path, {
                    "token": "opaque-token", "command": "enable_route",
                    "arguments": {"environment": "ctl-sock-env"}})
                self.assertTrue(reply["ok"])
                self.assertFalse(
                    route_state.route_disabled("ctl-sock-env")[0])
            finally:
                route_state.enable_route("ctl-sock-env")
                server.stop()

    def test_double_start_rejected(self):
        import tempfile
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                with self.assertRaises(ControlError):
                    server.start()
            finally:
                server.stop()

    def test_stop_is_fast_and_removes_socket(self):
        import tempfile
        import time as _time
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            self.assertTrue(os.path.exists(path))
            started = _time.monotonic()
            server.stop()
            elapsed = _time.monotonic() - started
            # The accept loop must wake promptly (the 5s join-timeout
            # regression this guards against).
            self.assertLess(elapsed, 4.0)
            self.assertFalse(os.path.exists(path))
            # Idempotent: stopping twice is safe.
            server.stop()

    def test_stop_waits_for_active_command_to_send_final_reply(self):
        import tempfile
        import threading
        import time as _time

        entered = threading.Event()
        finish = threading.Event()

        def stop(grace_s):
            entered.set()
            self.assertTrue(finish.wait(2.0))
            return {"shutdown_complete": True, "grace_seconds": grace_s}

        handlers = ControlHandlers(
            status_fn=lambda: {}, drain_fn=lambda: {}, undrain_fn=lambda: {},
            stop_fn=stop)
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "control.sock")
            server = ControlServer(path, "opaque-token", handlers)
            server.start()
            received = []

            def request_stop():
                received.append(_send(path, {
                    "token": "opaque-token", "command": "stop",
                    "arguments": {"grace_seconds": 1},
                }))

            client = threading.Thread(target=request_stop)
            client.start()
            self.assertTrue(entered.wait(1.0))
            stopped = threading.Event()
            closer = threading.Thread(
                target=lambda: (server.stop(), stopped.set()))
            closer.start()
            _time.sleep(0.05)
            self.assertFalse(stopped.is_set())
            finish.set()
            client.join(2.0)
            closer.join(2.0)
            self.assertFalse(client.is_alive())
            self.assertFalse(closer.is_alive())
            self.assertTrue(stopped.is_set())
            self.assertEqual(len(received), 1)
            self.assertTrue(received[0]["ok"])
            self.assertTrue(received[0]["shutdown_complete"])
            self.assertEqual(received[0]["grace_seconds"], 1.0)

    def test_oversize_and_trailing_rejected(self):
        import tempfile
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                big = {"token": "opaque-token", "command": "status",
                       "arguments": {}, "pad": "x" * (32 * 1024)}
                reply = _send(path, big)
                self.assertFalse(reply["ok"])
                self.assertEqual(reply["error"], "oversized_command")
                self.assertEqual(record, [])
                client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                client.settimeout(5.0)
                try:
                    client.connect(path)
                    client.sendall(
                        json.dumps({"token": "opaque-token",
                                    "command": "status",
                                    "arguments": {}}).encode("utf-8")
                        + b"\n{\"extra\": true}\n")
                    raw = b""
                    while True:
                        block = client.recv(4096)
                        if not block:
                            break
                        raw += block
                    reply = json.loads(raw.decode("utf-8"))
                finally:
                    client.close()
                self.assertFalse(reply["ok"])
                self.assertEqual(reply["error"], "trailing_data")
                self.assertEqual(record, [])
            finally:
                server.stop()

    def _send_raw(self, path, wire: bytes,
                  fragment: int = 0) -> dict:
        """Send exact bytes, optionally in `fragment`-sized writes."""
        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        client.settimeout(5.0)
        try:
            client.connect(path)
            if fragment and fragment > 0:
                for at in range(0, len(wire), fragment):
                    client.sendall(wire[at:at + fragment])
            else:
                client.sendall(wire)
            raw = b""
            while True:
                block = client.recv(4096)
                if not block:
                    break
                raw += block
            return json.loads(raw.decode("utf-8"))
        finally:
            client.close()

    def _limit_command(self, size: int) -> bytes:
        """A status command whose frame payload is exactly `size` bytes."""
        base = {"token": "opaque-token", "command": "status",
                "arguments": {}}
        envelope = len(json.dumps(dict(base, pad="")).encode("utf-8"))
        pad_len = size - envelope
        self.assertGreaterEqual(pad_len, 0)
        cmd = dict(base, pad="y" * pad_len)
        wire = json.dumps(cmd).encode("utf-8") + b"\n"
        self.assertEqual(len(wire) - 1, size)
        return wire

    def test_frame_limit_boundary(self):
        import tempfile
        from gateway.control.server import MAX_REQUEST_BYTES
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                # Exactly at the limit: accepted under every
                # fragmentation pattern, newline in the final read.
                for fragment in (0, 1, 7, 4096, 16383):
                    reply = self._send_raw(
                        path, self._limit_command(MAX_REQUEST_BYTES),
                        fragment=fragment)
                    self.assertTrue(reply["ok"], fragment)
                # At-limit status commands dispatch normally.
                self.assertEqual(record, ["status"] * 5)
                # One byte over: rejected even when the newline
                # arrives in the same read that crosses the limit.
                for fragment in (0, 1, 7, 4096, 16385):
                    reply = self._send_raw(
                        path, self._limit_command(MAX_REQUEST_BYTES + 1),
                        fragment=fragment)
                    self.assertFalse(reply["ok"], fragment)
                    self.assertEqual(
                        reply["error"], "oversized_command", fragment)
                # Rejected frames never reach a handler.
                self.assertEqual(record, ["status"] * 5)
            finally:
                server.stop()

    def test_timeout_partial_is_incomplete(self):
        import tempfile
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                client.settimeout(5.0)
                try:
                    client.connect(path)
                    client.sendall(b'{"token": "opaque-token",')
                    # No newline, no half-close: hold the write side
                    # open past the server read deadline.
                    import time as _time
                    _time.sleep(6.0)
                    raw = b""
                    while True:
                        try:
                            block = client.recv(4096)
                        except socket.timeout:
                            break
                        if not block:
                            break
                        raw += block
                    reply = json.loads(raw.decode("utf-8"))
                finally:
                    client.close()
                self.assertFalse(reply["ok"])
                self.assertEqual(reply["error"], "incomplete_command")
                self.assertEqual(record, [])
            finally:
                server.stop()

    def test_unknown_route_rejected_through_socket(self):
        import tempfile
        previous = route_state.known_environments()
        route_state.register_known_environments({"ctl-known-env"})
        record = []
        with tempfile.TemporaryDirectory() as tmpdir:
            server, path = self._server(tmpdir, record)
            try:
                reply = _send(path, {
                    "token": "opaque-token", "command": "disable_route",
                    "arguments": {"environment": "ctl-typo-env"}})
                self.assertFalse(reply["ok"])
                self.assertEqual(reply["error"], "unknown_route")
            finally:
                server.stop()
                route_state.register_known_environments(previous)


if __name__ == "__main__":
    unittest.main()
