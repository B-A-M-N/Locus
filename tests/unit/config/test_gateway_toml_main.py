"""TOML configuration entrypoint tests (P2-01).

The intended file-configuration path must be usable by the actual CLI
entrypoint: ``python fi_gateway.py --config gateway.toml`` builds the
candidate via ``build_config_from_file``, compiles it through the real
``build_runtime()`` composition root, publishes exactly one generation
onto the handler, and then serves on the configured address. CLI flags
keep overriding the file; an unreadable or invalid file is a startup
error, never a silent fallback to environment defaults.
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from unittest import mock

import fi_gateway
from gateway.runtime.composition import build_runtime


def _minimal_toml(port=18799, bind="127.0.0.1",
                  upstream="http://127.0.0.1:9"):
    return (
        "[gateway]\n"
        "port = %d\n"
        "bind = %r\n"
        "upstream = %r\n"
        "log_enabled = false\n" % (port, bind, upstream)
    )


class FakeServer:
    instances = []

    def __init__(self, address, handler, **kwargs):
        self.address = address
        self.handler = handler
        self.kwargs = kwargs
        self.closed = False
        FakeServer.instances.append(self)

    def serve_forever(self):
        raise KeyboardInterrupt()

    def server_close(self):
        self.closed = True


def _run_main(argv, env_extra=None):
    """Run fi_gateway.main() with a stubbed listener; return FakeServer."""
    FakeServer.instances = []
    env = {
        # Deterministic base: no ambient gateway setting may leak into the
        # file-precedence assertions below. That includes the CANONICAL
        # namespace: a legacy-only filter let an ambient LOCUS_UPSTREAM
        # outrank everything this file sets, and the tests then depended
        # on the developer's shell environment.
        key: value for key, value in os.environ.items()
        if not key.startswith(("FI_GW_", "FI_GATEWAY_", "LOCUS_"))
    }
    env.update({
        "FI_GW_CONFIG_RELOAD": "",
        "FI_GW_CREDENTIAL_SOCKET": "",
        # Startup coverage stops after the first published generation; the
        # fuse is not under test here and a bare checkout lacks its
        # runaway_guard dependency (full-suite advisory).
        "LOCUS_FUSE": "0",
        # Never touch the real telemetry log: entrypoint coverage must
        # not litter the checkout or share a file handle with neighbors.
        "FI_GW_LOG_ENABLED": "0",
    })
    if env_extra:
        env.update(env_extra)
    with mock.patch.object(sys, "argv", argv), \
            mock.patch.dict(os.environ, env, clear=True), \
            mock.patch.object(fi_gateway, "BoundedThreadingHTTPServer",
                              FakeServer):
        fi_gateway.main()
    assert len(FakeServer.instances) == 1
    return FakeServer.instances[0]


class TomlMainTests(unittest.TestCase):
    def setUp(self):
        self._saved = {}
        for name in ("runtime", "config", "config_manager",
                     "operational_audit_log", "environments",
                     "admission_controllers", "admission_controller",
                     "principal_resolver", "credential_manager",
                     "model_router", "provider_adapter",
                     "environment_adapters", "log_file_handle"):
            self._saved[name] = getattr(fi_gateway.GatewayHandler, name,
                                        None)

    def tearDown(self):
        for name, value in self._saved.items():
            setattr(fi_gateway.GatewayHandler, name, value)

    def _write_toml(self, text):
        handle = tempfile.NamedTemporaryFile(
            "w", suffix=".toml", delete=False)
        try:
            handle.write(text)
            handle.flush()
            return handle.name
        finally:
            handle.close()

    def test_config_file_drives_startup(self):
        path = self._write_toml(_minimal_toml())
        try:
            server = _run_main(["fi_gateway.py", "--config", path])
        finally:
            os.unlink(path)
        self.assertEqual(server.address, ("127.0.0.1", 18799))
        self.assertTrue(server.closed)
        # One published generation, built from the file's policy: the
        # handler serves the same objects build_runtime() created.
        runtime = fi_gateway.GatewayHandler.runtime
        self.assertIsNotNone(runtime)
        self.assertEqual(runtime.generation.config.port, 18799)
        self.assertEqual(runtime.generation.config.upstream,
                         "http://127.0.0.1:9")
        self.assertIs(fi_gateway.GatewayHandler.config,
                      runtime.generation.config)

    def test_cli_flags_override_config_file(self):
        path = self._write_toml(_minimal_toml(port=18799))
        try:
            server = _run_main(["fi_gateway.py", "--config", path,
                                "--port", "18801"])
        finally:
            os.unlink(path)
        self.assertEqual(server.address, ("127.0.0.1", 18801))
        runtime = fi_gateway.GatewayHandler.runtime
        self.assertEqual(runtime.generation.config.port, 18801)

    def test_file_overrides_environment(self):
        path = self._write_toml(_minimal_toml(
            upstream="http://127.0.0.1:9"))
        try:
            server = _run_main(
                ["fi_gateway.py", "--config", path],
                env_extra={"FI_GW_UPSTREAM": "http://127.0.0.1:10"})
        finally:
            os.unlink(path)
        runtime = fi_gateway.GatewayHandler.runtime
        self.assertEqual(runtime.generation.config.upstream,
                         "http://127.0.0.1:9")

    def test_missing_file_is_startup_error(self):
        with self.assertRaises(SystemExit) as raised:
            _run_main(["fi_gateway.py", "--config",
                       "/nonexistent/gateway.toml"])
        self.assertNotEqual(raised.exception.code, 0)
        self.assertEqual(FakeServer.instances, [])

    def test_malformed_file_is_startup_error(self):
        path = self._write_toml("[gateway\nport = \n")
        try:
            with self.assertRaises(SystemExit) as raised:
                _run_main(["fi_gateway.py", "--config", path])
        finally:
            os.unlink(path)
        self.assertNotEqual(raised.exception.code, 0)
        self.assertEqual(FakeServer.instances, [])

    def test_unknown_key_is_startup_error(self):
        path = self._write_toml("[gateway]\nno_such_key = 1\n")
        try:
            with self.assertRaises(SystemExit) as raised:
                _run_main(["fi_gateway.py", "--config", path])
        finally:
            os.unlink(path)
        self.assertNotEqual(raised.exception.code, 0)
        self.assertEqual(FakeServer.instances, [])

    def test_no_config_flag_preserves_env_behavior(self):
        # The CANONICAL name: an ambient LOCUS_UPSTREAM outranks a
        # legacy-only setting, which made this test depend on the
        # developer's shell environment.
        server = _run_main(
            ["fi_gateway.py", "--port", "18802"],
            env_extra={"LOCUS_UPSTREAM": "http://127.0.0.1:11"})
        self.assertEqual(server.address, ("127.0.0.1", 18802))
        runtime = fi_gateway.GatewayHandler.runtime
        self.assertEqual(runtime.generation.config.upstream,
                         "http://127.0.0.1:11")


if __name__ == "__main__":
    unittest.main()
