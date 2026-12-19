"""Regression coverage for Muse's origin-root catalog and Responses routes."""

from __future__ import annotations

import json
import io
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import urllib.error
import urllib.request
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fi_gateway import AdmissionController, GatewayConfig, GatewayHandler
from gateway.config import ClientCredential
from gateway.models import ModelCapabilities, ModelRegistry, ModelSpec
from gateway.router import Router, RoutingPolicy
from gateway.security import PrincipalResolver

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
LAUNCHER_PATH = os.path.join(REPO_ROOT, "ops", "launch_locus.py")
READINESS_PATH = "/__locus_gateway_readiness"


def test_catalog_config_diagnostic_uses_serving_runtime_source():
    from types import SimpleNamespace

    from gateway.runtime.handler_muse_catalog import GatewayMuseCatalogMixin

    handler = GatewayMuseCatalogMixin.__new__(GatewayMuseCatalogMixin)
    handler.server = SimpleNamespace(application=SimpleNamespace(
        runtime=SimpleNamespace(startup_source={
            "kind": "toml", "path": "/active/private/gateway.toml"})))
    handler.startup_config_source = {"kind": "env"}

    message = handler._catalog_unavailable_message()
    assert "Startup configuration: toml (gateway.toml)" in message
    assert "/active/private" not in message

    handler.server.application.runtime.startup_source = None
    assert "Startup configuration:" not in handler._catalog_unavailable_message()


class ReceiptBuffer(io.StringIO):
    def __bool__(self):
        return True


class MuseCompatibilityTests(unittest.TestCase):
    def setUp(self):
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        self.saved = {
            name: getattr(GatewayHandler, name)
            for name in (
                "admission_controller", "admission_controllers", "config",
                "environments", "log_file_handle", "model_router",
                "principal_resolver", "credential_manager",
            )
        }
        self.origin_hits = []
        self.log_receipts = ReceiptBuffer()

        class Origin(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def _respond(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length else b""
                self.server.test_case.origin_hits.append((self.command, self.path, body))
                payload = json.dumps({
                    "id": "resp_test",
                    "object": "response",
                    "status": "completed",
                    "output": [],
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = _respond
            do_POST = _respond

        self.origin = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
        self.origin.test_case = self
        threading.Thread(target=self.origin.serve_forever, daemon=True).start()
        self.origin_url = f"http://127.0.0.1:{self.origin.server_port}"

        self.config = GatewayConfig(
            upstream=self.origin_url,
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("muse", "muse-test-secret"),),
            client_permissions={
                "muse": (
                    "traffic:use", "model:usable-model", "model:hidden-model",
                    "model:bound-model",
                ),
            },
            max_retries_small=0,
            retry_base_seconds=0,
            retry_max_seconds=0,
            retry_jitter=0,
            log_enabled=True,
        )
        controller = AdmissionController(self.config)
        self.controllers = [controller]
        spec = ModelSpec(
            model_id="usable-model",
            provider=self.config.provider_id,
            account=self.config.provider_id,
            environment=self.config.provider_id,
            upstream_root=self.origin_url,
            forwarded_path="/v1/responses",
            capabilities=ModelCapabilities(
                context_window=100_000,
                metadata={
                    "muse-code": {
                        "release_date": "2026-01-01",
                        "limit": {"output": 2048},
                    },
                },
            ),
        )
        hidden_spec = ModelSpec(
            model_id="hidden-model",
            provider=self.config.provider_id,
            account=self.config.provider_id,
            environment=self.config.provider_id,
            upstream_root=self.origin_url,
            forwarded_path="/v1/responses",
            capabilities=ModelCapabilities(
                context_window=100_000,
                metadata={
                    "muse-code": {
                        "release_date": "2026-01-01",
                        "is_hidden": True,
                        "limit": {"output": 2048},
                    },
                },
            ),
        )
        GatewayHandler.config = self.config
        GatewayHandler.admission_controller = controller
        GatewayHandler.admission_controllers = {self.config.provider_id: controller}
        GatewayHandler.environments = {self.config.provider_id: self.origin_url}
        GatewayHandler.principal_resolver = PrincipalResolver(
            permissions_by_client=self.config.client_permissions,
            quotas_by_client=self.config.client_quotas,
        )
        GatewayHandler.model_router = Router(
            ModelRegistry([spec, hidden_spec]), RoutingPolicy()
        )
        GatewayHandler.log_file_handle = self.log_receipts
        self.gateway = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.gateway.daemon_threads = True
        threading.Thread(target=self.gateway.serve_forever, daemon=True).start()

    def tearDown(self):
        self.gateway.shutdown()
        self.gateway.server_close()
        self.origin.shutdown()
        self.origin.server_close()
        for controller in self.controllers:
            controller.close()
        for name, value in self.saved.items():
            setattr(GatewayHandler, name, value)

    @property
    def base(self):
        return f"http://127.0.0.1:{self.gateway.server_port}"

    def request(self, path, method="GET", body=None, authenticated=True,
                extra_headers=None):
        headers = {}
        if authenticated:
            headers["X-FI-Gateway-Credential"] = "muse-test-secret"
        if body is not None:
            headers["Content-Type"] = "application/json"
        headers.update(extra_headers or {})
        request = urllib.request.Request(
            self.base + path, data=body, method=method, headers=headers
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, dict(response.headers.items()), response.read()
        except urllib.error.HTTPError as error:
            return error.code, dict(error.headers.items()), error.read()

    def test_root_catalog_returns_visible_registered_models_and_metadata(self):
        status, headers, body = self.request("/muse-code/models")
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Type"], "application/json")
        payload = json.loads(body)
        self.assertEqual(payload["object"], "list")
        self.assertEqual(len(payload["data"]), 1)
        model = payload["data"][0]
        self.assertEqual(model["id"], "usable-model")
        self.assertEqual(model["object"], "model")
        self.assertEqual(model["metadata"]["muse-code"], {
            "release_date": "2026-01-01",
            "limit": {"output": 2048, "context": 100_000},
            "is_hidden": False,
        })
        self.assertEqual(self.origin_hits, [])

    def test_catalog_requires_the_configured_gateway_credential(self):
        status, _headers, body = self.request(
            "/muse-code/models", authenticated=False
        )
        self.assertEqual(status, 401)
        self.assertEqual(
            json.loads(body)["error"]["code"],
            "gateway_authentication_required",
        )

    def test_root_responses_route_selects_registered_model_and_returns_receipt_id(self):
        body = json.dumps({"model": "usable-model", "input": "ping"}).encode()
        status, headers, response = self.request(
            "/responses", method="POST", body=body,
            extra_headers={"X-Session-Id": "muse-session-123"},
        )
        self.assertEqual(status, 200)
        self.assertTrue(headers.get("X-Locus-Gateway-Request-ID"))
        self.assertEqual(json.loads(response)["status"], "completed")
        self.assertEqual(len(self.origin_hits), 1)
        method, path, forwarded = self.origin_hits[0]
        self.assertEqual((method, path), ("POST", "/v1/responses"))
        self.assertEqual(json.loads(forwarded)["model"], "usable-model")
        # The receipt is written in settle after the 200 is delivered;
        # poll instead of asserting a first read, which races the
        # server thread (proven: an 8s poll observes the receipt that
        # the immediate read misses). Same convention as the
        # LiveTelemetryTests settle-read fixes.
        deadline = time.monotonic() + 8.0
        raw = ""
        while time.monotonic() < deadline:
            raw = self.log_receipts.getvalue().strip()
            if raw:
                break
            time.sleep(0.05)
        receipt = json.loads(raw)
        self.assertEqual(receipt["request_id"], headers["X-Locus-Gateway-Request-ID"])
        self.assertEqual(receipt["endpoint"], "/v1/responses")
        self.assertEqual(receipt["model"], "usable-model")
        self.assertEqual(receipt["session_id"], "muse-session-123")
        self.assertEqual(receipt["http_status"], 200)

    def test_malformed_catalog_path_is_not_treated_as_a_catalog_request(self):
        status, _headers, body = self.request(
            "/muse-code/models/extra",
        )
        self.assertEqual(status, 404)
        self.assertEqual(self.origin_hits, [])

    def test_model_scope_hides_unusable_registry_entries(self):
        GatewayHandler.principal_resolver = PrincipalResolver(
            permissions_by_client={"muse": ("traffic:use", "model:other-model")},
            quotas_by_client={},
        )
        status, _headers, body = self.request("/muse-code/models")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["data"], [])

    def test_a_revoked_credential_reference_hides_the_model(self):
        """F02: discovery and dispatch must agree on credential readiness.

        A model whose declared credential_id no longer resolves to an
        assignable record is not credential-ready: dispatch would refuse
        it, so the catalog must not advertise it.
        """
        from gateway.credentials.manager import CredentialManager
        from gateway.credentials.store import SecretValue
        from gateway.credentials.health import default_registry
        from gateway.security.authorization import parse_permission_tokens

        manager = CredentialManager()
        # A second UNBOUND lineage keeps the unbound "usable-model"
        # credential-ready after the bound lineage is revoked, so the
        # regression isolates the declared-reference effect.
        unbound = manager.register(
            self.config.provider_id, self.config.provider_id,
            SecretValue.wrap("catalog-secret-2"))
        record = manager.register(
            self.config.provider_id, self.config.provider_id,
            SecretValue.wrap("catalog-secret"))
        registry = GatewayHandler.model_router._registry
        bound = ModelSpec(
            model_id="bound-model",
            provider=self.config.provider_id,
            account=self.config.provider_id,
            environment=self.config.provider_id,
            upstream_root=self.origin_url,
            forwarded_path="/v1/responses",
            credential_id=record.credential_id,
            capabilities=ModelCapabilities(
                context_window=100_000,
                metadata={
                    "muse-code": {
                        "release_date": "2026-01-01",
                        "limit": {"output": 2048},
                    },
                },
            ),
        )
        GatewayHandler.model_router = Router(
            ModelRegistry([registry.get("usable-model"), bound]),
            RoutingPolicy(),
        )
        # Resolve like the handler does: permissions come from the
        # principal's PermissionSet. Grant the bound model explicitly and
        # verify the router accepts it before asserting on the catalog.
        permissions = parse_permission_tokens(
            self.config.client_permissions["muse"]
            + ("model:bound-model",))
        decision = GatewayHandler.model_router.resolve(
            "bound-model", permissions=permissions)
        self.assertEqual(decision.target.credential_id, record.credential_id)
        # The legacy generation the catalog resolves reads the manager
        # from the handler.
        GatewayHandler.credential_manager = manager
        try:
            status, _headers, body = self.request("/muse-code/models")
            self.assertEqual(status, 200)
            ids = [m["id"] for m in json.loads(body)["data"]]
            self.assertIn("usable-model", ids)
            self.assertIn("bound-model", ids)

            # Revoke the declared credential: dispatch would refuse the
            # model, so discovery must hide it too.
            manager.revoke(record.credential_id, actor="test")
            status, _headers, body = self.request("/muse-code/models")
            self.assertEqual(status, 200)
            ids = [m["id"] for m in json.loads(body)["data"]]
            self.assertIn("usable-model", ids)
            self.assertNotIn("bound-model", ids)
        finally:
            GatewayHandler.credential_manager = None
            default_registry().reset()


def _free_port() -> int:
    """Pick a free TCP port by binding to port 0 and releasing it."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class ProductionLauncherMuseCatalogTests(unittest.TestCase):
    """Production-style launcher regressions using real subprocesses.

    The in-process tests above inject a registry directly onto
    GatewayHandler and therefore never exercise the production entry
    point. ``ops/launch_locus.py`` historically reset ``sys.argv`` before
    delegating to the gateway entrypoint, silently discarding every CLI
    argument -- including ``--config`` -- so Muse discovery was broken in
    production while all in-process tests passed. These tests launch the
    real launcher as a subprocess with an isolated HOME (fresh state
    directory), a runtime-built dummy provider key, and a real TOML
    registry bound to a local dummy upstream, then verify the catalog and
    dispatch behavior end to end.
    """

    maxDiff = None

    def setUp(self):
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())

        self.workdir = tempfile.mkdtemp(prefix="locus-muse-launcher-")
        self.addCleanup(shutil.rmtree, self.workdir, ignore_errors=True)
        self.home = os.path.join(self.workdir, "home")
        os.makedirs(self.home)

        self.origin_hits = []

        class Origin(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def _respond(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length else b""
                self.server.test_case.origin_hits.append(
                    (self.command, self.path, body))
                payload = json.dumps({
                    "id": "resp_test",
                    "object": "response",
                    "status": "completed",
                    "output": [],
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = _respond
            do_POST = _respond

        self.origin = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
        self.origin.test_case = self
        self.addCleanup(self.origin.server_close)
        threading.Thread(
            target=self.origin.serve_forever, daemon=True).start()
        self.addCleanup(self.origin.shutdown)
        self.origin_url = f"http://127.0.0.1:{self.origin.server_port}"

        # Runtime-built dummy provider keys; never literals in source.
        self.provider_key = "locus-test-" + secrets.token_urlsafe(24)
        self.jev_key = "locus-test-jev-" + secrets.token_urlsafe(16)

        self.processes = []
        self.addCleanup(self._terminate_processes)

    # -- process lifecycle -------------------------------------------------

    def _terminate_processes(self):
        for process, logs in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=10)
            logs["stdout"].close()
            logs["stderr"].close()

    def _stop_process(self, process, logs):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)

    def _stderr_tail(self, logs, limit=4000) -> str:
        logs["stderr"].seek(0)
        try:
            return logs["stderr"].read()[-limit:]
        finally:
            logs["stderr"].seek(0, os.SEEK_END)

    def _launch(self, args, env_extra=None):
        """Start the real launcher as a subprocess on a free port."""
        port = _free_port()
        env = {
            "HOME": self.home,
            "PATH": os.environ.get("PATH", os.defpath),
            "LOCUS_API_KEY": self.provider_key,
            "LOCUS_JEV_API_KEY": self.jev_key,
            "LOCUS_CLIENT_IDENTITY_MODE": "authenticated",
            # The dummy upstream is plain HTTP on loopback; the transport
            # policy requires this explicit operator opt-in for cleartext
            # (same convention as the other loopback-fixture tests).
            "LOCUS_ALLOW_LOOPBACK_HTTP": "1",
            # The catalog tests exercise launcher arg forwarding and Muse
            # discovery, not the wasted-work fuse; the fuse requires the
            # runaway_guard dependency a bare checkout does not carry
            # (LOC-R35-14 follow-up).
            "LOCUS_FUSE": "0",
            # Isolate subprocess from host-installed system-service descriptor/socket.
            "LOCUS_ACTIVE_RELEASE_DESCRIPTOR": os.path.join(
                self.home, "no-active-release.json"),
            "LOCUS_SYSTEM_OPERATOR_SOCKET": os.path.join(
                self.home, "no-system-operator.sock"),
            "LOCUS_CONTROL_SOCKET": os.path.join(
                self.home, f"control-{port}.sock"),
        }
        env.update(env_extra or {})
        logs = {
            "stdout": tempfile.TemporaryFile(
                mode="w+", encoding="utf-8", errors="replace"),
            "stderr": tempfile.TemporaryFile(
                mode="w+", encoding="utf-8", errors="replace"),
        }
        process = subprocess.Popen(
            [sys.executable, LAUNCHER_PATH, *args, "--port", str(port)],
            cwd=REPO_ROOT, env=env,
            stdout=logs["stdout"], stderr=logs["stderr"],
        )
        self.processes.append((process, logs))
        return process, logs, port

    def _wait_ready(self, process, logs, port, deadline_seconds=30.0):
        """Poll the real readiness endpoint until the gateway serves."""
        url = f"http://127.0.0.1:{port}{READINESS_PATH}"
        deadline = time.monotonic() + deadline_seconds
        last = "never reached"
        while time.monotonic() < deadline:
            if process.poll() is not None:
                self.fail(
                    "launcher exited before readiness (code %s)\n"
                    "stderr tail:\n%s" % (
                        process.returncode, self._stderr_tail(logs)))
            try:
                with urllib.request.urlopen(url, timeout=2) as response:
                    if response.status == 200:
                        payload = json.loads(response.read())
                        # HTTP 200 plus clean genuine gates means serving.
                        # payload["ready"] itself stays False when the
                        # opt-in provider health views are not configured
                        # (provider_readiness_not_configured), so gate on
                        # the real serving signals instead.
                        admission = payload.get("admission") or {}
                        publication = payload.get("runtime_publication") or {}
                        if (admission.get("state") == "ready"
                                and publication.get("ready") is True):
                            return payload
                        last = "not ready: %r" % (payload,)
            except urllib.error.HTTPError as error:
                last = "readiness HTTP %s" % error.code
            except OSError as error:
                last = "connect: %s" % (error,)
            time.sleep(0.1)
        self.fail(
            "gateway did not become ready within %.0fs (last: %s)\n"
            "stderr tail:\n%s" % (
                deadline_seconds, last, self._stderr_tail(logs)))

    # -- gateway interaction -------------------------------------------------

    def _client_secret(self) -> str:
        secret_path = os.path.join(
            self.home, ".local", "state", "locus", "client_secret")
        with open(secret_path, encoding="utf-8") as handle:
            saved = handle.read().strip()
        return saved.split(":", 1)[1] if ":" in saved else saved

    def _request(self, port, path, method="GET", body=None, credential=None):
        headers = {}
        if credential is not None:
            headers["X-FI-Gateway-Credential"] = credential
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}", data=body, method=method,
            headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                return response.status, dict(response.headers.items()), response.read()
        except urllib.error.HTTPError as error:
            return error.code, dict(error.headers.items()), error.read()

    def _write_passthrough_toml(self, filename, model_id, upstream_model_id):
        """Write a TOML registry plus provider_passthrough routing mode.

        One model is declared (so the registry exists); the test then
        requests a *different*, undeclared model id, which must bind to
        the authorized inbound provider without a declaration.
        """
        path = os.path.join(self.workdir, filename)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(textwrap.dedent(f"""\
                [gateway]
                upstream = "{self.origin_url}"

                [routing]
                direct_model_mode = "provider_passthrough"

                [[providers]]
                name = "freeinference"
                url = "{self.origin_url}"

                [[models]]
                id = "{model_id}"
                provider = "freeinference"
                account = "freeinference"
                environment = "freeinference"
                upstream_root = "{self.origin_url}"
                forwarded_path = "/v1/responses"
                upstream_model_id = "{upstream_model_id}"

                [models.capabilities]
                context_window = 100000
                """))
        return path

    def _write_registry_toml(self, filename, model_id, upstream_model_id):
        """Write a TOML registry using the validated config-file schema.

        Field names mirror gateway/config_file.py validation exactly:
        [[providers]] needs nonempty ``name``/``url``; [[models]] entries
        need ``id`` plus optional ``provider``/``account``/``environment``/
        ``upstream_root``/``forwarded_path``/``upstream_model_id`` string
        keys and a ``capabilities`` table (context_window + metadata).
        """
        path = os.path.join(self.workdir, filename)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(textwrap.dedent(f"""\
                [gateway]
                upstream = "{self.origin_url}"

                [[providers]]
                name = "freeinference"
                url = "{self.origin_url}"

                [[models]]
                id = "{model_id}"
                provider = "freeinference"
                account = "freeinference"
                environment = "freeinference"
                upstream_root = "{self.origin_url}"
                forwarded_path = "/v1/responses"
                upstream_model_id = "{upstream_model_id}"

                [models.capabilities]
                context_window = 100000

                [models.capabilities.metadata.muse-code]
                release_date = "2026-01-01"

                [models.capabilities.metadata.muse-code.limit]
                output = 2048
                """))
        return path

    # -- regressions ---------------------------------------------------------

    def test_passthrough_direct_model_routes_without_registry_entry(self):
        registry = self._write_passthrough_toml(
            "passthrough.toml", "muse-registered-model",
            "muse-registered-upstream")
        process, logs, port = self._launch(["--config", registry])
        self._wait_ready(process, logs, port)
        credential = self._client_secret()

        # Unregistered explicit model: no [[models]] entry, yet it must
        # bind to the authorized inbound provider and reach the origin
        # with its requested id intact.
        hits_before = len(self.origin_hits)
        request_body = json.dumps({
            "model": "minimax-direct-1", "input": "ping"}).encode()
        status, headers, response = self._request(
            port, "/responses", method="POST", body=request_body,
            credential=credential)
        self.assertEqual(
            status, 200,
            "passthrough dispatch failed; stderr tail:\n%s"
            % self._stderr_tail(logs))
        self.assertEqual(json.loads(response)["status"], "completed")
        forwarded = self.origin_hits[hits_before:]
        self.assertEqual(len(forwarded), 1)
        method, path, forwarded_body = forwarded[0]
        self.assertEqual(method, "POST")
        self.assertTrue(path.endswith("/responses"), path)
        self.assertEqual(
            json.loads(forwarded_body)["model"], "minimax-direct-1")

    def test_launcher_config_file_registries_models_for_muse_catalog(self):
        registry = self._write_registry_toml(
            "registry.toml", "muse-launcher-model", "muse-launcher-upstream")
        process, logs, port = self._launch(["--config", registry])
        self._wait_ready(process, logs, port)
        credential = self._client_secret()

        status, _headers, body = self._request(
            port, "/muse-code/models", credential=credential)
        self.assertEqual(
            status, 200,
            "catalog failed; stderr tail:\n%s" % self._stderr_tail(logs))
        payload = json.loads(body)
        self.assertEqual(payload["object"], "list")
        self.assertTrue(payload["data"])
        entry = next(
            item for item in payload["data"]
            if item["id"] == "muse-launcher-model")
        self.assertEqual(entry["object"], "model")
        muse = entry["metadata"]["muse-code"]
        self.assertEqual(muse["release_date"], "2026-01-01")
        self.assertEqual(muse["limit"]["output"], 2048)
        self.assertEqual(muse["limit"]["context"], 100000)
        self.assertFalse(muse["is_hidden"])

        # POST /responses must route through the gateway to the dummy
        # upstream with the declared upstream model id; assert on the
        # request the origin server actually received.
        hits_before = len(self.origin_hits)
        request_body = json.dumps({
            "model": "muse-launcher-model", "input": "ping"}).encode()
        status, headers, response = self._request(
            port, "/responses", method="POST", body=request_body,
            credential=credential)
        self.assertEqual(
            status, 200,
            "responses dispatch failed; stderr tail:\n%s"
            % self._stderr_tail(logs))
        self.assertEqual(json.loads(response)["status"], "completed")
        self.assertTrue(headers.get("X-Locus-Gateway-Request-ID"))
        forwarded = self.origin_hits[hits_before:]
        self.assertEqual(len(forwarded), 1)
        method, path, forwarded_body = forwarded[0]
        self.assertEqual((method, path), ("POST", "/v1/responses"))
        self.assertEqual(
            json.loads(forwarded_body)["model"], "muse-launcher-upstream")

    def test_launcher_without_registry_reports_typed_catalog_error(self):
        process, logs, port = self._launch([])
        self._wait_ready(process, logs, port)
        credential = self._client_secret()

        status, _headers, body = self._request(
            port, "/muse-code/models", credential=credential)
        self.assertEqual(status, 503)
        error = json.loads(body)["error"]
        self.assertEqual(error["type"], "invalid_request_error")
        self.assertEqual(error["code"], "gateway_model_catalog_unavailable")
        message = error["message"]
        self.assertIn("[[models]]", message)
        self.assertIn("--config", message)
        self.assertIn("LOCUS_CONFIG_FILE", message)
        self.assertIn("Startup configuration: env", message)
        # The diagnostic must not leak absolute filesystem paths.
        self.assertNotIn(self.workdir, message)
        self.assertNotIn(REPO_ROOT, message)
        # The gateway itself stays up; only discovery is unavailable.
        status, _headers, _body = self._request(
            port, READINESS_PATH)
        self.assertEqual(status, 200)
        self.assertIsNone(process.poll())

    def test_launcher_locus_config_file_env_var_configures_registry(self):
        registry = self._write_registry_toml(
            "env-registry.toml", "muse-env-model", "muse-env-upstream")
        process, logs, port = self._launch(
            [], env_extra={"LOCUS_CONFIG_FILE": registry})
        self._wait_ready(process, logs, port)
        credential = self._client_secret()

        status, _headers, body = self._request(
            port, "/muse-code/models", credential=credential)
        self.assertEqual(
            status, 200,
            "catalog via LOCUS_CONFIG_FILE failed; stderr tail:\n%s"
            % self._stderr_tail(logs))
        payload = json.loads(body)
        self.assertEqual(
            {item["id"] for item in payload["data"]}, {"muse-env-model"})

    def test_launcher_cli_config_overrides_locus_config_file(self):
        env_registry = self._write_registry_toml(
            "env-registry.toml", "muse-env-model", "muse-env-upstream")
        cli_registry = self._write_registry_toml(
            "cli-registry.toml", "muse-cli-model", "muse-cli-upstream")
        process, logs, port = self._launch(
            ["--config", cli_registry],
            env_extra={"LOCUS_CONFIG_FILE": env_registry})
        self._wait_ready(process, logs, port)
        credential = self._client_secret()

        status, _headers, body = self._request(
            port, "/muse-code/models", credential=credential)
        self.assertEqual(status, 200)
        payload = json.loads(body)
        # The CLI file won: only its model is registered.
        self.assertEqual(
            {item["id"] for item in payload["data"]}, {"muse-cli-model"})

    def test_launcher_fails_fast_when_config_file_is_missing(self):
        missing = os.path.join(self.workdir, "does-not-exist.toml")
        process, logs, port = self._launch(["--config", missing])
        returncode = process.wait(timeout=20)
        self.assertNotEqual(returncode, 0)
        stderr = self._stderr_tail(logs, 2000)
        self.assertIn("configuration file", stderr)
        self.assertIn("does-not-exist.toml", stderr)
        # Fail-fast happens before key loading or any listener startup.
        self.assertNotIn("keys loaded", stderr)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.settimeout(1.0)
            self.assertRaises(OSError, probe.connect, ("127.0.0.1", port))


if __name__ == "__main__":
    unittest.main()
