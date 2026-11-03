"""Regression coverage for Muse's origin-root catalog and Responses routes."""

from __future__ import annotations

import json
import io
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


class ReceiptBuffer(io.StringIO):
    def __bool__(self):
        return True


class MuseCompatibilityTests(unittest.TestCase):
    def setUp(self):
        from test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        self.saved = {
            name: getattr(GatewayHandler, name)
            for name in (
                "admission_controller", "admission_controllers", "config",
                "environments", "log_file_handle", "model_router",
                "principal_resolver",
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
                    "traffic:use", "model:usable-model", "model:hidden-model"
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


if __name__ == "__main__":
    unittest.main()
