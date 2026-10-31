"""Dashboard stays local and only sends supported hot-reload settings."""
from pathlib import Path
import unittest

from gateway.dashboard import (
    _loopback_bind,
    _loopback_url,
    _local_status_key,
    _RELOADABLE_SETTINGS,
    _valid_provider_limits,
)


class DashboardBoundaryTests(unittest.TestCase):
    def test_dashboard_reads_private_launcher_status_secret(self):
        import os
        import stat
        import tempfile
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / ".fi-gateway"
            state.mkdir()
            secret = state / "status_secret"
            secret.write_text("dashboard-status-secret\n", encoding="utf-8")
            secret.chmod(stat.S_IRUSR | stat.S_IWUSR)
            with mock.patch.dict(os.environ, {
                    "HOME": tmp,
                    "LOCUS_STATUS_API_KEY": "",
                    "FI_GW_STATUS_API_KEY": "",
            }):
                self.assertEqual(_local_status_key(), "dashboard-status-secret")
                os.environ["LOCUS_STATUS_API_KEY"] = "explicit-env-key"
                self.assertEqual(_local_status_key(), "explicit-env-key")

    def test_gateway_target_must_be_loopback_http(self):
        self.assertEqual(_loopback_url("http://127.0.0.1:18769"),
                         "http://127.0.0.1:18769")
        self.assertEqual(_loopback_url("http://[::1]:19000"),
                         "http://[::1]:19000")
        for target in ("https://127.0.0.1:18769", "http://example.com",
                       "http://user:pass@127.0.0.1:18769",
                       "http://127.0.0.1:18769/path"):
            with self.subTest(target=target), self.assertRaises(ValueError):
                _loopback_url(target)

    def test_dashboard_bind_is_loopback_only(self):
        self.assertTrue(_loopback_bind("127.0.0.1"))
        self.assertTrue(_loopback_bind("::1"))
        self.assertTrue(_loopback_bind("localhost"))
        self.assertFalse(_loopback_bind("0.0.0.0"))
        self.assertFalse(_loopback_bind("192.0.2.1"))

    def test_settings_api_exposes_only_hot_reloadable_controls(self):
        self.assertEqual(_RELOADABLE_SETTINGS, {
            "max_concurrent_per_client",
            "max_concurrent_per_credential",
            "max_concurrent_per_model", "model_max_concurrent",
            "max_queue_wait_seconds", "circuit_breaker_threshold",
            "max_retries_small", "max_retries_medium",
            "max_retries_large", "max_retries_very_large", "provider_limits",
        })

    def test_provider_limit_overrides_are_bounded_typed_and_provider_named(self):
        self.assertTrue(_valid_provider_limits({
            "freeinference": 32, "openrouter": 48, "meta_model_api": 0,
        }))
        for invalid in (
            None, [], {"": 4}, {"provider/name": 4},
            {"openrouter": -1}, {"openrouter": 513},
            {"openrouter": True}, {"openrouter": "8"},
        ):
            with self.subTest(invalid=invalid):
                self.assertFalse(_valid_provider_limits(invalid))

    def test_dashboard_asset_is_shipped_from_gateway_package(self):
        html = Path(__file__).parent / "gateway" / "dashboard.html"
        self.assertTrue(html.is_file())
        self.assertIn("Locus · Operations", html.read_text(encoding="utf-8"))
        self.assertTrue((html.parent / "dashboard.css").is_file())
        self.assertTrue((html.parent / "dashboard.js").is_file())


class DashboardProxyTests(unittest.TestCase):
    def _start_proxy(self, state, *, telemetry=None, asset_dir=None):
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from gateway.dashboard import make_handler

        class Upstream(BaseHTTPRequestHandler):
            def _reply(self, status, body):
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                status, body = state.get("get", (200, b'{"ok":true}'))
                self._reply(status, body)

            def do_POST(self):
                state["post_calls"] = state.get("post_calls", 0) + 1
                state["post_key"] = self.headers.get(
                    "X-FI-Gateway-Status-Key")
                state["post_content_type"] = self.headers.get("Content-Type")
                state["post_body"] = self.rfile.read(
                    int(self.headers.get("Content-Length", "0")))
                status, body = state.get("post", (200, b'{"generation":2}'))
                self._reply(status, body)

            def log_message(self, *_args):
                pass

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        self.addCleanup(upstream.server_close)
        self.addCleanup(upstream.shutdown)
        dashboard = ThreadingHTTPServer(
            ("127.0.0.1", 0),
            make_handler("http://127.0.0.1:%d" % upstream.server_address[1],
                         "operator-secret", b"<html>locus</html>",
                         telemetry=telemetry, asset_dir=asset_dir),
        )
        threading.Thread(target=dashboard.serve_forever, daemon=True).start()
        self.addCleanup(dashboard.server_close)
        self.addCleanup(dashboard.shutdown)
        return "http://127.0.0.1:%d" % dashboard.server_address[1]

    @staticmethod
    def _read_response(request):
        import urllib.error
        from urllib.request import urlopen
        try:
            with urlopen(request, timeout=3) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def test_status_proxy_passes_valid_json_at_exact_size_limit(self):
        import json
        from urllib.request import Request
        from gateway.dashboard import _MAX_BODY

        prefix = b'{"ok":true}'
        body = prefix + (b" " * (_MAX_BODY - len(prefix)))
        self.assertEqual(len(body), _MAX_BODY)
        root = self._start_proxy({"get": (200, body)})
        status, response = self._read_response(Request(root + "/api/status"))
        self.assertEqual(status, 200)
        self.assertEqual(len(response), _MAX_BODY)
        self.assertEqual(json.loads(response), {"ok": True})

    def test_status_proxy_returns_typed_error_for_oversized_json(self):
        import json
        from urllib.request import Request
        from gateway.dashboard import _MAX_BODY

        prefix = b'{"ok":true}'
        body = prefix + (b" " * (_MAX_BODY + 1 - len(prefix)))
        root = self._start_proxy({"get": (200, body)})
        status, response = self._read_response(Request(root + "/api/status"))
        self.assertEqual(status, 502)
        self.assertEqual(json.loads(response)["error"]["code"],
                         "gateway_response_too_large")

    def test_status_proxy_rejects_invalid_upstream_json_explicitly(self):
        import json
        from urllib.request import Request

        root = self._start_proxy({"get": (200, b"{")})
        status, response = self._read_response(Request(root + "/api/status"))
        self.assertEqual(status, 502)
        self.assertEqual(json.loads(response)["error"]["code"],
                         "gateway_invalid_response")

    def test_settings_post_requires_same_origin_and_json_before_forwarding(self):
        import json
        from urllib.request import Request

        state = {}
        root = self._start_proxy(state)
        payload = b'{"config":{"max_concurrent_per_client":4},"expected_generation":1}'
        url = root + "/api/settings"
        status, body = self._read_response(Request(
            url, data=payload, method="POST",
            headers={"Content-Type": "application/json"},
        ))
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(body)["error"]["code"],
                         "same_origin_required")
        origin = root
        status, body = self._read_response(Request(
            url, data=payload, method="POST",
            headers={"Content-Type": "text/plain", "Origin": origin},
        ))
        self.assertEqual(status, 415)
        self.assertEqual(json.loads(body)["error"]["code"],
                         "application_json_required")
        status, body = self._read_response(Request(
            url, data=payload, method="POST",
            headers={"Content-Type": "application/json",
                     "Origin": "http://example.com"},
        ))
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(body)["error"]["code"],
                         "same_origin_required")
        self.assertEqual(state.get("post_calls", 0), 0)

    def test_settings_rejects_duplicate_json_properties_and_repeated_filters(self):
        import json
        import tempfile
        from urllib.request import Request
        from gateway.dashboard_data import DashboardData
        from gateway.dashboard_index import SQLiteTelemetryIndex

        state = {}
        with tempfile.TemporaryDirectory() as tmp:
            data = DashboardData(SQLiteTelemetryIndex(
                str(Path(tmp) / "missing.jsonl"), str(Path(tmp) / "index.sqlite")))
            root = self._start_proxy(state, telemetry=data)
        status, body = self._read_response(Request(
            root + "/api/settings",
            data=b'{"config":{"max_concurrent_per_client":3,"max_concurrent_per_client":4},"expected_generation":1}',
            method="POST", headers={"Content-Type": "application/json", "Origin": root},
        ))
        self.assertEqual(status, 400)
        self.assertEqual(state.get("post_calls", 0), 0)
        status, body = self._read_response(Request(root + "/api/requests?limit=1&limit=2"))
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["error"]["code"], "invalid_query")

    def test_same_origin_settings_post_forwards_admin_request(self):
        import json
        from urllib.request import Request

        state = {}
        root = self._start_proxy(state)
        payload = b'{"config":{"max_concurrent_per_client":4},"expected_generation":1}'
        status, body = self._read_response(Request(
            root + "/api/settings", data=payload, method="POST",
            headers={"Content-Type": "application/json; charset=utf-8",
                     "Origin": root},
        ))
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"generation": 2})
        self.assertEqual(state["post_calls"], 1)
        self.assertEqual(state["post_key"], "operator-secret")
        self.assertEqual(state["post_content_type"], "application/json")
        self.assertEqual(json.loads(state["post_body"]), json.loads(payload))

    def test_provider_limit_edit_sends_only_changed_key_and_preserves_other_limits(self):
        import json
        from urllib.request import Request

        state = {"get": (200, json.dumps({"generation": 5, "settings": {
            "provider_limits": {"meta": 16, "openrouter": 12},
        }}).encode())}
        root = self._start_proxy(state)
        body = json.dumps({"config": {"provider_limits": {"meta": 20}},
                           "expected_generation": 5}).encode()
        status, response = self._read_response(Request(
            root + "/api/settings", data=body, method="POST",
            headers={"Content-Type": "application/json", "Origin": root},
        ))
        self.assertEqual(status, 200)
        forwarded = json.loads(state["post_body"])
        self.assertEqual(forwarded["config"]["provider_limits"],
                         {"meta": 20, "openrouter": 12})

    def test_stale_provider_limit_generation_fails_before_admin_forward(self):
        import json
        from urllib.request import Request

        state = {"get": (200, json.dumps({"generation": 6, "settings": {
            "provider_limits": {"meta": 16},
        }}).encode())}
        root = self._start_proxy(state)
        body = b'{"config":{"provider_limits":{"meta":20}},"expected_generation":5}'
        status, response = self._read_response(Request(
            root + "/api/settings", data=body, method="POST",
            headers={"Content-Type": "application/json", "Origin": root},
        ))
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(response)["error"]["code"], "generation_conflict")
        self.assertEqual(state.get("post_calls", 0), 0)

    def test_settings_proxy_returns_typed_error_for_oversized_admin_response(self):
        import json
        from urllib.request import Request
        from gateway.dashboard import _MAX_BODY

        prefix = b'{"generation":2}'
        body = prefix + (b" " * (_MAX_BODY + 1 - len(prefix)))
        state = {"post": (200, body)}
        root = self._start_proxy(state)
        payload = b'{"config":{"max_concurrent_per_client":4},"expected_generation":1}'
        status, response = self._read_response(Request(
            root + "/api/settings", data=payload, method="POST",
            headers={"Content-Type": "application/json", "Origin": root},
        ))
        self.assertEqual(status, 502)
        self.assertEqual(json.loads(response)["error"]["code"],
                         "gateway_response_too_large")

    def test_dev_mode_serves_saved_html_edits_to_open_dashboard(self):
        import tempfile
        import threading
        from http.server import ThreadingHTTPServer
        from urllib.request import urlopen
        from gateway.dashboard import make_handler

        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "dashboard.html"
            source.write_text('<html lang="en"><body>first</body></html>',
                              encoding="utf-8")
            server = ThreadingHTTPServer(
                ("127.0.0.1", 0),
                make_handler("http://127.0.0.1:18769", "", b"",
                             dev_page_path=str(source)),
            )
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            root = "http://127.0.0.1:%d" % server.server_port
            try:
                with urlopen(root + "/api/dev-version") as response:
                    first_version = response.read()
                with urlopen(root + "/") as response:
                    self.assertIn(b'data-dev-reload="1"', response.read())
                source.write_text('<html lang="en"><body>updated now</body></html>',
                                  encoding="utf-8")
                with urlopen(root + "/api/dev-version") as response:
                    self.assertNotEqual(response.read(), first_version)
                with urlopen(root + "/") as response:
                    self.assertIn(b"updated now", response.read())
            finally:
                server.shutdown()
                server.server_close()

    def test_versioned_telemetry_api_and_static_assets_are_bounded_and_read_only(self):
        import json
        import tempfile
        import time
        from urllib.request import Request
        from gateway.dashboard_data import DashboardData
        from gateway.dashboard_index import SQLiteTelemetryIndex

        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "requests.jsonl"
            entry = {
                "logical_request_id": "dashboard-api-1",
                "timestamp_started": time.time() - 0.05,
                "timestamp_completed": time.time(),
                "environment": "staging", "served_provider": "meta",
                "served_model": "same-name", "final_gateway_outcome": "success",
                "physical_attempt_count": 0, "physical_attempts": [],
                "prompt": "never exposed", "response": "never exposed",
                "api_key": "never exposed",
            }
            log.write_text(json.dumps(entry) + "\n", encoding="utf-8")
            index = SQLiteTelemetryIndex(str(log), str(Path(tmp) / "index.sqlite"))
            root = self._start_proxy({}, telemetry=DashboardData(index),
                                     asset_dir=str(Path(__file__).parent / "gateway"))
            status, body = self._read_response(Request(root + "/api/requests?window=5m&limit=10"))
            payload = json.loads(body)
            self.assertEqual(status, 200)
            self.assertEqual(payload["schema_version"], 1)
            self.assertEqual(payload["requests"][0]["logical_request_id"], "dashboard-api-1")
            self.assertNotIn("never exposed", body.decode())
            self.assertNotIn("api_key", body.decode())
            status, body = self._read_response(Request(root + "/api/requests?window=999d"))
            self.assertEqual(status, 400)
            self.assertEqual(json.loads(body)["error"]["code"], "invalid_query")
            status, css = self._read_response(Request(root + "/static/dashboard.css"))
            self.assertEqual(status, 200)
            self.assertIn(b"@media", css)
            status, js = self._read_response(Request(root + "/static/dashboard.js"))
            self.assertEqual(status, 200)
            self.assertIn(b"/api/overview", js)

    def test_status_proxy_keeps_operator_credential_server_side(self):
        import json
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from urllib.request import urlopen
        from gateway.dashboard import make_handler

        observed = {}

        class Upstream(BaseHTTPRequestHandler):
            def do_GET(self):
                observed["key"] = self.headers.get("X-FI-Gateway-Status-Key")
                body = json.dumps({"health_state": "healthy"}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                pass

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        upstream_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        upstream_thread.start()
        dashboard = ThreadingHTTPServer(
            ("127.0.0.1", 0),
            make_handler("http://127.0.0.1:%d" % upstream.server_address[1],
                         "operator-secret", b"<html>locus</html>"),
        )
        dashboard_thread = threading.Thread(target=dashboard.serve_forever, daemon=True)
        dashboard_thread.start()
        try:
            with urlopen("http://127.0.0.1:%d/api/status" % dashboard.server_address[1]) as response:
                self.assertEqual(json.loads(response.read())["health_state"], "healthy")
            self.assertEqual(observed["key"], "operator-secret")
        finally:
            dashboard.shutdown()
            dashboard.server_close()
            upstream.shutdown()
            upstream.server_close()


if __name__ == "__main__":
    unittest.main()
