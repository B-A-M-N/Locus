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


class DashboardProxyTests(unittest.TestCase):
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
