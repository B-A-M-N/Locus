"""Regression tests for version-independent dashboard query parsing.

Locus declares requires-python >= 3.9. On Python 3.9/3.10,
``urllib.parse.parse_qs`` with ``strict_parsing=True`` raises
``ValueError("bad query field: ''")`` for an EMPTY query string, whereas on
Python 3.11+ the same call returns ``{}``. Because ``gateway/dashboard._query``
delegated each query-less request straight into that call, every dashboard API
endpoint hit without a query string returned HTTP 400 ``invalid_query`` on the
oldest supported interpreters (including /usr/bin/python3.10 which the live
gateway runs) while succeeding on 3.11+.

These tests pin the fix: A query-less request must behave the same as the same
request carrying a benign query, and the malformed/unsupported/repeated/too-many
parameter rejections must remain intact (all still HTTP 400 ``invalid_query``).

The first test FAILS on the pre-fix code under /usr/bin/python3.10 and PASSES
after the fix, on both interpreters -- that is its non-vacuity proof.
"""
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request

from gateway.dashboard import make_handler
from gateway.dashboard_auth import AdminAccountStore
from gateway.dashboard_data import DashboardData
from gateway.dashboard_index import SQLiteTelemetryIndex

_ADMIN_USERNAME = "operator"
_ADMIN_PASSWORD = "Cedar7!bridge-lantern-Quartz"

# Every dashboard API endpoint, with a benign query that the endpoint accepts.
# The "with query" status is the reference the query-less request must match.
# The _telemetry endpoints flow through _query(); the rest are handled directly
# in do_GET but must still never 400 on an empty query string.
_QUERY_ENDPOINTS = [
    ("/api/overview", "?window=5m"),
    ("/api/timeseries", "?window=5m"),
    ("/api/requests", "?window=5m&limit=10"),
    ("/api/requests/dashboard-api-1", "?window=5m&limit=10"),
    ("/api/muse-activity", "?window=5m"),
    ("/api/providers", "?window=5m"),
    ("/api/cache", "?window=5m"),
    ("/api/diagnostics", "?window=5m"),
    ("/api/auth", "?window=5m"),
    ("/api/status", "?window=5m"),
    ("/api/policies", "?window=5m"),
    ("/api/credentials", "?window=5m"),
    ("/api/routes", "?window=5m"),
]


class _FakeUpstream(BaseHTTPRequestHandler):
    def _reply(self, status, body):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self._reply(200, b'{"ok":true}')

    def log_message(self, *_args):
        pass


def _telemetry_fixture(tmp):
    log = Path(tmp) / "requests.jsonl"
    entry = {
        "logical_request_id": "dashboard-api-1",
        "timestamp_started": time.time() - 0.05,
        "timestamp_completed": time.time(),
        "environment": "staging", "served_provider": "meta",
        "served_model": "same-name", "final_gateway_outcome": "success",
        "peer_address": "::1", "peer_port": 43210,
        "source_ip": "::1", "source_ip_evidence": "loopback",
        "physical_attempt_count": 0, "physical_attempts": [],
        "prompt": "never exposed", "response": "never exposed",
        "api_key": "never exposed",
    }
    log.write_text(json.dumps(entry) + "\n", encoding="utf-8")
    return DashboardData(SQLiteTelemetryIndex(
        str(log), str(Path(tmp) / "index.sqlite")))


class DashboardQueryParsingRegressionTests(unittest.TestCase):
    def setUp(self):
        import urllib.error
        from http.server import ThreadingHTTPServer
        from urllib.request import urlopen

        with tempfile.TemporaryDirectory() as tmp:
            telemetry = _telemetry_fixture(tmp)
            admin_dir = tempfile.TemporaryDirectory()
            admin_store = AdminAccountStore(
                str(Path(admin_dir.name) / "admin.json"))
            admin_store.create(_ADMIN_USERNAME, _ADMIN_PASSWORD)

            upstream = ThreadingHTTPServer(("127.0.0.1", 0), _FakeUpstream)
            threading.Thread(target=upstream.serve_forever, daemon=True).start()
            dashboard = ThreadingHTTPServer(
                ("127.0.0.1", 0),
                make_handler(
                    "http://127.0.0.1:%d" % upstream.server_address[1],
                    "operator-secret", b"<html>locus</html>",
                    telemetry=telemetry, admin_store=admin_store),
            )
            threading.Thread(target=dashboard.serve_forever,
                             daemon=True).start()
        # Admin temp dir and sockets outlive the fixture, so publish cleanup
        # through addCleanup with stable LIFO ordering.
        self.addCleanup(dashboard.shutdown)
        self.addCleanup(dashboard.server_close)
        self.addCleanup(upstream.shutdown)
        self.addCleanup(upstream.server_close)
        self.addCleanup(admin_dir.cleanup)
        root = "http://127.0.0.1:%d" % dashboard.server_address[1]

        def get(path_and_query):
            login = Request(root + "/api/login",
                            data=json.dumps({"username": _ADMIN_USERNAME,
                                             "password": _ADMIN_PASSWORD}
                                            ).encode(),
                            method="POST",
                            headers={"Content-Type": "application/json",
                                     "Origin": root})
            with urlopen(login, timeout=3) as response:
                cookie = response.headers.get("Set-Cookie", "").split(";", 1)[0]
            req = Request(root + path_and_query, headers={"Cookie": cookie})
            try:
                with urlopen(req, timeout=3) as response:
                    return response.status, response.read()
            except urllib.error.HTTPError as exc:
                return exc.code, exc.read()

        self.get = get
        self._root = root

    def test_queryless_request_matches_queried_request_on_every_endpoint(self):
        for path, benign in _QUERY_ENDPOINTS:
            with self.subTest(path=path):
                status_with_query, _ = self.get(path + benign)
                status_no_query, _ = self.get(path)
                self.assertEqual(
                    status_no_query, status_with_query,
                    "query-less request to %s must match the queried request "
                    "(got status %s, queried status %s) -- an empty query string "
                    "must be an empty parameter set, not a 400 on Python 3.9/3.10"
                    % (path, status_no_query, status_with_query))
                self.assertNotEqual(status_no_query, 400,
                                    "query-less %s must not be a 400 invalid_query"
                                    % path)

    def test_unsupported_parameter_still_returns_400_invalid_query(self):
        status, body = self.get("/api/overview?bogus=1")
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["error"]["code"], "invalid_query")

    def test_repeated_parameter_still_returns_400_invalid_query(self):
        status, body = self.get("/api/overview?window=5m&window=6m")
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["error"]["code"], "invalid_query")

    def test_field_count_bound_still_holds(self):
        # 17 fields exceeds max_num_fields=16; parse_qs rejects it before the
        # allowlist/repeated checks can run, so this proves the cap stays on.
        query = "&".join("window=1" for _ in range(17))
        status, body = self.get("/api/overview?" + query)
        self.assertEqual(status, 400)
        err = json.loads(body)["error"]
        self.assertEqual(err["code"], "invalid_query")
        self.assertIn("field", err["message"].lower())

    def test_malformed_field_without_equals_still_returns_400_invalid_query(self):
        status, body = self.get("/api/overview?window=5m&stray")
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["error"]["code"], "invalid_query")


if __name__ == "__main__":
    unittest.main()