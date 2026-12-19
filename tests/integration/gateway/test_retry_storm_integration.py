"""Retry storm - REAL loopback upstream integration (D2).

Bounded upstream returns 429/500/503 repeatedly. Asserts real physical
dispatch counts bounded, admission released, terminal outcome not success,
no storm under concurrent requests. Policy-unit tests retained in
test_retry_throttle_pressure.py; this adds integration evidence.
"""
from __future__ import annotations

import os
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer as HTTPServer

_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

import tests.unit.core.test_gateway_runtime_coordinator_execute as _fx  # noqa: E402


class ThrottleUpstream(BaseHTTPRequestHandler):
    hits = 0
    status_sequence = [429]
    lock = threading.Lock()

    def do_POST(self):  # noqa: N802
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        with type(self).lock:
            type(self).hits += 1
            n = type(self).hits
        status = type(self).status_sequence[min(n - 1, len(type(self).status_sequence) - 1)]
        body = b'{"error": {"message": "throttled", "type": "rate_limit"}}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if status == 429:
            self.send_header("Retry-After", "1")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class RetryStormIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), ThrottleUpstream)
        cls._thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls._thread.start()
        cls.adapter = _fx.CutoverAdapter()
        cls.adapter.supports_retry = True
        cls.fixture = _fx.CoordinatorReadmitAdversarialTests.__new__(
            _fx.CoordinatorReadmitAdversarialTests)
        cls.fixture.server = cls.server
        cls.fixture.adapter = cls.adapter

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        from gateway.admission_shared import set_gateway_draining
        set_gateway_draining(False)
        self.addCleanup(lambda: set_gateway_draining(False))
        ThrottleUpstream.hits = 0

    def _url(self):
        return "http://127.0.0.1:%d" % self.server.server_address[1]

    def _run_one(self, logical_id, status_sequence):
        ThrottleUpstream.status_sequence = list(status_sequence)
        handler, ctl = self.fixture._live(queue_wait=10.0)
        plan = self.fixture._plan(self._url(), logical_id)
        entry = self.fixture._entry(logical_id)
        body = b'{"model": "m", "stream": false}'
        start = time.monotonic()
        outcome, holder, entry = self.fixture._admit_and_run(
            handler, ctl, plan, "m", "client-a", entry, body=body)
        elapsed = time.monotonic() - start
        return ctl, entry, elapsed

    def _assert_baseline(self, ctl):
        status = ctl.get_status()
        self.assertEqual(status["active_upstream"], 0)
        self.assertEqual(status["queued"], 0)

    def test_sustained_429_bounded_dispatches(self):
        ctl, entry, elapsed = self._run_one("d2-429", [429])
        try:
            self.assertLessEqual(ThrottleUpstream.hits, 4,
                                 "429 storm must be bounded, hits=%d" % ThrottleUpstream.hits)
            self.assertGreaterEqual(ThrottleUpstream.hits, 1)
            self.assertNotEqual(entry.final_gateway_outcome, "success")
            self.assertEqual(entry.physical_attempt_count, ThrottleUpstream.hits)
            self._assert_baseline(ctl)
        finally:
            ctl.close()

    def test_sustained_500_bounded_dispatches(self):
        ctl, entry, elapsed = self._run_one("d2-500", [500])
        try:
            self.assertLessEqual(ThrottleUpstream.hits, 4)
            self.assertNotEqual(entry.final_gateway_outcome, "success")
            self._assert_baseline(ctl)
        finally:
            ctl.close()

    def test_mixed_429_500_503_bounded(self):
        ctl, entry, elapsed = self._run_one("d2-mixed", [429, 500, 503, 429, 500])
        try:
            self.assertLessEqual(ThrottleUpstream.hits, 5)
            self.assertNotEqual(entry.final_gateway_outcome, "success")
            self._assert_baseline(ctl)
        finally:
            ctl.close()

    def test_concurrent_throttle_requests_bounded_total(self):
        # 4 concurrent requests, each bounded: total hits <= 4*4=16, no storm.
        import concurrent.futures
        ThrottleUpstream.status_sequence = [429]
        results = []

        def run(i):
            ctl, entry, _ = self._run_one(f"d2-conc-{i}", [429])
            try:
                results.append(entry.final_gateway_outcome)
            finally:
                ctl.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(run, range(4)))
        self.assertLessEqual(ThrottleUpstream.hits, 16)
        self.assertTrue(all(r != "success" for r in results))


if __name__ == "__main__":
    unittest.main()
