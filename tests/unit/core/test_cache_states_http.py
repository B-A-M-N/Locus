"""The FI Gateway's real HTTP path, for the three cache-evidence states.

The unit-level tests in test_cache_states.py cover the parser. This file
drives the actual gateway handler over a real socket with a real upstream,
so the state is proven to survive the full request path: upstream usage
block -> gateway response handling -> the request log the operator reads.

The upstream here is HybridInference's Responses surface, which emits
``cache_read_reported`` so an unreported measurement is not confused with
a measured miss.
"""
import json
import tempfile
import threading
import unittest
import urllib.request
from types import SimpleNamespace
from http.server import BaseHTTPRequestHandler, HTTPServer

from fi_gateway import GatewayHandler
from gateway.admission import AdmissionController
from gateway.config import GatewayConfig


class _UsageUpstream(BaseHTTPRequestHandler):
    """Upstream that returns a caller-supplied usage block."""

    usage = {}

    def log_message(self, *args):  # silence the server
        pass

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        payload = json.dumps({
            "id": "resp_test",
            "object": "response",
            "model": "minimax-m3",
            "output": [],
            "usage": type(self).usage,
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class TestGatewayCacheEvidenceOverHttp(unittest.TestCase):
    def _run_once(self, usage):
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        _UsageUpstream.usage = usage
        upstream = HTTPServer(("127.0.0.1", 0), _UsageUpstream)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        with tempfile.NamedTemporaryFile() as log_file:
            config = GatewayConfig(
                upstream=f"http://127.0.0.1:{upstream.server_port}",
                log_file=log_file.name,
                max_retries_small=0,
            )
            controller = AdmissionController(config)
            GatewayHandler.admission_controller = controller
            GatewayHandler.config = config
            GatewayHandler.log_file_handle = open(log_file.name, "a", buffering=1)
            server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                body = json.dumps({"model": "minimax-m3", "input": "x"}).encode()
                request = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/v1/responses",
                    data=body, method="POST",
                    headers={"Content-Type": "application/json",
                             "X-FI-Local-Client": "cache-evidence-test"},
                )
                with urllib.request.urlopen(request, timeout=5) as response:
                    response.read()
            finally:
                server.shutdown()
                controller.close()
                GatewayHandler.log_file_handle.close()
            upstream.shutdown()
            log_file.flush()
            with open(log_file.name) as handle:
                return json.loads(handle.readline())

    def test_unknown_is_logged_as_unobservable(self):
        """UNKNOWN: no measurement was made, so no count may be published."""
        entry = self._run_once({
            "input_tokens": 241678,
            "input_tokens_details": {"cached_tokens": 0},
            "cache_read_reported": False,
            "output_tokens": 164,
            "total_tokens": 241842,
        })
        self.assertEqual(entry["actual_input_tokens"], 241678)
        self.assertEqual(entry["cached_input_tokens"], -1)
        self.assertEqual(entry["cache_ratio"], -1.0)

    def test_measured_miss_is_logged_as_zero(self):
        entry = self._run_once({
            "input_tokens": 241678,
            "input_tokens_details": {"cached_tokens": 0},
            "cache_read_reported": True,
            "output_tokens": 164,
            "total_tokens": 241842,
        })
        self.assertEqual(entry["cached_input_tokens"], 0)
        self.assertEqual(entry["cache_ratio"], 0.0)

    def test_measured_hit_is_logged_with_its_count(self):
        entry = self._run_once({
            "input_tokens": 241678,
            "input_tokens_details": {"cached_tokens": 241000},
            "cache_read_reported": True,
            "output_tokens": 164,
            "total_tokens": 241842,
        })
        self.assertEqual(entry["cached_input_tokens"], 241000)
        self.assertAlmostEqual(entry["cache_ratio"], 241000 / 241678, places=6)

    def test_log_has_cache_write_and_provenance(self):
        entry = self._run_once({
            "input_tokens": 70,
            "cache_read_input_tokens": 20,
            "cache_creation_input_tokens": 10,
            "output_tokens": 4,
        })
        self.assertEqual(entry["cache_read_tokens"], 20)
        self.assertEqual(entry["cache_write_tokens"], 10)
        self.assertEqual(entry["cache_eligible_input_tokens"], 100)
        self.assertEqual(entry["cache_observation_state"], "HIT")
        self.assertEqual(entry["cache_accounting_basis"],
                         "anthropic_input_plus_cache_read_plus_cache_write")
        self.assertEqual(entry["cache_ratio"], 0.2)

    def test_successful_reported_usage_calibrates_live_estimator(self):
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        _UsageUpstream.usage = {
            "input_tokens": 5000,
            "output_tokens": 10,
            "total_tokens": 5010,
        }
        upstream = HTTPServer(("127.0.0.1", 0), _UsageUpstream)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        with tempfile.NamedTemporaryFile() as log_file:
            config = GatewayConfig(
                upstream=f"http://127.0.0.1:{upstream.server_port}",
                log_file=log_file.name,
                max_retries_small=0,
            )
            controller = AdmissionController(config)
            GatewayHandler.admission_controller = controller
            GatewayHandler.config = config
            GatewayHandler.log_file_handle = open(log_file.name, "a", buffering=1)
            server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                body = json.dumps({"model": "minimax-m3", "input": "x"}).encode()
                request = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/v1/responses",
                    data=body, method="POST",
                    headers={"Content-Type": "application/json",
                             "X-FI-Local-Client": "calibration-test"},
                )
                with urllib.request.urlopen(request, timeout=5) as response:
                    response.read()
                estimate = controller.estimate_actual_tokens("minimax-m3", body)
                self.assertGreaterEqual(estimate["calibration_samples"], 1)
                self.assertEqual(estimate["basis"], "provider_usage_calibrated")
            finally:
                server.shutdown()
                controller.close()
                GatewayHandler.log_file_handle.close()
            upstream.shutdown()

    def test_attempt_identity_uses_pinned_environment_and_bound_target(self):
        from gateway.runtime.http_attempt_record import record_delivery_attempt

        state = {
            "attempt_upstream_bytes": 0,
            "upstream_bytes": 0,
            "upstream_is_sse": False,
            "downstream_write_count": 2,
            "downstream_write_attempt_bytes": 20,
            "downstream_first_write_monotonic": 10.0,
            "downstream_last_write_monotonic": 10.25,
            "downstream_write_block_ms": 4.0,
        }
        log_entry = SimpleNamespace(
            physical_attempts=[], physical_attempt_count=0,
            timeout_phase="",
        )
        result = SimpleNamespace(
            status=200, body=b"ok", error=None, terminal_incomplete=False,
            target=SimpleNamespace(provider="meta", account="account-7"),
        )
        record_delivery_attempt(
            state=state, log_entry=log_entry, result=result,
            attempt_id="attempt-1", attempt_number=1, service_seconds=0.01,
            identity_metadata={}, environment="jev",
        )
        attempt = log_entry.physical_attempts[0]
        self.assertEqual(attempt["environment"], "jev")
        self.assertEqual(attempt["provider"], "meta")
        self.assertEqual(attempt["account"], "account-7")
        self.assertEqual(attempt["downstream_write_count"], 2)
        self.assertEqual(attempt["downstream_write_attempt_bytes"], 20)
        self.assertEqual(attempt["downstream_write_bytes_per_attempt"], 10)
        self.assertEqual(attempt["downstream_write_attempt_span_ms"], 250)
        self.assertEqual(attempt["downstream_write_attempts_per_second"], 8)


if __name__ == "__main__":
    unittest.main()
