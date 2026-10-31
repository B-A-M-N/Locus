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


if __name__ == "__main__":
    unittest.main()
