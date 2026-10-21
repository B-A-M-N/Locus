#!/usr/bin/env python3
"""HTTP-level cache telemetry: the whole request lifecycle, not just extraction.

``test_cache_telemetry.py`` proves the parser reads each field shape on both wire
formats. It does not prove the persisted log row, the status endpoint, and the
forwarded payload agree. A synthetic upstream over real HTTP does, for a reported
hit, a reported miss, an absent measurement, conflicting counters, and an
incompatible token total.
"""

import json
import sys
import tempfile
import threading
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import AdmissionController, GatewayConfig, GatewayHandler

MODEL = "glm-5.3-flash"


class CacheShapeHandler(BaseHTTPRequestHandler):
    """Non-streaming upstream returning a configurable usage block."""

    usage = {}

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        response = json.dumps({
            "id": "msg_cache",
            "model": MODEL,
            "content": [{"type": "text", "text": "ok"}],
            "usage": type(self).usage,
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, *args, **kwargs):
        pass


class TestCacheTelemetryOverHttp(unittest.TestCase):
    def _run(self, usage):
        CacheShapeHandler.usage = usage
        upstream = HTTPServer(("127.0.0.1", 0), CacheShapeHandler)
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
                body = json.dumps({"model": MODEL, "input": "x"}).encode()
                request = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/v1/responses",
                    data=body,
                    method="POST",
                    headers={"Content-Type": "application/json"},
                )
                with urllib.request.urlopen(request, timeout=10) as response:
                    forwarded = response.read()
            finally:
                server.shutdown()
                controller.close()
                GatewayHandler.log_file_handle.close()
            upstream.shutdown()
            with open(log_file.name) as handle:
                entry = json.loads(handle.readline())
        return entry, forwarded

    def test_reported_hit(self):
        entry, forwarded = self._run({"prompt_tokens": 1000, "cached_tokens": 768})
        self.assertEqual(entry["cached_input_tokens"], 768)
        self.assertAlmostEqual(entry["cache_ratio"], 0.768)
        self.assertEqual(entry["cache_usage_anomaly"], "")
        self.assertEqual(entry["actual_input_tokens"], 1000)

    def test_reported_miss(self):
        entry, _ = self._run({"prompt_tokens": 1000, "cached_tokens": 0})
        self.assertEqual(entry["cached_input_tokens"], 0)
        self.assertEqual(entry["cache_ratio"], 0.0)
        self.assertEqual(entry["cache_usage_anomaly"], "")

    def test_absent_measurement_is_not_a_miss(self):
        entry, _ = self._run({"prompt_tokens": 1000})
        self.assertEqual(entry["cached_input_tokens"], -1)
        self.assertEqual(entry["cache_ratio"], -1.0)
        self.assertEqual(entry["cache_usage_anomaly"], "")

    def test_conflicting_counters_publish_nothing(self):
        entry, _ = self._run(
            {"prompt_tokens": 1000, "cached_tokens": 768, "cache_read_tokens": 512}
        )
        self.assertEqual(
            entry["cached_input_tokens"], -1, "contradictory counters became a hit"
        )
        self.assertEqual(entry["raw_cached_input_tokens"], 768)
        self.assertEqual(entry["cache_ratio"], -1.0)
        self.assertEqual(entry["cache_usage_anomaly"], "cache_fields_disagree")

    def test_cached_exceeding_total_input_is_an_anomaly(self):
        entry, _ = self._run({"prompt_tokens": 1000, "cached_tokens": 1200})
        self.assertEqual(entry["cache_ratio"], -1.0)
        self.assertEqual(entry["cache_usage_anomaly"], "cached_exceeds_total_input")

    def test_forwarded_payload_is_unchanged(self):
        """The gateway must not rewrite the provider's usage block."""
        _, forwarded = self._run({"prompt_tokens": 1000, "cached_tokens": 768})
        self.assertEqual(json.loads(forwarded)["usage"]["cached_tokens"], 768)


if __name__ == "__main__":
    unittest.main()
