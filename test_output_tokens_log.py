#!/usr/bin/env python3
"""The canonical output-token field must be populated on both wire paths.

``RequestLogEntry`` carried both ``actual_output_tokens`` and a legacy
``output_tokens`` that nothing ever wrote, so every log row reported -1 no matter
what the upstream returned. A synthetic upstream returning nine completion tokens
must therefore show nine on both paths, and no consumer may see a contradictory -1.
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


class NineTokenJSONHandler(BaseHTTPRequestHandler):
    """Non-streaming upstream returning nine completion tokens."""

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        response = json.dumps({
            "id": "msg_nine",
            "model": "glm-5.3-flash",
            "content": [{"type": "text", "text": "ok"}],
            "usage": {"prompt_tokens": 50, "completion_tokens": 9},
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, *args, **kwargs):
        pass


class NineTokenSSEHandler(BaseHTTPRequestHandler):
    """Streaming upstream whose terminal event reports nine completion tokens."""

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        events = [
            b"data: first\n\n",
            b'data: {"type":"response.completed","response":'
            b'{"usage":{"input_tokens":50,"output_tokens":9}}}\n\n',
        ]
        for event in events:
            self.wfile.write(f"{len(event):X}\r\n".encode() + event + b"\r\n")
            self.wfile.flush()
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def log_message(self, *args, **kwargs):
        pass


class TestOutputTokensLogged(unittest.TestCase):
    def _run(self, upstream_handler):
        upstream = HTTPServer(("127.0.0.1", 0), upstream_handler)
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
                body = json.dumps({"model": "glm-5.3-flash", "input": "x"}).encode()
                request = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/v1/responses",
                    data=body,
                    method="POST",
                    headers={"Content-Type": "application/json"},
                )
                with urllib.request.urlopen(request, timeout=10) as response:
                    response.read()
            finally:
                server.shutdown()
                controller.close()
                GatewayHandler.log_file_handle.close()
            upstream.shutdown()
            with open(log_file.name) as handle:
                entry = json.loads(handle.readline())
        return entry

    def test_nonstreaming_path_logs_nine_output_tokens(self):
        entry = self._run(NineTokenJSONHandler)
        self.assertEqual(entry["actual_output_tokens"], 9)
        self.assertEqual(entry["output_tokens"], 9)
        self.assertNotEqual(entry["output_tokens"], -1)

    def test_streaming_path_logs_nine_output_tokens(self):
        entry = self._run(NineTokenSSEHandler)
        self.assertEqual(entry["actual_output_tokens"], 9)
        self.assertEqual(entry["output_tokens"], 9)
        self.assertNotEqual(entry["output_tokens"], -1)


if __name__ == "__main__":
    unittest.main()
