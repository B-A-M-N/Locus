#!/usr/bin/env python3
"""HTTP-level client identity: rejection and credential hygiene.

Unit tests cover ``_identify_client`` directly. These exercise the real request
path: a bad label or a missing credential must produce a 400 before admission or
any upstream I/O, and the gateway credential must never be forwarded upstream.
"""

import json
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import AdmissionController, GatewayConfig, GatewayHandler, parse_client_credentials

MODEL = "glm-5.3-flash"


class CapturingUpstream(BaseHTTPRequestHandler):
    """Non-streaming upstream that records the headers it received."""

    received_headers = {}

    def do_POST(self):
        type(self).received_headers = dict(self.headers)
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        response = json.dumps({
            "id": "msg_1",
            "model": MODEL,
            "content": [{"type": "text", "text": "ok"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 1},
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, *args, **kwargs):
        pass


class TestClientIdentityOverHttp(unittest.TestCase):
    def _request(self, config, headers):
        upstream = HTTPServer(("127.0.0.1", 0), CapturingUpstream)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        with tempfile.NamedTemporaryFile() as log_file:
            effective = GatewayConfig(
                upstream=f"http://127.0.0.1:{upstream.server_port}",
                log_file=log_file.name,
                log_enabled=False,
                max_retries_small=0,
                **config,
            )
            controller = AdmissionController(effective)
            GatewayHandler.admission_controller = controller
            GatewayHandler.config = effective
            GatewayHandler.log_file_handle = open(log_file.name, "a", buffering=1)
            server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                body = json.dumps({"model": MODEL, "input": "x"}).encode()
                request = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/v1/responses",
                    data=body,
                    method="POST",
                    headers={"Content-Type": "application/json", **headers},
                )
                try:
                    with urllib.request.urlopen(request, timeout=10) as response:
                        return response.status, json.loads(response.read())
                except urllib.error.HTTPError as exc:
                    return exc.code, json.loads(exc.read())
            finally:
                server.shutdown()
                controller.close()
                GatewayHandler.log_file_handle.close()
            upstream.shutdown()

    def test_overlong_label_is_rejected_before_admission(self):
        status, payload = self._request(
            {}, {"X-FI-Local-Client": "a" * 65}
        )
        self.assertEqual(status, 400)
        self.assertEqual(payload["error"]["code"], "invalid_client_identity")

    def test_malformed_label_is_rejected(self):
        status, payload = self._request(
            {}, {"X-FI-Local-Client": "has space"}
        )
        self.assertEqual(status, 400)
        self.assertEqual(payload["error"]["code"], "invalid_client_identity")

    def test_valid_label_is_accepted(self):
        status, _ = self._request({}, {"X-FI-Local-Client": "codex"})
        self.assertEqual(status, 200)

    def test_missing_credential_is_rejected_before_upstream_io(self):
        CapturingUpstream.received_headers = {}
        status, payload = self._request(
            {
                "client_identity_mode": "authenticated",
                "client_credentials": parse_client_credentials("codex:secret-abc"),
            },
            {"X-FI-Local-Client": "codex"},
        )
        self.assertEqual(status, 400)
        self.assertEqual(payload["error"]["code"], "invalid_client_identity")
        self.assertEqual(
            CapturingUpstream.received_headers, {}, "upstream was contacted"
        )

    def test_credential_is_not_forwarded_upstream(self):
        CapturingUpstream.received_headers = {}
        status, _ = self._request(
            {
                "client_identity_mode": "authenticated",
                "client_credentials": parse_client_credentials("codex:secret-abc"),
            },
            {"X-FI-Gateway-Credential": "secret-abc", "X-FI-Local-Client": "codex"},
        )
        self.assertEqual(status, 200)
        self.assertNotIn("X-Fi-Gateway-Credential", CapturingUpstream.received_headers)
        self.assertNotIn("X-Fi-Local-Client", CapturingUpstream.received_headers)


if __name__ == "__main__":
    unittest.main()
