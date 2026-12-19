"""P0-06 live proof: admin reload bodies go through the bounded reader.

Oversized, truncated, malformed, contradictory, and stalled reload
requests produce typed local errors against the REAL serving handler
and leave the active generation unchanged. A valid reload still
installs; a missing body still means "rebuild from the environment".
"""

import json
import socket
import threading
import unittest
from http.server import HTTPServer

STATUS_KEY = "reload-proof-key"
STATUS_HEADER = "X-FI-Gateway-Status-Key"
RELOAD_PATH = "/__fi_gateway_reload"


def _raw_post(port, headers, body=b"", stall=False):
    """Send a hand-built POST and return (status, raw_response)."""
    sock = socket.create_connection(("127.0.0.1", port), timeout=30)
    try:
        head = ["POST %s HTTP/1.1" % RELOAD_PATH,
                "Host: 127.0.0.1:%d" % port,
                STATUS_HEADER + ": " + STATUS_KEY,
                "Connection: close"]
        head += headers
        sock.sendall(("\r\n".join(head) + "\r\n\r\n").encode("ascii"))
        if body:
            sock.sendall(body)
        if stall:
            # Hold the connection open with an incomplete body; the
            # server-side deadline must produce the terminal error.
            sock.settimeout(30)
            chunks = []
            try:
                while True:
                    data = sock.recv(4096)
                    if not data:
                        break
                    chunks.append(data)
            except socket.timeout:
                pass
            raw = b"".join(chunks)
        else:
            try:
                sock.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            chunks = []
            while True:
                data = sock.recv(4096)
                if not data:
                    break
                chunks.append(data)
            raw = b"".join(chunks)
    finally:
        sock.close()
    status = int(raw.split(b" ", 2)[1])
    return status, raw


class ReloadBodyTests(unittest.TestCase):
    def setUp(self):
        from fi_gateway import (
            GatewayHandler,
            build_controllers,
        )
        from gateway.config import (
            ConfigManager,
            GatewayConfig,
            resolve_environments,
        )

        self.saved = {
            name: getattr(GatewayHandler, name, None)
            for name in (
                "config", "admission_controller", "admission_controllers",
                "environments", "credential_manager", "model_router",
                "provider_adapter", "environment_adapters",
                "principal_resolver", "operational_views", "health_service",
                "config_manager", "log_file_handle", "runtime",
                "accounting_service", "uncertain_attempts",
            )
        }
        config = GatewayConfig(
            upstream="http://127.0.0.1:9",
            log_enabled=False,
            status_api_key=STATUS_KEY,
        )
        controllers = build_controllers(config)
        GatewayHandler.config = config
        GatewayHandler.admission_controller = controllers.get(
            "freeinference")
        GatewayHandler.admission_controllers = controllers
        GatewayHandler.environments = resolve_environments(config)
        GatewayHandler.credential_manager = None
        GatewayHandler.model_router = None
        GatewayHandler.provider_adapter = None
        GatewayHandler.environment_adapters = None
        GatewayHandler.principal_resolver = None
        GatewayHandler.operational_views = None
        GatewayHandler.health_service = None
        GatewayHandler.config_manager = ConfigManager(
            config, source="test")
        GatewayHandler.log_file_handle = None
        GatewayHandler.runtime = None
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.server = server
        self.port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()

    def tearDown(self):
        from fi_gateway import GatewayHandler

        self.server.shutdown()
        self.server.server_close()
        for name, value in self.saved.items():
            setattr(GatewayHandler, name, value)

    def generation(self):
        from fi_gateway import GatewayHandler

        return GatewayHandler.config_manager.generation

    def test_oversized_reload_body_rejected(self):
        from gateway.runtime.http import CONTROL_BODY_MAX_BYTES

        status, _raw = _raw_post(
            self.port,
            ["Content-Length: %d" % (CONTROL_BODY_MAX_BYTES + 1)])
        self.assertEqual(status, 413)
        self.assertEqual(self.generation(), 1)

    def test_malformed_content_length_rejected(self):
        status, _raw = _raw_post(self.port, ["Content-Length: abc"])
        self.assertEqual(status, 400)
        self.assertEqual(self.generation(), 1)

    def test_negative_content_length_rejected(self):
        status, _raw = _raw_post(self.port, ["Content-Length: -5"])
        self.assertEqual(status, 400)
        self.assertEqual(self.generation(), 1)

    def test_truncated_body_rejected(self):
        status, _raw = _raw_post(
            self.port, ["Content-Length: 100"], body=b'{"config": ')
        self.assertEqual(status, 400)
        self.assertEqual(self.generation(), 1)

    def test_contradictory_framing_rejected(self):
        status, _raw = _raw_post(
            self.port,
            ["Content-Length: 10", "Transfer-Encoding: chunked"],
            body=b"0123456789")
        self.assertEqual(status, 400)
        self.assertEqual(self.generation(), 1)

    def test_stalled_body_rejected(self):
        status, _raw = _raw_post(
            self.port, ["Content-Length: 100"], body=b'{"con',
            stall=True)
        self.assertEqual(status, 408)
        self.assertEqual(self.generation(), 1)

    def test_valid_reload_still_installs(self):
        import http.client

        conn = http.client.HTTPConnection("127.0.0.1", self.port,
                                          timeout=30)
        payload = json.dumps({"config": {"log_enabled": False}}).encode()
        conn.request("POST", RELOAD_PATH, body=payload, headers={
            STATUS_HEADER: STATUS_KEY,
            "Content-Length": str(len(payload)),
            "Connection": "close",
        })
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        body = json.loads(response.read().decode())
        self.assertTrue(body.get("ok"))
        self.assertEqual(body.get("previous_generation"), 1)
        conn.close()
        self.assertEqual(self.generation(), 2)

    def test_missing_body_rebuilds_from_environment(self):
        import http.client
        import os

        saved = dict(os.environ)
        try:
            for key in [k for k in os.environ if k.startswith("FI_GW_")]:
                del os.environ[key]
            conn = http.client.HTTPConnection("127.0.0.1", self.port,
                                              timeout=30)
            conn.request("POST", RELOAD_PATH, body=None, headers={
                STATUS_HEADER: STATUS_KEY,
                "Connection": "close",
            })
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            conn.close()
        finally:
            os.environ.clear()
            os.environ.update(saved)
        self.assertEqual(self.generation(), 2)

    def test_unauthorized_reload_still_rejected(self):
        import http.client

        conn = http.client.HTTPConnection("127.0.0.1", self.port,
                                          timeout=30)
        conn.request("POST", RELOAD_PATH, body=b"{}", headers={
            STATUS_HEADER: "wrong-key",
            "Content-Length": "2",
            "Connection": "close",
        })
        response = conn.getresponse()
        self.assertEqual(response.status, 401)
        response.read()
        conn.close()
        self.assertEqual(self.generation(), 1)


if __name__ == "__main__":
    unittest.main()
