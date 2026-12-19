"""Real-handler coverage for the gateway's pre-routing method rejection."""

from __future__ import annotations

import http.client
import json
import logging
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway.runtime.entrypoint import GatewayHandler
from gateway.config import GatewayConfig


class _UpstreamProbe(BaseHTTPRequestHandler):
    requests = []

    def do_GET(self):
        type(self).requests.append(self.path)
        self.send_response(200)
        self.end_headers()

    def do_POST(self):
        type(self).requests.append(self.path)
        self.send_response(200)
        self.end_headers()

    def log_message(self, fmt, *args):
        pass


def _serve(server):
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return thread


def _raw_request(port, payload):
    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    sock.sendall(payload.replace(b"{PORT}", str(port).encode()))
    response = http.client.HTTPResponse(sock)
    response.begin()
    body = response.read()
    # The handler must close after rejecting without consuming a possible body.
    sock.settimeout(2)
    trailing = sock.recv(1)
    sock.close()
    return response, body, trailing


def test_real_handler_rejects_options_and_delete_safely(caplog):
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), _UpstreamProbe)
    upstream_thread = _serve(upstream)
    _UpstreamProbe.requests.clear()

    previous_config = GatewayHandler.config
    GatewayHandler.config = GatewayConfig(
        upstream=f"http://127.0.0.1:{upstream.server_port}",
        request_header_timeout=3,
        log_enabled=False,
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
    server_thread = _serve(server)
    caplog.set_level(logging.WARNING, logger="locus")
    try:
        requests = (
            b"OPTIONS /v1/models?api_key=query-secret HTTP/1.1\r\n"
            b"Host: localhost:{PORT}\r\nConnection: keep-alive\r\n\r\n",
            b"DELETE /v1/batches?token=delete-secret HTTP/1.1\r\n"
            b"Host: localhost:{PORT}\r\nContent-Length: 24\r\n"
            b"Connection: keep-alive\r\n\r\nbody-secret=not-for-logs",
            b"OPTIONS /" + b"a" * 220 + b"?credential=long-secret HTTP/1.1\r\n"
            b"Host: localhost:{PORT}\r\n\r\n",
        )
        results = [_raw_request(server.server_port, request) for request in requests]

        for response, body, trailing in results:
            assert response.status == 501
            assert response.getheader("Content-Type") == "application/json"
            assert response.getheader("Connection") == "close"
            payload = json.loads(body)
            assert payload["error"]["error_code"] == "unsupported_http_method"
            assert payload["error"]["code"] == "unsupported_http_method"
            assert b"body-secret" not in body
            assert trailing == b""

        assert _UpstreamProbe.requests == []
        logs = "\n".join(record.getMessage() for record in caplog.records)
        assert "query-secret" not in logs
        assert "delete-secret" not in logs
        assert "body-secret" not in logs
        # Other process-owned background services may emit warnings while the
        # full suite is running. This assertion is about the gateway's
        # structured request event, so parse only records from its logger.
        records = [
            json.loads(record.getMessage()) for record in caplog.records
            if record.name == "locus"
        ]
        assert [item["method"] for item in records] == [
            "OPTIONS", "DELETE", "OPTIONS"
        ]
        assert all(item["status"] == 501 for item in records)
        assert all(len(item["route"]) <= 160 for item in records)
        assert [item["route"] for item in records[:2]] == [
            "/v1/models", "/v1/batches"
        ]
        assert len(records[2]["route"]) == 160
        assert "long-secret" not in logs
    finally:
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=3)
        upstream.shutdown()
        upstream.server_close()
        upstream_thread.join(timeout=3)
        GatewayHandler.config = previous_config


def test_unsupported_method_still_rejects_non_origin_form_target():
    server = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
    thread = _serve(server)
    previous_config = GatewayHandler.config
    GatewayHandler.config = GatewayConfig(request_header_timeout=3)
    try:
        response, body, _ = _raw_request(
            server.server_port,
            b"DELETE http://example.invalid/v1/models HTTP/1.1\r\n"
            b"Host: localhost:{PORT}\r\n\r\n",
        )
        assert response.status == 400
        assert json.loads(body)["error"]["code"] == "invalid_request_target"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        GatewayHandler.config = previous_config
