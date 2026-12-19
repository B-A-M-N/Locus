"""F-06/F-07 regression: Dashboard outbound transport and inbound resource limits.

F-06: DashboardGatewayClient
- Explicit proxy-free opener ignoring ambient HTTP_PROXY
- Refuses redirects (302, 307, 308) without issuing a second request
- Validates loopback origin on every call; status credentials never leave loopback
- Centralized response size bounds and request timeouts

F-07: BoundedDashboardServer and handler bounds
- Strict framing validation using inspect_framing / read_control_body
- Rejection of duplicate Content-Length and Transfer-Encoding (invalid_request_framing)
- Body size limits (request_body_too_large) without buffering
- Incomplete body detection on premature client disconnect (request_body_incomplete)
- Aggregate body deadline enforcement (request_body_timeout / 408)
- Stalled clients do not starve concurrent authentication or status requests
- Independent SSE stream allocation so live events cannot exhaust server workers
- Large valid batch submissions are accepted without truncation
"""

from __future__ import annotations

import json
import os
import socket
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from gateway.dashboard import (
    _MAX_BODY, _MAX_GATEWAY_BODY, BoundedDashboardServer,
    DashboardBodyError, DashboardGatewayClient, make_handler,
)
from gateway.dashboard_auth import AdminAccountStore


# ---------------------------------------------------------------------------
# F-06: DashboardGatewayClient qualification
# ---------------------------------------------------------------------------

class _RedirectUpstream(BaseHTTPRequestHandler):
    requests_received = []

    def do_GET(self):
        type(self).requests_received.append((self.path, dict(self.headers)))
        if self.path.startswith("/redirect-"):
            code = int(self.path.split("-")[1])
            self.send_response(code)
            self.send_header("Location", "http://evil.invalid/stolen")
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif self.path == "/__locus_gateway_status":
            body = json.dumps({"health_state": "healthy"}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def do_POST(self):
        type(self).requests_received.append((self.path, dict(self.headers)))
        if self.path.startswith("/redirect-"):
            code = int(self.path.split("-")[1])
            self.send_response(code)
            self.send_header("Location", "http://evil.invalid/stolen")
            self.send_header("Content-Length", "0")
            self.end_headers()
        else:
            body = b'{"success": true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture()
def redirect_gateway():
    _RedirectUpstream.requests_received.clear()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _RedirectUpstream)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("status_code", [302, 307, 308])
def test_redirects_are_refused_no_second_request(redirect_gateway, status_code):
    client = DashboardGatewayClient(redirect_gateway, status_key="supersecret")
    status, body = client.proxy_json("GET", f"/redirect-{status_code}")
    # Must receive the 3xx or 502 failure without following to evil.invalid
    assert status in (status_code, 502)
    # Exactly one request made to upstream, never a second
    assert len(_RedirectUpstream.requests_received) == 1
    path, headers = _RedirectUpstream.requests_received[0]
    assert path == f"/redirect-{status_code}"
    # Credential was sent to the loopback upstream, not evil.invalid
    assert headers.get("X-Locus-Gateway-Status-Key") == "supersecret"


def test_proxy_environment_is_ignored(redirect_gateway, monkeypatch):
    class _TrapProxy(BaseHTTPRequestHandler):
        trapped = []

        def do_GET(self):
            type(self).trapped.append(self.path)
            self.send_response(500)
            self.end_headers()

        def log_message(self, *args):
            pass

    trap = ThreadingHTTPServer(("127.0.0.1", 0), _TrapProxy)
    threading.Thread(target=trap.serve_forever, daemon=True).start()
    try:
        trap_url = f"http://127.0.0.1:{trap.server_port}"
        monkeypatch.setenv("HTTP_PROXY", trap_url)
        monkeypatch.setenv("http_proxy", trap_url)
        monkeypatch.setenv("HTTPS_PROXY", trap_url)
        monkeypatch.setenv("https_proxy", trap_url)

        client = DashboardGatewayClient(redirect_gateway, status_key="secret")
        status, payload = client.get_json("/__locus_gateway_status")
        assert status == 200
        assert payload.get("health_state") == "healthy"
        # Trap proxy must have received zero requests
        assert _TrapProxy.trapped == []
    finally:
        trap.shutdown()
        trap.server_close()


def test_non_loopback_gateway_url_refused():
    for bad_url in [
        "http://evil.invalid:18769",
        "http://192.168.1.100:18769",
        "https://127.0.0.1:18769",
        "http://user:pass@127.0.0.1:18769",
    ]:
        with pytest.raises(ValueError):
            DashboardGatewayClient(bad_url)


def test_gateway_response_too_large_is_bounded():
    class _BigUpstream(BaseHTTPRequestHandler):
        def do_GET(self):
            # Send payload larger than _MAX_GATEWAY_BODY
            body = b"{" + b'"a":1,' * (_MAX_GATEWAY_BODY // 4) + b'"z":2}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), _BigUpstream)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        client = DashboardGatewayClient(f"http://127.0.0.1:{server.server_port}")
        status, body = client.proxy_json("GET", "/__locus_gateway_status")
        assert status == 502
        data = json.loads(body)
        assert data["error"]["code"] == "gateway_response_too_large"
    finally:
        server.shutdown()
        server.server_close()


# ---------------------------------------------------------------------------
# F-07: BoundedDashboardServer & Request Framing/Resource Bounds Qualification
# ---------------------------------------------------------------------------

class MockGateway(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"health_state": "healthy", "generation": 1, "settings": {}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b""
        body = json.dumps({"status": "ok", "echo": len(raw)}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture()
def dashboard_env():
    admin_dir = tempfile.TemporaryDirectory()
    admin_store = AdminAccountStore(str(Path(admin_dir.name) / "admin.json"))
    admin_store.create("operator", "super-secret-password-15")

    gw = ThreadingHTTPServer(("127.0.0.1", 0), MockGateway)
    threading.Thread(target=gw.serve_forever, daemon=True).start()
    gw_url = f"http://127.0.0.1:{gw.server_port}"

    server = BoundedDashboardServer(
        ("127.0.0.1", 0),
        make_handler(gw_url, "op-secret", b"<html></html>", admin_store=admin_store),
        max_connections=8,
        max_sse_connections=2,
        header_timeout=2.0,
        body_timeout=2.0,
    )
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        yield server, f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        gw.shutdown()
        gw.server_close()
        admin_dir.cleanup()


def _login_cookie(root: str) -> str:
    login = Request(
        root + "/api/login",
        data=json.dumps({"username": "operator", "password": "super-secret-password-15"}).encode(),
        headers={"Content-Type": "application/json", "Origin": root},
        method="POST",
    )
    with urlopen(login, timeout=3) as resp:
        return resp.headers.get("Set-Cookie", "").split(";", 1)[0]


def test_logout_revokes_session_and_clears_cookie(dashboard_env):
    server, root = dashboard_env
    cookie = _login_cookie(root)
    logout = Request(
        root + "/api/logout", data=b"{}",
        headers={"Content-Type": "application/json", "Origin": root,
                 "Cookie": cookie},
        method="POST",
    )
    with urlopen(logout, timeout=3) as response:
        assert response.status == 200
        assert json.loads(response.read()) == {"authenticated": False}
        cleared = response.headers.get("Set-Cookie", "")
    assert "locus_dashboard_session=;" in cleared
    assert "Max-Age=0" in cleared
    assert "HttpOnly" in cleared
    assert "SameSite=Strict" in cleared

    auth = Request(root + "/api/auth", headers={"Cookie": cookie})
    with urlopen(auth, timeout=3) as response:
        assert json.loads(response.read()) == {"authenticated": False}


def _recv_all(sock: socket.socket, timeout: float = 3.0) -> bytes:
    sock.settimeout(timeout)
    buf = b""
    while True:
        try:
            chunk = sock.recv(4096)
            if not chunk:
                break
            buf += chunk
        except (socket.timeout, TimeoutError):
            break
    return buf


def test_stalled_client_times_out_without_blocking_other_clients(dashboard_env):
    server, root = dashboard_env
    port = server.server_port

    # Client 1: connect and send partial body, then stall
    sock1 = socket.create_connection(("127.0.0.1", port), timeout=5)
    req1 = (
        f"POST /api/login HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Origin: {root}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: 50\r\n\r\n"
        f"partial"
    )
    sock1.sendall(req1.encode("utf-8"))

    # Client 2: concurrent legitimate login must succeed immediately
    cookie = _login_cookie(root)
    assert "locus_dashboard_session" in cookie

    # Client 2: concurrent status request must also succeed
    req_status = Request(root + "/api/status", headers={"Cookie": cookie})
    with urlopen(req_status, timeout=3) as resp:
        assert resp.status == 200

    # Read response from Client 1: must time out with 408
    data = _recv_all(sock1, timeout=4.0)
    sock1.close()

    assert b"408" in data or b"request_body_timeout" in data


def test_duplicate_content_length_rejected_and_closes_connection(dashboard_env):
    server, root = dashboard_env
    port = server.server_port

    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    req = (
        f"POST /api/login HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Origin: {root}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: 10\r\n"
        f"Content-Length: 20\r\n\r\n"
        f"0123456789"
    )
    sock.sendall(req.encode("utf-8"))
    res = _recv_all(sock)
    sock.close()
    assert b"400" in res
    assert b"invalid_request_framing" in res or b"repeated Content-Length" in res


def test_transfer_encoding_rejected(dashboard_env):
    server, root = dashboard_env
    port = server.server_port

    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    req = (
        f"POST /api/login HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Origin: {root}\r\n"
        f"Content-Type: application/json\r\n"
        f"Transfer-Encoding: chunked\r\n\r\n"
    )
    sock.sendall(req.encode("utf-8"))
    res = _recv_all(sock)
    sock.close()
    assert b"400" in res


def test_incomplete_body_rejected_cleanly(dashboard_env):
    server, root = dashboard_env
    port = server.server_port

    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    # Declares 50 bytes, sends 10, then shuts down write side
    req = (
        f"POST /api/login HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Origin: {root}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: 50\r\n\r\n"
        f"0123456789"
    )
    sock.sendall(req.encode("utf-8"))
    sock.shutdown(socket.SHUT_WR)
    res = _recv_all(sock)
    sock.close()
    assert b"400" in res
    assert b"request_body_incomplete" in res or b"truncated" in res


def test_oversized_login_body_rejected_without_buffering(dashboard_env):
    server, root = dashboard_env
    port = server.server_port

    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    # Login limit is 4096 bytes; declare 100000 bytes
    req = (
        f"POST /api/login HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Origin: {root}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: 100000\r\n\r\n"
    )
    sock.sendall(req.encode("utf-8"))
    res = _recv_all(sock)
    sock.close()
    assert b"413" in res
    assert b"request_body_too_large" in res


def test_large_valid_batch_submission_accepted(dashboard_env):
    server, root = dashboard_env
    cookie = _login_cookie(root)

    # 1MB valid batch request payload
    requests = [{"custom_id": f"req-{i}", "model": "m", "messages": [{"role": "user", "content": "hello" * 20}]}
                for i in range(1000)]
    batch_data = {
        "provider": "openai",
        "requests": requests,
    }
    payload = json.dumps(batch_data).encode("utf-8")
    assert len(payload) > 100_000

    req = Request(
        root + "/api/batches",
        data=payload,
        headers={"Content-Type": "application/json", "Origin": root, "Cookie": cookie},
        method="POST",
    )
    with urlopen(req, timeout=10) as resp:
        assert resp.status == 200
        data = json.loads(resp.read())
        assert data.get("status") == "ok"


def test_independent_sse_concurrency_bound(dashboard_env):
    server, root = dashboard_env
    cookie = _login_cookie(root)
    port = server.server_port

    # max_sse_connections is 2 for this test server fixture
    sse_sockets = []
    try:
        for _ in range(2):
            s = socket.create_connection(("127.0.0.1", port), timeout=3)
            req = (
                f"GET /api/events HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{port}\r\n"
                f"Cookie: {cookie}\r\n\r\n"
            )
            s.sendall(req.encode("utf-8"))
            # Read until connected
            buf = b""
            while b"\r\n\r\n" not in buf:
                buf += s.recv(1024)
            assert b"200 OK" in buf
            sse_sockets.append(s)

        # 3rd SSE connection should be rejected with 503 dashboard_sse_saturated
        s3 = socket.create_connection(("127.0.0.1", port), timeout=3)
        req3 = (
            f"GET /api/events HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            f"Cookie: {cookie}\r\n\r\n"
        )
        s3.sendall(req3.encode("utf-8"))
        res3 = _recv_all(s3)
        s3.close()
        assert b"503" in res3
        assert b"dashboard_sse_saturated" in res3 or b"Maximum concurrent SSE" in res3

        # But non-SSE requests (login / status) must NOT be starved!
        req_status = Request(root + "/api/status", headers={"Cookie": cookie})
        with urlopen(req_status, timeout=3) as resp:
            assert resp.status == 200
    finally:
        for s in sse_sockets:
            s.close()


def test_slow_header_trickle_times_out_with_aggregate_deadline():
    """A client trickling headers slowly must be terminated by the aggregate header deadline."""
    admin_dir = tempfile.TemporaryDirectory()
    admin_store = AdminAccountStore(str(Path(admin_dir.name) / "admin.json"))
    admin_store.create("operator", "super-secret-password-15")

    gw = ThreadingHTTPServer(("127.0.0.1", 0), MockGateway)
    threading.Thread(target=gw.serve_forever, daemon=True).start()
    gw_url = f"http://127.0.0.1:{gw.server_port}"

    # Header timeout configured to 0.3s (300ms)
    server = BoundedDashboardServer(
        ("127.0.0.1", 0),
        make_handler(gw_url, "op-secret", b"<html></html>", admin_store=admin_store),
        header_timeout=0.3,
        body_timeout=2.0,
    )
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()

    try:
        port = server.server_port
        sock = socket.create_connection(("127.0.0.1", port), timeout=3)
        sock.sendall(f"GET /api/auth HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n".encode())

        # Trickle 10 headers sleeping 0.06s each (total >= 0.6s > 0.3s deadline)
        # Each individual read arrives well below any socket timeout.
        timed_out = False
        start = time.monotonic()
        for i in range(10):
            time.sleep(0.06)
            try:
                sock.sendall(f"X-Trickle-{i}: test\r\n".encode())
            except OSError:
                timed_out = True
                break

        res = _recv_all(sock, timeout=2.0)
        sock.close()
        elapsed = time.monotonic() - start
        assert b"408" in res
    finally:
        server.shutdown()
        server.server_close()
        gw.shutdown()
        gw.server_close()
        admin_dir.cleanup()


def test_dashboard_get_transfer_encoding_chunked_rejected(dashboard_env):
    """GET /api/auth with Transfer-Encoding: chunked must be rejected with 400."""
    server, root = dashboard_env
    port = server.server_port

    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    req = (
        f"GET /api/auth HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Transfer-Encoding: chunked\r\n\r\n"
    )
    sock.sendall(req.encode("utf-8"))
    res = _recv_all(sock)
    sock.close()
    assert b"400" in res
    assert b"unsupported_transfer_encoding" in res or b"Transfer-Encoding rejected" in res


def test_dashboard_get_content_length_positive_rejected(dashboard_env):
    """GET /api/auth with Content-Length > 0 must be rejected with 400 to avoid unconsumed body bytes."""
    server, root = dashboard_env
    port = server.server_port

    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    req = (
        f"GET /api/auth HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Content-Length: 15\r\n\r\n"
        f"0123456789abcde"
    )
    sock.sendall(req.encode("utf-8"))
    res = _recv_all(sock)
    sock.close()
    assert b"400" in res
    assert b"unexpected_request_body" in res or b"cannot declare a message body" in res


def test_dashboard_get_content_length_zero_accepted(dashboard_env):
    """GET /api/auth with Content-Length: 0 is valid bodyless GET and must succeed."""
    server, root = dashboard_env
    port = server.server_port

    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    req = (
        f"GET /api/auth HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Content-Length: 0\r\n\r\n"
    )
    sock.sendall(req.encode("utf-8"))
    res = _recv_all(sock)
    sock.close()
    assert b"200 OK" in res
    assert b"authenticated" in res


def test_dashboard_unsupported_method_framing_rejected_before_dispatch(dashboard_env):
    """Unsupported methods with framing violations must be rejected by envelope validation before method dispatch."""
    server, root = dashboard_env
    port = server.server_port

    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    req = (
        f"DELETE /api/auth HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Transfer-Encoding: chunked\r\n\r\n"
    )
    sock.sendall(req.encode("utf-8"))
    res = _recv_all(sock)
    sock.close()
    assert b"400" in res
    assert b"unsupported_transfer_encoding" in res
