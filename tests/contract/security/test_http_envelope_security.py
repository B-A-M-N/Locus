"""F-02/F-03 regression: Host-authority and HTTP framing validation.

Unit tests exercise ``gateway.security.http_framing`` directly; the raw-socket
tests drive the real ``GatewayHandler`` on an isolated loopback listener with
a counting synthetic upstream. A rejected first request must never let
residual bytes execute a second request.
"""

from __future__ import annotations

import socket
import threading
from email.message import Message
from http.client import HTTPMessage
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from gateway.config import GatewayConfig
from gateway.control.body import ControlBodyError, read_control_body
from gateway.runtime.entrypoint import GatewayHandler
from gateway.security.http_framing import (
    HttpFramingError, inspect_framing, validate_host_authority,
)


def _headers(*pairs):
    msg = HTTPMessage()
    for key, value in pairs:
        msg[key] = value  # HTTPMessage __setitem__ appends: duplicates kept
    return msg


# ---------------------------------------------------------------- unit level

def test_duplicate_content_length_rejected_at_parser():
    with pytest.raises(HttpFramingError):
        inspect_framing(_headers(("Content-Length", "0"),
                                 ("Content-Length", "17")))
    # The control-body parser (formerly "first value wins") rejects too.
    with pytest.raises(ControlBodyError):
        read_control_body(None, _headers(("Content-Length", "0"),
                                         ("Content-Length", "17")),
                          max_bytes=100, deadline=1e18)


@pytest.mark.parametrize("value", [
    "-1", "+5", "1,2", "0x10", "1 2", "", "\u0661\u0662", "9" * 40, "1.0"])
def test_malformed_content_length_rejected(value):
    with pytest.raises(HttpFramingError):
        inspect_framing(_headers(("Content-Length", value)))


def test_transfer_encoding_always_rejected():
    for pairs in (
        [("Transfer-Encoding", "chunked")],
        [("Transfer-Encoding", "gzip, chunked")],
        [("Transfer-Encoding", "identity")],
        [("Transfer-Encoding", "chunked"), ("Transfer-Encoding", "chunked")],
        [("Transfer-Encoding", "chunked"), ("Content-Length", "5")],
    ):
        with pytest.raises(HttpFramingError):
            inspect_framing(_headers(*pairs))


def test_unambiguous_framing_accepted():
    assert inspect_framing(_headers()).content_length is None
    assert inspect_framing(_headers(("Content-Length", " 12 "))).content_length == 12
    assert inspect_framing({"content-length": "3"}).content_length == 3


@pytest.mark.parametrize("host", [
    "localhost:8080", "LOCALHOST:8080", "127.0.0.1:8080",
    "127.5.5.5:8080", "[::1]:8080"])
def test_loopback_hosts_accepted(host):
    validate_host_authority(_headers(("Host", host)), 8080)


@pytest.mark.parametrize("host", [
    "evil.example:8080", "evil.example", "localhost:9999", "localhost",
    "127.0.0.1:8080@evil.example", "user@127.0.0.1:8080",
    "localhost.evil.example:8080", "127.0.0.1:80a", "127.0.0.1:",
    "::1:8080", "[::1", "[::1]x:8080", "0.0.0.0:8080", "10.0.0.1:8080",
    "localhost:8080, evil.example", "[::ffff:127.0.0.1]:8080",
    "localhost:8080/x", "", "localhost:\u0668\u0660"])
def test_hostile_hosts_rejected(host):
    with pytest.raises(HttpFramingError):
        validate_host_authority(_headers(("Host", host)), 8080)


def test_duplicate_and_missing_host():
    with pytest.raises(HttpFramingError):
        validate_host_authority(
            _headers(("Host", "localhost:8080"), ("Host", "evil.example")), 8080)
    with pytest.raises(HttpFramingError):
        validate_host_authority(_headers(), 8080, "HTTP/1.1")
    validate_host_authority(_headers(), 8080, "HTTP/1.0")  # compat


def test_default_port_only_for_port_80():
    validate_host_authority(_headers(("Host", "localhost")), 80)


# ------------------------------------------------------------ real listener

class _Upstream(BaseHTTPRequestHandler):
    hits = []

    def _ok(self):
        type(self).hits.append((self.command, self.path))
        body = b'{"object":"list","data":[]}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = _ok
    do_POST = _ok

    def log_message(self, *args):
        pass


@pytest.fixture()
def gateway(monkeypatch):
    from tests.integration.gateway.test_gateway_integration_phase25 import (
        GatewayFixture, _base_config, _controllers_for,
    )
    from verify._harness import pin_loopback_env

    monkeypatch.setenv("LOCUS_API_KEY", "test-route-key")
    _Upstream.hits.clear()
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), _Upstream)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    url = "http://127.0.0.1:%d" % upstream.server_port
    config = _base_config(
        url, request_header_timeout=3, request_body_timeout=3,
        log_enabled=False)
    with pin_loopback_env():
        fixture = GatewayFixture(
            config,
            controllers=_controllers_for(config, {config.provider_id: url}),
        ).start()
        try:
            yield fixture.port
        finally:
            fixture.stop()
            upstream.shutdown()
            upstream.server_close()


def _exchange(port, payload: bytes, read_for=1.5) -> bytes:
    sock = socket.create_connection(("127.0.0.1", port), timeout=3)
    try:
        sock.sendall(payload.replace(b"{PORT}", str(port).encode()))
        sock.settimeout(read_for)
        data = b""
        while True:
            try:
                chunk = sock.recv(65536)
            except (socket.timeout, TimeoutError):
                break
            if not chunk:
                break
            data += chunk
        return data
    finally:
        sock.close()


def _status_lines(raw: bytes):
    return [line for line in raw.split(b"\r\n") if line.startswith(b"HTTP/1.")]


SECOND = (b"GET /v1/models HTTP/1.1\r\nHost: 127.0.0.1:{PORT}\r\n"
          b"X-Locus-Local-Client: envelope-test\r\n\r\n")
BODY = b'{"model":"m","messages":[{"role":"user","content":"hi"}]}'


def test_deceptive_host_rejected_before_dispatch(gateway):
    for host in (b"evil.example", b"evil.example:%d" % gateway,
                 b"127.0.0.1:%d@evil.example" % gateway, b"localhost:1"):
        raw = _exchange(gateway, b"GET /v1/models HTTP/1.1\r\nHost: " + host
                        + b"\r\n\r\n")
        assert _status_lines(raw)[0].split()[1] in (b"400", b"421"), raw
    assert _Upstream.hits == []


def test_duplicate_host_rejected(gateway):
    raw = _exchange(gateway, b"GET /v1/models HTTP/1.1\r\n"
                    b"Host: 127.0.0.1:{PORT}\r\nHost: evil.example\r\n\r\n")
    assert b" 400 " in _status_lines(raw)[0] and _Upstream.hits == []


def test_hostile_host_blocks_control_plane_too(gateway):
    raw = _exchange(gateway, b"POST /__fi_gateway_reload HTTP/1.1\r\n"
                    b"Host: attacker.example\r\nContent-Length: 0\r\n\r\n")
    assert _status_lines(raw)[0].split()[1] == b"421"


def test_legit_loopback_clients_and_http10(gateway):
    for host in (b"127.0.0.1:{PORT}", b"localhost:{PORT}"):
        raw = _exchange(gateway, b"GET /v1/models HTTP/1.1\r\nHost: " + host
                        + b"\r\nX-Locus-Local-Client: envelope-test\r\n"
                        b"Connection: close\r\n\r\n")
        assert b" 200 " in _status_lines(raw)[0], raw
    raw = _exchange(gateway, b"GET /v1/models HTTP/1.0\r\nX-Locus-Local-Client: envelope-test\r\n\r\n")
    assert b" 200 " in _status_lines(raw)[0], raw


def _post(extra: bytes, body: bytes = BODY) -> bytes:
    return (b"POST /v1/chat/completions HTTP/1.1\r\n"
            b"Host: 127.0.0.1:{PORT}\r\nContent-Type: application/json\r\n"
            b"X-Locus-Local-Client: envelope-test\r\n"
            + extra + b"\r\n" + body)


@pytest.mark.parametrize("extra", [
    b"Content-Length: 0\r\nContent-Length: %d\r\n" % len(BODY),
    b"Content-Length: %d\r\nContent-Length: %d\r\n" % (len(BODY), len(BODY)),
    b"Transfer-Encoding: chunked\r\nContent-Length: %d\r\n" % len(BODY),
    b"Transfer-Encoding: chunked\r\n",
    b"Transfer-Encoding: identity\r\nContent-Length: %d\r\n" % len(BODY),
    b"Content-Length: 1, 2\r\n",
    b"Content-Length: +%d\r\n" % len(BODY),
])
def test_ambiguous_framing_cannot_smuggle_second_request(gateway, extra):
    """Rejected first request + pipelined second: exactly one response."""
    raw = _exchange(gateway, _post(extra) + SECOND)
    statuses = _status_lines(raw)
    assert len(statuses) == 1, raw
    assert statuses[0].split()[1] == b"400", raw
    assert b"Connection: close" in raw
    assert _Upstream.hits == []


def test_valid_get_response_closes_connection_no_residual_execution(gateway):
    """Existing design: proxied responses close the socket, so a pipelined
    second request is never executed from residual bytes either."""
    raw = _exchange(gateway, SECOND + SECOND)
    assert len(_status_lines(raw)) == 1, raw


def test_duplicate_length_on_control_plane_closes_connection(gateway):
    raw = _exchange(gateway, b"POST /__fi_gateway_reload HTTP/1.1\r\n"
                    b"Host: 127.0.0.1:{PORT}\r\nContent-Length: 0\r\n"
                    b"Content-Length: 17\r\n\r\n" + b"x" * 17 + SECOND)
    statuses = _status_lines(raw)
    assert len(statuses) == 1 and statuses[0].split()[1] == b"400", raw


def test_truncated_body_closes_without_dispatch(gateway):
    raw = _exchange(gateway, _post(b"Content-Length: %d\r\n" % (len(BODY) + 50)),
                    read_for=4.5)
    assert _Upstream.hits == []
    assert not _status_lines(raw) or b" 408 " in _status_lines(raw)[0]


def test_valid_post_still_reaches_upstream(gateway):
    raw = _exchange(gateway, _post(b"Content-Length: %d\r\nConnection: close\r\n"
                                   % len(BODY)))
    assert _Upstream.hits and _Upstream.hits[0][0] == "POST", raw
