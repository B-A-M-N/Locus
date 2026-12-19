"""P1: bounded TLS phase diagnostics — handshake vs headers vs mid-body.

Content-free: diagnostics carry only phase/category/reused tokens.
Never exception text, URLs, headers, or credentials.
"""

from __future__ import annotations

import http.client
import socket
import ssl
import unittest
import urllib.error

from gateway.providers.base import (
    _DirectHTTPConnectionPool,
    _PooledHTTPResponse,
)
from gateway.transport import (
    OutcomeEvidence,
    classify_transport_failure,
    classify_url_error_reason,
    transport_diagnostic_suffix,
)
from gateway.providers.transport_policy import _TimedHTTPConnection


def _ssl_error(message: str) -> ssl.SSLError:
    return ssl.SSLError(message)


class ClassifyTests(unittest.TestCase):
    def test_tls_markers_without_secret_echo(self):
        for message in ("SSLV3_ALERT_BAD_RECORD_MAC",
                        "EOF occurred in violation of protocol",
                        "unexpected EOF"):
            diagnostic = classify_transport_failure(
                _ssl_error(message), phase="mid_body", reused=True)
            self.assertEqual(diagnostic["category"], "tls")
            self.assertEqual(diagnostic["phase"], "mid_body")
            self.assertTrue(diagnostic["reused"])
            self.assertNotIn(message, repr(diagnostic))
            self.assertEqual(set(diagnostic), {"phase", "category", "reused"})

    def test_other_categories(self):
        self.assertEqual(
            classify_transport_failure(
                socket.gaierror("nope"), phase="connect_tls")["category"],
            "dns")
        self.assertEqual(
            classify_transport_failure(
                ConnectionRefusedError("no"), phase="connect_tls")["category"],
            "refused")
        self.assertEqual(
            classify_transport_failure(
                socket.timeout("timed out"), phase="mid_body")["category"],
            "timeout")
        self.assertEqual(
            classify_transport_failure(
                ConnectionResetError("reset by peer"),
                phase="mid_body")["category"],
            "transport_reset")
        self.assertEqual(
            classify_transport_failure(
                http.client.BadStatusLine("x"),
                phase="response_headers")["category"],
            "http_protocol")

    def test_unknown_phase_never_guessed(self):
        diagnostic = classify_transport_failure(
            ValueError("weird"), phase="bogus")
        self.assertEqual(diagnostic["phase"], "unknown")
        self.assertEqual(diagnostic["category"], "unknown")

    def test_suffix_empty_without_diagnostic(self):
        self.assertEqual(transport_diagnostic_suffix(ValueError("x")), "")

    def test_request_write_reset_is_marked_and_stays_unknown(self):
        class ResetSocket:
            def sendall(self, _data):
                raise ConnectionResetError("reset during request write")

            def close(self):
                pass

        timings = {}
        connection = _TimedHTTPConnection(
            "upstream.invalid", transport_timings=timings)
        connection.sock = ResetSocket()
        with self.assertRaises(ConnectionResetError) as caught:
            connection.send(b"partial HTTP request")

        self.assertEqual(timings.get("failure_phase"), "request_write")
        self.assertIs(classify_url_error_reason(caught.exception),
                      OutcomeEvidence.UNKNOWN)
        diagnostic = classify_transport_failure(
            caught.exception, phase=timings["failure_phase"], reused=False)
        self.assertEqual(diagnostic, {
            "phase": "request_write",
            "category": "transport_reset",
            "reused": False,
        })


class FakeConn:
    def __init__(self, sock, *, fail=None):
        self.sock = sock
        self.timeout = None
        self._fail = fail
        self.closed = False

    def request(self, *args, **kwargs):
        if self._fail is not None:
            raise self._fail

    def getresponse(self):  # pragma: no cover - failure path only
        raise AssertionError("no response in failure test")

    def close(self):
        self.closed = True


class FakeRequest:
    url = "https://upstream.example/v1/responses"
    method = "POST"
    headers = {}
    body = b"{}"


class PoolPhaseTests(unittest.TestCase):
    def _pool_with(self, conn):
        pool = _DirectHTTPConnectionPool()
        pool.acquire = lambda key, timeout: conn  # type: ignore[method-assign]
        return pool

    def test_uninstrumented_fresh_socket_failure_has_unknown_phase(self):
        conn = FakeConn(None, fail=_ssl_error("SSLV3_ALERT_BAD_RECORD_MAC"))
        pool = self._pool_with(conn)
        with self.assertRaises(urllib.error.URLError) as caught:
            pool.request(FakeRequest(), timeout=5)
        diagnostic = getattr(
            caught.exception, "_gw_transport_diagnostic", None)
        self.assertIsNotNone(diagnostic)
        self.assertEqual(diagnostic["phase"], "unknown")
        self.assertEqual(diagnostic["category"], "tls")
        self.assertFalse(diagnostic["reused"])

    def test_uninstrumented_reused_socket_failure_has_unknown_phase(self):
        conn = FakeConn(object(), fail=_ssl_error("unexpected EOF"))
        pool = self._pool_with(conn)
        with self.assertRaises(urllib.error.URLError) as caught:
            pool.request(FakeRequest(), timeout=5)
        diagnostic = getattr(
            caught.exception, "_gw_transport_diagnostic", None)
        self.assertIsNotNone(diagnostic)
        self.assertEqual(diagnostic["phase"], "unknown")
        self.assertEqual(diagnostic["category"], "tls")
        self.assertTrue(diagnostic["reused"])

    def test_mid_body_read_carries_phase_and_suffix(self):
        class FailingResponse:
            def read(self, amount=None):
                raise _ssl_error("EOF occurred in violation of protocol")

        stream = _PooledHTTPResponse(
            _DirectHTTPConnectionPool(), ("https", "x", 443),
            FakeConn(object()), FailingResponse(), reused=True)
        with self.assertRaises(ssl.SSLError) as caught:
            stream.read(16)
        diagnostic = getattr(caught.exception, "_gw_transport_diagnostic", None)
        self.assertIsNotNone(diagnostic)
        self.assertEqual(diagnostic["phase"], "mid_body")
        self.assertEqual(diagnostic["category"], "tls")
        suffix = transport_diagnostic_suffix(caught.exception)
        self.assertIn("phase=mid_body", suffix)
        self.assertIn("category=tls", suffix)
        self.assertIn("reused=true", suffix)


if __name__ == "__main__":
    unittest.main()
