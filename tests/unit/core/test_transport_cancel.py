"""Track C: upstream read cancellation, timeout, and truncation boundaries.

Adversarial tests for ``gateway/transport_reader.py`` (``_iter_read``):

* cancel-midframe: a downstream disconnect observed while no upstream
  data is ready raises ``DownstreamClientDisconnected`` promptly instead
  of parking the worker on a stalled upstream;
* socket timeouts while the downstream is gone are attributed to the
  disconnect, not to the upstream;
* phase timeouts surface as ``TimeoutError`` (never silent EOF) when the
  downstream is still present;
* an overall deadline already exceeded fails fast;
* a truncated body (``IncompleteRead``) yields its partial bytes first so
  the truncation is observable, then raises instead of masking the cut
  as a clean EOF.
"""

from __future__ import annotations

import http.client
import socket
import time
import unittest
from types import SimpleNamespace


def _resp(read1, sock):
    return SimpleNamespace(
        fp=SimpleNamespace(raw=SimpleNamespace(_sock=sock)),
        read1=read1,
    )


class CancelMidframeTest(unittest.TestCase):
    def test_disconnect_while_awaiting_upstream_raises_promptly(self):
        from gateway.transport_reader import DownstreamClientDisconnected
        rsock, wsock = socket.socketpair()
        self.addCleanup(rsock.close)
        self.addCleanup(wsock.close)

        def _never_called(n):
            raise AssertionError("must not read while downstream is gone")

        resp = _resp(_never_called, rsock)
        from gateway.transport import _iter_read
        started = time.monotonic()
        with self.assertRaises(DownstreamClientDisconnected):
            list(_iter_read(resp, disconnect_check=lambda: True))
        self.assertLess(time.monotonic() - started, 5.0)

    def test_socket_timeout_with_gone_downstream_is_disconnect(self):
        from gateway.transport_reader import DownstreamClientDisconnected
        rsock, wsock = socket.socketpair()
        self.addCleanup(rsock.close)
        self.addCleanup(wsock.close)

        def _timeout(n):
            raise socket.timeout("timed out")

        resp = _resp(_timeout, rsock)
        from gateway.transport import _iter_read
        with self.assertRaises(DownstreamClientDisconnected):
            list(_iter_read(
                resp, disconnect_check=lambda: True,
                first_byte_timeout=5.0))

    def test_read_idle_timeout_without_disconnect_is_timeout_error(self):
        rsock, wsock = socket.socketpair()
        self.addCleanup(rsock.close)
        self.addCleanup(wsock.close)

        def _timeout(n):
            raise socket.timeout("timed out")

        resp = _resp(_timeout, rsock)
        from gateway.transport import _iter_read
        started = time.monotonic()
        with self.assertRaises(TimeoutError):
            list(_iter_read(
                resp, disconnect_check=lambda: False,
                first_byte_timeout=0.3))
        # The phase bound (0.3s), not the socket's own clock, owns this.
        self.assertLess(time.monotonic() - started, 5.0)

    def test_expired_overall_deadline_fails_fast(self):
        rsock, wsock = socket.socketpair()
        self.addCleanup(rsock.close)
        self.addCleanup(wsock.close)

        def _blocked(n):
            raise AssertionError("expired deadline must not read")

        resp = _resp(_blocked, rsock)
        from gateway.transport import _iter_read
        with self.assertRaises(TimeoutError):
            list(_iter_read(resp, deadline=time.monotonic() - 1.0))

    def test_incomplete_read_yields_partial_then_raises(self):
        rsock, wsock = socket.socketpair()
        self.addCleanup(rsock.close)
        self.addCleanup(wsock.close)

        def _cut(n):
            raise http.client.IncompleteRead(
                partial=b"abc", expected=10)

        resp = _resp(_cut, rsock)
        from gateway.transport import _iter_read
        seen = []
        with self.assertRaises(http.client.IncompleteRead):
            for chunk in _iter_read(resp):
                seen.append(chunk)
        # The partial bytes are observable (a cut is never a clean EOF
        # with the evidence silently dropped).
        self.assertEqual(b"".join(seen), b"abc")

    def test_clean_eof_ends_without_error(self):
        rsock, wsock = socket.socketpair()
        self.addCleanup(rsock.close)
        self.addCleanup(wsock.close)
        resp = _resp(lambda n: b"", rsock)
        from gateway.transport import _iter_read
        self.assertEqual(list(_iter_read(resp)), [])


if __name__ == "__main__":
    unittest.main()
