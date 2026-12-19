"""A would-block on the upstream reader is not an end of stream.

The accounted upstream reader replaced http.client's buffered reader so
over-read bytes stay visible to the transport's readiness poll. Its raw
read is a SocketIO, and a SocketIO over a NON-BLOCKING socket returns
``None`` -- not an exception -- when no data is ready. Mapping that None
to ``b""`` ends a live stream mid-flight: the pump classifies a clean
end, the attempt settles as an uncertain upstream outcome, the lease is
released, and the close-with-unread-data resets the provider's
connection under it (the provider then dies with BrokenPipeError).

Captured under load: the gateway had read 1.06 MB of a 32 MiB stream,
the producer had written 3.58 MB and was still writing, and the pump
ended "completed" with no terminal marker.
"""
from __future__ import annotations

import socket
import threading
import time
import unittest

from gateway.transport_accounted_reader import _AccountedUpstreamReader


class _NoneOnceRaw:
    """A raw reader whose first read would-block, then delivers."""

    def __init__(self, chunks):
        self._chunks = list(chunks)
        self.reads = 0

    def read(self, n):
        self.reads += 1
        if self.reads == 1:
            return None          # non-blocking: no data ready NOW
        if self._chunks:
            return self._chunks.pop(0)
        return b""               # real EOF

    @property
    def _sock(self):
        return None


class WouldBlockTests(unittest.TestCase):
    def test_a_would_block_is_not_an_eof(self):
        raw = _NoneOnceRaw([b"first", b"second"])
        reader = _AccountedUpstreamReader(raw)
        self.assertEqual(reader.read1(16), b"first")
        self.assertEqual(reader.read1(16), b"second")
        self.assertEqual(reader.read1(16), b"")

    def test_a_real_eof_still_reads_back_empty(self):
        raw = _NoneOnceRaw([])
        reader = _AccountedUpstreamReader(raw)
        self.assertEqual(reader.read1(16), b"")

    def test_a_paused_upstream_does_not_end_the_stream(self):
        """The live regression: a pause in the upstream is not an EOF."""
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]
        released = threading.Event()

        def peer():
            conn, _ = server.accept()
            try:
                conn.sendall(b"chunk-one-")
                time.sleep(0.6)          # the upstream pauses mid-stream
                conn.sendall(b"chunk-two-")
            finally:
                conn.close()
                released.set()
                server.close()

        worker = threading.Thread(target=peer, daemon=True)
        worker.start()
        try:
            client = socket.create_connection(("127.0.0.1", port), timeout=5)
            # The would-block mode the accounted reader's install window
            # leaves behind when a restore is skipped.
            client.settimeout(0)
            fp = client.makefile("rb")
            reader = _AccountedUpstreamReader(fp.raw)
            try:
                first = reader.read1(4096)
                self.assertEqual(first, b"chunk-one-", first)
                second = reader.read1(4096)
                self.assertEqual(second, b"chunk-two-", second)
                self.assertEqual(reader.read1(4096), b"")
            finally:
                client.close()
            self.assertTrue(released.wait(5))
        finally:
            worker.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
