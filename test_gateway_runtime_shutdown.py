"""Shutdown transaction: stop accepting, bounded drain, close ledger."""

import threading
import time
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler

from gateway.accounting.ledger import SqliteSpendLedger
from gateway.runtime.server import (
    BoundedThreadingHTTPServer,
    shutdown_runtime,
)


class _SlowHandler(BaseHTTPRequestHandler):
    hold = threading.Event()
    started = threading.Event()

    def log_message(self, *args):
        pass

    def do_GET(self):
        type(self).started.set()
        type(self).hold.wait(10.0)
        body = b"ok"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


def _serve(server):
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.02},
        daemon=True)
    thread.start()
    return thread


def _get(port):
    with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/", timeout=10) as response:
        return response.status, response.read()


class ShutdownTests(unittest.TestCase):
    def setUp(self):
        _SlowHandler.hold = threading.Event()
        _SlowHandler.started = threading.Event()

    def _server(self):
        server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), _SlowHandler, max_workers=2,
            header_timeout=5.0)
        _serve(server)
        return server

    def test_shutdown_drains_inflight_then_closes_ledger(self):
        server = self._server()
        port = server.server_address[1]
        ledger = SqliteSpendLedger(":memory:")
        outcome = {}

        def client():
            try:
                outcome["result"] = _get(port)
            except Exception as exc:  # noqa: BLE001 -- recorded, asserted
                outcome["error"] = exc

        worker = threading.Thread(target=client, daemon=True)
        worker.start()
        self.assertTrue(_SlowHandler.started.wait(5.0))
        self.assertEqual(server.active_requests, 1)
        # Release mid-shutdown: the drain must wait out the admitted
        # request (not return early) and only then close the ledger.
        releaser = threading.Timer(0.3, _SlowHandler.hold.set)
        releaser.start()
        started_waiting = time.monotonic()
        try:
            self.assertTrue(
                shutdown_runtime(server, timeout=10.0, ledger=ledger))
        finally:
            releaser.cancel()
        self.assertGreaterEqual(time.monotonic() - started_waiting, 0.3)
        worker.join(5.0)
        self.assertEqual(outcome.get("result"), (200, b"ok"))
        with self.assertRaises(RuntimeError):
            ledger.attempt_state("anything")
        self.assertEqual(server.active_requests, 0)

    def test_shutdown_timeout_still_closes_ledger(self):
        server = self._server()
        port = server.server_address[1]
        ledger = SqliteSpendLedger(":memory:")
        worker = threading.Thread(
            target=_get, args=(port,), daemon=True)
        worker.start()
        self.assertTrue(_SlowHandler.started.wait(5.0))
        try:
            # The handler never releases: the bounded wait expires, the
            # socket still closes, and the ledger still closes -- a stuck
            # request cannot leak the database handle.
            self.assertFalse(
                shutdown_runtime(server, timeout=0.3, ledger=ledger))
            with self.assertRaises(RuntimeError):
                ledger.attempt_state("anything")
        finally:
            _SlowHandler.hold.set()
            worker.join(5.0)

    def test_shutdown_without_ledger(self):
        server = self._server()
        self.assertTrue(shutdown_runtime(server, timeout=2.0))


if __name__ == "__main__":
    unittest.main()
