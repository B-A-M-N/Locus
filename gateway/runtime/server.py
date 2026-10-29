"""gateway.runtime.server — bounded HTTP server and composed shutdown.

Owner of socket binding and worker topology (restart-required settings),
plus the shutdown transaction the cutover calls: stop accepting, give
active requests a bounded drain opportunity, then close sockets and the
durable ledger. Closing the ledger only after the drain means an
old-generation request still holding a reference never loses its
storage mid-flight; after the bounded wait the close proceeds even
undrained so a stuck request cannot leak the database handle -- it
fails loudly on its next ledger access instead of hanging.
"""

from __future__ import annotations

import time
from http.server import ThreadingHTTPServer
from typing import Any


class BoundedThreadingHTTPServer(ThreadingHTTPServer):
    """Cap request workers before parsing headers or reading request bodies."""

    daemon_threads = True

    def __init__(self, server_address, handler_class, *, max_workers: int,
                 header_timeout: float = 15.0):
        import threading
        self._worker_slots = threading.BoundedSemaphore(
            max(1, int(max_workers)))
        self._header_timeout = max(0.1, float(header_timeout))
        self._active_lock = threading.Lock()
        self._active_requests = 0
        super().__init__(server_address, handler_class)

    @property
    def active_requests(self) -> int:
        """Requests currently holding a worker slot (admitted, unfinished)."""
        with self._active_lock:
            return self._active_requests

    def process_request(self, request, client_address):
        if not self._worker_slots.acquire(blocking=False):
            request.close()
            return
        with self._active_lock:
            self._active_requests += 1
        try:
            request.settimeout(self._header_timeout)
            super().process_request(request, client_address)
        except Exception:
            with self._active_lock:
                self._active_requests -= 1
            self._worker_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            with self._active_lock:
                self._active_requests -= 1
            self._worker_slots.release()


def shutdown_runtime(
    server: ThreadingHTTPServer,
    *,
    timeout: float = 30.0,
    ledger: Any = None,
    poll_interval: float = 0.02,
) -> bool:
    """Stop accepting, bounded-drain active requests, close the ledger.

    Must be called from a thread other than the one running
    ``serve_forever`` (that call blocks until the loop observes the
    shutdown flag). Returns True when every admitted request finished
    within ``timeout`` seconds, False on timeout. Either way the
    listening socket is closed and ``ledger.close()`` runs when the
    ledger exposes it, so shutdown never leaks the database handle; a
    still-running request fails loudly on its next ledger access
    instead of hanging on a half-closed store. Ledger-close errors
    propagate -- a shutdown that cannot persist cleanly must be loud.
    """
    deadline = time.monotonic() + max(0.0, float(timeout))
    try:
        server.shutdown()
    finally:
        try:
            server.server_close()
        except Exception:
            pass
    drained = True
    active = getattr(server, "active_requests", 0) or 0
    while active > 0:
        if time.monotonic() >= deadline:
            drained = False
            break
        time.sleep(min(poll_interval, max(0.0, deadline - time.monotonic())))
        active = getattr(server, "active_requests", 0) or 0
    close = getattr(ledger, "close", None)
    if callable(close):
        close()
    return drained
