"""gateway.runtime.server — bounded HTTP server.

Owner of socket binding and worker topology (restart-required settings).
"""

from __future__ import annotations

from http.server import ThreadingHTTPServer


class BoundedThreadingHTTPServer(ThreadingHTTPServer):
    """Cap request workers before parsing headers or reading request bodies."""

    daemon_threads = True

    def __init__(self, server_address, handler_class, *, max_workers: int,
                 header_timeout: float = 15.0):
        self._worker_slots = __import__("threading").BoundedSemaphore(
            max(1, int(max_workers)))
        self._header_timeout = max(0.1, float(header_timeout))
        super().__init__(server_address, handler_class)

    def process_request(self, request, client_address):
        if not self._worker_slots.acquire(blocking=False):
            request.close()
            return
        try:
            request.settimeout(self._header_timeout)
            super().process_request(request, client_address)
        except Exception:
            self._worker_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._worker_slots.release()
