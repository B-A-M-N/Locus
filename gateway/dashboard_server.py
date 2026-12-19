"""Bounded HTTP transport and lifecycle for the local dashboard."""
from __future__ import annotations

import json
import socket
import threading
from http.server import ThreadingHTTPServer


class BoundedDashboardServer(ThreadingHTTPServer):
    """Bound connection and SSE concurrency for dashboard requests."""

    daemon_threads = True

    def __init__(
        self,
        server_address,
        handler_class,
        *,
        max_connections: int = 64,
        max_sse_connections: int = 16,
        header_timeout: float = 10.0,
        body_timeout: float = 15.0,
    ) -> None:
        if ":" in str(server_address[0]):
            self.address_family = socket.AF_INET6
        self._max_connections = max(4, int(max_connections))
        self._max_sse_connections = max(2, int(max_sse_connections))
        self._header_timeout = max(0.5, float(header_timeout))
        self._body_timeout = max(0.5, float(body_timeout))
        self._connection_slots = threading.BoundedSemaphore(self._max_connections)
        self._sse_slots = threading.BoundedSemaphore(self._max_sse_connections)
        self._stopping = threading.Event()
        self._active_connections = 0
        self._active_sse = 0
        self._lock = threading.Lock()
        super().__init__(server_address, handler_class)

    @property
    def active_connections(self) -> int:
        with self._lock:
            return self._active_connections

    @property
    def active_sse(self) -> int:
        with self._lock:
            return self._active_sse

    def acquire_sse_slot(self) -> bool:
        """Try to acquire an SSE slot; returns False if saturated."""
        if not self._sse_slots.acquire(blocking=False):
            return False
        with self._lock:
            self._active_sse += 1
        return True

    def release_sse_slot(self) -> None:
        """Release an acquired SSE slot."""
        with self._lock:
            if self._active_sse <= 0:
                return
            self._active_sse -= 1
        try:
            self._sse_slots.release()
        except ValueError:
            pass

    def process_request(self, request, client_address) -> None:
        """Acquire a bounded slot before launching a handler thread."""
        if self._stopping.is_set():
            request.close()
            return
        acquired = self._connection_slots.acquire(timeout=0.25)
        if not acquired:
            try:
                request.settimeout(1.0)
                body = json.dumps({
                    "error": {
                        "code": "dashboard_saturated",
                        "message": "Dashboard connection limit reached.",
                        "status": 503,
                    }
                }).encode("utf-8")
                header = (
                    b"HTTP/1.1 503 Service Unavailable\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Content-Length: " + str(len(body)).encode() + b"\r\n"
                    b"Connection: close\r\n\r\n"
                )
                request.sendall(header + body)
            except Exception:
                pass
            finally:
                request.close()
            return

        with self._lock:
            self._active_connections += 1

        def _runner():
            try:
                self.process_request_thread(request, client_address)
            finally:
                with self._lock:
                    self._active_connections -= 1
                try:
                    self._connection_slots.release()
                except ValueError:
                    pass

        thread = threading.Thread(target=_runner, daemon=True)
        thread.start()

    def server_close(self) -> None:
        self._stopping.set()
        super().server_close()


DashboardServer = BoundedDashboardServer

__all__ = ["BoundedDashboardServer", "DashboardServer"]
