"""Direct HTTP connection reuse with bounded, isolated pool state."""

from __future__ import annotations

import http.client
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request

from gateway.transport import classify_transport_failure


class _DirectHTTPConnectionPool:
    """Small process-local pool for explicitly opted-in direct connections.

    Only idle, fully consumed HTTP/1.1 responses are retained. Connections are
    keyed by origin, never by credentials or request headers. Partial reads,
    redirects, close-signaled responses, and transport errors discard the
    connection. No proxy discovery or redirect handler is involved.
    """

    def __init__(
        self,
        *,
        max_idle_per_origin: int = 4,
        max_total_idle: int = 64,
        idle_ttl_seconds: float = 30.0,
    ):
        self.max_idle_per_origin = max_idle_per_origin
        self.max_total_idle = max_total_idle
        self.idle_ttl_seconds = idle_ttl_seconds
        self._lock = threading.Lock()
        self._idle = {}
        self.connections_created = 0
        self.connections_reused = 0

    @staticmethod
    def _key(parsed, isolation_scope=()):
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        return (
            parsed.scheme.lower(),
            parsed.hostname.lower(),
            port,
            *(str(part) for part in isolation_scope),
        )

    @staticmethod
    def _new_connection(key, timeout):
        scheme, host, port = key[:3]
        if scheme == "https":
            return _ReusableHTTPSConnection(
                host, port, timeout=timeout, context=ssl.create_default_context()
            )
        return _ReusableHTTPConnection(host, port, timeout=timeout)

    def _purge_locked(self, now):
        for key, items in list(self._idle.items()):
            retained = []
            for created_at, conn in items:
                if now - created_at <= self.idle_ttl_seconds and conn.sock is not None:
                    retained.append((created_at, conn))
                else:
                    conn.close()
            if retained:
                self._idle[key] = retained
            else:
                self._idle.pop(key, None)

    def acquire(self, key, timeout):
        now = time.monotonic()
        with self._lock:
            self._purge_locked(now)
            items = self._idle.get(key)
            if items:
                _created_at, conn = items.pop()
                if not items:
                    self._idle.pop(key, None)
                self.connections_reused += 1
                conn.timeout = timeout
                if conn.sock is not None:
                    conn.sock.settimeout(timeout)
                return conn
            self.connections_created += 1
        return self._new_connection(key, timeout)

    def discard(self, conn, response=None):
        if response is not None:
            try:
                response.close()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass

    def release(self, key, conn, response):
        reusable = (
            response is not None
            and response.isclosed()
            and not bool(response.will_close)
            and conn.sock is not None
        )
        if not reusable:
            self.discard(conn, response)
            return
        now = time.monotonic()
        with self._lock:
            self._purge_locked(now)
            items = self._idle.setdefault(key, [])
            if len(items) >= self.max_idle_per_origin:
                _old_time, old = items.pop(0)
                old.close()
            total = sum(len(value) for value in self._idle.values())
            if total >= self.max_total_idle:
                oldest_key = None
                oldest_idx = None
                oldest_time = float("inf")
                for candidate_key, values in self._idle.items():
                    for index, (created_at, _candidate) in enumerate(values):
                        if created_at < oldest_time:
                            oldest_key, oldest_idx, oldest_time = (
                                candidate_key,
                                index,
                                created_at,
                            )
                if oldest_key is not None:
                    _old_time, old = self._idle[oldest_key].pop(oldest_idx)
                    old.close()
                    if not self._idle[oldest_key]:
                        self._idle.pop(oldest_key, None)
                    # The selected list may have been this origin's `items`.
                    items = self._idle.setdefault(key, [])
            items.append((now, conn))

    def request(self, request, timeout, *, isolation_scope=()):
        parsed = urllib.request.urlsplit(request.url)
        key = self._key(parsed, isolation_scope)
        conn = self.acquire(key, timeout)
        try:
            fresh = conn.sock is None
        except Exception:
            fresh = False
        # Fresh socket: the TLS handshake has not completed, so a
        # connection-level failure here is handshake-phase. A pooled
        # socket already completed its handshake on an earlier
        # request, so the same failure is response-header-phase.
        reused = not fresh
        response = None
        try:
            path = parsed.path or "/"
            if parsed.query:
                path += "?" + parsed.query
            headers = {
                str(name): str(value)
                for name, value in (request.headers or {}).items()
                if str(name).lower() not in {"connection", "proxy-connection"}
            }
            # HTTP/1.1 is persistent by default. Explicit keep-alive makes the
            # opt-in easy to inspect in packet captures and local benchmarks.
            headers["Connection"] = "keep-alive"
            conn.request(
                request.method,
                path,
                body=request.body if request.body else None,
                headers=headers,
            )
            response = conn.getresponse()
            headers_map = {
                str(name).lower(): str(value) for name, value in response.getheaders()
            }
            status = int(response.status)
            if 300 <= status < 400:
                # Redirects are never followed, and the connection is
                # discarded to match the existing refusal path exactly.
                self.discard(conn, response)
                headers_map.pop("location", None)
                headers_map.pop("content-length", None)
                headers_map.pop("transfer-encoding", None)
                return status, headers_map, b"", None, None
            if status >= 400:
                body = response.read(65_536)
                self.release(key, conn, response)
                return status, headers_map, body, None, None
            stream = _PooledHTTPResponse(self, key, conn, response, reused=reused)
            return status, headers_map, b"", stream, stream
        except (OSError, http.client.HTTPException) as exc:
            self.discard(conn, response)
            # Bounded phase diagnostic (content-free, no secrets);
            # retry semantics unchanged below.
            try:
                phase = "response_headers" if reused else "connect_tls"
                diagnostic = classify_transport_failure(exc, phase=phase, reused=reused)
                exc._gw_transport_diagnostic = diagnostic
            except Exception:
                diagnostic = None
            # Keep urllib's existing conservative transport classification:
            # refusal/unreachable may prove no dispatch; resets, TLS errors,
            # and all other errors remain outcome-uncertain.
            wrapper = urllib.error.URLError(exc)
            if diagnostic is not None:
                try:
                    wrapper._gw_transport_diagnostic = diagnostic
                except Exception:
                    pass
            raise wrapper from exc
        except BaseException:
            self.discard(conn, response)
            raise


class _PooledHTTPResponse:
    """Read/close facade that returns only clean EOF responses to the pool."""

    def __init__(self, pool, key, conn, response, *, reused=True):
        self._pool = pool
        self._key = key
        self._conn = conn
        self._response = response
        self._finished = False
        try:
            self._reused = bool(reused)
        except Exception:
            self._reused = True

    def read(self, amount=None):
        if self._finished:
            return b""
        try:
            data = self._response.read(amount)
        except BaseException as exc:
            self._finish(reuse=False)
            try:
                from gateway.transport import classify_transport_failure

                exc._gw_transport_diagnostic = classify_transport_failure(
                    exc, phase="mid_body", reused=self._reused
                )
            except Exception:
                pass
            raise
        if not data:
            self._finish(reuse=True)
        return data

    def close(self):
        # close() before EOF is cancellation/truncation: never drain an
        # untrusted or potentially stalled response just to retain a socket.
        self._finish(reuse=bool(self._response.isclosed()))

    def _finish(self, *, reuse):
        if self._finished:
            return
        self._finished = True
        if reuse:
            self._pool.release(self._key, self._conn, self._response)
        else:
            self._pool.discard(self._conn, self._response)

    def __getattr__(self, name):
        return getattr(self._response, name)


_DIRECT_CONNECTION_POOL = _DirectHTTPConnectionPool()


def _enable_low_latency_tcp(sock):
    """Avoid delayed-ACK stalls for sequential HTTP/1.1 keep-alive requests."""
    if sock is None or sock.family not in (socket.AF_INET, socket.AF_INET6):
        return
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass


class _ReusableHTTPConnection(http.client.HTTPConnection):
    def connect(self):
        super().connect()
        _enable_low_latency_tcp(self.sock)


class _ReusableHTTPSConnection(http.client.HTTPSConnection):
    def connect(self):
        super().connect()
        _enable_low_latency_tcp(self.sock)
