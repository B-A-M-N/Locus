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
        self.connections_discarded = {}

    def _record_discard_locked(self, reason):
        self.connections_discarded[reason] = (
            self.connections_discarded.get(reason, 0) + 1)

    def stats(self):
        """Return bounded, credential-free pool counters and occupancy."""
        with self._lock:
            return {
                "connections_created": self.connections_created,
                "connections_reused": self.connections_reused,
                "connections_discarded": dict(self.connections_discarded),
                "idle_connections": sum(
                    len(items) for items in self._idle.values()),
                "idle_origins": len(self._idle),
            }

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
    def _new_connection(key, timeout, transport_timings=None):
        scheme, host, port = key[:3]
        if scheme == "https":
            return _ReusableHTTPSConnection(
                host, port, timeout=timeout,
                context=ssl.create_default_context(),
                transport_timings=transport_timings,
            )
        return _ReusableHTTPConnection(
            host, port, timeout=timeout,
            transport_timings=transport_timings)

    def _purge_locked(self, now):
        for key, items in list(self._idle.items()):
            retained = []
            for created_at, conn in items:
                if now - created_at <= self.idle_ttl_seconds and conn.sock is not None:
                    retained.append((created_at, conn))
                else:
                    conn.close()
                    self._record_discard_locked("idle_expired_or_closed")
            if retained:
                self._idle[key] = retained
            else:
                self._idle.pop(key, None)

    def acquire(self, key, timeout, transport_timings=None):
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
                conn._transport_timings = transport_timings
                if transport_timings is not None:
                    transport_timings["connection_reused"] = True
                return conn
            self.connections_created += 1
        if transport_timings is not None:
            transport_timings["connection_reused"] = False
        return self._new_connection(key, timeout, transport_timings)

    def discard(self, conn, response=None, *, reason="discarded"):
        if response is not None:
            try:
                response.close()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass
        with self._lock:
            self._record_discard_locked(reason)

    def release(self, key, conn, response):
        reusable = (
            response is not None
            and response.isclosed()
            and not bool(response.will_close)
            and conn.sock is not None
        )
        if not reusable:
            self.discard(
                conn, response, reason="response_not_reusable")
            return
        now = time.monotonic()
        with self._lock:
            self._purge_locked(now)
            items = self._idle.setdefault(key, [])
            if len(items) >= self.max_idle_per_origin:
                _old_time, old = items.pop(0)
                old.close()
                self._record_discard_locked("origin_idle_limit")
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
                    self._record_discard_locked("global_idle_limit")
                    if not self._idle[oldest_key]:
                        self._idle.pop(oldest_key, None)
                    # The selected list may have been this origin's `items`.
                    items = self._idle.setdefault(key, [])
            items.append((now, conn))

    def request(self, request, timeout, *, isolation_scope=(),
                transport_timings=None):
        parsed = urllib.request.urlsplit(request.url)
        key = self._key(parsed, isolation_scope)
        if transport_timings is None:
            # Preserve subclasses/test doubles that implement the original
            # two-argument pool boundary.
            conn = self.acquire(key, timeout)
        else:
            conn = self.acquire(key, timeout, transport_timings)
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
                self.discard(conn, response, reason="redirect")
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
            self.discard(
                conn, response,
                reason=("reused_transport_error" if reused
                        else "new_transport_error"))
            # Bounded phase diagnostic (content-free, no secrets); dispatch
            # outcome classification uses this phase to prevent unsafe replay.
            try:
                phase = (transport_timings or {}).pop(
                    "failure_phase", None)
                if phase not in {
                        "connect_tls", "request_write", "response_headers",
                        "mid_body"}:
                    phase = "unknown"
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
            self.discard(conn, response, reason="unexpected_error")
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
            self._finish(reuse=False, discard_reason="response_read_error")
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
        self._finish(
            reuse=bool(self._response.isclosed()),
            discard_reason="response_closed_before_eof")

    def _finish(self, *, reuse, discard_reason="response_not_reusable"):
        if self._finished:
            return
        self._finished = True
        if reuse:
            self._pool.release(self._key, self._conn, self._response)
        else:
            self._pool.discard(
                self._conn, self._response, reason=discard_reason)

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


class _TransportTimingMixin:
    """Collect content-free outbound phase durations for one request."""

    def __init__(self, *args, transport_timings=None, **kwargs):
        self._transport_timings = transport_timings
        super().__init__(*args, **kwargs)

    def _add_timing(self, name, started):
        if self._transport_timings is None:
            return
        try:
            elapsed = max(0.0, time.perf_counter() - started) * 1000.0
            self._add_duration(name, elapsed)
        except Exception:
            pass

    def _add_duration(self, name, elapsed):
        if self._transport_timings is None:
            return
        try:
            self._transport_timings[name] = float(
                self._transport_timings.get(name, 0.0) or 0.0) + max(
                    0.0, float(elapsed))
        except Exception:
            pass

    def _mark_failure_phase(self, phase):
        timings = self._transport_timings
        if timings is None:
            return
        try:
            # Consumed only by the exceptional send path; successful timing
            # records keep their existing public shape.
            timings.setdefault("failure_phase", phase)
        except Exception:
            pass

    def connect(self):
        started = time.perf_counter()
        try:
            return super().connect()
        except BaseException:
            self._mark_failure_phase("connect_tls")
            raise
        finally:
            # HTTPConnection.connect performs name resolution and TCP setup;
            # HTTPSConnection.connect also completes TLS. Keep this combined
            # interval explicitly named instead of guessing its sub-phases.
            self._add_timing("connect_setup_ms", started)

    def send(self, data):
        started = time.perf_counter()
        before_connect = float((self._transport_timings or {}).get(
            "connect_setup_ms", 0.0) or 0.0)
        try:
            return super().send(data)
        except BaseException:
            self._mark_failure_phase("request_write")
            raise
        finally:
            elapsed = max(0.0, time.perf_counter() - started) * 1000.0
            after_connect = float((self._transport_timings or {}).get(
                "connect_setup_ms", before_connect) or 0.0)
            # HTTPConnection.send() may lazily establish a socket. Exclude
            # that nested interval so phase values do not double-count.
            self._add_duration(
                "request_write_ms", elapsed - max(
                    0.0, after_connect - before_connect))

    def getresponse(self):
        started = time.perf_counter()
        try:
            return super().getresponse()
        except BaseException:
            self._mark_failure_phase("response_headers")
            raise
        finally:
            self._add_timing("response_headers_wait_ms", started)


class _ReusableHTTPConnection(_TransportTimingMixin,
                              http.client.HTTPConnection):
    def connect(self):
        super().connect()
        _enable_low_latency_tcp(self.sock)


class _ReusableHTTPSConnection(_TransportTimingMixin,
                               http.client.HTTPSConnection):
    def connect(self):
        super().connect()
        _enable_low_latency_tcp(self.sock)
