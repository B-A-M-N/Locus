"""Isolated outbound transport policy and reusable connection pool."""
from __future__ import annotations

import http.client
import ipaddress
import os
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import urlsplit

from gateway.transport import classify_transport_failure

# ---------------------------------------------------------------------------
# Transport policy (the adapter owns its own transport, not build_opener())
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TransportPolicy:
    """Per-adapter outbound transport policy.

    ``use_environment_proxies=False`` builds the opener with an explicit empty
    ProxyHandler, so inherited proxy/TLS behaviour from the environment can
    never silently route upstream traffic. ``follow_redirects=False`` refuses
    redirects: credentials must not cross a route boundary via a 30x.
    """

    follow_redirects: bool = False
    use_environment_proxies: bool = False
    allow_http: bool = False


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse upstream redirects; they must not carry credentials onward."""

    def redirect_request(self, req, fp, code, msg, hdrs, newurl):  # noqa: D401
        return None


def build_isolated_opener() -> urllib.request.OpenerDirector:
    """Build a fresh opener with no inherited proxies and no redirects."""
    return urllib.request.build_opener(
        urllib.request.ProxyHandler({}), NoRedirectHandler()
    )


@dataclass(frozen=True)
class TransportPolicySnapshot:
    """Immutable generation-owned transport policy (P1-02).

    Frozen at generation build / request pin time so unrelated
    environment changes cannot silently alter transport policy for
    in-flight requests. Plaintext remains independently opt-in. Connection
    reuse is an off-by-default performance experiment and does not relax
    TLS, proxy, redirect, or credential checks.
    """

    allow_loopback_plaintext: bool = False
    allow_insecure_upstream_auth: bool = False
    allow_upstream_connection_reuse: bool = False


def snapshot_transport_policy_from_env() -> "TransportPolicySnapshot":
    """Freeze the effective transport policy from the environment."""
    try:
        loop = os.environ.get("FI_GW_ALLOW_LOOPBACK_HTTP", "0") == "1"
    except Exception:
        loop = False
    try:
        insecure = os.environ.get(
            "FI_GW_ALLOW_INSECURE_UPSTREAM_AUTH", "0") == "1"
    except Exception:
        insecure = False
    try:
        reuse = os.environ.get("FI_GW_UPSTREAM_CONNECTION_REUSE", "0") == "1"
    except Exception:
        reuse = False
    return TransportPolicySnapshot(
        allow_loopback_plaintext=bool(loop),
        allow_insecure_upstream_auth=bool(insecure),
        allow_upstream_connection_reuse=bool(reuse))


import contextvars as _ctxvars

_pinned_transport_policy: "_ctxvars.ContextVar[Any]" = (
    _ctxvars.ContextVar("fi_gw_pinned_transport", default=None))


def pin_transport_policy(
    snapshot: Any = None,
) -> Any:
    """Pin a transport snapshot for the current request context.

    Returns the token to reset with :func:`unpin_transport_policy`.
    When ``snapshot`` is None the current environment is frozen.
    """
    if snapshot is None:
        snapshot = snapshot_transport_policy_from_env()
    return _pinned_transport_policy.set(snapshot)


def unpin_transport_policy(token: Any) -> None:
    """Release a pin acquired via :func:`pin_transport_policy`."""
    try:
        _pinned_transport_policy.reset(token)
    except Exception:
        pass


def pinned_transport_policy() -> Any:
    """The request-pinned snapshot, or None when unpinned."""
    try:
        return _pinned_transport_policy.get()
    except Exception:
        return None


class _DirectHTTPConnectionPool:
    """Small process-local pool for explicitly opted-in direct connections.

    Only idle, fully consumed HTTP/1.1 responses are retained. Connections are
    keyed by origin, never by credentials or request headers. Partial reads,
    redirects, close-signaled responses, and transport errors discard the
    connection. No proxy discovery or redirect handler is involved.
    """

    def __init__(self, *, max_idle_per_origin: int = 4,
                 max_total_idle: int = 64, idle_ttl_seconds: float = 30.0):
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
        return (parsed.scheme.lower(), parsed.hostname.lower(), port,
                *(str(part) for part in isolation_scope))

    @staticmethod
    def _new_connection(key, timeout):
        scheme, host, port = key[:3]
        if scheme == "https":
            return _ReusableHTTPSConnection(
                host, port, timeout=timeout,
                context=ssl.create_default_context())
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
                            oldest_key, oldest_idx, oldest_time = candidate_key, index, created_at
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
                request.method, path,
                body=request.body if request.body else None,
                headers=headers,
            )
            response = conn.getresponse()
            headers_map = {
                str(name).lower(): str(value)
                for name, value in response.getheaders()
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
            stream = _PooledHTTPResponse(
                self, key, conn, response, reused=reused)
            return status, headers_map, b"", stream, stream
        except (OSError, http.client.HTTPException) as exc:
            self.discard(conn, response)
            # Bounded phase diagnostic (content-free, no secrets);
            # retry semantics unchanged below.
            try:
                phase = "response_headers" if reused else "connect_tls"
                diagnostic = classify_transport_failure(
                    exc, phase=phase, reused=reused)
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
                    exc, phase="mid_body", reused=self._reused)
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


def _connection_reuse_enabled():
    snapshot = pinned_transport_policy()
    if snapshot is not None:
        return bool(getattr(snapshot, "allow_upstream_connection_reuse", False))
    return os.environ.get("FI_GW_UPSTREAM_CONNECTION_REUSE", "0") == "1"


def _is_loopback_host(host: str) -> bool:
    """Whether ``host`` is provably loopback (P1-02 item 5).

    IP literals use :mod:`ipaddress`. The bare ``localhost`` name is
    permitted only when resolution cannot turn it into a non-loopback
    connection: every resolved address must be loopback. A resolution
    failure fails closed (not loopback). ``localhost.evil.com`` style
    suffixes never match.
    """
    normalized = ((host or "").strip().lower().rstrip("."))
    if not normalized:
        return False
    try:
        import ipaddress as _ip

        return _ip.ip_address(normalized).is_loopback
    except ValueError:
        pass
    if normalized != "localhost":
        return False
    try:
        import socket as _socket

        infos = _socket.getaddrinfo(
            "localhost", None, family=_socket.AF_UNSPEC,
            type=_socket.SOCK_STREAM)
    except Exception:
        return False
    if not infos:
        return False
    try:
        import ipaddress as _ip2

        addrs = []
        for info in infos:
            sockaddr = info[4] if len(info) > 4 else ()
            if not sockaddr:
                continue
            addrs.append(str(sockaddr[0]))
        if not addrs:
            return False
        return all(
            _ip2.ip_address(a).is_loopback for a in addrs)
    except Exception:
        return False


def _loopback_plaintext_permitted(
    host: str, *, pinned: Any = None,
) -> bool:
    """Explicit, well-defined loopback-plaintext policy (P1-04 item 3).

    Cleartext to a strict HTTPS-only adapter is permitted only when the
    operator explicitly pins ``FI_GW_ALLOW_LOOPBACK_HTTP=1`` AND the
    destination is provably loopback (see :func:`_is_loopback_host`).
    Anything else refuses pre-dispatch with zero upstream contact.

    The opt-in is generation/request-pinned: an explicitly passed
    ``pinned`` snapshot (or the context-pinned snapshot installed per
    request) wins over a live environment read, so unrelated
    environment changes cannot silently alter permissions for
    in-flight requests. The live environment remains the fallback so
    existing per-case tests without a pin keep working.
    """
    snapshot = pinned
    if snapshot is None:
        snapshot = pinned_transport_policy()
    if snapshot is not None:
        try:
            allowed = bool(
                getattr(snapshot, "allow_loopback_plaintext", False))
        except Exception:
            allowed = False
        if not allowed:
            return False
    else:
        if os.environ.get("FI_GW_ALLOW_LOOPBACK_HTTP", "0") != "1":
            return False
    return _is_loopback_host(host or "")


def _insecure_upstream_auth_permitted(*, pinned: Any = None) -> bool:
    """Whether credential-bearing plaintext is explicitly opted in."""
    snapshot = pinned if pinned is not None else pinned_transport_policy()
    if snapshot is not None:
        try:
            return bool(
                getattr(snapshot, "allow_insecure_upstream_auth", False))
        except Exception:
            return False
    try:
        return os.environ.get(
            "FI_GW_ALLOW_INSECURE_UPSTREAM_AUTH", "0") == "1"
    except Exception:
        return False


