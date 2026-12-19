"""Generation-pinned transport backend seam and managed Vector IPC client (LOC-R26).

Preserves the existing ``ProviderRequest``, ``Execution``, and ``ExecutionOutcome``
contracts. Python transport remains the production default until Vector is
explicitly qualified and configured.

Invariants:
- ``transport_backend`` is pinned per ``RuntimeGeneration`` (never switches mid-request).
- Managed Vector receives an already-authorized, immutable ``ManagedTransportAttempt``
  over a peer-UID-verified local Unix-domain socket with bounded framing.
- Pre-dispatch failures raise ``PreDispatchValidationError`` (``NOT_SENT``).
- Post-dispatch / lost IPC failures raise ``VectorTransportUncertainError``
  (classified as ``ExecutionOutcome.UNKNOWN``; NEVER automatically replayed or
  fallen back to Python).
- Connection pool isolation key is ``(origin, provider, account, credential_version,
  security_policy_fingerprint)``.
"""
from __future__ import annotations

from collections import deque
import base64
import binascii
from dataclasses import dataclass, field
import hashlib
import http.client
import json
import os
import socket
import ssl
import struct
import threading
import time
from typing import Any, Callable, Mapping, Optional, Protocol
import urllib.parse

from gateway.providers.base import (
    Execution,
    PreDispatchValidationError,
    ProviderRequest,
    ProviderResponse,
    TransportPolicy,
)

VALID_TRANSPORT_BACKENDS = frozenset({"python", "vector", "shadow"})
IPC_PROTOCOL_VERSION = "vector-managed/v1"
MAX_IPC_FRAME_BYTES = 16 * 1024 * 1024  # 16 MiB hard frame ceiling
_HEADER_STRUCT = struct.Struct("!I")


class VectorTransportError(RuntimeError):
    """Base error for managed Vector transport failures."""


class VectorTransportUncertainError(VectorTransportError):
    """Raised when an attempt crossed the dispatch boundary and its outcome is unknown.

    Callers MUST map this to ``ExecutionOutcome.UNKNOWN`` and MUST NOT
    automatically replay or fall back to the Python backend.
    """


@dataclass(frozen=True)
class TransportCapabilities:
    """Explicitly qualified capabilities of a transport backend."""

    backend_name: str
    supports_streaming: bool = True
    supports_http2: bool = False
    supports_connection_pooling: bool = True
    supports_cancellation: bool = True
    qualified_http2_origins: frozenset[str] = field(default_factory=frozenset)

    def http2_qualified_for(self, origin: str) -> bool:
        return self.supports_http2 and origin in self.qualified_http2_origins


@dataclass(frozen=True)
class CancellationReceipt:
    """Result of requesting cancellation for one in-flight transport attempt."""

    attempt_id: str
    cancelled: bool
    state: str  # "cancelled" | "not_found" | "already_completed" | "uncertain"
    detail: str = ""


@dataclass(frozen=True)
class ManagedTransportAttempt:
    """Immutable, already-authorized attempt bound by Locus for managed Vector execution."""

    logical_request_id: str
    attempt_id: str
    runtime_generation: int
    provider: str
    account: str
    model: str
    credential_version: str
    deadline_monotonic: float
    max_response_bytes: int
    max_stream_bytes: int

    def remaining_seconds(self, now_monotonic: float | None = None) -> float:
        now = time.monotonic() if now_monotonic is None else now_monotonic
        return float(self.deadline_monotonic) - float(now)

    def to_wire_dict(self, now_monotonic: float | None = None) -> dict[str, Any]:
        return {
            "logical_request_id": self.logical_request_id,
            "attempt_id": self.attempt_id,
            "runtime_generation": int(self.runtime_generation),
            "provider": self.provider,
            "account": self.account,
            "model": self.model,
            "credential_version": self.credential_version,
            "timeout_remaining_seconds": max(0.0, self.remaining_seconds(now_monotonic)),
            "max_response_bytes": int(self.max_response_bytes),
            "max_stream_bytes": int(self.max_stream_bytes),
        }


@dataclass(frozen=True)
class TransportExecutionContext:
    """Per-attempt execution context passed into a ``TransportBackend``."""

    attempt: ManagedTransportAttempt
    transport_policy: TransportPolicy
    timeout_seconds: float = 60.0
    stream: bool = False
    synthetic_comparison: bool = False


class TransportBackend(Protocol):
    """Canonical transport backend seam for Locus provider execution."""

    def execute(
        self,
        request: ProviderRequest,
        *,
        context: TransportExecutionContext,
    ) -> Execution:
        ...

    def cancel(self, attempt_id: str) -> CancellationReceipt:
        ...

    def capabilities(self) -> TransportCapabilities:
        ...


# ---------------------------------------------------------------------------
# R26-05: Safe isolated connection pool (origin + provider + account +
# credential_version + transport security policy)
# ---------------------------------------------------------------------------

def security_policy_fingerprint(policy: TransportPolicy) -> str:
    raw = (
        f"http={int(policy.allow_http)}:"
        f"redir={int(policy.follow_redirects)}:"
        f"proxy={int(policy.use_environment_proxies)}"
    )
    return hashlib.sha256(raw.encode("ascii")).hexdigest()[:16]


@dataclass(frozen=True)
class IsolatedConnectionPoolKey:
    """Strict 5-tuple isolation key for upstream connection reuse."""

    origin: str
    provider: str
    account: str
    credential_version: str
    security_policy_hash: str


class IsolatedConnectionPool:
    """Bounded keep-alive HTTP/HTTPS pool strictly isolated per 5-tuple key."""

    def __init__(
        self,
        *,
        max_idle_per_key: int = 8,
        max_total_idle: int = 64,
        idle_ttl_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._max_idle_per_key = max(1, int(max_idle_per_key))
        self._max_total_idle = max(1, int(max_total_idle))
        self._idle_ttl = float(idle_ttl_seconds)
        self._clock = clock
        self._lock = threading.Lock()
        self._pools: dict[IsolatedConnectionPoolKey, deque[tuple[http.client.HTTPConnection, float]]] = {}
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.drains = 0

    def _evict_stale_locked(self, now: float) -> None:
        for key in list(self._pools.keys()):
            bucket = self._pools[key]
            while bucket and (now - bucket[0][1]) > self._idle_ttl:
                conn, _ = bucket.popleft()
                self.evictions += 1
                try:
                    conn.close()
                except Exception:
                    pass
            if not bucket:
                del self._pools[key]

    def _total_idle_locked(self) -> int:
        return sum(len(b) for b in self._pools.values())

    def acquire(
        self,
        key: IsolatedConnectionPoolKey,
        *,
        scheme: str,
        host: str,
        port: int,
        timeout: float,
    ) -> tuple[http.client.HTTPConnection, bool]:
        now = self._clock()
        with self._lock:
            self._evict_stale_locked(now)
            bucket = self._pools.get(key)
            while bucket:
                conn, _ts = bucket.pop()
                if conn.sock is not None:
                    self.hits += 1
                    conn.timeout = timeout
                    return conn, True
                self.evictions += 1
                try:
                    conn.close()
                except Exception:
                    pass
            self.misses += 1

        if scheme == "https":
            ctx = ssl.create_default_context()
            conn = http.client.HTTPSConnection(host, port, timeout=timeout, context=ctx)
        else:
            conn = http.client.HTTPConnection(host, port, timeout=timeout)
        return conn, False

    def release(self, key: IsolatedConnectionPoolKey, conn: http.client.HTTPConnection, *, reusable: bool) -> None:
        if not reusable or conn.sock is None:
            try:
                conn.close()
            except Exception:
                pass
            return
        now = self._clock()
        with self._lock:
            self._evict_stale_locked(now)
            if self._total_idle_locked() >= self._max_total_idle:
                self.evictions += 1
                try:
                    conn.close()
                except Exception:
                    pass
                return
            bucket = self._pools.setdefault(key, deque())
            if len(bucket) >= self._max_idle_per_key:
                old, _ = bucket.popleft()
                self.evictions += 1
                try:
                    old.close()
                except Exception:
                    pass
            bucket.append((conn, now))

    def drain_credential(self, *, provider: str, account: str, credential_version: str | None = None) -> int:
        """Close all idle connections matching a rotated or revoked credential lineage."""
        closed = 0
        with self._lock:
            for key in list(self._pools.keys()):
                if key.provider != provider or key.account != account:
                    continue
                if credential_version is not None and key.credential_version != credential_version:
                    continue
                bucket = self._pools.pop(key)
                for conn, _ in bucket:
                    closed += 1
                    try:
                        conn.close()
                    except Exception:
                        pass
            self.drains += closed
        return closed

    def close_all(self) -> None:
        with self._lock:
            for bucket in self._pools.values():
                for conn, _ in bucket:
                    try:
                        conn.close()
                    except Exception:
                        pass
            self._pools.clear()

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "drains": self.drains,
                "idle_connections": self._total_idle_locked(),
                "active_scopes": len(self._pools),
            }


# ---------------------------------------------------------------------------
# Framing + peer UID verification helpers for local Unix-socket IPC
# ---------------------------------------------------------------------------

def verify_unix_peer_uid(sock: socket.socket, expected_uid: int | None) -> int:
    """Verify peer UID via SO_PEERCRED on Linux Unix domain sockets."""
    if not hasattr(socket, "SO_PEERCRED"):
        return os.getuid()
    creds = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
    _pid, uid, _gid = struct.unpack("3i", creds)
    if expected_uid is not None and uid != expected_uid:
        raise PreDispatchValidationError(
            f"managed vector IPC peer UID mismatch: expected {expected_uid}, got {uid}"
        )
    return uid


def send_ipc_frame(sock: socket.socket, payload: Mapping[str, Any]) -> None:
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    if len(raw) > MAX_IPC_FRAME_BYTES:
        raise PreDispatchValidationError(f"IPC frame exceeds max size ({len(raw)} > {MAX_IPC_FRAME_BYTES})")
    sock.sendall(_HEADER_STRUCT.pack(len(raw)) + raw)


def decode_ipc_chunk_b64(value: Any) -> bytes:
    """Strictly decode an IPC chunk ``data_b64`` payload.

    Requires a ``str`` that decodes under strict base64 validation and is
    nonempty; any other shape raises :class:`VectorTransportUncertainError`.
    """
    if not isinstance(value, str):
        raise VectorTransportUncertainError("managed vector IPC chunk data_b64 must be a string")
    try:
        data = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise VectorTransportUncertainError("managed vector IPC chunk has invalid base64 payload") from exc
    if not data:
        raise VectorTransportUncertainError("managed vector IPC chunk decoded to empty payload")
    return data


def recv_ipc_frame(sock: socket.socket) -> dict[str, Any]:
    hdr = _recv_exact(sock, 4)
    (length,) = _HEADER_STRUCT.unpack(hdr)
    if length == 0 or length > MAX_IPC_FRAME_BYTES:
        raise VectorTransportUncertainError(f"invalid IPC frame length: {length}")
    raw = _recv_exact(sock, length)
    obj = json.loads(raw.decode("utf-8"))
    if not isinstance(obj, dict):
        raise VectorTransportUncertainError("IPC frame payload must be a JSON object")
    return obj


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("IPC connection closed unexpectedly")
        buf.extend(chunk)
    return bytes(buf)


# ---------------------------------------------------------------------------
# Backends: Python (default), Managed Vector (Unix IPC), Shadow (synthetic)
# ---------------------------------------------------------------------------

class PythonTransportBackend:
    """Default transport backend wrapping the existing ProviderSendMixin."""

    def __init__(self, adapter: Any) -> None:
        self._adapter = adapter

    def execute(
        self,
        request: ProviderRequest,
        *,
        context: TransportExecutionContext,
    ) -> Execution:
        if context.attempt.remaining_seconds() <= 0:
            raise PreDispatchValidationError("attempt deadline expired before dispatch")
        timeout = min(context.timeout_seconds, max(0.05, context.attempt.remaining_seconds()))
        return self._adapter.send(request, timeout=timeout)

    def cancel(self, attempt_id: str) -> CancellationReceipt:
        return CancellationReceipt(
            attempt_id=attempt_id,
            cancelled=False,
            state="not_found",
            detail="python transport cancels via socket close on active handle",
        )

    def capabilities(self) -> TransportCapabilities:
        return TransportCapabilities(
            backend_name="python",
            supports_streaming=True,
            supports_http2=False,
            supports_connection_pooling=True,
            supports_cancellation=True,
        )


class _IPCStreamReader:
    """Bounded streaming adapter over framed IPC chunk messages."""

    def __init__(self, sock: socket.socket, max_stream_bytes: int) -> None:
        self._sock = sock
        self._max_stream_bytes = max_stream_bytes
        self._bytes_read = 0
        self._closed = False
        self._eof = False
        self._buf = bytearray()

    def read(self, size: int = 8192) -> bytes:
        """Return available bytes immediately; never block to fill ``size``.

        LOC-R35-011: SSE interactivity requires the first event to reach the
        caller before the next upstream write. The reader therefore returns
        whatever one frame delivered (plus any buffered remainder) instead of
        looping until ``size`` is filled. A peer close WITHOUT a valid end
        frame is a premature EOF: typed UNCERTAIN, never a clean EOF.
        """
        if self._closed or self._eof:
            return b""
        if not self._buf:
            # Read at most ONE frame; deliver it even when smaller than size.
            try:
                frame = recv_ipc_frame(self._sock)
                ftype = frame.get("type")
                if ftype == "chunk":
                    # Decode/shape/size validation inside the same cleanup
                    # boundary: any malformed chunk discards the connection.
                    data = decode_ipc_chunk_b64(frame.get("data_b64"))
                    self._bytes_read += len(data)
                    if self._bytes_read > self._max_stream_bytes:
                        raise VectorTransportUncertainError(
                            "managed vector stream exceeded max_stream_bytes")
                    self._buf.extend(data)
                elif ftype == "end":
                    self._eof = True
                    self.close()
                elif ftype == "error":
                    self._eof = True
                    self.close()
                    raise VectorTransportUncertainError(str(frame.get("message", "stream error")))
                else:
                    self._eof = True
                    self.close()
                    raise VectorTransportUncertainError(
                        f"unknown IPC frame type: {str(ftype)[:32]!r}")
            except (EOFError, OSError, VectorTransportError) as exc:
                self._eof = True
                self.close()
                if isinstance(exc, VectorTransportUncertainError):
                    raise
                raise VectorTransportUncertainError(
                    "managed vector stream ended before a valid end frame"
                ) from exc
        out = bytes(self._buf[:size])
        del self._buf[:size]
        return out

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            try:
                self._sock.close()
            except Exception:
                pass


class VectorManagedTransportBackend:
    """Managed Vector transport backend over a peer-verified local Unix socket."""

    def __init__(
        self,
        *,
        socket_path: str,
        expected_uid: int | None = None,
        qualified_http2_origins: frozenset[str] = frozenset(),
        connect_timeout: float = 2.0,
    ) -> None:
        if not socket_path:
            raise ValueError("vector_transport_socket is required for VectorManagedTransportBackend")
        self.socket_path = socket_path
        self.expected_uid = os.getuid() if expected_uid is None else expected_uid
        self._qualified_http2_origins = frozenset(qualified_http2_origins)
        self._connect_timeout = float(connect_timeout)

    def _connect_verified(self, timeout: float) -> socket.socket:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(min(self._connect_timeout, max(0.1, timeout)))
        try:
            sock.connect(self.socket_path)
            verify_unix_peer_uid(sock, self.expected_uid)
        except PreDispatchValidationError:
            sock.close()
            raise
        except OSError as exc:
            sock.close()
            raise PreDispatchValidationError(
                f"managed vector IPC connect failed before dispatch: {exc}"
            ) from exc
        sock.settimeout(max(0.1, timeout))
        return sock

    def execute(
        self,
        request: ProviderRequest,
        *,
        context: TransportExecutionContext,
    ) -> Execution:
        remaining = context.attempt.remaining_seconds()
        if remaining <= 0:
            raise PreDispatchValidationError("attempt deadline expired before vector dispatch")

        parsed = urllib.parse.urlsplit(request.url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise PreDispatchValidationError("upstream must be an HTTP(S) URL with a hostname")
        if parsed.username is not None or parsed.password is not None:
            raise PreDispatchValidationError("credential-bearing upstream URLs are not allowed")

        timeout = min(context.timeout_seconds, max(0.05, remaining))
        sock = self._connect_verified(timeout)
        dispatched = False
        try:
            wire_req = {
                "protocol_version": IPC_PROTOCOL_VERSION,
                "op": "execute",
                "attempt": context.attempt.to_wire_dict(),
                "policy": {
                    "allow_http": bool(context.transport_policy.allow_http),
                    "follow_redirects": bool(context.transport_policy.follow_redirects),
                    "use_environment_proxies": bool(context.transport_policy.use_environment_proxies),
                    "security_policy_hash": security_policy_fingerprint(context.transport_policy),
                },
                "request": {
                    "method": request.method,
                    "url": request.url,
                    "headers": dict(request.headers),
                    "body_b64": base64.b64encode(request.body or b"").decode("ascii"),
                    "stream": bool(context.stream),
                },
            }
            # R30-022: Set uncertainty boundary CONSERVATIVELY BEFORE the first
            # execute-frame write. A partial/interrupted write may have already
            # triggered upstream dispatch; never classify it as NOT_SENT.
            dispatched = True
            send_ipc_frame(sock, wire_req)
            resp_frame = recv_ipc_frame(sock)
        except PreDispatchValidationError:
            sock.close()
            raise
        except Exception as exc:
            sock.close()
            if not dispatched:
                raise PreDispatchValidationError(
                    f"managed vector pre-dispatch failure: {exc}"
                ) from exc
            raise VectorTransportUncertainError(
                f"managed vector IPC failure after dispatch (outcome unknown; no replay): {exc}"
            ) from exc

        status_kind = resp_frame.get("type")
        if status_kind == "pre_dispatch_rejected":
            sock.close()
            raise PreDispatchValidationError(
                str(resp_frame.get("message", "rejected before upstream dispatch"))
            )
        if status_kind == "uncertain":
            sock.close()
            raise VectorTransportUncertainError(
                str(resp_frame.get("message", "upstream execution outcome uncertain"))
            )
        if status_kind != "response":
            sock.close()
            raise VectorTransportUncertainError(
                f"unexpected managed vector IPC frame type: {status_kind!r}"
            )

        http_status = int(resp_frame["status"])
        headers_map = {str(k).lower(): str(v) for k, v in (resp_frame.get("headers") or {}).items()}
        timings = dict(resp_frame.get("transport_timings") or {})
        timings["transport_backend"] = "vector"
        is_stream = bool(resp_frame.get("streaming", False))

        execution = Execution(provider=context.attempt.provider, request=request)
        if is_stream:
            reader = _IPCStreamReader(sock, context.attempt.max_stream_bytes)
            execution.response = ProviderResponse(
                status=http_status,
                headers=headers_map,
                body=b"",
                stream=reader,
                transport_timings=timings,
            )
            execution.raw_handle = reader
            return execution

        body = base64.b64decode(resp_frame.get("body_b64", ""))
        sock.close()
        if len(body) > context.attempt.max_response_bytes:
            raise VectorTransportUncertainError("managed vector response exceeded max_response_bytes")
        execution.response = ProviderResponse(
            status=http_status,
            headers=headers_map,
            body=body,
            stream=None,
            transport_timings=timings,
        )
        return execution

    def cancel(self, attempt_id: str) -> CancellationReceipt:
        try:
            sock = self._connect_verified(2.0)
        except Exception as exc:
            return CancellationReceipt(
                attempt_id=attempt_id,
                cancelled=False,
                state="uncertain",
                detail=str(exc),
            )
        try:
            send_ipc_frame(sock, {
                "protocol_version": IPC_PROTOCOL_VERSION,
                "op": "cancel",
                "attempt_id": attempt_id,
            })
            frame = recv_ipc_frame(sock)
            return CancellationReceipt(
                attempt_id=attempt_id,
                cancelled=bool(frame.get("cancelled", False)),
                state=str(frame.get("state", "uncertain")),
                detail=str(frame.get("detail", "")),
            )
        except Exception as exc:
            return CancellationReceipt(
                attempt_id=attempt_id,
                cancelled=False,
                state="uncertain",
                detail=str(exc),
            )
        finally:
            sock.close()

    def capabilities(self) -> TransportCapabilities:
        return TransportCapabilities(
            backend_name="vector",
            supports_streaming=True,
            supports_http2=bool(self._qualified_http2_origins),
            supports_connection_pooling=True,
            supports_cancellation=True,
            qualified_http2_origins=self._qualified_http2_origins,
        )


class ShadowTransportBackend:
    """Content-free comparison wrapper; NEVER sends two live provider requests."""

    def __init__(
        self,
        primary: TransportBackend,
        shadow: Optional[TransportBackend] = None,
    ) -> None:
        self._primary = primary
        self._shadow = shadow
        self.comparisons: list[dict[str, Any]] = []

    def execute(
        self,
        request: ProviderRequest,
        *,
        context: TransportExecutionContext,
    ) -> Execution:
        t0 = time.monotonic()
        primary_exec = self._primary.execute(request, context=context)
        primary_ms = (time.monotonic() - t0) * 1000.0

        # Strict R26-07 guardrail: never send a second real inference request.
        if self._shadow is not None and context.synthetic_comparison:
            t1 = time.monotonic()
            try:
                shadow_exec = self._shadow.execute(request, context=context)
                shadow_ms = (time.monotonic() - t1) * 1000.0
                primary_status = getattr(primary_exec.response, "status", None)
                shadow_status = getattr(shadow_exec.response, "status", None)
                self.comparisons.append({
                    "attempt_id": context.attempt.attempt_id,
                    "primary_status": primary_status,
                    "shadow_status": shadow_status,
                    "status_match": primary_status == shadow_status,
                    "primary_ms": round(primary_ms, 3),
                    "shadow_ms": round(shadow_ms, 3),
                })
                if shadow_exec.raw_handle is not None and hasattr(shadow_exec.raw_handle, "close"):
                    shadow_exec.raw_handle.close()
            except Exception as exc:
                self.comparisons.append({
                    "attempt_id": context.attempt.attempt_id,
                    "shadow_error": type(exc).__name__,
                    "primary_ms": round(primary_ms, 3),
                })
        return primary_exec

    def cancel(self, attempt_id: str) -> CancellationReceipt:
        return self._primary.cancel(attempt_id)

    def capabilities(self) -> TransportCapabilities:
        return TransportCapabilities(
            backend_name="shadow",
            supports_streaming=True,
            supports_http2=False,
            supports_connection_pooling=True,
            supports_cancellation=True,
        )


def select_transport_backend(
    backend_name: str,
    *,
    adapter: Any = None,
    vector_socket: str = "",
    expected_uid: int | None = None,
    qualified_http2_origins: frozenset[str] = frozenset(),
) -> TransportBackend:
    """Resolve the generation-pinned transport backend implementation."""
    name = str(backend_name or "python").strip().lower()
    if name not in VALID_TRANSPORT_BACKENDS:
        raise ValueError(
            f"unsupported transport backend {name!r}; expected one of {sorted(VALID_TRANSPORT_BACKENDS)}"
        )
    if name == "python":
        return PythonTransportBackend(adapter)
    if name == "vector":
        return VectorManagedTransportBackend(
            socket_path=vector_socket,
            expected_uid=expected_uid,
            qualified_http2_origins=qualified_http2_origins,
        )
    primary = PythonTransportBackend(adapter)
    shadow = (
        VectorManagedTransportBackend(
            socket_path=vector_socket,
            expected_uid=expected_uid,
            qualified_http2_origins=qualified_http2_origins,
        )
        if vector_socket
        else None
    )
    return ShadowTransportBackend(primary=primary, shadow=shadow)


__all__ = [
    "CancellationReceipt",
    "IPC_PROTOCOL_VERSION",
    "IsolatedConnectionPool",
    "IsolatedConnectionPoolKey",
    "ManagedTransportAttempt",
    "PythonTransportBackend",
    "ShadowTransportBackend",
    "TransportBackend",
    "TransportCapabilities",
    "TransportExecutionContext",
    "VALID_TRANSPORT_BACKENDS",
    "VectorManagedTransportBackend",
    "VectorTransportError",
    "VectorTransportUncertainError",
    "security_policy_fingerprint",
    "select_transport_backend",
]
