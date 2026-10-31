"""Upstream transport primitives: raw body reading with deadlines and
connection handling.

Extracted byte-exact from ``fi_gateway.py``. This is a LEAF module -- it depends
only on the stdlib (``time``, ``select``, ``http.client``) and ``typing``, so the
streaming layer can build on top of it without a cycle.
"""
from __future__ import annotations

import enum
import errno
import http.client
import os
import select
import socket
import threading
import time

from typing import Any, Dict, Optional


def _iter_bytes(data: bytes):
    """Yield a single bytes object (small buffered error bodies)."""
    if data:
        yield data


def _transport_socket(resp):
    """Return http.client's owned socket used to read the upstream body."""
    fp = getattr(resp, "fp", None)
    if fp is None:
        return None
    raw = getattr(fp, "raw", None)
    sock = getattr(raw, "_sock", None)
    if sock is None:
        # Some Python builds expose the SocketIO through a private owner.
        owner = getattr(fp, "raw", None)
        sock = getattr(owner, "_sock", None)
    return sock


def _set_transport_timeout(resp, timeout: float):
    """Apply a socket deadline to http.client's owned transport.

    http.client does not expose the socket publicly, but its concrete
    ``HTTPResponse.fp`` is a SocketIO with an owned ``raw._sock``. Failure to
    locate or configure that socket is fatal rather than silently ignored.
    """
    if timeout <= 0:
        raise TimeoutError("upstream stream deadline exceeded")
    sock = _transport_socket(resp)
    if sock is None:
        return None
    settimeout = getattr(sock, "settimeout", None)
    if not callable(settimeout):
        raise RuntimeError("streaming transport does not expose an enforceable socket timeout")
    settimeout(timeout)
    return sock


class DownstreamClientDisconnected(ConnectionError):
    """Raised while reading upstream data after the downstream has closed."""


def _iter_read(resp, chunk_size: int = 16 * 1024, deadline: Optional[float] = None,
              first_byte_timeout: Optional[float] = None,
              read_idle_timeout: Optional[float] = None,
              disconnect_check=None,
              raw_chunk_observer=None):
    """Yield transport chunks while enforcing deadlines and caller cancellation.

    ``raw_chunk_observer``, when provided, is called with each raw chunk just
    before it is yielded so callers can record diagnostics at the raw-upstream
    boundary. It is a pure side channel: any exception it raises is swallowed so
    a failing diagnostic can never break or alter the read.
    """
    first = True
    phase_deadline = None

    def _observe(chunk: bytes) -> None:
        if raw_chunk_observer is None:
            return
        try:
            raw_chunk_observer(chunk)
        except Exception:
            pass
    while True:
        now = time.monotonic()
        if deadline is not None:
            remaining = deadline - now
            if remaining <= 0:
                raise TimeoutError("stream overall deadline exceeded")
        else:
            remaining = None
        phase_timeout = first_byte_timeout if first else read_idle_timeout
        if phase_deadline is None and phase_timeout is not None:
            phase_deadline = now + max(0.0, phase_timeout)
        phase_remaining = (
            max(0.0, phase_deadline - now) if phase_deadline is not None else None
        )
        if phase_remaining is not None and phase_remaining <= 0:
            raise TimeoutError(
                "upstream first-byte timeout" if first else "upstream read-idle timeout"
            )
        active_limits = [value for value in (remaining, phase_remaining) if value is not None]
        active = min(active_limits) if active_limits else None
        socket_timeout = active
        if socket_timeout is not None:
            transport = _set_transport_timeout(resp, max(0.001, socket_timeout))
        else:
            transport = _transport_socket(resp)
        if disconnect_check is not None and transport is not None:
            # Poll readiness before reading so downstream cancellation remains
            # responsive without triggering SocketIO's irreversible
            # "cannot read from timed out object" state. A short socket timeout
            # on each read is unsafe: Python marks the buffered stream unusable
            # after the first timeout. Keep the socket deadline at the full
            # phase/overall limit and use select only while no upstream bytes
            # are ready.
            pending = getattr(transport, "pending", None)
            has_pending = callable(pending) and pending() > 0
            if not has_pending:
                poll_interval = 0.25
                poll_timeout = min(active, poll_interval) if active is not None else poll_interval
                try:
                    readable, _, _ = select.select([transport], [], [], poll_timeout)
                except (OSError, ValueError):
                    readable = [transport]
                if not readable:
                    try:
                        if disconnect_check():
                            raise DownstreamClientDisconnected(
                                "downstream client disconnected while awaiting upstream data"
                            )
                    except DownstreamClientDisconnected:
                        raise
                    except Exception:
                        pass
                    now = time.monotonic()
                    if deadline is not None and now >= deadline:
                        raise TimeoutError("stream overall deadline exceeded")
                    if phase_deadline is not None and now >= phase_deadline:
                        raise TimeoutError(
                            "upstream first-byte timeout" if first
                            else "upstream read-idle timeout"
                        )
                    continue
        read1 = getattr(resp, "read1", None)
        if not callable(read1):
            raise RuntimeError("streaming transport does not expose read1()")
        try:
            chunk = read1(min(max(1, chunk_size), 16 * 1024))
        except TimeoutError as exc:
            if disconnect_check is not None:
                try:
                    if disconnect_check():
                        raise DownstreamClientDisconnected(
                            "downstream client disconnected while awaiting upstream data"
                        ) from exc
                except DownstreamClientDisconnected:
                    raise
                except Exception:
                    pass
                now = time.monotonic()
                if deadline is not None and now >= deadline:
                    raise TimeoutError("stream overall deadline exceeded") from exc
                if phase_deadline is not None and now >= phase_deadline:
                    raise TimeoutError(
                        "upstream first-byte timeout" if first
                        else "upstream read-idle timeout"
                    ) from exc
                continue
            raise TimeoutError(
                "upstream first-byte timeout" if first else "upstream read-idle timeout"
            ) from exc
        except http.client.IncompleteRead as exc:
            if exc.partial:
                first = False
                _observe(bytes(exc.partial))
                yield bytes(exc.partial)
            raise
        if not chunk:
            return
        first = False
        phase_deadline = (
            time.monotonic() + max(0.0, read_idle_timeout)
            if read_idle_timeout is not None else None
        )
        _observe(chunk)
        yield chunk

# ---------------------------------------------------------------------------
# The accounted upstream reader
# ---------------------------------------------------------------------------
#
# http.client parses response headers through an 8 KiB BufferedReader, so it
# can over-read past the headers. Those over-read bytes then sit in
# USER-SPACE memory where the transport's readiness poll cannot see them: the
# relay believes the upstream has nothing to send and waits, while the bytes
# are already in the buffer. The reader below makes the buffered bytes VISIBLE
# to the poll, so a response body is relayed as it arrives instead of being
# held back until more upstream bytes arrive.
#
# This is the transport's own concern, so it lives here rather than in the
# HTTP layer.

class _BufferedSocketReadiness:
    """Socket proxy that makes the transport's readiness poll account for
    bytes already sitting in our user-space buffer.

    ``gateway.transport._iter_read`` gates every read on
    ``select()``-readiness of the raw upstream socket so downstream
    cancellation stays responsive. For plain TCP that check consults only
    the kernel buffer: bytes a buffered reader over-read into user space
    are invisible to it, and the poll loop starves until MORE upstream
    bytes arrive (up to ``read_idle_timeout``) even though a read would
    return instantly. TLS transports already guard against exactly this
    with ``SSLSocket.pending()``; this proxy provides the same signal for
    the buffered reader installed by ``_install_accounted_upstream_reader``
    so readiness reflects kernel data OR buffered data.
    """

    def __init__(self, sock, buffered_bytes):
        self._sock = sock
        self._buffered_bytes = buffered_bytes

    def fileno(self):
        return self._sock.fileno()

    def settimeout(self, value):
        return self._sock.settimeout(value)

    def gettimeout(self):
        return self._sock.gettimeout()

    def pending(self):
        try:
            return 1 if self._buffered_bytes() else 0
        except Exception:
            return 0

    def __getattr__(self, name):
        return getattr(self._sock, name)


class _AccountedUpstreamReader:
    """File-like replacement for http.client's socket ``BufferedReader``
    whose buffered bytes are VISIBLE to the transport's readiness poll.

    Why: http.client parses response headers through an 8 KiB
    ``BufferedReader`` whose refill does a single opportunistic ``recv``
    of everything available. When the upstream's headers and first body
    bytes arrive together (the common loopback/latency case), the body
    bytes land in that user-space buffer. ``gateway.transport._iter_read``
    then gates on ``select()`` of the raw socket: the kernel buffer is
    empty, the poll keeps timing out, and the first upstream chunk is not
    relayed downstream until the NEXT upstream bytes arrive -- the gateway
    buffers the whole body despite being configured to stream. The same
    hidden state recurs mid-stream whenever one read grabs bytes of a
    later chunk.

    This reader behaves like the stdlib ``BufferedReader`` for every
    operation http.client performs (``read1``/``read``/``readline``/
    ``readinto``/``peek``/``fileno``/``flush``/``close``) with one
    deliberate difference: over-read bytes live in an explicit buffer
    whose length is reported through ``_BufferedSocketReadiness.pending``
    (exposed as ``fp.raw._sock``), so ``select()``-gated reads never
    starve while data is waiting. ``read1`` still performs at most one
    underlying read per call, so chunk delivery remains incremental.
    """

    _READ_SIZE = 64 * 1024

    def __init__(self, raw, initial=b"", keepalive=None):
        self._raw = raw
        self._buf = bytearray(initial)
        self._closed = False
        # The replaced stdlib BufferedReader must stay referenced: its
        # finalizer would otherwise close the shared raw SocketIO (and
        # with it the socket) out from under this reader.
        self._keepalive = keepalive
        # transport._transport_socket(resp) resolves resp.fp.raw._sock;
        # hand it the readiness proxy instead of the bare socket.
        self.raw = _AccountedRawShim(_BufferedSocketReadiness(
            raw._sock, self._has_buffered))

    def _check_open(self):
        if self._closed:
            raise ValueError("I/O operation on closed file")

    def _has_buffered(self):
        return len(self._buf)

    def read1(self, n=-1):
        """At most one underlying read; buffered bytes served first."""
        self._check_open()
        if n == 0:
            return b""
        if n < 0:
            n = self._READ_SIZE
        if self._buf:
            take = min(n, len(self._buf))
            out = bytes(self._buf[:take])
            del self._buf[:take]
            return out
        data = self._raw.read(n)
        return data if data else b""

    def readline(self, limit=-1):
        self._check_open()
        if limit == 0:
            return b""
        out = bytearray()
        while True:
            # A positive limit is a HARD ceiling: like the stdlib
            # BufferedReader this method never returns more than ``limit``
            # bytes, and any leftover stays in the buffer for the next call.
            if limit > 0 and len(out) >= limit:
                return bytes(out)
            idx = self._buf.find(b"\n")
            if idx >= 0:
                take = idx + 1
                if limit > 0 and len(out) + take > limit:
                    # Newline lies beyond the limit: stop at the ceiling and
                    # leave the newline (and the rest) buffered.
                    take = limit - len(out)
                    out += self._buf[:take]
                    del self._buf[:take]
                    return bytes(out)
                out += self._buf[:take]
                del self._buf[:take]
                return bytes(out)
            if limit > 0:
                take = min(len(self._buf), limit - len(out))
            else:
                take = len(self._buf)
            out += self._buf[:take]
            del self._buf[:take]
            if limit > 0 and len(out) >= limit:
                return bytes(out)
            data = self._raw.read(self._READ_SIZE)
            if not data:
                return bytes(out)
            self._buf += data

    def read(self, n=-1):
        self._check_open()
        if n is None or n < 0:
            chunks = [bytes(self._buf)]
            self._buf.clear()
            while True:
                data = self._raw.read(self._READ_SIZE)
                if not data:
                    break
                chunks.append(data)
            return b"".join(chunks)
        out = bytearray()
        while len(out) < n:
            if self._buf:
                take = min(n - len(out), len(self._buf))
                out += self._buf[:take]
                del self._buf[:take]
                continue
            data = self._raw.read(min(n - len(out), self._READ_SIZE))
            if not data:
                break
            out += data
        return bytes(out)

    def readinto(self, b):
        self._check_open()
        view = memoryview(b).cast("B")
        written = 0
        while written < len(view):
            if self._buf:
                take = min(len(view) - written, len(self._buf))
                view[written:written + take] = self._buf[:take]
                del self._buf[:take]
                written += take
                continue
            n = self._raw.readinto(view[written:])
            if not n:
                break
            written += n
        return written

    def peek(self, n=0):
        self._check_open()
        if not self._buf:
            data = self._raw.read(self._READ_SIZE)
            if data:
                self._buf += data
        return bytes(self._buf)

    def fileno(self):
        self._check_open()
        sock = self._raw._sock
        if sock is None:
            raise ValueError("I/O operation on closed file")
        return sock.fileno()

    def flush(self):
        self._check_open()

    def readable(self):
        return True

    def writable(self):
        return False

    def seekable(self):
        return False

    @property
    def closed(self):
        return self._closed

    def close(self):
        if self._closed:
            return
        self._closed = True
        raw = self._raw
        self._raw = None
        self._buf.clear()
        try:
            raw.close()
        except Exception:
            pass

    def __iter__(self):
        return self

    def __next__(self):
        line = self.readline()
        if line:
            return line
        raise StopIteration


class _AccountedRawShim:
    """Minimal stand-in exposing ``_sock`` for ``_transport_socket``.

    Unknown attributes delegate to the wrapped raw object so an unrelated
    stdlib internal that pokes at ``fp.raw`` cannot break on the shim. The
    ``_sock`` guard makes delegation recursion-safe: ``__getattr__`` only
    runs when normal lookup has already failed, so a missing ``_sock``
    raises AttributeError instead of re-entering forever, and the shim
    itself is never returned as a delegated attribute.
    """

    def __init__(self, sock):
        self._sock = sock

    def __getattr__(self, name):
        if name == "_sock":
            raise AttributeError(name)
        return getattr(self._sock, name)


# ---------------------------------------------------------------------------
# Outcome evidence: what the transport can PROVE about one upstream dispatch
# ---------------------------------------------------------------------------


@enum.unique
class OutcomeEvidence(enum.Enum):
    """What is actually KNOWN about whether the upstream executed an attempt.

    The transport is the only layer that observes the dispatch boundary, so
    it owns this vocabulary. ``NOT_SENT`` requires positive proof that no
    byte could have reached the provider (DNS failure, refused connection);
    every other failure of the dispatch itself is ``UNKNOWN``. A URL error
    after bytes were transmitted must never masquerade as proof of
    non-execution -- that label would authorize a duplicate inference.
    """

    NOT_SENT = "not_sent"          # positively established: never dispatched
    NOT_EXECUTED = "not_executed"  # authoritative upstream evidence: not run
    EXECUTED = "executed"          # authoritative evidence: it ran
    UNKNOWN = "unknown"            # transmission/execution cannot be proven


#: errno values that prove no TCP connection ever existed, hence no byte
#: could have been transmitted. Everything else is conservatively UNKNOWN.
_PRE_DISPATCH_ERRNOS = frozenset({
    errno.ECONNREFUSED,
    errno.EHOSTUNREACH,
    errno.ENETUNREACH,
    errno.EHOSTDOWN,
    errno.ENETDOWN,
})


def classify_url_error_reason(reason: object) -> OutcomeEvidence:
    """Classify a ``urllib.error.URLError`` reason into outcome evidence.

    Only failures that prove the dispatch never happened return
    ``NOT_SENT``: DNS resolution failure and a refused/unreachable network
    path. Timeouts, resets, broken pipes, TLS failures and anything
    unrecognized return ``UNKNOWN`` -- the request may have been transmitted
    in whole or in part, so a retry is unsafe without further authority.
    """
    if isinstance(reason, socket.gaierror):
        return OutcomeEvidence.NOT_SENT
    if isinstance(reason, ConnectionRefusedError):
        return OutcomeEvidence.NOT_SENT
    if isinstance(reason, OSError):
        if reason.errno in _PRE_DISPATCH_ERRNOS:
            return OutcomeEvidence.NOT_SENT
        return OutcomeEvidence.UNKNOWN
    return OutcomeEvidence.UNKNOWN


#: Failure phases for bounded upstream-transport diagnostics. The pool
#: request path reports ``connect_tls`` (fresh socket, handshake never
#: completed) or ``response_headers`` (established socket, status line /
#: headers not yet received); pooled body reads report ``mid_body``.
#: Anything else reports ``unknown`` -- never a guessed phase.
_TRANSPORT_PHASES = frozenset(
    {"connect_tls", "response_headers", "mid_body"})

#: Lowercase substrings identifying a TLS-layer failure. Matched only;
#: the exception text itself is never echoed into diagnostics.
_TRANSPORT_TLS_MARKERS = (
    "ssl",
    "tls",
    "bad record mac",
    "wrong version number",
    "certificate",
    "handshake",
    "eof occurred in violation",
    "unexpected eof",
)


def classify_transport_failure(
    exc: BaseException,
    *,
    phase: str = "unknown",
    reused: bool = False,
) -> Dict[str, Any]:
    """Bounded, content-free transport-failure diagnostic (no secrets).

    Returns ``{"phase", "category", "reused"}`` where phase is one of
    ``connect_tls`` / ``response_headers`` / ``mid_body`` (else
    ``unknown``) and category is one of ``dns`` / ``refused`` /
    ``timeout`` / ``tls`` / ``transport_reset`` / ``http_protocol`` /
    ``unknown``. Classification uses only the exception type and a
    fixed allowlist of substrings; no exception text, URL, header, or
    credential ever enters the diagnostic.
    """
    safe_phase = phase if phase in _TRANSPORT_PHASES else "unknown"
    category = "unknown"
    try:
        name = type(exc).__name__ or ""
    except Exception:
        name = ""
    try:
        text = str(exc).lower()[:200]
    except Exception:
        text = ""
    blob = ("%s %s" % (name, text)).lower()
    try:
        if isinstance(exc, socket.gaierror) or (
                "name resolution" in text) or ("nodename nor servname" in text):
            category = "dns"
        elif isinstance(exc, ConnectionRefusedError) or (
                "connection refused" in text):
            category = "refused"
        elif isinstance(exc, (socket.timeout, TimeoutError)) or (
                "timed out" in text):
            category = "timeout"
        elif (name == "SSLError"
                or "sslerror" in name.lower()
                or any(marker in blob
                       for marker in _TRANSPORT_TLS_MARKERS)):
            category = "tls"
        elif isinstance(exc, (ConnectionResetError, BrokenPipeError)) or (
                "reset by peer" in text) or ("broken pipe" in text):
            category = "transport_reset"
        elif isinstance(exc, http.client.HTTPException) or (
                "httpconnection" in name.lower()):
            category = "http_protocol"
    except Exception:
        category = "unknown"
    try:
        reused_flag = bool(reused)
    except Exception:
        reused_flag = False
    return {
        "phase": safe_phase,
        "category": category,
        "reused": reused_flag,
    }


def transport_diagnostic_suffix(exc: BaseException) -> str:
    """Bounded ``[phase=.. category=.. reused=..]`` suffix, or ``""``."""
    try:
        diagnostic = getattr(exc, "_gw_transport_diagnostic", None)
        if not isinstance(diagnostic, dict):
            return ""
        phase = str(diagnostic.get("phase", "unknown"))
        if phase not in _TRANSPORT_PHASES and phase != "unknown":
            return ""
        category = str(diagnostic.get("category", "unknown"))
        reused = bool(diagnostic.get("reused", False))
        return " [phase=%s category=%s reused=%s]" % (
            phase, category, str(reused).lower())
    except Exception:
        return ""


def _install_accounted_upstream_reader(response):
    """Replace http.client's buffered reader with an accounted one.

    Recovers any bytes the stdlib ``BufferedReader`` already over-read
    past the response headers (non-blocking, so a slow first body byte is
    left to the relay loop's normal deadline handling) and installs
    :class:`_AccountedUpstreamReader` so those bytes stay visible to the
    transport readiness poll. Returns ``response`` unchanged when its
    reader does not expose the expected ``peek``/``raw._sock`` shape.
    """
    fp = getattr(response, "fp", None)
    if fp is None:
        return response
    raw = getattr(fp, "raw", None)
    sock = getattr(raw, "_sock", None)
    peek = getattr(fp, "peek", None)
    if sock is None or not callable(peek):
        return response
    previous_timeout = None
    try:
        previous_timeout = sock.gettimeout()
    except OSError:
        return response
    initial = b""
    try:
        # Momentarily non-blocking: BufferedReader.peek() issues a
        # BLOCKING raw read when its buffer is empty, which here would
        # consume the wait the relay loop owns. In non-blocking mode a
        # would-block surfaces as b""/None from SocketIO and -- unlike a
        # socket.timeout -- does not poison the reader state.
        sock.settimeout(0)
        try:
            initial = peek(1) or b""
        except (OSError, ValueError):
            initial = b""
    finally:
        try:
            sock.settimeout(previous_timeout)
        except OSError:
            pass
    try:
        response.fp = _AccountedUpstreamReader(raw, initial, keepalive=fp)
    except Exception:
        return response
    return response


# ---------------------------------------------------------------------------
# R10 transport-side hardening: bounded control-body reader, response-commit
# tracker, and process-wide buffered-byte budget.
#
# Leaf-only: stdlib ``threading``/``time``/``select`` plus ``typing``. No
# imports from gateway.* or fi_gateway.
# ---------------------------------------------------------------------------

#: Bounded read quantum for control bodies (16 KiB keeps one read small no
#: matter how large the declared body is).
_CONTROL_BODY_CHUNK = 16 * 1024


class ControlBodyError(Exception):
    """Control-body read failure carrying an HTTP-style ``status``.

    ``status`` is 400 for a malformed ``Content-Length`` or a truncated /
    stalled body, 408 when the monotonic deadline expires first, and 413
    when the declared length exceeds the caller-supplied ceiling.
    """

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


class CommitViolationError(Exception):
    """Raised when an HTTP error is attempted after the response committed."""


def _control_declared_length(headers) -> int:
    """Parse Content-Length case-insensitively; raise ControlBodyError(400).

    Never touches the body stream: pure header validation so callers can
    reject garbage without consuming a byte.
    """
    raw = None
    if headers is not None:
        get = getattr(headers, "get", None)
        if callable(get):
            for key in ("Content-Length", "content-length", "CONTENT-LENGTH"):
                try:
                    value = get(key)
                except Exception:
                    value = None
                if value is not None:
                    raw = value
                    break
            else:
                # Mapping with other casing: fall back to a linear scan.
                try:
                    items = headers.items()
                except Exception:
                    items = None
                if items is not None:
                    for k, v in items:
                        try:
                            match = isinstance(k, str) and k.lower() == "content-length"
                        except Exception:
                            match = False
                        if match:
                            raw = v
                            break
        else:
            try:
                raw = headers["Content-Length"]
            except Exception:
                raw = None
    if raw is None:
        raise ControlBodyError("missing Content-Length", status=400)
    if isinstance(raw, int) and not isinstance(raw, bool):
        length = raw
    elif isinstance(raw, str):
        text = raw.strip()
        if not text or not text.isdigit():
            raise ControlBodyError(
                "invalid Content-Length: %r" % (raw,), status=400
            )
        try:
            length = int(text, 10)
        except ValueError:
            raise ControlBodyError(
                "invalid Content-Length: %r" % (raw,), status=400
            )
    else:
        raise ControlBodyError(
            "invalid Content-Length: %r" % (raw,), status=400
        )
    if length < 0:
        raise ControlBodyError("negative Content-Length", status=400)
    return length


def _control_transfer_encoding(headers) -> str:
    """Return the raw Transfer-Encoding header value, or "" when absent."""
    if headers is None:
        return ""
    get = getattr(headers, "get", None)
    if callable(get):
        for key in ("Transfer-Encoding", "transfer-encoding"):
            try:
                value = get(key)
            except Exception:
                value = None
            if value is not None:
                return value if isinstance(value, str) else str(value)
        try:
            items = headers.items()
        except Exception:
            return ""
        for k, v in items:
            try:
                match = isinstance(k, str) and k.lower() == "transfer-encoding"
            except Exception:
                match = False
            if match:
                return v if isinstance(v, str) else str(v)
        return ""
    return ""


def read_control_body(rfile, headers, *, max_bytes: int, deadline: float) -> bytes:
    """Read exactly the declared control-body bytes under a bound + deadline.

    Contract:
      * malformed/missing/negative Content-Length -> ControlBodyError(400)
        WITHOUT reading the body;
      * contradictory framing (Transfer-Encoding other than ``identity``
        alongside Content-Length) -> ControlBodyError(400) WITHOUT
        reading: the control plane has no de-chunker, so chunked
        framing must fail closed rather than be misparsed as a flat
        body;
      * declared length > max_bytes -> ControlBodyError(413) WITHOUT
        reading the body into memory;
      * body read incrementally in bounded chunks; an incomplete stream
        (premature EOF) raises ControlBodyError(400) and an expired
        monotonic deadline raises ControlBodyError(408) -- never hangs;
      * success returns exactly the declared bytes.
    """
    transfer = _control_transfer_encoding(headers)
    if transfer and any(
        token.strip().lower() not in ("", "identity")
        for token in transfer.split(",")
    ):
        raise ControlBodyError(
            "conflicting Transfer-Encoding with Content-Length: %r"
            % (transfer,),
            status=400,
        )
    declared = _control_declared_length(headers)
    if declared > max_bytes:
        raise ControlBodyError(
            "control body %d bytes exceeds %d byte ceiling"
            % (declared, max_bytes),
            status=413,
        )
    if declared == 0:
        return b""
    out = bytearray()
    remaining = declared
    fileno = None
    get_fileno = getattr(rfile, "fileno", None)
    if callable(get_fileno):
        try:
            fileno = get_fileno()
        except Exception:
            fileno = None
    # ``rfile`` is normally a buffered reader: bytes already pulled into
    # its userspace buffer are invisible to ``select`` on the raw fd, so
    # polling first would sleep through the deadline despite the body
    # being available in-process. ``peek`` reports those bytes without a
    # syscall -- but when the buffer is EMPTY, ``peek`` itself issues one
    # raw read, which blocks indefinitely on a stalled sender. Guard it
    # by flipping the fd non-blocking just for the peek: a dry fd then
    # raises ``BlockingIOError`` immediately instead of hanging, and the
    # deadline below stays authoritative. The fd is always restored.
    peek = getattr(rfile, "peek", None)
    if not callable(peek):
        peek = None
    # ``read1`` consumes already-buffered bytes without a syscall and
    # otherwise performs at most ONE raw read; a plain ``read(n)`` may
    # block filling ``n`` even when the buffer already holds bytes, so a
    # stalled sender would hang past the deadline instead of raising
    # 408. Fall back to ``read`` only when ``read1`` is unavailable
    # (the readiness gate above still bounds it).
    read_chunk = getattr(rfile, "read1", None)
    if not callable(read_chunk):
        read_chunk = rfile.read
    while remaining > 0:
        now = time.monotonic()
        timeout = deadline - now
        if timeout <= 0:
            raise ControlBodyError("control body deadline exceeded", status=408)
        buffered = b""
        if peek is not None:
            blocking: bool | None = None
            if fileno is not None:
                try:
                    blocking = os.get_blocking(fileno)
                    if blocking:
                        os.set_blocking(fileno, False)
                except OSError:
                    blocking = None
            try:
                buffered = peek(1)
            except BlockingIOError:
                buffered = b""
            except Exception:
                buffered = b""
            finally:
                if blocking:
                    try:
                        os.set_blocking(fileno, True)
                    except OSError:
                        pass
        if fileno is not None and not buffered:
            try:
                readable, _, _ = select.select([fileno], [], [], timeout)
            except (OSError, ValueError):
                readable = [fileno]
            if not readable:
                raise ControlBodyError(
                    "control body deadline exceeded", status=408
                )
            # Re-check the deadline after the poll so a wake at expiry does
            # not issue a final blocking read.
            if time.monotonic() >= deadline:
                raise ControlBodyError(
                    "control body deadline exceeded", status=408
                )
        try:
            chunk = read_chunk(min(_CONTROL_BODY_CHUNK, remaining))
        except TimeoutError as exc:
            raise ControlBodyError(
                "control body read timed out: %s" % (exc,), status=408
            ) from exc
        except OSError as exc:
            raise ControlBodyError(
                "control body read failed: %s" % (exc,), status=400
            ) from exc
        if not chunk:
            raise ControlBodyError(
                "control body truncated: got %d of %d bytes"
                % (declared - remaining, declared),
                status=400,
            )
        out += chunk
        remaining -= len(chunk)
        if remaining < 0:  # defensive: a short-circuiting rfile over-served
            del out[declared:]
            remaining = 0
    return bytes(out)


class ResponseCommit:
    """Tracks whether an HTTP response has committed to the connection.

    Once headers or any body byte has been handed to the transport, writing
    a second HTTP error status line onto the same connection would corrupt
    the stream. The HTTP layer marks each send through this tracker and
    calls :meth:`check_can_send_error` before emitting an error page.
    """

    def __init__(self):
        self._headers_committed = False
        self._bytes_committed = 0

    def commit_headers(self) -> None:
        self._headers_committed = True

    def commit_bytes(self, n: int) -> None:
        try:
            count = int(n)
        except Exception:
            count = 0
        if count > 0:
            self._bytes_committed += count

    @property
    def committed(self) -> bool:
        return self._headers_committed or self._bytes_committed > 0

    @property
    def bytes_committed(self) -> int:
        return self._bytes_committed

    def check_can_send_error(self) -> None:
        if self.committed:
            raise CommitViolationError(
                "response already committed; cannot send an HTTP error"
            )


class BufferedByteBudget:
    """Process-wide cap on buffered bytes held by concurrent streams.

    ``acquire(nbytes, timeout)`` blocks (with a monotonic timeout) while
    ``used + nbytes`` would exceed the ceiling, then returns a releaser
    token. The token is idempotent and usable as a context manager so
    ``with budget.acquire(n):`` always releases on normal exit, exception,
    or cancellation paths.
    """

    def __init__(self, total_bytes: int):
        if isinstance(total_bytes, bool) or not isinstance(total_bytes, int):
            raise TypeError("total_bytes must be an int")
        if total_bytes < 0:
            raise ValueError("total_bytes must be >= 0")
        self._total = total_bytes
        self._used = 0
        self._cond = threading.Condition()

    @property
    def total(self) -> int:
        return self._total

    @property
    def total_bytes(self) -> int:
        return self._total

    @property
    def used(self) -> int:
        with self._cond:
            return self._used

    @property
    def usage(self) -> int:
        with self._cond:
            return self._used

    @property
    def available(self) -> int:
        with self._cond:
            return self._total - self._used

    def acquire(self, nbytes: int, timeout=None):
        if isinstance(nbytes, bool) or not isinstance(nbytes, int):
            raise TypeError("nbytes must be an int")
        if nbytes < 0:
            raise ValueError("nbytes must be >= 0")
        if nbytes > self._total:
            raise ValueError(
                "request %d bytes exceeds budget total %d" % (nbytes, self._total)
            )
        if timeout is not None:
            timeout = float(timeout)
            if timeout < 0:
                raise TimeoutError("buffered-byte budget acquire timed out")
        budget = self
        if nbytes == 0:
            return budget._Lease(budget, 0, acquired=True)
        with self._cond:
            if timeout is None:
                while self._used + nbytes > self._total:
                    self._cond.wait()
            else:
                stop = time.monotonic() + timeout
                while self._used + nbytes > self._total:
                    remaining = stop - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(
                            "buffered-byte budget exhausted: "
                            "need %d bytes, %d available of %d"
                            % (nbytes, self._total - self._used, self._total)
                        )
                    self._cond.wait(timeout=remaining)
            self._used += nbytes
        return budget._Lease(budget, nbytes, acquired=True)

    def _release(self, nbytes: int) -> None:
        with self._cond:
            self._used -= nbytes
            if self._used < 0:
                self._used = 0
            self._cond.notify_all()

    class _Lease:
        """Idempotent releaser token; also a context manager."""

        def __init__(self, budget, nbytes: int, acquired: bool):
            self._budget = budget
            self._nbytes = nbytes
            self._released = not acquired
            self._lock = threading.Lock()

        @property
        def nbytes(self) -> int:
            return self._nbytes

        def release(self) -> None:
            with self._lock:
                if self._released:
                    return
                self._released = True
            if self._nbytes:
                self._budget._release(self._nbytes)

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            self.release()
            return False
