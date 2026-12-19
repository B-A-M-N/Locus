"""http.client response reader with readiness-visible buffered bytes."""
from __future__ import annotations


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

    #: One would-block wait polls for readiness at this quantum. A
    #: blocking read waits just the same; the quantum exists so the wait
    #: is a poll rather than an uninterruptible syscall.
    _WOULD_BLOCK_POLL_S = 0.25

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
        if data is None:
            # A non-blocking WOULD-BLOCK is not an end of stream. A
            # blocking read reads back empty only at a real EOF, so
            # mapping None to b"" ends a LIVE stream mid-flight: the
            # pump then classifies a clean end, the attempt settles as
            # an uncertain upstream outcome, the lease is released, and
            # the close-with-unread-data resets the provider's
            # connection under it. Wait for readiness and read again.
            data = self._read_after_would_block(n)
        return data if data else b""

    def _read_after_would_block(self, n):
        """Wait until the source is readable or at EOF, then read once."""
        import select as _select
        import time as _time

        sock = getattr(self._raw, "_sock", None)
        while True:
            if sock is not None:
                try:
                    readable, _, _ = _select.select(
                        [sock], [], [], self._WOULD_BLOCK_POLL_S)
                except (OSError, ValueError):
                    return b""
                if not readable:
                    continue
            else:
                # No selectable socket behind this raw handle: wait, then
                # read again, so a would-block still cannot pass as EOF.
                _time.sleep(self._WOULD_BLOCK_POLL_S)
            data = self._raw.read(n)
            if data is None:
                continue
            return data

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
    # The window must NOT leave the socket non-blocking. A would-block on
    # a non-blocking socket reads back empty (SocketIO.read returns None,
    # a BufferedReader.read1 returns b"") and the relay classifies that as
    # a clean end of stream -- so a live stream ends mid-flight and the
    # attempt settles as an uncertain upstream outcome while the provider
    # is still writing. If the restore did not take effect, leave the
    # response untouched: the reader is an optimization, never a trade of
    # streaming correctness for buffered-byte visibility.
    try:
        if sock.gettimeout() != previous_timeout:
            return response
    except OSError:
        return response
    try:
        response.fp = _AccountedUpstreamReader(raw, initial, keepalive=fp)
    except Exception:
        return response
    return response

