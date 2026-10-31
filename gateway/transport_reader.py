"""Raw upstream readers with deadlines and byte accounting."""
from __future__ import annotations

import errno
import http.client
import os
import select
import socket
import threading
import time
from typing import Any, Optional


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



from gateway.transport_accounted_reader import (
    _AccountedRawShim, _AccountedUpstreamReader,
    _BufferedSocketReadiness, _install_accounted_upstream_reader,
)
