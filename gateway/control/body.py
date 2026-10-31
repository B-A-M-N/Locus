"""Bounded and deadline-aware operator control request body parsing."""
from __future__ import annotations

import errno
import os
import select
import socket
import threading
import time
from typing import Any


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


