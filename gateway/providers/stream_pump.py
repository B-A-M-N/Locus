"""Incremental, cancelable, budgeted response stream pumping."""
from __future__ import annotations

import urllib.error
from dataclasses import dataclass
from typing import Any, Optional

from gateway.transport import transport_diagnostic_suffix


@dataclass(frozen=True)
class StreamPumpResult:
    """Terminal state of one incremental stream relay.

    ``outcome`` is ``completed`` | ``cancelled`` | ``over_budget`` |
    ``read_error``. The pump never raises for transport conditions;
    the caller maps the outcome to its own error vocabulary. The
    upstream handle is always closed and every budget byte released
    before this is returned.
    """

    outcome: str
    bytes_read: int = 0
    chunks: int = 0
    error: Optional[str] = None


class _PumpBox:
    """Mutable outcome of one pump run (generators cannot return by ref)."""

    __slots__ = ("outcome", "error", "bytes_read", "chunks")

    def __init__(self) -> None:
        self.outcome = "completed"
        self.error: Optional[str] = None
        self.bytes_read = 0
        self.chunks = 0


class PumpWaitAborted(Exception):
    """The wait-tick aborted a blocked pump read (request thread).

    Raised by an ``on_wait_tick`` callback to stop the relay promptly
    (precommit stall deadline, downstream disconnect observed while
    idle). Caught by the pump and reported as ``cancelled``, never as
    a transport ``read_error``.
    """


def _read_with_tick(raw: Any, read_size: int, *,
                    on_wait_tick: Any = None,
                    cancel_check: Any = None,
                    on_wait_capability: Any = None) -> bytes:
    """Blocking read with 0.25s-granularity wait ticks (request thread).

    Used only when ``on_wait_tick`` is installed AND the raw handle
    exposes a selectable socket; otherwise a plain blocking read with
    exactly the legacy behavior. Each empty poll invokes the tick on
    the request thread (the gate lock is never held across it): the
    tick returning ``False`` -- or raising :class:`PumpWaitAborted` --
    aborts the pump as cancelled. Silence beyond the socket's own
    timeout preserves the legacy read-timeout failure.

    Bounded skew: buffered-reader over-read can delay an already
    available chunk by up to one 0.25s poll quantum; EOF/FIN surfaces
    immediately (readable) so completion is never delayed.
    """
    def _report_wait_mode(mode: str) -> None:
        if on_wait_capability is None:
            return
        try:
            on_wait_capability(mode)
        except Exception:
            pass

    if on_wait_tick is None:
        _report_wait_mode("disabled")
        return _read_available(raw, read_size)
    try:
        from gateway.transport import _transport_socket as _tsock
        sock = _tsock(raw)
    except Exception:
        sock = None
    if sock is not None:
        try:
            sock.fileno()
        except Exception:
            sock = None
    if sock is None:
        _report_wait_mode("socket_unavailable")
        return _read_available(raw, read_size)
    _report_wait_mode("selectable")

    def _has_pending(s: Any) -> bool:
        pending = getattr(s, "pending", None)
        if not callable(pending):
            return False
        try:
            return bool(pending())
        except Exception:
            return False

    try:
        sock_timeout = sock.gettimeout()
        idle_cap = (None if sock_timeout is None
                    else max(0.0, float(sock_timeout)))
    except Exception:
        idle_cap = None
    import select as _select
    import time as _time
    quiet_since = _time.monotonic()
    while True:
        if cancel_check is not None:
            try:
                if cancel_check():
                    raise PumpWaitAborted("cancelled by downstream")
            except PumpWaitAborted:
                raise
            except Exception:
                pass
        # Buffered bytes are served immediately and never starve behind
        # the readiness poll: the accounted reader (installed by
        # _finish_stream) reports them through pending(), and a direct
        # read serves them without touching the socket timeout (which
        # must never be shortened: a timed-out SocketIO is unusable).
        if _has_pending(sock):
            return _read_available(raw, read_size)
        remaining = None
        if idle_cap is not None:
            remaining = max(
                0.0, idle_cap - (_time.monotonic() - quiet_since))
            if remaining <= 0:
                return _read_available(raw, read_size)
        try:
            readable, _, _ = _select.select(
                [sock], [], [],
                (min(0.25, remaining)
                 if remaining is not None else 0.25))
        except (OSError, ValueError):
            _report_wait_mode("select_failed")
            return _read_available(raw, read_size)
        if readable:
            return _read_available(raw, read_size)
        try:
            keep = on_wait_tick()
        except PumpWaitAborted:
            raise
        except Exception:
            keep = True
        if keep is False:
            raise PumpWaitAborted("precommit wait aborted")


def _read_available(raw: Any, size: int) -> bytes:
    """Read up to ``size`` bytes, returning as soon as any arrive.

    Handles exposing ``read1()`` (the accounted upstream reader,
    ``http.client`` buffered responses) return promptly with whatever
    is buffered instead of waiting to fill ``size``; handles without
    it keep plain ``read()`` semantics. A failed ``read1`` falls back
    to ``read`` rather than failing the stream.
    """
    read1 = getattr(raw, "read1", None)
    if callable(read1):
        try:
            return read1(size)
        except Exception:
            pass
    return raw.read(size)


def _pump_chunks(raw: Any, box: _PumpBox, *, on_chunk: Any,
                 cancel_check: Any = None,
                 byte_budget: Any = None, budget_timeout: Any = None,
                 max_bytes: int, chunk_size: int = 16384,
                 max_chunks: Any = None,
                 initial_quantum: int = 1,
                 initial_quantum_bytes: int = 0,
                 on_wait_tick: Any = None,
                 on_wait_capability: Any = None) -> Any:
    """Lazily yield upstream chunks as the consumer pulls.

    This is the pump_stream read loop as a generator: bounds, budget
    leases (released per chunk), cancel discipline and close-on-every-
    exit are identical, but bytes flow only as fast as the downstream
    iterator consumes them. The outcome lands in ``box`` when the
    generator exhausts or is closed; the upstream handle is closed in
    every case, including early consumer abandonment.
    """
    prefix_remaining = max(0, int(initial_quantum_bytes or 0))
    try:
        while True:
            if cancel_check is not None and cancel_check():
                box.outcome, box.error = "cancelled", \
                    "cancelled by downstream"
                return
            in_prefix = prefix_remaining > 0
            if in_prefix:
                # First-available-data prefix: request up to the
                # remaining prompt budget (bounded by chunk_size)
                # via read1 semantics, so one ready read coalesces
                # the bytes the old 1-byte reads split apart.
                # Promptness is preserved (read1 returns with what is
                # available) and the prefix bound still limits
                # prompt-mode reads. ``initial_quantum`` stays as a
                # compatibility floor.
                read_size = max(int(initial_quantum or 1), min(
                    prefix_remaining, chunk_size))
            else:
                read_size = chunk_size
            try:
                chunk = _read_with_tick(
                    raw, read_size, on_wait_tick=on_wait_tick,
                    cancel_check=cancel_check,
                    on_wait_capability=on_wait_capability)
            except PumpWaitAborted as exc:
                box.outcome, box.error = "cancelled", str(exc)
                return
            except (urllib.error.URLError, OSError, TimeoutError) as exc:
                box.outcome, box.error = "read_error", \
                    ("stream read failed%s: %s" % (
                        transport_diagnostic_suffix(exc), exc))
                return
            except Exception as exc:  # noqa: BLE - boundary normalizes
                box.outcome, box.error = "read_error", \
                    ("stream read failed%s: %s" % (
                        transport_diagnostic_suffix(exc), exc))
                return
            if not chunk:
                return
            if len(chunk) + box.bytes_read > max_bytes:
                box.outcome, box.error = "over_budget", \
                    "stream exceeded %d buffered bytes" % (max_bytes,)
                return
            # Prefix reads are exempt from max_chunks enforcement:
            # the prefix is already bounded by initial_quantum_bytes.
            if (max_chunks is not None and not in_prefix
                    and box.chunks >= max_chunks):
                box.outcome, box.error = "over_budget", \
                    "stream exceeded %d buffered chunks" % (max_chunks,)
                return
            lease = None
            if byte_budget is not None:
                try:
                    lease = byte_budget.acquire(
                        len(chunk), timeout=budget_timeout)
                except (TimeoutError, ValueError) as exc:
                    box.outcome, box.error = "over_budget", "%s" % (exc,)
                    return
            box.bytes_read += len(chunk)
            box.chunks += 1
            if in_prefix:
                prefix_remaining = max(0, prefix_remaining - len(chunk))
            try:
                keep_going = on_chunk(chunk)
            except Exception as exc:  # noqa: BLE - consumer fault
                box.outcome, box.error = "cancelled", \
                    "downstream consumer failed: %s" % (exc,)
                return
            finally:
                # The chunk is consumed: release its lease now instead
                # of holding every lease to EOF (a break above still
                # runs this finally before leaving the loop).
                if lease is not None:
                    try:
                        lease.release()
                    except Exception:
                        pass
            if keep_going is False:
                box.outcome, box.error = "cancelled", \
                    "cancelled by downstream"
                return
            yield chunk
    finally:
        try:
            raw.close()
        except Exception:
            pass


def pump_stream(raw: Any, *, on_chunk: Any, cancel_check: Any = None,
                byte_budget: Any = None, budget_timeout: Any = None,
                max_bytes: int, chunk_size: int = 16384,
                max_chunks: Any = None,
                initial_quantum: int = 1,
                initial_quantum_bytes: int = 0,
                on_wait_tick: Any = None,
                on_wait_capability: Any = None) -> StreamPumpResult:
    """Relay an upstream byte stream incrementally.

    Reads ``raw`` chunk by chunk, acquiring each chunk from
    ``byte_budget`` (process-wide backpressure) when given, and calls
    ``on_chunk(chunk)`` as bytes arrive -- the consumer observes the
    first byte without waiting for the last, and returning ``False``
    (or ``cancel_check()`` going true) stops the relay. Ordering and
    boundaries are preserved: chunks pass through untouched, in read
    order. Each budget lease is released as its chunk is consumed, so
    the held budget never exceeds one chunk instead of accumulating to
    EOF. ``max_bytes``/``max_chunks`` bound per-request accumulation;
    exceeding them, a read failure, or cancellation all close the
    handle, release the budget, and report a terminal outcome.

    ``initial_quantum_bytes`` enables a prompt-delivery prefix: the
    first that many bytes are read first-available-data style (up to
    the remaining prefix budget per read, ``read1`` when the handle
    exposes it) so the consumer observes early bytes -- and early
    downstream disconnects -- without waiting for the upstream to
    fill a full buffer, and without the 1-byte-read waste that used
    to split the prefix into one chunk per byte. Prefix reads are
    bounded by ``initial_quantum_bytes`` (so they cannot loop
    forever) and exempt from ``max_chunks`` enforcement (they count
    toward it but cannot trip it). Defaults (0) preserve plain
    read-granularity passthrough.

    The loop lives in :func:`_pump_chunks`; this wrapper only drains
    it so every exit path (and its tests) keeps identical semantics.
    """
    box = _PumpBox()
    for _chunk in _pump_chunks(
            raw, box, on_chunk=on_chunk, cancel_check=cancel_check,
            byte_budget=byte_budget, budget_timeout=budget_timeout,
            max_bytes=max_bytes, chunk_size=chunk_size,
            max_chunks=max_chunks, initial_quantum=initial_quantum,
            initial_quantum_bytes=initial_quantum_bytes,
            on_wait_tick=on_wait_tick,
            on_wait_capability=on_wait_capability):
        pass
    return StreamPumpResult(outcome=box.outcome, bytes_read=box.bytes_read,
                            chunks=box.chunks, error=box.error)
