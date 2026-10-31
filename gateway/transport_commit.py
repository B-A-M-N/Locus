"""Downstream commitment tracking and shared buffered-byte budget."""
from __future__ import annotations

import threading
import time

from gateway.control.body import CommitViolationError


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
