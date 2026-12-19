"""Request-owned Go lease renewal lifecycle shared by HTTP and batch."""
from __future__ import annotations

import threading
import time
from typing import Any, Optional


class GoLeaseSupervisor:
    """Request-owned supervisor that renews one Go reservation's lease.

    The Go authority's lease is the authority's record that a permit is
    still held. The default lease is short (60s) and a streaming
    request can outlive it, so the lease must be renewed while the work
    is executable.

    Design constraints (from the contract):

    - Renewal is active only while the work is EXECUTABLE. An unowned
      queue wait holds no lease to renew.
    - The supervisor is owned by ONE admission holder and is stopped at
      terminal settlement, so a renewal can never race a released
      grant.
    - A failed renewal is AMBIGUOUS: the lease may or may not have been
      extended. The supervisor stops claiming the lease is healthy and
      records the uncertainty; it never claims the upstream stopped.
    - Cancellation is prompt: the supervisor wakes on stop() rather than
      waiting out its sleep interval.

    One thread per supervised request is acceptable here: the holder is
    already a request-owned object with a bounded lifetime, and a
    shared scheduler would add a second scheduling authority for lease
    timing. The thread is a daemon and always terminates.
    """

    def __init__(self, holder: Any, authority: Any, ticket: Any,
                 interval_s: float = 20.0,
                 additional_ttl_ms: int = 60000,
                 join_timeout_s: float = 2.0) -> None:
        self._holder = holder
        self._authority = authority
        self._ticket = ticket
        self._interval_s = max(1.0, float(interval_s))
        self._additional_ttl_ms = int(additional_ttl_ms or 60000)
        # The bounded wait for the renewal loop to finish. A renewal
        # RPC that outlives it leaves the lease's health UNKNOWN, and
        # the holder retains that uncertainty.
        self._join_timeout_s = max(0.1, float(join_timeout_s))
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._uncertain = False
        self._renewals = 0
        self._lock = threading.Lock()
        # The in-flight renewal guard.
        #
        # A Condition -- NOT an Event -- because the signal this needs
        # means "the in-flight renewal has FINISHED", which is the
        # opposite of what Event.wait() waits for.
        #
        # ``threading.Event.wait()`` blocks until the event is SET.
        # The old code used a "renewing" Event and wrote
        # ``not self._renewing.wait(timeout)``: with no renewal in
        # flight the event was CLEAR, so wait() slept for the whole
        # timeout and then returned False (the helper reported "not
        # finished"); with a renewal in flight the event was SET, so
        # wait() returned IMMEDIATELY (the helper reported "no renewal
        # in flight") -- exactly backwards. The settlement path
        # therefore slept ~2s on every clean release and did not
        # actually wait for a blocked renewal.
        #
        # The Condition's predicate is "no renewal is in flight", and
        # it is notified whenever a renewal starts or finishes. A
        # waiter therefore blocks exactly while a renewal is in
        # flight, and returns immediately when there is none.
        self._renew_cond = threading.Condition(threading.Lock())
        self._renew_in_flight = False

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="go-lease-supervisor", daemon=True)
        self._thread.start()

    def stop(self) -> bool:
        """Stop the supervisor. Idempotent, and prompt.

        Returns True when the renewal loop is confirmed FINISHED (the
        in-flight renewal completed or never started) and False when a
        renewal is still running after the bounded wait.

        The return value matters: the holder must not report a clean
        lease when a renewal RPC is still in flight, and it must
        RETAIN the uncertainty an ambiguous renewal observed rather than
        discarding it with the supervisor.
        """
        self._stop.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=self._join_timeout_s)
        finished = thread is None or not thread.is_alive()
        if finished:
            self._thread = None
        else:
            # The loop is still running: the thread reference is kept
            # so the holder can observe it later, and the uncertainty
            # the renewal may have observed is retained.
            with self._lock:
                self._uncertain = True
        # A joined thread is NOT proof that the renewal RPC finished:
        # the thread may have been blocked inside the RPC when the join
        # timed out. Ask the in-flight guard directly, so "confirmed
        # quiescence" means the renewal actually completed (or never
        # started) -- never merely "the thread is gone".
        if finished and not self.wait_for_renewal(
                timeout_s=self._join_timeout_s):
            finished = False
            with self._lock:
                self._uncertain = True
        return finished

    def wait_for_renewal(self, timeout_s: float = 2.0) -> bool:
        """Wait (bounded) for an in-flight renewal to finish.

        Returns True when the in-flight renewal has FINISHED (or none
        was ever in flight). Returns False when the wait TIMED OUT
        with a renewal still running -- the caller must then treat the
        lease as uncertain, because a renewal RPC is still in flight
        against a grant that is being released.

        The terminal settlement path uses this so a renewal RPC cannot
        still be running against a grant that is being released, and so
        a CLEAN release (no renewal in flight) returns immediately
        instead of sleeping out the timeout.
        """
        deadline = max(0.0, float(timeout_s))
        with self._renew_cond:
            if not self._renew_in_flight:
                # Fast path: nothing is in flight. Do not sleep.
                return True
            # Wait for the predicate "no renewal in flight" to become
            # true, bounded by the timeout.
            end = time.monotonic() + deadline
            while self._renew_in_flight:
                remaining = end - time.monotonic()
                if remaining <= 0:
                    return False
                self._renew_cond.wait(remaining)
            return True

    def _renewal_started(self) -> None:
        """Mark an in-flight renewal (called with the condition held)."""
        with self._renew_cond:
            self._renew_in_flight = True

    def _renewal_finished(self) -> None:
        """Mark the in-flight renewal complete and wake every waiter."""
        with self._renew_cond:
            self._renew_in_flight = False
            self._renew_cond.notify_all()

    @property
    def uncertain(self) -> bool:
        """Whether the lease's health is no longer confidently known."""
        with self._lock:
            return self._uncertain

    @property
    def renewals(self) -> int:
        with self._lock:
            return self._renewals

    def _run(self) -> None:
        while not self._stop.wait(self._interval_s):
            # The holder may have released the grant: never renew a
            # released reservation.
            try:
                if not getattr(self._holder, "held", False):
                    return
            except Exception:
                return
            self._renewal_started()
            try:
                self._authority.renew(self._ticket,
                                      additional_ttl_ms=self._additional_ttl_ms)
            except Exception:
                # AMBIGUOUS: the renewal's outcome is unknown. Stop
                # treating the lease as confidently healthy, and never
                # claim the upstream work stopped.
                with self._lock:
                    self._uncertain = True
                return
            finally:
                self._renewal_finished()
            with self._lock:
                self._renewals += 1


__all__ = ["GoLeaseSupervisor"]
