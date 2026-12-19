"""Lease-supervisor renewal synchronization.

The supervisor's in-flight renewal guard must mean what it says: "a
renewal RPC is currently running against this grant". The terminal
settlement path uses that guard so a renewal can never race a released
grant.

The previous implementation used ``threading.Event`` with
``not self._renewing.wait(timeout)``. ``Event.wait()`` blocks until the
event is SET, so the guard's signal was inverted:

* with NO renewal in flight the event was CLEAR, so ``wait()`` slept for
  the whole timeout and then reported "not finished";
* with a renewal IN FLIGHT the event was SET, so ``wait()`` returned
  IMMEDIATELY and reported "no renewal in flight".

The result was a clean release sleeping ~2s on every request, and a
blocked renewal never actually being waited for.

These tests pin the correct semantics:

* no renewal in flight -> the wait returns IMMEDIATELY and reports
  "finished";
* a renewal in flight -> the wait BLOCKS until the renewal completes
  and reports "finished";
* a renewal that never completes -> the wait TIMES OUT and reports
  "not finished" (never a false claim of synchronization);
* a blocked renewal at terminal settlement -> the holder RETAINS the
  lease uncertainty.
"""
from __future__ import annotations

import threading
import time

from gateway.runtime.coordinator_admission import (
    AdmissionHolder, _GoLeaseSupervisor,
)


class _FakeTicket:
    def __init__(self, reservation_id="rsv-1", lease_ttl_ms=300) -> None:
        self.reservation_id = reservation_id
        self.epoch = 1
        self.queue_token = ""
        self.lease_ttl_ms = lease_ttl_ms


class _FakeHolder:
    def __init__(self, held=True) -> None:
        self.held = held


class _BlockingAuthority:
    """A renewal double that blocks until released."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.renewals: list = []

    def renew(self, ticket, additional_ttl_ms=60000):
        self.entered.set()
        self.release.wait(10.0)
        self.renewals.append(ticket)
        return type("R", (), {"ok": True, "lease_deadline_unix_nano": 1})()


def _supervisor(authority, ticket=None, holder=None, interval_s=0.05):
    ticket = ticket if ticket is not None else _FakeTicket()
    holder = holder if holder is not None else _FakeHolder()
    return _GoLeaseSupervisor(holder, authority, ticket,
                              interval_s=interval_s,
                              additional_ttl_ms=300)


def test_wait_returns_immediately_when_no_renewal_in_flight():
    """The no-renewal fast path must NOT sleep out the timeout."""
    authority = _BlockingAuthority()
    supervisor = _supervisor(authority)
    supervisor.start()
    try:
        started = time.monotonic()
        finished = supervisor.wait_for_renewal(timeout_s=2.0)
        elapsed = time.monotonic() - started
        assert finished is True, "no renewal in flight means quiescent"
        assert elapsed < 0.5, (
            "the no-renewal fast path slept %.3fs; it must return "
            "immediately" % elapsed)
    finally:
        authority.release.set()
        supervisor.stop()


def test_wait_blocks_until_in_flight_renewal_completes():
    """A renewal in flight must actually be waited for."""
    authority = _BlockingAuthority()
    supervisor = _supervisor(authority)
    supervisor.start()
    try:
        assert authority.entered.wait(3.0), "renewal never started"
        result = {}

        def _waiter():
            result["finished"] = supervisor.wait_for_renewal(timeout_s=5.0)

        thread = threading.Thread(target=_waiter)
        thread.start()
        time.sleep(0.2)
        # The renewal is still blocked: the waiter must still be
        # waiting, not already returned.
        assert not result.get("finished"), (
            "the wait returned while a renewal was still in flight")
        authority.release.set()
        thread.join(5.0)
        assert result.get("finished") is True, (
            "the wait must report quiescence once the renewal completed")
    finally:
        authority.release.set()
        supervisor.stop()


def test_wait_times_out_and_does_not_claim_synchronization():
    """A renewal that never completes must NOT be reported as finished."""
    authority = _BlockingAuthority()
    supervisor = _supervisor(authority)
    supervisor.start()
    try:
        assert authority.entered.wait(3.0), "renewal never started"
        started = time.monotonic()
        finished = supervisor.wait_for_renewal(timeout_s=0.3)
        elapsed = time.monotonic() - started
        assert finished is False, (
            "a blocked renewal must report the wait as TIMED OUT, never "
            "as completed synchronization")
        assert elapsed >= 0.25, "the bounded wait returned too early"
    finally:
        authority.release.set()
        supervisor.stop()


def test_stop_reports_unfinished_when_a_renewal_is_blocked():
    """stop() must distinguish quiescence from a timed-out renewal."""
    authority = _BlockingAuthority()
    supervisor = _supervisor(authority)
    supervisor.start()
    try:
        assert authority.entered.wait(3.0), "renewal never started"
        # A renewal is in flight and blocked: stop() must NOT report
        # confirmed quiescence.
        assert supervisor.stop() is False, (
            "stop() reported quiescence while a renewal was still "
            "in flight")
        assert supervisor.uncertain is True, (
            "a blocked renewal must leave the lease uncertain")
    finally:
        authority.release.set()
        supervisor.stop()


def test_holder_retains_uncertainty_when_a_renewal_is_blocked():
    """Terminal settlement must retain the uncertainty on the HOLDER.

    The holder discards the supervisor reference at settlement. If the
    uncertainty lived only on the supervisor, discarding it would
    silently forget that a renewal was still in flight against the
    grant being released.
    """
    authority = _BlockingAuthority()
    holder = AdmissionHolder(None, client="c", route_model="m", priority=0)
    # The supervisor only renews while the holder is EXECUTABLE, so the
    # holder must hold a live ticket for the renewal to start.
    holder.ticket = _FakeTicket()
    holder.released = False
    supervisor = _GoLeaseSupervisor(holder, authority, _FakeTicket(),
                                    interval_s=0.05, additional_ttl_ms=300,
                                    join_timeout_s=0.3)
    holder._lease_supervisor = supervisor
    supervisor.start()
    try:
        assert authority.entered.wait(3.0), "renewal never started"
        holder.stop_lease_supervisor()
        assert holder.lease_uncertain is True, (
            "the holder must retain the uncertainty observed while a "
            "renewal was still in flight")
    finally:
        authority.release.set()
        supervisor.stop()


def test_clean_settlement_does_not_sleep():
    """A clean terminal settlement must not add a 2s request latency."""
    authority = _BlockingAuthority()
    holder = AdmissionHolder(None, client="c", route_model="m", priority=0)
    holder.ticket = _FakeTicket()
    holder.released = False
    supervisor = _GoLeaseSupervisor(holder, authority, _FakeTicket(),
                                    interval_s=0.05, additional_ttl_ms=300,
                                    join_timeout_s=2.0)
    holder._lease_supervisor = supervisor
    # No renewal was ever started: the thread is idle in its sleep.
    supervisor.start()
    try:
        started = time.monotonic()
        holder.stop_lease_supervisor()
        elapsed = time.monotonic() - started
        assert elapsed < 0.5, (
            "a clean settlement slept %.3fs; it must return immediately" %
            elapsed)
        assert holder.lease_uncertain is False, (
            "a clean settlement must not manufacture uncertainty")
    finally:
        supervisor.stop()
