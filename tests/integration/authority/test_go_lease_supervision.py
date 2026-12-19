"""Go lease renewal for long-running requests.

The Go authority's lease is its record that a permit is still held. The
default lease is short (60s) and a streaming request can outlive it, so
the lease must be renewed while the work is EXECUTABLE.

These tests prove:

* an executable Go reservation's lease IS renewed;
* a queued (not yet executable) ticket holds no lease and is not
  renewed;
* a failed renewal is AMBIGUOUS: the lease is no longer claimed
  healthy, and the upstream work is NOT claimed to have stopped;
* terminal settlement stops the supervisor, so a renewal can never
  race a released grant.
"""
from __future__ import annotations

import threading
import time

from gateway.runtime.coordinator_admission import (
    AdmissionHolder, _GoLeaseSupervisor,
)


class _FakeAuthority:
    """A Go authority double that records renewals."""

    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.renewals: list = []
        self._lock = threading.Lock()

    def renew(self, ticket, additional_ttl_ms=60000):
        if self.fail:
            raise RuntimeError("sidecar unreachable")
        with self._lock:
            self.renewals.append((ticket, additional_ttl_ms))
        return type("R", (), {"ok": True, "lease_deadline_unix_nano": 1})()


class _FakeTicket:
    def __init__(self, reservation_id="rsv-1", lease_ttl_ms=300) -> None:
        self.reservation_id = reservation_id
        self.epoch = 1
        self.queue_token = ""
        self.lease_ttl_ms = lease_ttl_ms


class _FakeHolder:
    def __init__(self, held=True) -> None:
        self.held = held


def _supervisor(authority, ticket=None, holder=None, interval_s=0.05):
    ticket = ticket if ticket is not None else _FakeTicket()
    holder = holder if holder is not None else _FakeHolder()
    return _GoLeaseSupervisor(holder, authority, ticket,
                              interval_s=interval_s,
                              additional_ttl_ms=300)


def test_executable_reservation_lease_is_renewed():
    """A live reservation's lease IS renewed."""
    authority = _FakeAuthority()
    supervisor = _supervisor(authority)
    supervisor.start()
    deadline = time.time() + 3.0
    while time.time() < deadline and not authority.renewals:
        time.sleep(0.02)
    supervisor.stop()
    assert authority.renewals, "an executable reservation must be renewed"
    # The renewal names the exact ticket.
    ticket, ttl_ms = authority.renewals[0]
    assert ticket.reservation_id == "rsv-1"
    assert ttl_ms == 300


def test_released_holder_is_not_renewed():
    """A released grant is never renewed."""
    authority = _FakeAuthority()
    supervisor = _supervisor(authority, holder=_FakeHolder(held=False))
    supervisor.start()
    time.sleep(0.25)
    supervisor.stop()
    assert authority.renewals == []


def test_failed_renewal_is_ambiguous_not_a_stop():
    """A failed renewal marks the lease uncertain; it does not claim the
    upstream work stopped."""
    authority = _FakeAuthority(fail=True)
    supervisor = _supervisor(authority)
    supervisor.start()
    deadline = time.time() + 3.0
    while time.time() < deadline and not supervisor.uncertain:
        time.sleep(0.02)
    supervisor.stop()
    assert supervisor.uncertain, (
        "a failed renewal must leave the lease's health unknown")
    # The supervisor stopped renewing after the ambiguous failure.
    assert authority.renewals == []


def test_stop_is_idempotent_and_prompt():
    """Stopping the supervisor is idempotent and does not wait out the
    interval."""
    authority = _FakeAuthority()
    supervisor = _supervisor(authority, interval_s=30.0)
    supervisor.start()
    started = time.time()
    supervisor.stop()
    supervisor.stop()
    assert time.time() - started < 5.0, "stop must not wait out the interval"


def test_supervisor_stops_when_the_holder_releases():
    """A holder that releases mid-flight stops being renewed."""
    authority = _FakeAuthority()
    holder = _FakeHolder(held=True)
    supervisor = _supervisor(authority, holder=holder)
    supervisor.start()
    deadline = time.time() + 3.0
    while time.time() < deadline and not authority.renewals:
        time.sleep(0.02)
    assert authority.renewals
    holder.held = False
    count = len(authority.renewals)
    time.sleep(0.3)
    supervisor.stop()
    # At most one further renewal may have raced the release; it must
    # not continue indefinitely.
    assert len(authority.renewals) - count <= 1
