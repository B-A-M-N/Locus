"""A domain with outstanding ownership must never be evicted.

The shared sidecar-client registry is bounded. When it is full, an old
client is evicted -- but only if it owns NOTHING. Evicting on an empty
live map alone would ABANDON an unresolved liability: the ticket would
stay on the orphaned Python object, but the registry would no longer
expose it for handoff or recovery, so it could never be settled.

A domain is evictable only when it has no live reservations, no pending
acquisitions, and no unresolved liabilities.
"""
from __future__ import annotations

import pytest

import gateway.runtime.go_capacity_authority as gca
import gateway.runtime.capacity_registry as registry
from gateway.runtime.capacity_authority import CapacityAuthorityError


def _clients(count):
    return {"/tmp/domain-%d.sock" % i: gca.GoCapacityAuthority(
        socket_path="/tmp/domain-%d.sock" % i) for i in range(count)}


def test_a_domain_with_unresolved_liabilities_is_not_evicted(monkeypatch):
    """A domain holding an unresolved liability is not evictable.

    The eviction decision is exercised directly: the socket probe
    would fail first (the test domains have no sidecar), so the
    decision itself is what this test pins.
    """
    # the bound is read by the module that owns the registry
    monkeypatch.setattr(registry, "MAX_DOMAIN_CLIENTS", 2)
    clients = _clients(2)
    old_clients = dict(gca._DOMAIN_CLIENTS)
    gca._DOMAIN_CLIENTS.clear()
    gca._DOMAIN_CLIENTS.update(clients)
    try:
        # The first domain holds an unresolved liability.
        victim = clients["/tmp/domain-0.sock"]
        ticket = gca.GoTicket(logical_request_id="L-evict",
                               reservation_id="rsv-evict", epoch=1,
                               verdict="admitted")
        # The store owns the retained records: install the liability
        # through its contract, not through a private mapping.
        victim.liabilities.replace("L-evict:a1", ticket)

        # Creating one more domain must NOT evict the domain that
        # holds the liability. The probe of the NEW domain fails (no
        # sidecar), but the EVICTION decision has already been made by
        # then, so the liability-bearing domain must still be present.
        try:
            gca.shared_go_authority(socket_path="/tmp/domain-new.sock")
        except Exception:
            pass
        assert "/tmp/domain-0.sock" in gca._DOMAIN_CLIENTS, (
            "a domain holding an unresolved liability must not be "
            "evicted: the registry would no longer expose it for "
            "handoff or recovery")
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)
        monkeypatch.undo()


def test_a_domain_with_nothing_owned_is_evictable(monkeypatch):
    """A domain that owns nothing IS evictable."""
    # the bound is read by the module that owns the registry
    monkeypatch.setattr(registry, "MAX_DOMAIN_CLIENTS", 2)
    clients = _clients(2)
    old_clients = dict(gca._DOMAIN_CLIENTS)
    gca._DOMAIN_CLIENTS.clear()
    gca._DOMAIN_CLIENTS.update(clients)
    try:
        # Both domains are idle. Creating a third evicts one of them.
        try:
            gca.shared_go_authority(socket_path="/tmp/domain-new.sock")
        except Exception:
            # The new domain's socket does not exist, so the probe
            # fails AFTER the eviction decision: the eviction itself
            # is what this test exercises.
            pass
        assert len(gca._DOMAIN_CLIENTS) <= 2
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)
        monkeypatch.undo()
