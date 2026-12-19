"""P0-G client slice: pre-RPC handle reservation + liability retention.

Synthetic (scripted transport, no sidecar): proves handle capacity
is refused BEFORE any state-changing RPC (no grant is created just
to be compensated), a losing grant whose settle fails is retained as
an observable unresolved liability (never silently dropped), and the
clean conflict path still settles and refuses with attempt_conflict.
"""
from __future__ import annotations

from typing import Any, Dict, List

import pytest

import gateway.runtime.go_capacity_authority as gca
import gateway.runtime.go_capacity_client as goclient
import gateway.runtime.go_liability_state as golstate
from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
)
from gateway.runtime.go_capacity_authority import GoCapacityAuthority, GoTicket


def make_request(logical: str = "L-liab", attempt: str = "a1") -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical, attempt_id=attempt,
        attempt_kind="initial", client_id="cli", provider_id="prov",
        model_id="m", workload_class="foreground", priority=1,
        runtime_generation=3, policy_generation=3,
        idempotency_key="k-" + attempt)


class FakeTransport(GoCapacityAuthority):
    def __init__(self, script: Dict[str, list]) -> None:
        super().__init__(socket_path="/tmp/no-such-sidecar.sock")
        self.script = {op: list(steps)
                       for op, steps in script.items()}
        self.calls: List[tuple] = []

    def _rpc(self, op: str, body: Dict[str, Any],
             timeout_s: Any = None) -> Dict[str, Any]:
        self.calls.append((op, dict(body)))
        steps = self.script.get(op, [])
        if not steps:
            raise AssertionError(
                "unexpected RPC %r body=%r" % (op, body))
        step = steps.pop(0)
        if step[0] == "ok":
            resp = dict(step[1])
            # Model the real server: release acks echo the released
            # reservation (exact contract — the client requires it).
            if op == "Release" and "reservation_id" not in resp:
                resp["reservation_id"] = body.get("reservation_id", "")
            return resp
        raise CapacityAuthorityError(step[1],
                                     step[2] if len(step) > 2 else "")


def ops_of(go: FakeTransport, op: str) -> List[Dict[str, Any]]:
    return [body for name, body in go.calls if name == op]


def live_ticket(logical: str, attempt: str) -> GoTicket:
    return GoTicket(logical_request_id=logical,
                    reservation_id="rsv-" + attempt, epoch=1,
                    queue_token="", queue_position=0, verdict="admitted",
                    attempt_id=attempt, idempotency_key="k-" + attempt)


def test_overload_refused_before_any_rpc():
    go = FakeTransport({})
    go._live["L-1"] = live_ticket("L-1", "a1")
    go._live["L-2"] = live_ticket("L-2", "a1")
    old, goclient.MAX_LIVE_TICKETS = goclient.MAX_LIVE_TICKETS, 2
    try:
        with pytest.raises(CapacityAuthorityError) as ei:
            go.acquire(make_request("L-3"), timeout_s=1.0)
    finally:
        goclient.MAX_LIVE_TICKETS = old
    assert ei.value.code == "overloaded"
    # No state-changing RPC was ever issued: nothing to compensate.
    assert go.calls == []
    assert go.unresolved_liability_count() == 0


def test_clean_conflict_still_settles_and_refuses():
    go = FakeTransport({
        "Acquire": [("ok", {"decision": "admitted",
                            "reservation_id": "rsv-a2", "epoch": 1,
                            "policy_revision": 1})],
        "Release": [("ok", {"settled": True})],
    })
    # Simulate the true race: no live handle at the preamble, but a
    # concurrent acquire for attempt a1 wins while our a2 RPC is in
    # flight.
    real_rpc = go._rpc

    def racing_rpc(op: str, body: Dict[str, Any],
                   timeout_s: Any = None) -> Dict[str, Any]:
        if op == "Acquire" and "L-x" not in go._live:
            go._live["L-x"] = live_ticket("L-x", "a1")
        return real_rpc(op, body, timeout_s)

    go._rpc = racing_rpc  # type: ignore[method-assign]
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-x", "a2"), timeout_s=1.0)
    assert ei.value.code == "attempt_conflict"
    assert len(ops_of(go, "Release")) == 1
    assert go.unresolved_liability_count() == 0
    # Winner untouched.
    assert go._live["L-x"].attempt_id == "a1"


def test_failed_settle_retains_liability():
    go = FakeTransport({
        "Acquire": [("ok", {"decision": "admitted",
                            "reservation_id": "rsv-a2", "epoch": 1,
                            "policy_revision": 1})],
        "Release": [("err", "transport_failure", "lost")],
    })
    real_rpc = go._rpc

    def racing_rpc(op: str, body: Dict[str, Any],
                   timeout_s: Any = None) -> Dict[str, Any]:
        if op == "Acquire" and "L-y" not in go._live:
            go._live["L-y"] = live_ticket("L-y", "a1")
        return real_rpc(op, body, timeout_s)

    go._rpc = racing_rpc  # type: ignore[method-assign]
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-y", "a2"), timeout_s=1.0)
    assert ei.value.code == "unresolved_liability"
    assert go.unresolved_liability_count() == 1
    # Winner still live; loser retained with its grant identity.
    assert go._live["L-y"].attempt_id == "a1"
    key = next(iter(go.liabilities.items()))
    assert go.liabilities.items()[key].reservation_id == "rsv-a2"


def test_unresolved_store_never_evicts_refuses_when_full():
    go = FakeTransport({})
    # The bound belongs to the store's owner, so the owner is what
    # gets the smaller bound for this test.
    old, golstate.MAX_UNRESOLVED_LIABILITIES = (
        golstate.MAX_UNRESOLVED_LIABILITIES, 2)
    try:
        for i in range(2):
            t = live_ticket("L-%d" % i, "a9")
            t.reservation_id = "rsv-%d" % i
            go._stash_unresolved(make_request("L-%d" % i, "a9"), t,
                                 "settle_failed")
        # Saturated: a new key is refused fail-closed, never evicted.
        t3 = live_ticket("L-2", "a9")
        t3.reservation_id = "rsv-2"
        with pytest.raises(CapacityAuthorityError) as ei:
            go._stash_unresolved(make_request("L-2", "a9"), t3,
                                 "settle_failed")
        assert (ei.value.code
                == "authority_liability_capacity_exhausted")
        # Nothing was dropped: the first two liabilities survive.
        assert go.unresolved_liability_count() == 2
        assert go.liabilities.items()["L-0:a9"].reservation_id == "rsv-0"
        assert go.liabilities.items()["L-1:a9"].reservation_id == "rsv-1"
        # Re-stashing an existing key still works (no new capacity).
        go._stash_unresolved(make_request("L-0", "a9"),
                             go.liabilities.items()["L-0:a9"],
                             "settle_failed")
        assert go.unresolved_liability_count() == 2
    finally:
        golstate.MAX_UNRESOLVED_LIABILITIES = old
