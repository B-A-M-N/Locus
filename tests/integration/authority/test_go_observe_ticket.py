"""Slice: ObserveTicket reconcile in GoCapacityAuthority (synthetic).

Covers ``GoCapacityAuthority.observe_ticket`` (typed
queued/granted/cancelled/expired/unknown, fail-closed on transport
loss) and the ``cancel_ticket`` promotion-race reconcile built on it:
a winning promotion is settled via the normal release path (never
returned executable), cancelled/expired settle, and unknown returns
typed "unreconciled" without ever claiming cleanup.

Fully synthetic: a scripted ``_rpc`` stands in for the sidecar — no
sockets, no live traffic.
"""

from __future__ import annotations

from typing import Any, Dict, List

import pytest

from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
)
from gateway.runtime.go_capacity_authority import (
    GoCapacityAuthority,
    GoTicket,
    TicketObservation,
)


def make_request(logical: str = "L-obs") -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical, attempt_id="a1",
        attempt_kind="initial", client_id="cli", provider_id="prov",
        model_id="m", workload_class="foreground", priority=1,
        runtime_generation=3, policy_generation=3,
        idempotency_key="k1")


def make_ticket(logical: str = "L-obs",
                token: str = "tok-1") -> GoTicket:
    return GoTicket(logical_request_id=logical, reservation_id="",
                    epoch=0, queue_token=token, queue_position=0,
                    verdict="queued", attempt_id="a1",
                    idempotency_key="k1")


class FakeTransport(GoCapacityAuthority):
    """GoCapacityAuthority with a scripted _rpc (no sockets).

    script maps op -> list of steps; a step is ("ok", body) or
    ("err", code[, reason]). Every RPC is recorded in ``calls``.
    """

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


# ---- observe_ticket: typed outcomes ----

def test_observe_queued_reports_position():
    go = FakeTransport({"ObserveTicket": [
        ("ok", {"status": "queued", "queue_token": "tok-1",
                "queue_position": 2})]})
    seen = go.observe_ticket("tok-1", "L-obs")
    assert isinstance(seen, TicketObservation)
    assert (seen.status, seen.queue_position) == ("queued", 2)
    assert seen.reservation_id == ""
    # Exact ticket on the wire: token + logical id, never a bare poll.
    assert ops_of(go, "ObserveTicket") == [
        {"queue_token": "tok-1", "logical_request_id": "L-obs"}]


def test_observe_granted_carries_grant():
    go = FakeTransport({"ObserveTicket": [
        ("ok", {"status": "granted", "queue_token": "tok-1",
                "reservation_id": "rsv-3-7", "epoch": 3})]})
    seen = go.observe_ticket(ticket=make_ticket())
    assert seen.status == "granted"
    assert (seen.reservation_id, seen.epoch) == ("rsv-3-7", 3)


def test_observe_cancelled_and_expired_settle():
    for status in ("cancelled", "expired"):
        go = FakeTransport({"ObserveTicket": [
            ("ok", {"status": status, "queue_token": "tok-1"})]})
        assert go.observe_ticket(ticket=make_ticket()).status == status


def test_observe_unknown_body_is_unknown():
    go = FakeTransport({"ObserveTicket": [
        ("ok", {"status": "unknown", "queue_token": "tok-1"})]})
    assert go.observe_ticket(ticket=make_ticket()).status == "unknown"


def test_observe_undecipherable_body_is_unknown_never_grant():
    # Missing status, or a grant without an id, proves nothing: a grant
    # that cannot be named can be neither released nor executed.
    for body in ({"queue_token": "tok-1"},
                 {"status": "granted", "queue_token": "tok-1"},
                 {"status": "bogus", "queue_token": "tok-1"}):
        go = FakeTransport({"ObserveTicket": [("ok", body)]})
        seen = go.observe_ticket(ticket=make_ticket())
        assert seen.status == "unknown", body


@pytest.mark.parametrize("code", ["NOT_FOUND", "UNKNOWN_RESERVATION",
                                   "PEER_DENIED", "ALREADY_SETTLED"])
def test_observe_no_record_rejection_is_unknown(code):
    go = FakeTransport({"ObserveTicket": [("err", code, "nope")]})
    assert go.observe_ticket(ticket=make_ticket()).status == "unknown"


@pytest.mark.parametrize("code", ["transport_failure", "socket_down",
                                   "version_mismatch", "bad_response"])
def test_observe_transport_loss_raises_fail_closed(code):
    go = FakeTransport({"ObserveTicket": [("err", code, "lost")]})
    with pytest.raises(CapacityAuthorityError) as ei:
        go.observe_ticket(ticket=make_ticket())
    assert ei.value.code == code


def test_observe_foreign_ticket_refused():
    go = FakeTransport({})
    with pytest.raises(CapacityAuthorityError) as ei:
        go.observe_ticket(ticket=object())
    assert ei.value.code == "ownership_mismatch"


def test_observe_without_token_refused():
    go = FakeTransport({})
    ticket = make_ticket(token="")
    ticket.queue_token = ""
    with pytest.raises(CapacityAuthorityError) as ei:
        go.observe_ticket(ticket=ticket)
    assert ei.value.code == "invalid_ticket"


# ---- cancel_ticket: reconcile each terminal state ----

def _live(go: FakeTransport, ticket: GoTicket) -> FakeTransport:
    go._live[ticket.logical_request_id] = ticket  # noqa: SLF001
    return go


def test_cancel_clean_withdraw():
    go = _live(FakeTransport({"CancelPending": [
        ("ok", {"removed": 1})]}), make_ticket())
    assert go.cancel_ticket(make_request(), go._live["L-obs"]) == "cancelled"  # noqa: SLF001
    assert "L-obs" not in go._live  # noqa: SLF001
    assert [name for name, _ in go.calls] == ["CancelPending"]


def test_cancel_already_gone_is_gone():
    go = FakeTransport({"CancelPending": [("err", "NOT_FOUND", "nope")]})
    assert go.cancel_ticket(make_request(), make_ticket()) == "gone"
    assert ops_of(go, "ObserveTicket") == []  # nothing to reconcile


def test_cancel_presend_fault_raises_without_observe():
    go = FakeTransport({"CancelPending": [("err", "socket_down", "down")]})
    with pytest.raises(CapacityAuthorityError) as ei:
        go.cancel_ticket(make_request(), make_ticket())
    assert ei.value.code == "socket_down"
    assert ops_of(go, "ObserveTicket") == []


def test_cancel_race_granted_releases_never_executes():
    ticket = make_ticket()
    go = _live(FakeTransport({
        "CancelPending": [("err", "ALREADY_GRANTED", "promoted")],
        "ObserveTicket": [("ok", {"status": "granted",
                                  "queue_token": "tok-1",
                                  "reservation_id": "rsv-3-7",
                                  "epoch": 3})],
        "Release": [("ok", {"settled": True})],
    }), ticket)
    outcome = go.cancel_ticket(make_request(), ticket)
    # Settled via the normal release path — NOT handed back executable.
    assert outcome == "cancelled"
    releases = ops_of(go, "Release")
    assert len(releases) == 1
    assert releases[0]["reservation_id"] == "rsv-3-7"
    assert releases[0]["epoch"] == 3
    assert releases[0]["outcome"] == "cancelled"
    assert "L-obs" not in go._live  # noqa: SLF001
    # Observe ran on the exact ticket.
    assert ops_of(go, "ObserveTicket") == [
        {"queue_token": "tok-1", "logical_request_id": "L-obs"}]


def test_cancel_lost_reply_granted_still_releases():
    ticket = make_ticket()
    go = _live(FakeTransport({
        "CancelPending": [("err", "transport_failure", "short read")],
        "ObserveTicket": [("ok", {"status": "granted",
                                  "queue_token": "tok-1",
                                  "reservation_id": "rsv-3-8",
                                  "epoch": 5})],
        "Release": [("ok", {"settled": True})],
    }), ticket)
    assert go.cancel_ticket(make_request(), ticket) == "cancelled"
    assert [body["reservation_id"] for body in ops_of(go, "Release")] == [
        "rsv-3-8"]


@pytest.mark.parametrize("status", ["cancelled", "expired"])
def test_cancel_race_terminal_settles(status):
    ticket = make_ticket()
    go = _live(FakeTransport({
        "CancelPending": [("err", "ALREADY_GRANTED", "promoted")],
        "ObserveTicket": [("ok", {"status": status,
                                  "queue_token": "tok-1"})],
    }), ticket)
    assert go.cancel_ticket(make_request(), ticket) == "gone"
    assert ops_of(go, "Release") == []  # nothing held, nothing to settle
    assert "L-obs" not in go._live  # noqa: SLF001


@pytest.mark.parametrize("status", ["unknown", "queued"])
def test_cancel_unproven_returns_unreconciled_never_cleaned(status):
    ticket = make_ticket()
    go = _live(FakeTransport({
        "CancelPending": [("err", "ALREADY_GRANTED", "promoted")],
        "ObserveTicket": [("ok", {"status": status,
                                  "queue_token": "tok-1"})],
    }), ticket)
    outcome = go.cancel_ticket(make_request(), ticket)
    assert outcome == "unreconciled"
    # Never claims cleanup: no settle issued, live handle retained.
    assert ops_of(go, "Release") == []
    assert go._live.get("L-obs") is ticket  # noqa: SLF001


def test_cancel_lost_reply_then_lost_observe_raises():
    go = FakeTransport({
        "CancelPending": [("err", "transport_failure", "short read")],
        "ObserveTicket": [("err", "transport_failure", "short read")],
    })
    with pytest.raises(CapacityAuthorityError) as ei:
        go.cancel_ticket(make_request(), make_ticket())
    assert ei.value.code == "transport_failure"


def test_cancel_race_grant_release_ambiguity_propagates():
    go = FakeTransport({
        "CancelPending": [("err", "ALREADY_GRANTED", "promoted")],
        "ObserveTicket": [("ok", {"status": "granted",
                                  "queue_token": "tok-1",
                                  "reservation_id": "rsv-3-9",
                                  "epoch": 3})],
        "Release": [("err", "transport_failure", "reply lost")],
    })
    with pytest.raises(CapacityAuthorityError) as ei:
        go.cancel_ticket(make_request(), make_ticket())
    assert ei.value.code == "ambiguous_release"


def test_cancel_admitted_ticket_releases_never_executes():
    ticket = make_ticket()
    ticket.verdict = "admitted"
    ticket.reservation_id = "rsv-3-1"
    ticket.epoch = 3
    ticket.queue_token = ""
    go = _live(FakeTransport({
        "Release": [("ok", {"settled": True})],
    }), ticket)
    assert go.cancel_ticket(make_request(), ticket) == "cancelled"
    assert ops_of(go, "CancelPending") == []
    assert ops_of(go, "Release")[0]["reservation_id"] == "rsv-3-1"
