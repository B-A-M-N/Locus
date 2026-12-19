"""Slice B: Go-authority client edge contracts (synthetic, no sidecar).

Locks in the fail-closed client behavior implemented in
``gateway/runtime/go_capacity_authority.py`` using a scripted ``_rpc``
(no sockets, no live traffic):

* acquire compares the full CapacityBinding before returning a cached
  live grant (binding drift refuses with attempt_conflict);
* single flight per logical id: an exact duplicate shares the one
  in-flight acquire result (one server-side grant), while a racing
  different operation refuses with pending_acquire (no duplicate
  state-changing RPC, no aliasing of an unverified attempt);
* acquire refuses new admissions fail-closed with
  authority_liability_capacity_exhausted when the unresolved store is
  full;
* wait_grant on a lost hold reply with an unknown ticket observation
  raises queue_outcome_unknown, keeps the live handle, and stashes a
  liability (op id + fingerprint + socket domain + reason);
* an unknown ticket observation followed by a granted/settled hold-op
  reconcile still grants (True) or settles (False);
* cancelled/expired ticket observations still return False;
* cancel_check aborts the wait with client_disconnected while keeping
  the ticket live;
* liability snapshot records carry the full recovery identity, and the
  shutdown transfer moves them to a mapping/appendable, clears local
  state, and appends JSONL when LOCUS_LIABILITY_LEDGER_PATH is set.
"""
from __future__ import annotations

import json
import os
from typing import Any, Dict, List

import pytest

import gateway.runtime.go_capacity_authority as gca
import gateway.runtime.go_capacity_client as goclient
import gateway.runtime.go_liability_state as golstate
from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityBinding,
    CapacityRequest,
)
from gateway.runtime.go_capacity_authority import (
    GoCapacityAuthority,
    GoTicket,
    transfer_shared_liabilities_to_recovery,
)
from gateway.runtime.go_capacity_types import OpObservation


def make_request(logical: str = "L-b", attempt: str = "a1",
                 model: str = "m", priority: int = 1,
                 deadline: int = 0, worker: str = "w-1",
                 lease_ms: int = 60000) -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical, attempt_id=attempt,
        attempt_kind="initial", client_id="cli", provider_id="prov",
        account_id="acct", environment="prod", model_id=model,
        target_id="tgt", workload_class="foreground", priority=priority,
        deadline_unix_nano=deadline,
        runtime_generation=3, policy_generation=3,
        credential_scope="scope-1", endpoint="ep-1",
        idempotency_key="k-" + attempt, worker_id=worker,
        lease_ttl_ms=lease_ms)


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


def live_admitted(logical: str, attempt: str = "a1",
                  model: str = "m", priority: int = 1,
                  deadline: int = 0, worker: str = "w-1",
                  lease_ms: int = 60000) -> GoTicket:
    ticket = GoTicket(logical_request_id=logical,
                      reservation_id="rsv-" + attempt, epoch=1,
                      queue_token="", queue_position=0,
                      verdict="admitted", attempt_id=attempt,
                      idempotency_key="k-" + attempt)
    req = make_request(logical, attempt, model, priority, deadline,
                       worker, lease_ms)
    ticket.binding = CapacityBinding.from_request(req)
    ticket.fingerprint = gca._request_fingerprint(req)
    return ticket


def queued_ticket(logical: str = "L-q") -> GoTicket:
    return GoTicket(logical_request_id=logical, reservation_id="",
                    epoch=0, queue_token="tok-1", queue_position=2,
                    verdict="queued", attempt_id="a1",
                    idempotency_key="k-a1")


# ---- acquire: cached-grant binding check ----

def test_cached_grant_same_binding_returns_live_without_rpc():
    go = FakeTransport({})
    go._live["L-b"] = live_admitted("L-b")
    result = go.acquire(make_request("L-b"), timeout_s=1.0)
    assert result.ticket is go._live["L-b"]
    assert result.verdict == "admitted"
    assert go.calls == []


def test_cached_grant_binding_drift_refuses():
    go = FakeTransport({})
    go._live["L-b"] = live_admitted("L-b", model="m-one")
    # Same logical id, attempt, and idempotency key — but the request
    # now names a different capacity target.
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-b", model="m-two"), timeout_s=1.0)
    assert ei.value.code == "attempt_conflict"
    # No RPC issued; the live handle is untouched.
    assert go.calls == []
    assert go._live["L-b"].binding.model_id == "m-one"


# ---- acquire: single flight + saturated liability store ----

def _seeded_pending(go: FakeTransport, request) -> None:
    """Seed the pending owner through its reservation contract."""
    coordination = go._acquire_coordination  # noqa: SLF001
    owner = coordination.reserve(
        request.logical_request_id, request,
        is_live=lambda: False,
        live_count=lambda: 0,
        liability_saturated=lambda: False,
        reserve_owner=lambda _request: None,
        max_live=64,
    )
    assert owner is None


def _clear_pending(go: FakeTransport, logical: str) -> None:
    go._acquire_coordination.complete(logical, None, None)  # noqa: SLF001


def test_concurrent_acquire_different_operation_refused_pending():
    go = FakeTransport({})
    # Seed a genuinely in-flight acquire for attempt a1 (event unset:
    # the owner's RPC has not completed).
    _seeded_pending(go, make_request("L-p", "a1"))
    try:
        # A racing DIFFERENT operation is refused immediately — never
        # queued behind the unverified attempt, never aliasing it.
        with pytest.raises(CapacityAuthorityError) as ei:
            go.acquire(make_request("L-p", "a2"), timeout_s=1.0)
    finally:
        _clear_pending(go, "L-p")
    assert ei.value.code == "pending_acquire"
    assert go.calls == []


def test_concurrent_acquire_exact_duplicate_shares_result():
    import threading as _threading

    gate = _threading.Event()
    release = _threading.Event()

    class _BlockingTransport(FakeTransport):
        def _rpc(self, op: str, body: Dict[str, Any],
                 timeout_s: Any = None) -> Dict[str, Any]:
            if op == "Acquire":
                gate.set()
                assert release.wait(timeout=10), "owner RPC not released"
            return super()._rpc(op, body, timeout_s)

    go = _BlockingTransport({
        "Acquire": [("ok", {"decision": "admitted",
                            "reservation_id": "rsv-shared",
                            "epoch": 1, "policy_revision": 1})],
    })
    results: Dict[str, Any] = {}

    def _owner() -> None:
        try:
            results["owner"] = ("ok", go.acquire(
                make_request("L-share", "a1"), timeout_s=5.0))
        except Exception as exc:  # noqa: BLE001
            results["owner"] = ("err", exc)

    def _waiter() -> None:
        try:
            results["waiter"] = ("ok", go.acquire(
                make_request("L-share", "a1"), timeout_s=5.0))
        except Exception as exc:  # noqa: BLE001
            results["waiter"] = ("err", exc)

    owner = _threading.Thread(target=_owner, daemon=True)
    owner.start()
    assert gate.wait(timeout=10), "owner never entered its Acquire RPC"
    waiter = _threading.Thread(target=_waiter, daemon=True)
    waiter.start()
    release.set()
    owner.join(timeout=20)
    waiter.join(timeout=20)
    assert results.get("owner", (None,))[0] == "ok", results
    assert results.get("waiter", (None,))[0] == "ok", results
    # One server-side grant, shared by both exact duplicates.
    assert len(ops_of(go, "Acquire")) == 1
    assert (results["waiter"][1].reservation_id
            == results["owner"][1].reservation_id == "rsv-shared")


def test_acquire_refused_when_unresolved_store_saturated():
    go = FakeTransport({})
    # The bound belongs to the store's owner, so the owner is what
    # gets the smaller bound for this test.
    old, golstate.MAX_UNRESOLVED_LIABILITIES = (
        golstate.MAX_UNRESOLVED_LIABILITIES, 1)
    try:
        ticket = live_admitted("L-full")
        ticket.reservation_id = "rsv-full"
        go._stash_unresolved(make_request("L-full"), ticket,
                             "settle_failed")
        with pytest.raises(CapacityAuthorityError) as ei:
            go.acquire(make_request("L-new"), timeout_s=1.0)
    finally:
        golstate.MAX_UNRESOLVED_LIABILITIES = old
    assert ei.value.code == "authority_liability_capacity_exhausted"
    # Refused before any state-changing RPC.
    assert go.calls == []


def test_acquire_owns_slot_before_rpc_and_releases_it_after_terminal_ack():
    go = FakeTransport({
        "Acquire": [("ok", {"decision": "admitted",
                             "reservation_id": "rsv-owned", "epoch": 9})],
        "Release": [("ok", {"settled": True})],
    })
    req = make_request("L-owned-slot")

    result = go.acquire(req)

    assert result.verdict == "admitted"
    assert result.ticket is not None
    assert go._liabilities.reservation_count() == 1
    assert go._liabilities.ownership_count() == 1
    assert go.release(result.ticket).settled is True
    assert go._liabilities.reservation_count() == 0
    assert go._liabilities.ownership_count() == 0


def test_total_ownership_slot_exhaustion_precedes_acquire_rpc(monkeypatch):
    monkeypatch.setattr(golstate, "MAX_TOTAL_OWNERSHIP_SLOTS", 1)
    go = FakeTransport({})
    go._liabilities.reserve_owner(make_request("L-slot-held"))

    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-slot-rejected"))

    assert ei.value.code == "authority_liability_capacity_exhausted"
    assert go.calls == []


@pytest.mark.parametrize("response", [
    {"decision": "garbled", "epoch": 4},
    {"decision": "admitted", "epoch": 4},
    {"decision": "queued", "epoch": 4},
    {"decision": "admitted", "reservation_id": "rsv-x",
     "epoch": "invalid"},
])
def test_malformed_acquire_success_keeps_op_only_liability(response):
    go = FakeTransport({
        "Acquire": [("ok", response)],
        "ObserveOp": [("ok", {"status": "unknown"})],
    })

    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-malformed-acquire"))

    assert ei.value.code == "ambiguous_acquire"
    assert ei.value.op_id
    assert "L-malformed-acquire" not in go._live
    assert go.unresolved_liability_count() == 1
    record = go.liability_snapshot()[0]
    assert record["op_id"] == ei.value.op_id
    assert record["reason"] == "acquire_outcome_unknown"


def test_malformed_acquire_recovers_observed_grant():
    go = FakeTransport({
        "Acquire": [("ok", {"decision": "admitted", "epoch": 4})],
        "ObserveOp": [("ok", {"status": "granted",
                               "reservation_id": "rsv-observed",
                               "epoch": 7})],
    })

    result = go.acquire(make_request("L-malformed-recovered"))

    assert result.verdict == "admitted"
    assert result.ticket.reservation_id == "rsv-observed"
    assert result.ticket.epoch == 7
    assert go._live["L-malformed-recovered"] is result.ticket
    assert go._liabilities.reservation_count() == 1
    assert go.unresolved_liability_count() == 0


def test_reconciled_losing_grant_attaches_reserved_owner_once():
    go = FakeTransport({})
    request = make_request("L-reconciled-owner", attempt="a2")
    owner = go._liabilities.reserve_owner(request)
    go._live[request.logical_request_id] = live_admitted(
        request.logical_request_id, attempt="a1")
    attach_calls = []
    original_attach = go._liabilities.attach_owner

    def count_attach(token, ticket):
        attach_calls.append((token, ticket))
        return original_attach(token, ticket)

    def fail_settle(*_args):
        raise CapacityAuthorityError(
            "transport_failure", "settle not confirmed")

    go._liabilities.attach_owner = count_attach
    go._settle_loser = fail_settle

    with pytest.raises(CapacityAuthorityError) as ei:
        go._adopt_granted_acquire(
            request,
            OpObservation(status="granted", reservation_id="rsv-a2", epoch=7),
            op_id="op-reconciled-owner", owner_reservation=owner)

    assert ei.value.code == "unresolved_liability"
    assert len(attach_calls) == 1
    assert attach_calls[0][0] is owner
    assert attach_calls[0][1].reservation_id == "rsv-a2"
    assert go.unresolved_liability_count() == 1


def test_acquire_stash_adapter_attaches_reserved_owner_once(monkeypatch):
    go = FakeTransport({})
    request = make_request("L-acquire-owner", attempt="a2")
    owner = go._liabilities.reserve_owner(request)
    ticket = live_admitted(request.logical_request_id, attempt="a2")
    attach_calls = []
    original_attach = go._liabilities.attach_owner

    def count_attach(token, ticket):
        attach_calls.append((token, ticket))
        return original_attach(token, ticket)

    go._liabilities.attach_owner = count_attach
    def invoke_stash_adapter(**kwargs):
        return kwargs["stash_unresolved"](
            request, ticket, "settle_failed", op_id="op-acquire-owner")
    monkeypatch.setattr(goclient, "acquire_with_generation_retry",
                        invoke_stash_adapter)

    go._acquire_inner(request, owner_reservation=owner)

    assert len(attach_calls) == 1
    assert attach_calls[0][0] is owner
    assert attach_calls[0][1].reservation_id == "rsv-a2"
    assert go.unresolved_liability_count() == 1


def test_malformed_acquire_observed_not_committed_releases_owner():
    go = FakeTransport({
        "Acquire": [("ok", {"decision": "admitted", "epoch": "bad"})],
        "ObserveOp": [("ok", {"status": "not_committed"})],
    })

    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-malformed-not-committed"))

    assert ei.value.code == "bad_response"
    assert go.unresolved_liability_count() == 0
    assert go._liabilities.ownership_count() == 0


@pytest.mark.parametrize(
    "error_code", ["bad_response", "bad_frame", "version_mismatch",
                   "transport_failure"])
def test_transport_envelope_failure_reconciles_or_retains_acquire(
        error_code):
    go = FakeTransport({
        "ObserveOp": [("ok", {"status": "unknown"})],
    })

    def bad_envelope(_op, _body, _op_id, timeout_s=None):
        raise CapacityAuthorityError(error_code, "untrusted response envelope")

    go._rpc_with_op = bad_envelope
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-transport-malformed"))

    assert ei.value.code == "ambiguous_acquire"
    assert ei.value.op_id
    assert go.unresolved_liability_count() == 1
    assert go.liability_snapshot()[0]["op_id"] == ei.value.op_id


def test_failed_observe_after_transport_envelope_error_retains_op():
    go = FakeTransport({})

    def bad_envelope(_op, _body, _op_id, timeout_s=None):
        raise CapacityAuthorityError("bad_response", "malformed envelope")

    go._rpc_with_op = bad_envelope
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-observe-after-malformed"))

    assert ei.value.code == "ambiguous_acquire"
    assert ei.value.op_id
    assert go.unresolved_liability_count() == 1


@pytest.mark.parametrize("stale_first", ["error", "decision"])
def test_policy_refresh_retry_transport_failure_retains_retry_op(stale_first):
    go = FakeTransport({
        "ObserveOp": [("ok", {"status": "unknown"})],
    })
    go.snapshot = lambda: type(
        "Snapshot", (), {"detail": {"policy_revision": 5}})()
    calls = []

    def scripted_acquire(_op, _body, op_id, timeout_s=None):
        calls.append(op_id)
        if len(calls) == 1 and stale_first == "error":
            raise CapacityAuthorityError("STALE_GENERATION", "stale")
        if len(calls) == 1:
            return {"decision": "rejected",
                    "reason": "STALE_GENERATION"}
        raise CapacityAuthorityError("version_mismatch", "bad retry envelope")

    go._rpc_with_op = scripted_acquire
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-policy-retry-unknown"))

    assert len(calls) == 2
    assert ei.value.code == "ambiguous_acquire"
    assert ei.value.op_id == calls[1]
    assert go.liability_snapshot()[0]["op_id"] == calls[1]


def test_policy_refresh_retry_adopts_observed_grant():
    go = FakeTransport({
        "ObserveOp": [("ok", {"status": "granted",
                               "reservation_id": "rsv-policy-retry",
                               "epoch": 8})],
    })
    go.snapshot = lambda: type(
        "Snapshot", (), {"detail": {"policy_revision": 5}})()
    calls = []

    def scripted_acquire(_op, _body, op_id, timeout_s=None):
        calls.append(op_id)
        if len(calls) == 1:
            raise CapacityAuthorityError("STALE_GENERATION", "stale")
        raise CapacityAuthorityError("version_mismatch", "bad retry envelope")

    go._rpc_with_op = scripted_acquire
    result = go.acquire(make_request("L-policy-retry-granted"))

    assert result.verdict == "admitted"
    assert result.ticket.reservation_id == "rsv-policy-retry"
    assert go._live["L-policy-retry-granted"] is result.ticket
    assert go.liability_snapshot() == []
    assert go._liabilities.reservation_count() == 1


def test_reconciled_grant_retains_acquire_op_id_if_loser_settle_fails(
        monkeypatch):
    go = FakeTransport({})
    go._live["L-reconcile"] = live_admitted("L-reconcile", attempt="a1")

    def fail_settle(_request, _ticket):
        raise CapacityAuthorityError("transport_failure", "lost settle")

    monkeypatch.setattr(go, "_settle_loser", fail_settle)
    op_id = "op-reconciled-grant"
    with pytest.raises(CapacityAuthorityError) as ei:
        go._adopt_granted_acquire(
            make_request("L-reconcile", attempt="a2"),
            OpObservation(status="granted", reservation_id="rsv-a2",
                          epoch=4),
            op_id=op_id)

    assert ei.value.code == "unresolved_liability"
    assert go.unresolved_liability_count() == 1
    key = next(iter(go.liabilities.items()))
    loser = go.liabilities.items()[key]
    assert loser.reservation_id == "rsv-a2"
    assert loser.op_id == op_id


# ---- wait_grant: unknown ticket observation ----

def _wait_setup(status: str = "unknown",
                op_status: str = "unknown") -> FakeTransport:
    return FakeTransport({
        "WaitGrant": [("err", "transport_failure", "short read")],
        "ObserveTicket": [("ok", {"status": status,
                                 "queue_token": "tok-1"})],
        "ObserveOp": [("ok", {"status": op_status,
                             "op": "WaitGrant"})],
    })


def test_delayed_promotion_does_not_replace_newer_live_ticket():
    go = FakeTransport({
        "Release": [("ok", {"settled": True,
                             "reservation_id": "rsv-a1"})],
    })
    newer = live_admitted("L-stale-promotion", attempt="a2")
    stale = queued_ticket("L-stale-promotion")
    go._live[stale.logical_request_id] = newer

    with pytest.raises(CapacityAuthorityError) as ei:
        go._fill_granted(stale, {"reservation_id": "rsv-a1", "epoch": 4})

    assert ei.value.code == "attempt_conflict"
    assert go._live[stale.logical_request_id] is newer
    assert go.unresolved_liability_count() == 0
    assert ops_of(go, "Release") == [{
        "reservation_id": "rsv-a1", "epoch": 4,
        "outcome": "cancelled",
    }]


def test_delayed_promotion_retains_liability_when_settlement_fails():
    go = FakeTransport({})
    stale = queued_ticket("L-stale-promotion-fault")
    newer = live_admitted(stale.logical_request_id, attempt="a2")
    go._live[stale.logical_request_id] = newer

    def fail_release(_op, _body, _op_id, timeout_s=None):
        raise CapacityAuthorityError("ambiguous_release", "lost release ack")

    go._ticket_lifecycle._rpc_with_op = fail_release
    with pytest.raises(CapacityAuthorityError) as ei:
        go._fill_granted(stale, {"reservation_id": "rsv-a1", "epoch": 4})

    assert ei.value.code == "unresolved_liability"
    assert go._live[stale.logical_request_id] is newer
    assert go.unresolved_liability_count() == 1
    retained = next(iter(go.liabilities.items().values()))
    assert retained is stale
    assert retained.liability_reason == "stale_promotion_settle_failed"


def test_delayed_promotion_exposes_handle_when_liability_store_is_full(
        monkeypatch):
    monkeypatch.setattr(golstate, "MAX_UNRESOLVED_LIABILITIES", 1)
    go = FakeTransport({})
    existing = live_admitted("L-existing-liability")
    go._liabilities.restore("L-existing:a1", existing)
    newer = live_admitted("L-stale-promotion-full", attempt="a2")
    stale = queued_ticket("L-stale-promotion-full")
    go._live[stale.logical_request_id] = newer

    def fail_release(_op, _body, _op_id, timeout_s=None):
        raise CapacityAuthorityError("ambiguous_release", "lost release ack")

    go._ticket_lifecycle._rpc_with_op = fail_release
    with pytest.raises(CapacityAuthorityError) as ei:
        go._fill_granted(stale, {"reservation_id": "rsv-a1", "epoch": 4})

    assert ei.value.code == "unresolved_liability_unretained"
    assert ei.value.ticket is stale
    assert ei.value.liability_retained is False
    assert go._live[stale.logical_request_id] is newer
    assert go.unresolved_liability_count() == 1


def test_reserved_stale_ticket_survives_repeated_ambiguous_cleanup(
        monkeypatch):
    monkeypatch.setattr(golstate, "MAX_UNRESOLVED_LIABILITIES", 1)
    go = FakeTransport({})
    existing = live_admitted("L-existing-liability")
    go._liabilities.restore("L-existing:a1", existing)

    stale_request = make_request(
        "L-stale-reserved", attempt="a1")
    stale = queued_ticket("L-stale-reserved")
    stale_owner = go._liabilities.reserve_owner(stale_request)
    assert go._liabilities.attach_owner(stale_owner, stale)

    newer_request = make_request("L-stale-reserved", attempt="a2")
    newer = live_admitted("L-stale-reserved", attempt="a2")
    newer_owner = go._liabilities.reserve_owner(newer_request)
    assert go._liabilities.attach_owner(newer_owner, newer)
    go._live[stale.logical_request_id] = newer

    def fail_release(_op, _body, _op_id, timeout_s=None):
        raise CapacityAuthorityError("ambiguous_release", "lost release ack")

    go._ticket_lifecycle._rpc_with_op = fail_release
    with pytest.raises(CapacityAuthorityError) as first:
        go._fill_granted(stale, {"reservation_id": "rsv-stale", "epoch": 4})
    assert first.value.code == "unresolved_liability"

    # This is the same retry the request coordinator makes after its wait
    # path receives an unresolved promotion. A second ambiguous release must
    # leave the older ticket in the bounded liability owner.
    with pytest.raises(CapacityAuthorityError) as second:
        go.cancel_ticket(stale_request, stale)
    assert second.value.code == "ambiguous_release"
    assert go._live[stale.logical_request_id] is newer
    assert go.unresolved_liability_count() == 2
    retained = [item for item in go.liabilities.items().values()
                if item.reservation_id == "rsv-stale"]
    assert retained == [stale]
    assert go._liabilities.ownership_count() == 3

    # Once reconciliation proves settlement, only the stale ticket's
    # liability record is removed; the newer live ticket stays canonical.
    def settle(_op, body, _op_id, timeout_s=None):
        return {"settled": True,
                "reservation_id": body["reservation_id"]}

    go._ticket_lifecycle._rpc_with_op = settle
    assert go.cancel_ticket(stale_request, stale) == "cancelled"
    assert go._live[stale.logical_request_id] is newer
    assert go.unresolved_liability_count() == 1
    assert go._liabilities.ownership_count() == 2


def test_confirmed_cancel_releases_ticket_owner_slot():
    go = FakeTransport({
        "CancelPending": [("ok", {"removed": 1})],
    })
    req = make_request("L-cancel-owner")
    ticket = queued_ticket("L-cancel-owner")
    owner = go._liabilities.reserve_owner(req)
    assert go._liabilities.attach_owner(owner, ticket)
    go._live[ticket.logical_request_id] = ticket

    assert go.cancel_ticket(req, ticket) == "cancelled"
    assert ticket.logical_request_id not in go._live
    assert go._liabilities.ownership_count() == 0


def test_cancel_already_gone_releases_exact_ticket_owner_slot():
    go = FakeTransport({
        "CancelPending": [("err", "NOT_FOUND", "already gone")],
    })
    req = make_request("L-cancel-gone-owner")
    ticket = queued_ticket("L-cancel-gone-owner")
    owner = go._liabilities.reserve_owner(req)
    assert go._liabilities.attach_owner(owner, ticket)
    go._live[ticket.logical_request_id] = ticket

    assert go.cancel_ticket(req, ticket) == "gone"
    assert ticket.logical_request_id not in go._live
    assert go._liabilities.ownership_count() == 0


def test_delayed_gone_for_old_queue_ticket_preserves_newer_queue_ticket():
    go = FakeTransport({
        "CancelPending": [("err", "NOT_FOUND", "old ticket gone")],
    })
    old_request = make_request("L-queued-replacement", attempt="a1")
    old = queued_ticket("L-queued-replacement")
    old.queue_token = "tok-old"
    old_owner = go._liabilities.reserve_owner(old_request)
    assert go._liabilities.attach_owner(old_owner, old)

    new_request = make_request("L-queued-replacement", attempt="a2")
    newer = queued_ticket("L-queued-replacement")
    newer.attempt_id = "a2"
    newer.idempotency_key = "k-a2"
    newer.queue_token = "tok-new"
    new_owner = go._liabilities.reserve_owner(new_request)
    assert go._liabilities.attach_owner(new_owner, newer)
    go._live[newer.logical_request_id] = newer

    assert go.cancel_ticket(old_request, old) == "gone"
    assert go._live[newer.logical_request_id] is newer
    assert go._liabilities.reservation_count() == 1
    assert go._liabilities.ownership_count() == 1


def test_observed_cancel_settlement_releases_ticket_owner_slot():
    go = FakeTransport({})
    req = make_request("L-cancel-observed")
    ticket = queued_ticket("L-cancel-observed")
    owner = go._liabilities.reserve_owner(req)
    assert go._liabilities.attach_owner(owner, ticket)
    go._live[ticket.logical_request_id] = ticket

    def lose_cancel_ack(_op, _body, _op_id, timeout_s=None):
        error = CapacityAuthorityError("transport_failure", "lost ack")
        error.ambiguous_commit = True
        raise error

    go._ticket_lifecycle._rpc_with_op = lose_cancel_ack
    go._ticket_lifecycle.observe_op = lambda _op_id: OpObservation(
        status="settled", removed=True)

    assert go.cancel_ticket(req, ticket) == "cancelled"
    assert ticket.logical_request_id not in go._live
    assert go._liabilities.ownership_count() == 0


def test_confirmed_cancel_clears_converted_liability_exactly():
    go = FakeTransport({
        "CancelPending": [("ok", {"removed": 1})],
    })
    req = make_request("L-cancel-liability")
    ticket = queued_ticket("L-cancel-liability")
    owner = go._liabilities.reserve_owner(req)
    assert go._liabilities.attach_owner(owner, ticket)
    go._live[ticket.logical_request_id] = ticket
    go._stash_unresolved(req, ticket, "queue_outcome_unknown")
    assert go.unresolved_liability_count() == 1

    assert go.cancel_ticket(req, ticket) == "cancelled"
    assert go.unresolved_liability_count() == 0
    assert go._liabilities.ownership_count() == 0


def test_wait_unknown_raises_and_keeps_live_handle():
    go = _wait_setup()
    ticket = queued_ticket()
    go._live[ticket.logical_request_id] = ticket
    with pytest.raises(CapacityAuthorityError) as ei:
        go.wait_grant(ticket, timeout_s=0.05)
    assert ei.value.code == "queue_outcome_unknown"
    # The live ownership record is retained — never dropped, never
    # claimed as a clean withdrawal.
    assert go._live.get("L-q") is ticket
    # A liability is stashed naming the unproven hold.
    assert go.unresolved_liability_count() == 1
    key = next(iter(go.liabilities.items()))
    stashed = go.liabilities.items()[key]
    assert stashed is ticket
    assert stashed.liability_reason == "queue_outcome_unknown"
    assert stashed.op_id  # the exact hold op id for recovery
    assert stashed.fingerprint  # the exact attempt fingerprint
    assert stashed.socket_domain == go.socket_path


def test_wait_unknown_then_granted_via_observe_op():
    go = _wait_setup(op_status="granted")
    go.script["ObserveOp"] = [
        ("ok", {"status": "granted", "op": "WaitGrant",
                "reservation_id": "rsv-7-1", "epoch": 7})]
    ticket = queued_ticket()
    go._live[ticket.logical_request_id] = ticket
    assert go.wait_grant(ticket, timeout_s=0.05) is True
    assert ticket.reservation_id == "rsv-7-1"
    assert ticket.epoch == 7
    assert ticket.verdict == "admitted"


def test_wait_unknown_then_settled_via_observe_op():
    go = _wait_setup(op_status="settled")
    go.script["ObserveOp"] = [
        ("ok", {"status": "settled", "op": "WaitGrant"})]
    ticket = queued_ticket()
    go._live[ticket.logical_request_id] = ticket
    assert go.wait_grant(ticket, timeout_s=0.05) is False
    assert "L-q" not in go._live


@pytest.mark.parametrize("status", ["cancelled", "expired"])
def test_wait_terminal_observe_still_returns_false(status):
    go = _wait_setup(status=status)
    ticket = queued_ticket()
    go._live[ticket.logical_request_id] = ticket
    assert go.wait_grant(ticket, timeout_s=0.05) is False
    assert "L-q" not in go._live
    # No hold-op reconcile needed for an authenticated terminal state.
    assert ops_of(go, "ObserveOp") == []


def test_wait_cancel_check_abort_keeps_ticket_live():
    go = FakeTransport({})
    ticket = queued_ticket()
    go._live[ticket.logical_request_id] = ticket
    with pytest.raises(CapacityAuthorityError) as ei:
        go.wait_grant(ticket, timeout_s=5.0,
                      cancel_check=lambda: True)
    assert ei.value.code == "client_disconnected"
    # The ticket stays live so the caller reconciles it.
    assert go._live.get("L-q") is ticket
    assert ops_of(go, "WaitGrant") == []


# ---- liability snapshot + shutdown transfer ----

def test_liability_snapshot_carries_recovery_identity():
    go = FakeTransport({})
    ticket = live_admitted("L-s")
    ticket.socket_domain = go.socket_path
    key = go._stash_unresolved(make_request("L-s"), ticket,
                               "settle_failed", op_id="op-1")
    snap = go.liability_snapshot()
    assert len(snap) == 1
    record = snap[0]
    assert record["key"] == key == "L-s:a1"
    assert record["logical_request_id"] == "L-s"
    assert record["attempt_id"] == "a1"
    assert record["idempotency_key"] == "k-a1"
    assert record["reservation_id"] == "rsv-a1"
    assert record["epoch"] == 1
    assert record["op_id"] == "op-1"
    assert record["reason"] == "settle_failed"
    assert record["socket_domain"] == go.socket_path
    assert record["fingerprint"] == ticket.fingerprint
    assert record["binding"]["model_id"] == "m"
    assert record["binding"]["provider_id"] == "prov"
    # The whole snapshot is JSON-serializable for the ledger path.
    json.dumps(snap)


def test_transfer_unresolved_to_mapping_clears_local():
    go = FakeTransport({})
    ticket = live_admitted("L-t")
    go._stash_unresolved(make_request("L-t"), ticket, "settle_failed")
    sink: Dict[str, Any] = {}
    assert go.transfer_unresolved_to(sink) == 1
    assert set(sink) == {"L-t:a1"}
    assert sink["L-t:a1"] is ticket
    assert go.unresolved_liability_count() == 0


def test_transfer_unresolved_to_appendable():
    go = FakeTransport({})
    go._stash_unresolved(make_request("L-t"), live_admitted("L-t"),
                         "settle_failed")
    sink: List[Any] = []
    assert go.transfer_unresolved_to(sink) == 1
    assert go.unresolved_liability_count() == 0
    # The appendable receives the actual snapshot records (opaque
    # liability identity for the recovery owner), not just a count.
    assert len(sink) == 1
    assert sink[0]["key"] == "L-t:a1"
    assert sink[0]["reservation_id"] == "rsv-a1"
    assert sink[0]["reason"] == "settle_failed"


def test_shared_transfer_to_recovery_with_ledger(tmp_path,
                                                monkeypatch):
    go = FakeTransport({})
    ticket = live_admitted("L-ledger")
    ticket.socket_domain = go.socket_path
    go._stash_unresolved(make_request("L-ledger"), ticket,
                         "queue_outcome_unknown", op_id="op-9")
    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    ledger = tmp_path / "liabilities.jsonl"
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        # No sink: the durable ledger file is the recovery owner.
        assert transfer_shared_liabilities_to_recovery() == 1
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)
    # In-memory handoff happened and local state cleared.
    assert go.unresolved_liability_count() == 0
    # The ledger file carries the same recovery identity as JSONL.
    lines = ledger.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert entry["key"] == "L-ledger:a1"
    assert entry["reservation_id"] == "rsv-a1"
    assert entry["op_id"] == "op-9"
    assert entry["reason"] == "queue_outcome_unknown"
    assert entry["socket_domain"] == domain
    assert entry["binding"]["model_id"] == "m"


def test_shared_transfer_without_sink_or_ledger_retains(tmp_path,
                                                        monkeypatch):
    go = FakeTransport({})
    go._stash_unresolved(make_request("L-keep"), live_admitted("L-keep"),
                         "settle_failed")
    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    monkeypatch.delenv(gca.LIABILITY_LEDGER_ENV, raising=False)
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        # No sink and no ledger: no durable owner exists, so nothing
        # is cleared — the liabilities stay observable locally.
        assert transfer_shared_liabilities_to_recovery() == 0
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)
    assert go.unresolved_liability_count() == 1


def test_shared_transfer_failed_ledger_write_retains(tmp_path,
                                                     monkeypatch):
    go = FakeTransport({})
    go._stash_unresolved(make_request("L-bad"), live_admitted("L-bad"),
                         "settle_failed")
    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV,
                       str(tmp_path / "no-such-dir" / "l.json"))
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        assert transfer_shared_liabilities_to_recovery() == 0
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)
    assert go.unresolved_liability_count() == 1


def test_shared_transfer_without_ledger_writes_no_file(tmp_path,
                                                      monkeypatch):
    go = FakeTransport({})
    go._stash_unresolved(make_request("L-n"), live_admitted("L-n"),
                         "settle_failed")
    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    monkeypatch.delenv(gca.LIABILITY_LEDGER_ENV, raising=False)
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        sink: Dict[str, Any] = {}
        assert transfer_shared_liabilities_to_recovery(sink) == 1
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)
    assert set(sink) == {"L-n:a1"}
    assert go.unresolved_liability_count() == 0
    # Default-off: no ledger file env means no file is created.
    assert os.environ.get(gca.LIABILITY_LEDGER_ENV, "") == ""


# ---- acquire equivalence: wire parameters are identity ----

@pytest.mark.parametrize("field,value", [
    ("priority", 2),
    ("deadline", 99_000_000_000),
    ("worker", "w-other"),
    ("lease_ms", 30_000),
    ("model", "m-other"),
])
def test_pending_near_duplicate_refused_not_shared(field, value):
    go = FakeTransport({})
    _seeded_pending(go, make_request("L-e", "a1"))
    try:
        kwargs = {field: value} if field != "model" else {"model": value}
        other = make_request("L-e", "a1", **kwargs)
        with pytest.raises(CapacityAuthorityError) as ei:
            go.acquire(other, timeout_s=1.0)
    finally:
        _clear_pending(go, "L-e")
    assert ei.value.code == "pending_acquire"
    assert go.calls == []


@pytest.mark.parametrize("field,value", [
    ("priority", 2),
    ("deadline", 99_000_000_000),
    ("worker", "w-other"),
    ("lease_ms", 30_000),
])
def test_cached_grant_wire_drift_refused(field, value):
    go = FakeTransport({})
    go._live["L-w"] = live_admitted("L-w")  # noqa: SLF001
    kwargs = {field: value}
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-w", "a1", **kwargs), timeout_s=1.0)
    assert ei.value.code == "attempt_conflict"
    assert go.calls == []
    assert "L-w" in go._live  # noqa: SLF001


def test_fingerprint_changes_with_wire_params():
    base = make_request("L-f")
    assert (gca._request_fingerprint(base)
            == gca._request_fingerprint(make_request("L-f")))
    for other in (make_request("L-f", priority=2),
                  make_request("L-f", deadline=5),
                  make_request("L-f", worker="w-2"),
                  make_request("L-f", lease_ms=1),
                  make_request("L-f", model="m-2")):
        assert (gca._request_fingerprint(other)
                != gca._request_fingerprint(base))


# ---- liability keys: collisions never destroy ----

def _stashed(go, logical, attempt, rsv, epoch=1, reason="settle_failed"):
    t = GoTicket(logical_request_id=logical, reservation_id=rsv,
                 epoch=epoch, queue_token="", queue_position=0,
                 verdict="admitted", attempt_id=attempt,
                 idempotency_key="k-" + attempt,
                 authority_instance_id="inst-1")
    return go._stash_unresolved(make_request(logical, attempt), t,  # noqa: SLF001
                                reason)


def test_liability_collision_retains_both():
    go = FakeTransport({})
    k1 = _stashed(go, "L-c", "a1", "rsv-first")
    k2 = _stashed(go, "L-c", "a1", "rsv-second")
    assert k1 == "L-c:a1"
    assert k2 != k1
    assert go.unresolved_liability_count() == 2
    assert go.liabilities.items()[k1].reservation_id == "rsv-first"
    assert go.liabilities.items()[k2].reservation_id == "rsv-second"


def test_liability_epoch_drift_retains_both():
    go = FakeTransport({})
    k1 = _stashed(go, "L-c", "a1", "rsv-same", epoch=1)
    k2 = _stashed(go, "L-c", "a1", "rsv-same", epoch=2)
    assert k2 != k1
    assert go.unresolved_liability_count() == 2


def test_liability_identical_restash_is_idempotent():
    go = FakeTransport({})
    k1 = _stashed(go, "L-c", "a1", "rsv-same")
    k2 = _stashed(go, "L-c", "a1", "rsv-same")
    assert k2 == k1
    assert go.unresolved_liability_count() == 1


# ---- handoff acknowledgment ----

def test_transfer_mapping_drop_keeps_unacknowledged():
    go = FakeTransport({})
    go._stash_unresolved(make_request("L-m1"), live_admitted("L-m1"),
                         "settle_failed")
    go._stash_unresolved(make_request("L-m2"), live_admitted("L-m2"),
                         "settle_failed")

    class _LossyDict(dict):
        def update(self, *args, **kwargs):  # noqa: D102,ANN002,ANN003
            for key, value in dict(*args, **kwargs).items():
                if key.startswith("L-m2"):
                    continue
                self[key] = value

    sink: Dict[str, Any] = _LossyDict()
    assert go.transfer_unresolved_to(sink) == 1
    assert set(sink) == {"L-m1:a1"}
    # The unacknowledged record was NOT cleared.
    assert go.unresolved_liability_count() == 1
    assert go.liabilities.items()["L-m2:a1"].reservation_id == "rsv-a1"


def test_transfer_partial_append_keeps_remainder():
    go = FakeTransport({})
    for logical in ("L-p1", "L-p2", "L-p3"):
        go._stash_unresolved(make_request(logical),
                             live_admitted(logical), "settle_failed")

    class _FailingAppendOnly:
        """Appendable without extend: per-record acknowledgment."""

        def __init__(self) -> None:
            self.items: List[Any] = []

        def append(self, item: Any) -> None:  # noqa: D102,ANN401
            if len(self.items) >= 1:
                raise IOError("sink full")
            self.items.append(item)

    sink = _FailingAppendOnly()
    assert go.transfer_unresolved_to(sink) == 1
    assert len(sink.items) == 1
    assert go.unresolved_liability_count() == 2


def test_transfer_invalid_sink_clears_nothing():
    go = FakeTransport({})
    go._stash_unresolved(make_request("L-i"), live_admitted("L-i"),
                         "settle_failed")
    with pytest.raises(CapacityAuthorityError) as ei:
        go.transfer_unresolved_to(object())
    assert ei.value.code == "invalid_sink"
    assert go.unresolved_liability_count() == 1
