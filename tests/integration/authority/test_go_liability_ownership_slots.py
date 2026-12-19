"""Focused contracts for LiabilityStore ownership reservations."""
from __future__ import annotations

import pytest

import gateway.runtime.go_liability_state as liability_state
from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
)
from gateway.runtime.go_capacity_types import GoTicket


def request(logical: str = "logical", attempt: str = "attempt"):
    return CapacityRequest(
        logical_request_id=logical,
        attempt_id=attempt,
        idempotency_key="key-" + attempt,
        provider_id="provider",
        account_id="account",
        model_id="model",
        target_id="target",
        endpoint="endpoint",
        credential_scope="scope",
    )


def ticket(logical: str = "logical", attempt: str = "attempt",
           reservation: str = "reservation") -> GoTicket:
    return GoTicket(
        logical_request_id=logical,
        attempt_id=attempt,
        idempotency_key="key-" + attempt,
        reservation_id=reservation,
        epoch=3,
        verdict="admitted",
    )


def test_reserved_slot_attaches_and_releases_once():
    store = liability_state.LiabilityStore()
    token = store.reserve_owner(request())
    handle = ticket()

    assert store.ownership_count() == 1
    assert store.reservation_count() == 1
    assert store.attach_owner(token, handle)
    assert store.release_owner(handle)
    assert not store.release_owner(token)
    assert not store.release_owner(handle)
    assert store.ownership_count() == 0


def test_reserved_stash_converts_slot_when_normal_item_bound_is_full(
        monkeypatch):
    monkeypatch.setattr(liability_state, "MAX_UNRESOLVED_LIABILITIES", 1)
    monkeypatch.setattr(liability_state, "MAX_TOTAL_OWNERSHIP_SLOTS", 3)
    store = liability_state.LiabilityStore()

    first_request = request("first", "a1")
    store.stash(first_request, ticket("first", "a1", "r1"),
                "existing")
    second_request = request("second", "a2")
    token = store.reserve_owner(second_request)
    handle = ticket("second", "a2", "r2")
    assert store.attach_owner(token, handle)

    key = store.stash(second_request, handle, "settle_failed",
                      reservation=token)

    assert key == "second:a2"
    assert store.count() == 2  # reserved conversion may exceed ordinary cap
    assert store.reservation_count() == 0
    assert store.ownership_count() == 2
    assert store.snapshot()[1]["reservation_id"] == "r2"
    assert not store.release_owner(token)  # converted tokens are consumed
    assert store.settle_owner(handle)
    assert store.count() == 1
    assert store.ownership_count() == 1


def test_unreserved_stash_still_obeys_ordinary_liability_bound(monkeypatch):
    monkeypatch.setattr(liability_state, "MAX_UNRESOLVED_LIABILITIES", 1)
    store = liability_state.LiabilityStore()
    store.stash(request("first", "a1"), ticket("first", "a1", "r1"),
                "existing")

    with pytest.raises(CapacityAuthorityError) as exc:
        store.stash(request("second", "a2"),
                    ticket("second", "a2", "r2"), "unreserved")

    assert exc.value.code == "authority_liability_capacity_exhausted"
    assert store.count() == 1


def test_owner_slot_budget_is_finite_and_rejects_before_acquire(monkeypatch):
    monkeypatch.setattr(liability_state, "MAX_UNRESOLVED_LIABILITIES", 1)
    monkeypatch.setattr(liability_state, "MAX_TOTAL_OWNERSHIP_SLOTS", 2)
    store = liability_state.LiabilityStore()
    first = store.reserve_owner(request("first", "a1"))
    store.reserve_owner(request("second", "a2"))

    with pytest.raises(CapacityAuthorityError) as exc:
        store.reserve_owner(request("third", "a3"))

    assert exc.value.code == "authority_liability_capacity_exhausted"
    assert store.ownership_count() == 2
    assert store.release_owner(first)
    assert store.ownership_count() == 1


def test_ambiguous_acquire_reservation_becomes_snapshotted_operation_record():
    store = liability_state.LiabilityStore()
    req = request("ambiguous", "a9")
    token = store.reserve_owner(req)

    key = store.mark_owner_unresolved(
        token, "ambiguous_acquire", op_id="op-ambiguous")

    assert key == "ambiguous:a9"
    assert store.reservation_count() == 0
    assert store.ownership_count() == 1
    record = store.snapshot()[0]
    assert record["logical_request_id"] == "ambiguous"
    assert record["attempt_id"] == "a9"
    assert record["op_id"] == "op-ambiguous"
    assert record["reason"] == "ambiguous_acquire"


def test_transfer_keeps_existing_snapshot_contract_after_conversion():
    store = liability_state.LiabilityStore()
    token = store.reserve_owner(request())
    handle = ticket()
    assert store.attach_owner(token, handle)
    store.stash(request(), handle, "settle_failed", reservation=token)

    sink = []
    assert store.transfer_to(sink) == 1
    assert sink[0]["key"] == "logical:attempt"
    assert sink[0]["reservation_id"] == "reservation"
    assert store.count() == 0
    assert store.ownership_count() == 0


def test_terminal_cleanup_allows_authority_instance_refresh_on_same_ticket():
    store = liability_state.LiabilityStore()
    req = request()
    handle = ticket()
    handle.authority_instance_id = "authority-before-restart"
    handle.reservation_id = ""
    handle.queue_token = "queue-before-promotion"
    handle.verdict = "queued"
    token = store.reserve_owner(req)
    assert store.attach_owner(token, handle)
    store.stash(req, handle, "settle_failed", reservation=token)

    # A confirmed release from the current authority can refresh this field
    # after promotion changes the queue handle to its exact reservation.
    handle.authority_instance_id = "authority-after-restart"
    handle.reservation_id = "rsv-after-promotion"
    handle.queue_token = ""
    handle.verdict = "admitted"
    assert store.settle_owner(handle)
    assert store.count() == 0


def test_terminal_cleanup_removes_exact_journal_restored_ticket():
    store = liability_state.LiabilityStore()
    handle = ticket("restored", "a7", "rsv-restored")
    assert store.restore("restored:a7", handle)

    assert store.settle_owner(handle)
    assert store.count() == 0
