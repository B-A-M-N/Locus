"""Liability handoff identity: a replacement must survive the transfer.

The shutdown handoff moves unresolved Go liabilities to a recovery
owner: the durable JSONL ledger (``LOCUS_LIABILITY_LEDGER_PATH``) or a
live in-process sink. Both paths used to acknowledge records by
DICTIONARY KEY and then remove those keys, so a liability REPLACED
under the same key between the snapshot and the acknowledgment was
removed even though only the older record was persisted. The newer
record was then lost -- it was never handed to the recovery owner.

These tests lock in the compare-before-delete rule: a local entry is
removed only when its IMMUTABLE identity still matches the identity
the recipient acknowledged. Every unacknowledged record survives.
"""
from __future__ import annotations

import json
import threading
from typing import Any, Dict, List

import pytest

import gateway.runtime.go_capacity_authority as gca
from gateway.runtime import go_liability_journal as glj
from gateway.runtime import go_liability_state as golstate
from gateway.runtime.go_capacity_authority import (
    GoCapacityAuthority,
    GoTicket,
    transfer_shared_liabilities_to_recovery,
)

from tests.integration.authority.test_go_authority_client_slice_b import (
    FakeTransport,
    live_admitted,
    make_request,
)


class _IdentityAuthority:
    """An authority double that reports a REAL authority identity.

    The sidecar ALWAYS reports its ``authority_instance_id`` and
    ``authority_epoch`` in its health snapshot. Recovery requires that
    identity to attribute a terminal answer to the authority that
    issued the permit, so a double that reports no identity models an
    observer that CANNOT prove it held the reservation -- and such an
    observer must never discharge a liability.

    This double models the real sidecar: the SAME instance and epoch
    the journal record names.
    """

    def __init__(self, instance_id: str, epoch: int,
                 outcome: str = "gone") -> None:
        self.instance_id = instance_id
        self.epoch = epoch
        self.outcome = outcome

    def _observe_ticket(self, ticket):
        if self.outcome == "raise":
            raise RuntimeError("transport loss")
        return self.outcome, {}

    def snapshot(self):
        return type("S", (), {"detail": {
            "authority_instance_id": self.instance_id,
            "authority_epoch": self.epoch}})()


def _stash(go: FakeTransport, logical: str, *, reason: str = "settle_failed",
           reservation_id: str = "", epoch: int = 1,
           attempt: str = "a1") -> str:
    ticket = live_admitted(logical, attempt=attempt)
    if reservation_id:
        ticket.reservation_id = reservation_id
    ticket.epoch = epoch
    ticket.op_id = "op-%s" % logical
    ticket.socket_domain = go.socket_path
    go._stash_unresolved(make_request(logical, attempt), ticket, reason)
    return "%s:%s" % (logical, attempt)


def _replace_under_key(go: FakeTransport, key: str, logical: str,
                       *, reservation_id: str, epoch: int = 2,
                       attempt: str = "a9") -> GoTicket:
    """Install a DIFFERENT liability under an existing key.

    This models the race: another thread stashes a new possibly-live
    permit that resolves to the same local key while the handoff is in
    flight.
    """
    ticket = live_admitted(logical, attempt=attempt)
    ticket.reservation_id = reservation_id
    ticket.epoch = epoch
    ticket.op_id = "op-%s" % logical
    ticket.socket_domain = go.socket_path
    # The store owns the records: install the replacement through its
    # contract, not through a private mapping.
    go.liabilities.replace(key, ticket)
    return ticket


# ---- the shared durable-ledger handoff ----

def test_replacement_during_ledger_handoff_survives(tmp_path, monkeypatch):
    """A liability replaced during the handoff is NOT removed.

    The replacement was never persisted to the durable ledger, so
    removing it would lose a possibly-live permit.
    """
    go = FakeTransport({})
    key = _stash(go, "L-ledger", reason="queue_outcome_unknown")
    old = go.liabilities.items()[key]
    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    ledger = tmp_path / "liabilities.jsonl"
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))
    gca._DOMAIN_CLIENTS[("worker", domain)] = go

    # The replacement happens AFTER the snapshot but BEFORE the removal.
    # The handoff takes its snapshot inside the call, so the replacement
    # must be installed while the append is in flight: patch the append
    # to install it, which is exactly the fsync-window race.
    real_append = glj._append_ledger_records

    def _append_and_replace(path, records):
        ok = real_append(path, records)
        _replace_under_key(go, key, "L-ledger", reservation_id="rsv-new")
        return ok

    # The journal OWNS the writer helper, so the replacement must be
    # made on the owner: the handoff resolves it in the journal
    # module's scope.
    monkeypatch.setattr(glj, "_append_ledger_records", _append_and_replace)
    try:
        moved = transfer_shared_liabilities_to_recovery()
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)

    # The replacement MUST survive: it was never persisted.
    assert go.unresolved_liability_count() == 1
    current = go.liabilities.items().get(key)
    assert current is not None
    assert current.reservation_id == "rsv-new"
    assert current is not old
    # The ledger holds the OLD record only.
    lines = ledger.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["reservation_id"] == "rsv-a1"


def test_failed_ledger_write_retains_everything(tmp_path, monkeypatch):
    """A failed durable append removes nothing."""
    go = FakeTransport({})
    _stash(go, "L-fail")
    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV,
                        str(tmp_path / "missing-dir" / "l.json"))
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        assert transfer_shared_liabilities_to_recovery() == 0
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)
    assert go.unresolved_liability_count() == 1


# ---- the in-process sink handoff ----

def test_replacement_during_mapping_handoff_survives():
    """A mapping sink: a replaced entry is not removed."""
    go = FakeTransport({})
    key = _stash(go, "L-map")
    old = go.liabilities.items()[key]

    # A mapping sink that swaps the entry while the transfer runs.
    sink: Dict[str, Any] = {}

    class _SwappingSink(dict):
        def update(self, other):
            dict.update(self, other)
            _replace_under_key(go, key, "L-map",
                               reservation_id="rsv-new")

    sink = _SwappingSink()
    moved = go.transfer_unresolved_to(sink)
    assert moved == 1
    # The replacement survives.
    assert go.unresolved_liability_count() == 1
    current = go.liabilities.items().get(key)
    assert current is not None
    assert current.reservation_id == "rsv-new"
    assert current is not old


def test_partial_append_keeps_unaccepted_records():
    """An appendable that fails partway keeps every unaccepted record."""
    go = FakeTransport({})
    _stash(go, "L-p1", attempt="a1")
    _stash(go, "L-p2", attempt="a2")

    class _PartialAppender:
        def __init__(self) -> None:
            self.accepted: List[Any] = []

        def append(self, record) -> None:
            if len(self.accepted) >= 1:
                raise RuntimeError("sink refused the second record")
            self.accepted.append(record)

    sink = _PartialAppender()
    moved = go.transfer_unresolved_to(sink)
    assert moved == 1
    assert len(sink.accepted) == 1
    # The unaccepted record must still be retained locally.
    assert go.unresolved_liability_count() == 1
    remaining = list(go.liabilities.items().values())
    assert remaining[0].logical_request_id == "L-p2"


def test_repeated_transfer_is_idempotent():
    """Transferring twice neither double-counts nor loses a record."""
    go = FakeTransport({})
    _stash(go, "L-idem")
    sink: Dict[str, Any] = {}
    assert go.transfer_unresolved_to(sink) == 1
    assert go.unresolved_liability_count() == 0
    # Nothing left to transfer: a second pass moves nothing.
    assert go.transfer_unresolved_to(sink) == 0
    assert go.unresolved_liability_count() == 0
    assert len(sink) == 1


def test_concurrent_settlement_keeps_liability_count_consistent():
    """A settlement racing the transfer never loses a liability."""
    go = FakeTransport({})
    _stash(go, "L-race")
    sink: Dict[str, Any] = {}
    settled: List[str] = []
    start = threading.Barrier(2)
    errors: List[BaseException] = []

    def _transfer():
        try:
            start.wait(timeout=5)
            go.transfer_unresolved_to(sink)
        except BaseException as exc:  # pragma: no cover - defensive
            errors.append(exc)

    def _settle():
        # The concurrent settlement resolves this liability locally (it
        # is settled, so it no longer needs recovery ownership). Whether
        # the transfer or the settlement wins, the liability is accounted
        # for exactly once: either it reached the sink, or it was
        # settled here, and it is never LOST (dropped from both).
        try:
            start.wait(timeout=5)
            for key in list(go.liabilities.items()):
                # The store owns the records: settle through its
                # contract, never through a private mapping.
                if go.liabilities.settle(key):
                    settled.append(key)
                    break
        except BaseException as exc:  # pragma: no cover - defensive
            errors.append(exc)

    t1 = threading.Thread(target=_transfer)
    t2 = threading.Thread(target=_settle)
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)
    assert not errors
    # Whatever the interleaving, the liability is accounted for exactly
    # ONCE: it either reached the recovery sink or was settled
    # concurrently. It is never dropped from both.
    accounted = len(sink) + len(settled)
    assert accounted == 1, (
        "the liability must be accounted for exactly once "
        "(sink=%d settled=%d retained=%d)"
        % (len(sink), len(settled), go.unresolved_liability_count()))
    assert go.unresolved_liability_count() == 0


def test_identity_comparison_uses_stable_fields():
    """The identity is the stable fields, not the key or the object."""
    ticket = live_admitted("L-ident")
    identity = gca._liability_identity(ticket)
    # A different object with the SAME stable fields IS the same
    # liability: the identity is value-based, not reference-based.
    twin = live_admitted("L-ident")
    assert gca._same_acknowledged_liability(twin, identity)
    # A different reservation is NOT.
    other = live_admitted("L-ident")
    other.reservation_id = "rsv-other"
    assert not gca._same_acknowledged_liability(other, identity)
    # None is never a match.
    assert not gca._same_acknowledged_liability(None, identity)

# ---- the startup recovery consumer ----

def test_startup_recovery_discharges_a_settled_liability(tmp_path,
                                                          monkeypatch):
    """A journaled liability whose permit is provably gone is discharged."""
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-rec:a1",
        "logical_request_id": "L-rec",
        "attempt_id": "a1",
        "reservation_id": "rsv-gone",
        "epoch": 1,
        "queue_token": "",
        "op_id": "op-rec",
        "fingerprint": "fp-rec",
        "socket_domain": "/tmp/sidecar.sock",
        "authority_instance_id": "inst-1",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    authority = _IdentityAuthority("inst-1", 1, outcome="gone")
    report = gca.recover_liabilities_from_ledger(authority=authority)
    assert report["read"] == 1
    assert report["discharged"] == 1
    assert report["retained"] == 0


def test_startup_recovery_retains_a_live_liability(tmp_path, monkeypatch):
    """A liability whose permit may still be held is RETAINED."""
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-live:a1",
        "logical_request_id": "L-live",
        "attempt_id": "a1",
        "reservation_id": "rsv-live",
        "epoch": 1,
        "queue_token": "",
        "op_id": "op-live",
        "fingerprint": "fp-live",
        "socket_domain": "/tmp/sidecar.sock",
        "authority_instance_id": "inst-1",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    authority = _IdentityAuthority("inst-1", 1, outcome="admitted")
    report = gca.recover_liabilities_from_ledger(authority=authority)
    assert report["read"] == 1
    assert report["discharged"] == 0
    # No client owns this socket domain, so the liability could NOT be
    # restored into live ownership: it is durable but UNOWNED, and the
    # report must say so rather than claim a successful transfer.
    assert report["retained"] == 0
    assert report["durable_only"] == 1


def test_startup_recovery_retains_on_ambiguous_observation(tmp_path,
                                                            monkeypatch):
    """An ambiguous observation never reads as a clean settlement."""
    go = FakeTransport({})
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-amb:a1",
        "logical_request_id": "L-amb",
        "attempt_id": "a1",
        "reservation_id": "rsv-amb",
        "epoch": 1,
        "queue_token": "",
        "op_id": "op-amb",
        "fingerprint": "fp-amb",
        "socket_domain": "/tmp/sidecar.sock",
        "authority_instance_id": "inst-1",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    authority = _IdentityAuthority("inst-1", 1, outcome="raise")
    report = gca.recover_liabilities_from_ledger(authority=authority)
    assert report["read"] == 1
    assert report["discharged"] == 0
    # Ambiguous AND unrestorable: durable but unowned.
    assert report["retained"] == 0
    assert report["durable_only"] == 1


def test_startup_recovery_issues_no_new_permit(tmp_path, monkeypatch):
    """The consumer observes; it never mints a permit."""
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-np:a1",
        "logical_request_id": "L-np",
        "attempt_id": "a1",
        "reservation_id": "rsv-np",
        "epoch": 1,
        "queue_token": "",
        "op_id": "op-np",
        "fingerprint": "fp-np",
        "socket_domain": "/tmp/sidecar.sock",
        "authority_instance_id": "inst-1",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    class _RecordingAuthority(_IdentityAuthority):
        def __init__(self):
            super().__init__("inst-1", 1, outcome="admitted")
            self.acquires = 0
            self.releases = 0
            self.observes = 0

        def _observe_ticket(self, ticket):
            self.observes += 1
            return "admitted", {}

        def acquire(self, *args, **kwargs):
            self.acquires += 1
            raise AssertionError("recovery must never acquire a permit")

        def release(self, *args, **kwargs):
            self.releases += 1
            raise AssertionError("recovery must never auto-release")

    authority = _RecordingAuthority()
    report = gca.recover_liabilities_from_ledger(authority=authority)
    assert report["durable_only"] == 1
    assert report["retained"] == 0
    assert authority.observes == 1
    assert authority.acquires == 0
    assert authority.releases == 0


def test_startup_recovery_without_journal_is_a_noop():
    """No journal configured: nothing to recover, nothing fails."""
    report = gca.recover_liabilities_from_ledger(ledger_path="")
    assert report["read"] == 0
    assert report["discharged"] == 0
    assert report["retained"] == 0

# ---- the startup consumer RESTORES retained liabilities ----

def test_retained_liability_is_restored_into_live_ownership(tmp_path,
                                                             monkeypatch):
    """A genuinely live recorded liability becomes DISCOVERABLE again.

    The verifier's gap: the consumer reported "retained" but never
    re-inserted the liability into the client's live unresolved store,
    so the record stayed in the JSONL file with no live owner and no
    reconciliation path. This proves the liability is restored, bound
    to its ORIGINAL authority/worker identity.
    """
    go = FakeTransport({})
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-restore:a1",
        "logical_request_id": "L-restore",
        "attempt_id": "a1",
        "reservation_id": "rsv-live",
        "epoch": 7,
        "queue_token": "",
        "op_id": "op-restore",
        "fingerprint": "fp-restore",
        "socket_domain": go.socket_path,
        "authority_instance_id": "inst-original",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        authority = _IdentityAuthority("inst-original", 7,
                                       outcome="admitted")
        report = gca.recover_liabilities_from_ledger(authority=authority)
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)

    assert report["read"] == 1
    assert report["retained"] == 1
    assert report["discharged"] == 0

    # The liability is DISCOVERABLE through the client's ordinary
    # liability path -- it is not only a line in the JSONL file.
    assert go.unresolved_liability_count() == 1
    snapshot = go.liability_snapshot()
    assert len(snapshot) == 1
    restored = snapshot[0]
    assert restored["key"] == "L-restore:a1"
    assert restored["reservation_id"] == "rsv-live"
    assert restored["epoch"] == 7
    # Bound to its ORIGINAL authority identity, so a later release or
    # reconcile is authorized against the original owner.
    assert restored["authority_instance_id"] == "inst-original"
    assert restored["op_id"] == "op-restore"
    assert restored["fingerprint"] == "fp-restore"
    assert restored["socket_domain"] == domain


def test_ambiguous_liability_is_also_restored(tmp_path, monkeypatch):
    """An ambiguous observation retains AND restores the liability."""
    go = FakeTransport({})
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-amb:a1",
        "logical_request_id": "L-amb",
        "attempt_id": "a1",
        "reservation_id": "rsv-amb",
        "epoch": 3,
        "queue_token": "",
        "op_id": "op-amb",
        "fingerprint": "fp-amb",
        "socket_domain": go.socket_path,
        "authority_instance_id": "inst-amb",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        authority = _IdentityAuthority("inst-amb", 3, outcome="raise")
        report = gca.recover_liabilities_from_ledger(authority=authority)
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)

    assert report["retained"] == 1
    assert go.unresolved_liability_count() == 1


def test_restored_liability_round_trips_through_the_handoff(tmp_path,
                                                             monkeypatch):
    """A restored liability can be handed off again under its identity.

    The restored ticket must survive the compare-before-delete rule:
    the handoff persists it and removes it, and the removal is
    legitimate because the identity still matches.
    """
    go = FakeTransport({})
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-rt:a1",
        "logical_request_id": "L-rt",
        "attempt_id": "a1",
        "reservation_id": "rsv-rt",
        "epoch": 4,
        "queue_token": "",
        "op_id": "op-rt",
        "fingerprint": "fp-rt",
        "socket_domain": go.socket_path,
        "authority_instance_id": "inst-rt",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        class _LiveAuthority:
            def _observe_ticket(self, ticket):
                return "admitted", {}

        gca.recover_liabilities_from_ledger(authority=_LiveAuthority())
        assert go.unresolved_liability_count() == 1

        # The restored liability is handed off to a live sink.
        sink: Dict[str, Any] = {}
        moved = go.transfer_unresolved_to(sink)
        assert moved == 1
        assert go.unresolved_liability_count() == 0
        assert sink["L-rt:a1"].reservation_id == "rsv-rt"
        assert sink["L-rt:a1"].authority_instance_id == "inst-rt"
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)


def test_a_settled_liability_is_discharged_and_not_restored(tmp_path,
                                                             monkeypatch):
    """A provably gone liability is discharged and never restored."""
    go = FakeTransport({})
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-gone:a1",
        "logical_request_id": "L-gone",
        "attempt_id": "a1",
        "reservation_id": "rsv-gone",
        "epoch": 1,
        "queue_token": "",
        "op_id": "op-gone",
        "fingerprint": "fp-gone",
        "socket_domain": go.socket_path,
        "authority_instance_id": "inst-gone",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        authority = _IdentityAuthority("inst-gone", 1, outcome="gone")
        report = gca.recover_liabilities_from_ledger(authority=authority)
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)

    assert report["discharged"] == 1
    assert report["retained"] == 0
    assert go.unresolved_liability_count() == 0


def test_a_saturated_store_refuses_the_restore_and_keeps_the_record(
        tmp_path, monkeypatch):
    """A recovery restore into a SATURATED store is refused, not lost.

    The store's bound belongs to its owner, so the owner is what gets
    the smaller bound for this test. With the store full, the record
    cannot be given a live owner: the recovery must report it as
    DURABLE-ONLY (no owner received it) and the record must stay in
    the journal, because the journal is its only durable copy.

    A store that evicted a record to make room, or a recovery that
    reported the record as retained, would claim an ownership
    transfer that did not happen.
    """
    go = FakeTransport({})
    old, golstate.MAX_UNRESOLVED_LIABILITIES = (
        golstate.MAX_UNRESOLVED_LIABILITIES, 1)
    try:
        # Saturate the store with an unrelated liability.
        held = live_admitted("L-held", "a1")
        go._stash_unresolved(make_request("L-held", "a1"), held,
                             "settle_failed")
        assert go.unresolved_liability_count() == 1

        ledger = tmp_path / "liabilities.jsonl"
        record = {
            "key": "L-full:a1",
            "logical_request_id": "L-full",
            "attempt_id": "a1",
            "reservation_id": "rsv-full",
            "epoch": 4,
            "queue_token": "",
            "op_id": "op-full",
            "fingerprint": "fp-full",
            "socket_domain": go.socket_path,
            "authority_instance_id": "inst-full",
            "reason": "queue_outcome_unknown",
        }
        ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
        monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

        domain = go.socket_path
        old_clients = dict(gca._DOMAIN_CLIENTS)
        gca._DOMAIN_CLIENTS[("worker", domain)] = go
        try:
            authority = _IdentityAuthority("inst-full", 4,
                                           outcome="admitted")
            report = gca.recover_liabilities_from_ledger(authority=authority)
        finally:
            gca._DOMAIN_CLIENTS.clear()
            gca._DOMAIN_CLIENTS.update(old_clients)

        # The record was read but NOT restored: no owner received it.
        assert report["read"] == 1
        assert report["retained"] == 0
        assert report["durable_only"] == 1
        # The store still holds only the liability it already had.
        assert go.unresolved_liability_count() == 1
        assert list(go.liabilities.items()) == ["L-held:a1"]
        # And the record is still in the durable journal: it was not
        # consumed by a transfer that did not happen.
        assert ledger.exists()
        assert "L-full:a1" in ledger.read_text(encoding="utf-8")
    finally:
        golstate.MAX_UNRESOLVED_LIABILITIES = old
