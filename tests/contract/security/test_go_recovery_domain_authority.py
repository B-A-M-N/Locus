"""Recovery must observe a liability through the authority that OWNS it.

A journal record names the socket domain that issued its reservation.
Observing it through a DIFFERENT authority is not a harmless error:
another authority answers NOT_FOUND for a reservation it never issued,
and treating that answer as proof of settlement silently DISCHARGES a
live liability.

These tests pin the corrected contract:

* a record is observed through the client registered for its EXACT
  socket domain;
* a record whose domain has no registered client is preserved as
  ``durable_only`` (which blocks readiness), never discharged;
* an observer whose authority epoch is BEHIND the record's epoch could
  not have held the reservation, so its terminal answer proves nothing;
* the correct authority's terminal answer DOES discharge the record.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading

from gateway.runtime import go_capacity_authority as gca
from gateway.runtime import capacity_registry as registry


class _FakeSnapshot:
    def __init__(self, instance_id: str, epoch: int) -> None:
        self.detail = {
            "authority_instance_id": instance_id,
            "authority_epoch": epoch,
        }


class _FakeAuthority:
    """A minimal authority double with a configurable identity."""

    def __init__(self, socket_path: str, instance_id: str, epoch: int,
                 gone: bool = True) -> None:
        self._socket_path = socket_path
        self._instance_id = instance_id
        self._epoch = epoch
        self._gone = gone
        self.observed: list = []

    def snapshot(self):
        return _FakeSnapshot(self._instance_id, self._epoch)

    def _observe_ticket(self, ticket):
        self.observed.append(ticket.reservation_id)
        if self._gone:
            return "gone", {}
        return "admitted", {}

    def observe_ticket(self, queue_token: str = "",
                       logical_request_id: str = "", *, ticket=None):
        self.observed.append(getattr(ticket, "queue_token", ""))
        status = "gone" if self._gone else "admitted"
        return type("O", (), {"status": status})()


def _record(domain: str, rsv: str, epoch: int = 5,
            instance: str = "inst-A") -> dict:
    return {
        "key": "lr-1:a-1",
        "logical_request_id": "lr-1",
        "attempt_id": "a-1",
        "idempotency_key": "idem-1",
        "reservation_id": rsv,
        "queue_token": "",
        "epoch": epoch,
        "socket_domain": domain,
        "authority_instance_id": instance,
        "op_id": "op-1",
        "fingerprint": "fp-1",
        "reason": "settle_failure",
    }


def _write_journal(path: str, records) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")


def test_recovery_observes_through_the_records_own_domain():
    """The record's OWN authority is the only one that may observe it."""
    with tempfile.TemporaryDirectory() as tmp:
        domain_a = os.path.join(tmp, "a.sock")
        domain_b = os.path.join(tmp, "b.sock")
        ledger = os.path.join(tmp, "ledger.jsonl")

        # Authority A HOLDS the reservation.
        auth_a = _FakeAuthority(domain_a, "inst-A", 5, gone=False)
        # Authority B holds NOTHING: it answers NOT_FOUND for
        # everything, exactly like an unrelated sidecar.
        auth_b = _FakeAuthority(domain_b, "inst-B", 1, gone=True)

        _write_journal(ledger, [_record(domain_a, "rsv-1")])

        gca.reset_shared_go_authorities()
        try:
            with gca._DOMAIN_LOCK:
                registry._DOMAIN_CLIENTS[("worker", domain_a)] = auth_a
                registry._DOMAIN_CLIENTS[("worker", domain_b)] = auth_b
            # The CALLER passes B (the currently selected sidecar),
            # but the record names A's domain.
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=auth_b)
        finally:
            gca.reset_shared_go_authorities()

        assert auth_b.observed == [], (
            "the wrong authority must not observe the record at all")
        assert auth_a.observed == ["rsv-1"], (
            "the record must be observed through its own domain's "
            "authority; observed=%r" % (auth_a.observed,))
        # A's reservation is STILL LIVE, so the liability is restored,
        # never discharged.
        assert report["discharged"] == 0, (
            "a live reservation must never be discharged; report=%r" % report)
        assert report["retained"] + report["durable_only"] == 1, (
            "the liability must remain accounted for; report=%r" % report)


def test_recovery_preserves_a_liability_whose_domain_is_unknown():
    """An unreachable owning domain preserves the liability."""
    with tempfile.TemporaryDirectory() as tmp:
        domain_a = os.path.join(tmp, "gone.sock")
        domain_b = os.path.join(tmp, "b.sock")
        ledger = os.path.join(tmp, "ledger.jsonl")
        auth_b = _FakeAuthority(domain_b, "inst-B", 1, gone=True)
        _write_journal(ledger, [_record(domain_a, "rsv-1")])

        gca.reset_shared_go_authorities()
        try:
            with gca._DOMAIN_LOCK:
                registry._DOMAIN_CLIENTS[("worker", domain_b)] = auth_b
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=auth_b)
        finally:
            gca.reset_shared_go_authorities()

        assert auth_b.observed == [], (
            "an unrelated authority must not observe the record")
        assert report["discharged"] == 0, (
            "a liability whose owning authority is unreachable must NOT "
            "be discharged; report=%r" % report)
        assert report["durable_only"] == 1, (
            "the unowned liability must be reported as durable_only so "
            "readiness blocks; report=%r" % report)


def test_recovery_preserves_a_liability_observed_by_a_stale_authority():
    """An observer BEHIND the record's epoch proves nothing."""
    with tempfile.TemporaryDirectory() as tmp:
        domain_a = os.path.join(tmp, "a.sock")
        ledger = os.path.join(tmp, "ledger.jsonl")
        # The record was granted at epoch 9. The observer is at epoch 2:
        # it CANNOT have held that reservation.
        auth = _FakeAuthority(domain_a, "inst-stale", 2, gone=True)
        _write_journal(ledger, [_record(domain_a, "rsv-1", epoch=9)])

        gca.reset_shared_go_authorities()
        try:
            with gca._DOMAIN_LOCK:
                registry._DOMAIN_CLIENTS[("worker", domain_a)] = auth
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=auth)
        finally:
            gca.reset_shared_go_authorities()

        assert report["discharged"] == 0, (
            "a stale observer's terminal answer must not discharge a "
            "liability; report=%r" % report)
        assert report["durable_only"] + report["retained"] == 1, (
            "the liability must remain accounted for; report=%r" % report)


def test_recovery_preserves_a_liability_observed_by_another_instance():
    """A DIFFERENT authority instance cannot discharge the record.

    Two authorities can both be at or beyond the record's epoch (a
    restored sidecar and a fresh one on the same path). Only the
    instance that actually issued the permit can answer for it.
    """
    with tempfile.TemporaryDirectory() as tmp:
        domain_a = os.path.join(tmp, "a.sock")
        ledger = os.path.join(tmp, "ledger.jsonl")
        # The record names instance-A; the observer is instance-B.
        auth = _FakeAuthority(domain_a, "inst-B", 9, gone=True)
        _write_journal(ledger, [_record(domain_a, "rsv-1", epoch=5,
                                        instance="inst-A")])

        gca.reset_shared_go_authorities()
        try:
            with gca._DOMAIN_LOCK:
                registry._DOMAIN_CLIENTS[("worker", domain_a)] = auth
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=auth)
        finally:
            gca.reset_shared_go_authorities()

        assert report["discharged"] == 0, (
            "another authority instance must not discharge the record; "
            "report=%r" % report)
        assert report["durable_only"] + report["retained"] == 1, (
            "the liability must remain accounted for; report=%r" % report)


def test_recovery_discharges_when_the_owning_authority_reports_gone():
    """The correct authority's terminal answer DOES discharge.

    The observer must be the SAME authority instance that issued the
    permit (or one the record does not name), and its epoch must be at
    or beyond the record's.
    """
    with tempfile.TemporaryDirectory() as tmp:
        domain_a = os.path.join(tmp, "a.sock")
        ledger = os.path.join(tmp, "ledger.jsonl")
        # Same instance lineage and a LATER epoch (a restart advances
        # the epoch): authoritative.
        auth = _FakeAuthority(domain_a, "inst-A", 7, gone=True)
        _write_journal(ledger, [_record(domain_a, "rsv-1", epoch=5)])

        gca.reset_shared_go_authorities()
        try:
            with gca._DOMAIN_LOCK:
                registry._DOMAIN_CLIENTS[("worker", domain_a)] = auth
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=auth)
        finally:
            gca.reset_shared_go_authorities()

        assert auth.observed == ["rsv-1"], (
            "the owning authority must observe the record")
        assert report["discharged"] == 1, (
            "the owning authority's terminal answer must discharge the "
            "record; report=%r" % report)
