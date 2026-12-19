"""Recovery contracts for operation-only unresolved liability records."""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

import gateway.runtime.go_liability_journal as journal
import gateway.runtime.go_liability_state as liability_state


class OpAuthority:
    def __init__(self, domain, observation):
        self._socket_path = domain
        self.observation = observation
        self.observed = []

    def snapshot(self):
        return SimpleNamespace(detail={
            "authority_instance_id": "authority-current",
            "authority_epoch": 9,
        })

    def observe_op(self, op_id):
        self.observed.append(op_id)
        return self.observation

    def release(self, *_args, **_kwargs):
        raise AssertionError("startup recovery must not auto-release")


def _record(domain, *, op_id="op-ambiguous"):
    return {
        "key": "logical:attempt",
        "logical_request_id": "logical",
        "attempt_id": "attempt",
        "idempotency_key": "key-attempt",
        "reservation_id": "",
        "queue_token": "",
        "epoch": 0,
        "op_id": op_id,
        "fingerprint": "fingerprint",
        "socket_domain": domain,
        "authority_instance_id": "",
        "reason": "acquire_outcome_unknown",
    }


def _run(tmp_path, monkeypatch, record, authority,
         restore=lambda _rec, _ticket: False):
    ledger = tmp_path / "op-only-liabilities.jsonl"
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(journal.LIABILITY_LEDGER_ENV, str(ledger))
    monkeypatch.setattr(journal, "_restore_recovered_liability", restore)
    return journal.recover_liabilities_from_ledger(authority=authority)


@pytest.mark.parametrize("status", ["settled", "not_committed"])
def test_op_only_terminal_observation_discharges_exact_operation(
        tmp_path, monkeypatch, status):
    domain = "/tmp/op-only.sock"
    authority = OpAuthority(domain, SimpleNamespace(status=status))
    report = _run(tmp_path, monkeypatch, _record(domain), authority)

    assert authority.observed == ["op-ambiguous"]
    assert report["read"] == 1
    assert report["discharged"] == 1
    assert report["skipped"] == 0
    assert report["durable_only"] == 0


@pytest.mark.parametrize(
    "handle,expected_verdict",
    [({"reservation_id": "rsv-1", "epoch": 4}, "admitted"),
     ({"queue_token": "queue-1", "queue_position": 2}, "queued")],
)
def test_op_only_grant_restores_exact_returned_handle_without_release(
        tmp_path, monkeypatch, handle, expected_verdict):
    domain = "/tmp/op-only-granted.sock"
    observation = SimpleNamespace(status="granted", **handle)
    authority = OpAuthority(domain, observation)
    restored = []

    def restore(rec, ticket):
        restored.append((rec, ticket))
        return True

    report = _run(tmp_path, monkeypatch, _record(domain), authority, restore)

    assert authority.observed == ["op-ambiguous"]
    assert report["retained"] == 1
    assert report["discharged"] == 0
    assert len(restored) == 1
    rec, ticket = restored[0]
    assert rec["key"] == "logical:attempt"
    assert ticket.verdict == expected_verdict
    assert ticket.op_id == "op-ambiguous"
    assert ticket.socket_domain == domain
    assert ticket.authority_instance_id == "authority-current"
    if expected_verdict == "admitted":
        assert ticket.reservation_id == "rsv-1"
        assert ticket.epoch == 4
    else:
        assert ticket.queue_token == "queue-1"
        assert ticket.queue_position == 2


def test_op_only_unknown_stays_durable_only_not_skipped(
        tmp_path, monkeypatch):
    domain = "/tmp/op-only-unknown.sock"
    authority = OpAuthority(domain, SimpleNamespace(status="unknown"))
    report = _run(tmp_path, monkeypatch, _record(domain), authority)

    assert authority.observed == ["op-ambiguous"]
    assert report["discharged"] == 0
    assert report["skipped"] == 0
    assert report["durable_only"] == 1


def test_op_only_record_without_op_id_is_not_silently_skipped(
        tmp_path, monkeypatch):
    domain = "/tmp/op-only-missing.sock"
    authority = OpAuthority(domain, SimpleNamespace(status="unknown"))
    report = _run(tmp_path, monkeypatch, _record(domain, op_id=""), authority)

    assert authority.observed == []
    assert report["skipped"] == 0
    assert report["durable_only"] == 1


def test_later_terminal_observation_removes_restored_in_memory_record(
        tmp_path, monkeypatch):
    domain = "/tmp/op-only-restored.sock"

    class RestoringAuthority(OpAuthority):
        def __init__(self):
            super().__init__(domain, SimpleNamespace(status="unknown"))
            self.store = liability_state.LiabilityStore()

        def restore_liability(self, key, handle):
            return self.store.restore(key, handle)

        def release_acknowledged_operation(self, key, op_id, fingerprint):
            return self.store.acknowledge_operation_and_remove(
                key, op_id, fingerprint)

    authority = RestoringAuthority()
    record = _record(domain)
    monkeypatch.setattr(
        journal, "_resolve_observing_authority",
        lambda _rec, _authority: authority)
    monkeypatch.setattr(
        journal, "_restore_recovered_liability",
        lambda rec, handle: authority.restore_liability(rec["key"], handle))

    restore = lambda rec, handle: authority.restore_liability(
        rec["key"], handle)
    first = _run(tmp_path, monkeypatch, record, authority, restore)
    assert first["retained"] == 1
    assert authority.store.count() == 1

    second_unknown = _run(tmp_path, monkeypatch, record, authority, restore)
    assert second_unknown["retained"] == 1
    assert second_unknown["durable_only"] == 0
    assert authority.store.count() == 1

    authority.observation = SimpleNamespace(status="settled")
    third = _run(tmp_path, monkeypatch, record, authority, restore)

    assert third["discharged"] == 1
    assert authority.store.count() == 0
    assert authority.store.ownership_count() == 0
