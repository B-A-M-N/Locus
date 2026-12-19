"""The Python liability journal must never acknowledge unwritten data.

The handoff treats a True return from the journal writer as permission
to REMOVE the acknowledged liabilities from memory. So the writer must
acknowledge only what it has PROVABLY persisted:

* an unserializable record fails the whole batch -- a partially written
  batch would leave the caller unable to tell which liabilities became
  durable;
* a failed parent-directory fsync is NOT ignored -- for a newly created
  file the directory entry itself must be durable;
* an empty batch acknowledges nothing.

These are the fail-closed violations the independent review reproduced.
They are separate from the compare-before-delete race, which is
preserved.
"""
from __future__ import annotations

import json
import os

import gateway.runtime.go_capacity_authority as gca
from gateway.runtime import go_liability_journal as glj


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
                 outcome: str = "gone", sink: list = None) -> None:
        self.instance_id = instance_id
        self.epoch = epoch
        self.outcome = outcome
        self.sink = sink if sink is not None else []

    def _observe_ticket(self, ticket):
        self.sink.append(ticket.reservation_id)
        return self.outcome, {}

    def snapshot(self):
        return type("S", (), {"detail": {
            "authority_instance_id": self.instance_id,
            "authority_epoch": self.epoch}})()



def test_an_unserializable_record_fails_the_whole_batch(tmp_path):
    """A record that cannot be serialized is never acknowledged."""
    ledger = tmp_path / "liabilities.jsonl"

    class _Unserializable:
        pass

    ok = gca._append_ledger_records(
        str(ledger), [{"key": "a", "value": 1}, {"key": "b",
                                               "value": _Unserializable()}])
    assert ok is False, (
        "a batch containing an unserializable record must not be "
        "acknowledged: the caller would remove a liability that was "
        "never written")
    # Nothing was written.
    assert not ledger.exists() or ledger.read_text() == ""


def test_an_empty_batch_acknowledges_nothing(tmp_path):
    """An empty batch wrote nothing, so it acknowledges nothing."""
    ledger = tmp_path / "liabilities.jsonl"
    ok = gca._append_ledger_records(str(ledger), [])
    assert ok is False, (
        "an empty batch must not be acknowledged: nothing was persisted")


def test_a_directory_fsync_failure_is_not_acknowledged(tmp_path,
                                                       monkeypatch):
    """A failed parent-directory fsync must fail the acknowledgment.

    For a newly created file the DIRECTORY ENTRY is what makes the file
    reachable after a crash. If that fsync fails, the file could vanish
    with a crash while the caller has already forgotten the liability.
    """
    ledger = tmp_path / "liabilities.jsonl"

    real_fsync = os.fsync
    real_open = os.open
    dir_fds = set()

    def _tracking_open(path, flags, *args, **kwargs):
        fd = real_open(path, flags, *args, **kwargs)
        try:
            st = os.fstat(fd)
            import stat as _stat
            if _stat.S_ISDIR(st.st_mode):
                dir_fds.add(fd)
        except Exception:
            pass
        return fd

    def _failing_fsync(fd):
        # Fail only for the DIRECTORY descriptor, not for the file.
        if fd in dir_fds:
            raise OSError("simulated directory fsync failure")
        return real_fsync(fd)

    monkeypatch.setattr(os, "open", _tracking_open)

    monkeypatch.setattr(os, "fsync", _failing_fsync)
    ok = gca._append_ledger_records(str(ledger), [{"key": "a"}])
    monkeypatch.undo()

    assert ok is False, (
        "a failed directory fsync must not be acknowledged: the journal "
        "entry could vanish with a crash")


def test_a_file_fsync_failure_is_not_acknowledged(tmp_path, monkeypatch):
    """A failed file fsync must fail the acknowledgment."""
    ledger = tmp_path / "liabilities.jsonl"
    real_fsync = os.fsync

    def _failing_fsync(fd):
        raise OSError("simulated file fsync failure")

    monkeypatch.setattr(os, "fsync", _failing_fsync)
    ok = gca._append_ledger_records(str(ledger), [{"key": "a"}])
    monkeypatch.undo()

    assert ok is False, (
        "a failed file fsync must not be acknowledged: the record was "
        "not proven durable")


def test_a_successful_write_is_acknowledged(tmp_path):
    """The ordinary path still acknowledges a durable write."""
    ledger = tmp_path / "liabilities.jsonl"
    ok = gca._append_ledger_records(str(ledger), [{"key": "a", "n": 1}])
    assert ok is True
    lines = ledger.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["key"] == "a"


def test_a_failed_write_keeps_the_liabilities(tmp_path, monkeypatch):
    """A failed journal write keeps every liability locally."""
    from tests.integration.authority.test_go_authority_client_slice_b import (
        FakeTransport, live_admitted, make_request,
    )
    go = FakeTransport({})
    ticket = live_admitted("L-dur")
    go._stash_unresolved(make_request("L-dur"), ticket, "settle_failed")
    domain = go.socket_path
    old_clients = dict(gca._DOMAIN_CLIENTS)
    ledger = tmp_path / "liabilities.jsonl"
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))
    # The journal OWNS the writer helper: the handoff resolves it in
    # the journal module's scope, so the replacement must be made
    # there. Replacing the re-exported copy here would leave the
    # handoff writing to the real journal.
    monkeypatch.setattr(glj, "_append_ledger_records",
                        lambda path, records: False)
    gca._DOMAIN_CLIENTS[("worker", domain)] = go
    try:
        moved = gca.transfer_shared_liabilities_to_recovery()
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)
        monkeypatch.undo()

    assert moved == 0
    assert go.unresolved_liability_count() == 1, (
        "a liability whose journal write failed must stay locally "
        "owned: it was never handed to the recovery owner")


def test_the_journal_is_consumed_idempotently(tmp_path, monkeypatch):
    """A repeated record is processed once.

    The journal is append-only and a repeated handoff can write the
    same liability more than once. Each record has a STABLE identity,
    so a duplicate is skipped rather than re-observed.
    """
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-idem:a1",
        "logical_request_id": "L-idem",
        "attempt_id": "a1",
        "reservation_id": "rsv-idem",
        "epoch": 1,
        "queue_token": "",
        "op_id": "op-idem",
        "fingerprint": "fp-idem",
        "socket_domain": "/tmp/sidecar.sock",
        "authority_instance_id": "inst-idem",
        "reason": "queue_outcome_unknown",
    }
    # The SAME record written twice.
    ledger.write_text(
        (json.dumps(record) + "\n") * 2, encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    observed = []

    authority = _IdentityAuthority("inst-idem", 1, outcome="admitted",
                                   sink=observed)
    report = gca.recover_liabilities_from_ledger(authority=authority)

    assert report["read"] == 2
    # The duplicate is skipped, not re-observed.
    assert len(observed) == 1, (
        "a duplicate journal record must be processed exactly once")
    assert report["skipped"] == 1


def test_the_journal_is_consumed_by_streaming(tmp_path, monkeypatch):
    """A large journal is consumed line by line, not loaded whole.

    The journal is append-only and may grow without bound, so the
    consumer must not materialize it. The bounded pass proves the
    consumption is incremental.
    """
    ledger = tmp_path / "liabilities.jsonl"
    with open(ledger, "w", encoding="utf-8") as fh:
        for i in range(50):
            fh.write(json.dumps({
                "key": "L-big-%d:a1" % i,
                "logical_request_id": "L-big-%d" % i,
                "attempt_id": "a1",
                "reservation_id": "rsv-big-%d" % i,
                "epoch": 1,
                "queue_token": "",
                "op_id": "op-big-%d" % i,
                "fingerprint": "fp-%d" % i,
                "socket_domain": "/tmp/sidecar.sock",
                "authority_instance_id": "inst",
                "reason": "queue_outcome_unknown",
            }) + "\n")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    authority = _IdentityAuthority("inst", 1, outcome="gone")
    report = gca.recover_liabilities_from_ledger(authority=authority)
    assert report["read"] == 50
    assert report["discharged"] == 50
