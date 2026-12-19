"""The liability journal must not grow without bound.

The journal is append-only: a repeated handoff of the same liability
appends another record. Without compaction the file grows without
bound, and the startup scan grows with it.

Compaction must remove ONLY the records whose terminal disposition is
DURABLY proven. Everything else is the journal's only durable copy of
a liability whose settlement was never proven, and deleting it would
lose the liability.

These tests pin:

* a DISCHARGED record is removed after a complete pass;
* a RESTORED (still live) record is KEPT;
* a record the pass never examined (a truncated pass) is KEPT, and no
  compaction runs at all;
* a CORRUPT record is KEPT;
* the rewrite is crash-safe (the new file is fsync'd and renamed, so a
  crash leaves the old or the new journal, never a truncated one).
"""
from __future__ import annotations

import json
import os
import tempfile

from gateway.runtime import go_capacity_authority as gca
from gateway.runtime import go_liability_journal as journal


class _GoneAuthority:
    def __init__(self) -> None:
        self._socket_path = ""

    def _observe_ticket(self, ticket):
        return "gone", {}

    def snapshot(self):
        return type("S", (), {"detail": {
            "authority_instance_id": "inst-1", "authority_epoch": 9}})()


class _LiveAuthority:
    def __init__(self) -> None:
        self._socket_path = ""

    def _observe_ticket(self, ticket):
        return "admitted", {}

    def snapshot(self):
        return type("S", (), {"detail": {
            "authority_instance_id": "inst-1", "authority_epoch": 9}})()


def _record(i: int) -> dict:
    return {
        "key": "lr-%d:a-%d" % (i, i),
        "logical_request_id": "lr-%d" % i,
        "attempt_id": "a-%d" % i,
        "idempotency_key": "idem-%d" % i,
        "reservation_id": "rsv-%d" % i,
        "queue_token": "",
        "epoch": 1,
        "socket_domain": "",
        "authority_instance_id": "inst-1",
        "op_id": "op-%d" % i,
        "fingerprint": "fp-%d" % i,
        "reason": "settle_failure",
    }


def _read(path: str) -> list:
    out = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def test_a_discharged_record_is_compacted_away():
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(_record(1)) + "\n")
        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger, authority=_GoneAuthority())
        assert report["discharged"] == 1, report
        remaining = _read(ledger)
        assert remaining == [], (
            "a discharged record must be compacted away; remaining=%r" %
            remaining)


def test_a_restored_record_is_kept():
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(_record(1)) + "\n")
        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger, authority=_LiveAuthority())
        assert report["retained"] + report["durable_only"] == 1, report
        remaining = _read(ledger)
        assert len(remaining) == 1, (
            "a RESTORED liability is still live and owned: it must be "
            "kept in the journal; remaining=%r" % remaining)


def test_a_truncated_pass_keeps_everything():
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            for i in range(10):
                fh.write(json.dumps(_record(i)) + "\n")
        original = journal.MAX_JOURNAL_RECORDS_PER_PASS
        journal.MAX_JOURNAL_RECORDS_PER_PASS = 3
        try:
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_GoneAuthority())
        finally:
            journal.MAX_JOURNAL_RECORDS_PER_PASS = original
        assert report["truncated"] == 1, report
        remaining = _read(ledger)
        assert len(remaining) == 10, (
            "a truncated pass must not compact: records the pass never "
            "examined have an unknown disposition; remaining=%d" %
            len(remaining))


def test_a_corrupt_record_is_kept():
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(_record(1)) + "\n")
            fh.write("{corrupt\n")
        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger, authority=_GoneAuthority())
        assert report["errors"] >= 1, report
        with open(ledger, "r", encoding="utf-8") as fh:
            raw_lines = [line.strip() for line in fh if line.strip()]
        # The corrupt record is kept (its disposition is unknown);
        # the discharged one is compacted away.
        assert raw_lines == ["{corrupt"], (
            "the corrupt record must be kept; found %r" % raw_lines)


def test_compaction_keeps_a_corrupt_record():
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write("{corrupt\n")
        report = gca.compact_liability_journal(ledger, [])
        assert report["failed"] == 0, report
        with open(ledger, "r", encoding="utf-8") as fh:
            assert fh.read().strip() == "{corrupt", (
                "a corrupt record must be kept: its disposition is "
                "unknown")


def test_compaction_removes_only_the_terminal_records():
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(_record(1)) + "\n")
            fh.write(json.dumps(_record(2)) + "\n")
        terminal = gca._liability_record_id(_record(1))
        report = gca.compact_liability_journal(ledger, [terminal])
        assert report["removed"] == 1, report
        assert report["kept"] == 1, report
        remaining = _read(ledger)
        assert len(remaining) == 1
        assert remaining[0]["reservation_id"] == "rsv-2"


def test_compaction_leaves_no_temporary_file_behind():
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(_record(1)) + "\n")
        gca.compact_liability_journal(ledger, [])
        names = sorted(os.listdir(tmp))
        # The atomic rewrite must not leave its TEMPORARY file behind.
        # The cross-process lock file is a deliberate, separate
        # artifact: it is the coordination point that keeps an
        # append and a compaction from erasing each other, so it
        # persists between operations. Only the rewrite's scratch
        # file must be gone.
        leftovers = [n for n in names
                     if n != "ledger.jsonl" and not n.endswith(".lock")]
        assert leftovers == [], (
            "the atomic rewrite must not leave a temporary file behind; "
            "found %r" % names)
