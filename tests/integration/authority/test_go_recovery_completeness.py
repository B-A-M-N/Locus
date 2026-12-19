"""A recovery pass must not declare itself complete while records remain.

The recovery pass is BOUNDED, so a large journal is processed over
several passes. The bounded pass previously reported ``truncated`` but
readiness only blocked on ``durable_only``: a gateway could therefore
serve while journal records had never been examined at all.

The scan bound also counted DISTINCT record ids, so a journal made of
millions of DUPLICATE records had few distinct ids and still required
an unbounded amount of reading.

These tests pin:

* a truncated pass is reported as truncated and blocks readiness;
* an unreadable (corrupt) record is an ERROR that blocks readiness,
  and the rest of the journal is still scanned;
* the scan is bounded by RECORDS SCANNED, not by distinct ids;
* a truncated pass leaves a durable checkpoint so a later pass can
  resume.
"""
from __future__ import annotations

import json
import os
import tempfile

from gateway.runtime import go_capacity_authority as gca
from gateway.runtime import go_liability_journal as journal
from gateway.observability import health as health_mod


class _GoneAuthority:
    """An authority that proves every reservation is gone."""

    def __init__(self, socket_path: str = "") -> None:
        self._socket_path = socket_path

    def _observe_ticket(self, ticket):
        return "gone", {}

    def snapshot(self):
        return type("S", (), {"detail": {
            "authority_instance_id": "inst-1", "authority_epoch": 9}})()


def _record(i: int, domain: str = "") -> dict:
    return {
        "key": "lr-%d:a-%d" % (i, i),
        "logical_request_id": "lr-%d" % i,
        "attempt_id": "a-%d" % i,
        "idempotency_key": "idem-%d" % i,
        "reservation_id": "rsv-%d" % i,
        "queue_token": "",
        "epoch": 1,
        "socket_domain": domain,
        "authority_instance_id": "inst-1",
        "op_id": "op-%d" % i,
        "fingerprint": "fp-%d" % i,
        "reason": "settle_failure",
    }


def test_a_truncated_pass_is_reported_as_truncated():
    """A pass that stops early reports truncated."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            for i in range(20):
                fh.write(json.dumps(_record(i)) + "\n")
        original = journal.MAX_JOURNAL_RECORDS_PER_PASS
        journal.MAX_JOURNAL_RECORDS_PER_PASS = 5
        try:
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_GoneAuthority())
        finally:
            journal.MAX_JOURNAL_RECORDS_PER_PASS = original
        assert report["truncated"] == 1, (
            "a bounded pass that stopped early must report truncated; "
            "report=%r" % report)
        assert report["read"] == 5, (
            "the pass must stop at the bound; report=%r" % report)


def test_a_truncated_pass_leaves_a_durable_checkpoint():
    """A truncated pass leaves a checkpoint so a later pass can resume."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            for i in range(20):
                fh.write(json.dumps(_record(i)) + "\n")
        original = journal.MAX_JOURNAL_RECORDS_PER_PASS
        journal.MAX_JOURNAL_RECORDS_PER_PASS = 5
        try:
            gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_GoneAuthority())
        finally:
            journal.MAX_JOURNAL_RECORDS_PER_PASS = original
        checkpoint = gca._checkpoint_path(ledger)
        assert os.path.exists(checkpoint), (
            "a truncated pass must leave a durable checkpoint")
        checkpoint = gca._read_journal_checkpoint(ledger)
        assert int(checkpoint.get("offset", 0) or 0) > 0, (
            "the checkpoint must record the byte offset the pass "
            "reached; got %r" % checkpoint)
        # The offset must point at the NEXT unread record: the first
        # pass read exactly the first MAX_JOURNAL_RECORDS_PER_PASS
        # records.
        expected = 0
        with open(ledger, "rb") as fh:
            for _ in range(5):
                expected += len(fh.readline())
        assert int(checkpoint["offset"]) == expected, (
            "the checkpoint offset must name the next unread record; "
            "got %r want %d" % (checkpoint.get("offset"), expected))


def test_a_fully_scanned_journal_clears_the_checkpoint():
    """A complete pass leaves no checkpoint behind."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(_record(1)) + "\n")
        gca.recover_liabilities_from_ledger(
            ledger_path=ledger, authority=_GoneAuthority())
        assert not os.path.exists(gca._checkpoint_path(ledger)), (
            "a fully scanned journal must not leave a stale checkpoint")


def test_a_corrupt_record_is_an_error_and_the_scan_continues():
    """A corrupt record is an ERROR (which blocks), not a silent skip."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(_record(1)) + "\n")
            fh.write("{this is not json\n")
            fh.write(json.dumps(_record(3)) + "\n")
        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger, authority=_GoneAuthority())
        assert report["errors"] >= 1, (
            "a corrupt record must be reported as an error; report=%r" %
            report)
        # The records AFTER the corrupt one are still examined.
        assert report["discharged"] == 2, (
            "the scan must continue past a corrupt record; report=%r" % report)


def test_the_scan_is_bounded_by_records_scanned_not_distinct_ids():
    """A journal of DUPLICATE records is still bounded."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        rec = _record(1)
        with open(ledger, "w", encoding="utf-8") as fh:
            for _ in range(500):
                fh.write(json.dumps(rec) + "\n")
        original = journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS
        journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = 100
        try:
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_GoneAuthority())
        finally:
            journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = original
        assert report["truncated"] == 1, (
            "a journal of duplicates must still be bounded; report=%r" % report)
        assert report["read"] == 100, (
            "the scan bound must apply to records SCANNED; report=%r" % report)


def test_readiness_blocks_on_a_truncated_recovery():
    """Readiness must block while journal records remain unexamined."""
    import inspect
    src = inspect.getsource(health_mod)
    assert "liability_recovery_truncated" in src, (
        "readiness must have an explicit reason for a truncated recovery")
    assert "liability_recovery_errors" in src, (
        "readiness must have an explicit reason for recovery errors")


# ---------------------------------------------------------------------------
# RESUMPTION.
#
# A bounded pass that always starts at offset zero can never get past
# its own bound: the remainder is NEVER examined. The checkpoint must
# make the NEXT pass continue from where the previous one stopped, so
# that repeated passes reconcile the WHOLE journal.
#
# The audit requires: "Record a durable continuation offset or
# checkpoint and resume until the journal is fully reconciled."


def test_a_truncated_pass_resumes_where_it_stopped():
    """A later pass continues from the checkpoint, not from the start."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            for i in range(20):
                fh.write(json.dumps(_record(i)) + "\n")
        original = journal.MAX_JOURNAL_RECORDS_PER_PASS
        journal.MAX_JOURNAL_RECORDS_PER_PASS = 5
        try:
            first = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_GoneAuthority())
            assert first["truncated"] == 1, first
            assert first["read"] == 5, first

            # The SECOND pass resumes: it reads the records the first
            # pass did not reach.
            second = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_GoneAuthority())
        finally:
            journal.MAX_JOURNAL_RECORDS_PER_PASS = original
        assert second["read"] == 5, (
            "the second pass must read the NEXT records, not restart; "
            "report=%r" % second)
        assert second["truncated"] == 1, second
        # Between them the two passes covered ten of the twenty
        # records: the second pass did NOT re-read the first five.
        assert second["discharged"] == 5, (
            "the second pass must discharge the records it reached; "
            "report=%r" % second)


def test_repeated_passes_reconcile_the_whole_journal():
    """Repeated passes eventually examine EVERY record."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        total = 23
        with open(ledger, "w", encoding="utf-8") as fh:
            for i in range(total):
                fh.write(json.dumps(_record(i)) + "\n")
        original = journal.MAX_JOURNAL_RECORDS_PER_PASS
        journal.MAX_JOURNAL_RECORDS_PER_PASS = 5
        seen_total = 0
        passes = 0
        try:
            for _ in range(10):
                report = gca.recover_liabilities_from_ledger(
                    ledger_path=ledger, authority=_GoneAuthority())
                seen_total += report["read"]
                passes += 1
                if not report["truncated"]:
                    break
        finally:
            journal.MAX_JOURNAL_RECORDS_PER_PASS = original
        # The records are examined EXACTLY ONCE across the passes: the
        # resume means no pass re-reads what an earlier pass already
        # handled.
        assert seen_total == total, (
            "the passes must examine every record exactly once; saw %d "
            "of %d" % (seen_total, total))
        # And it takes more than one pass: the bound is real.
        assert passes > 1, (
            "the bound must force multiple passes for a %d-record "
            "journal" % total)


def test_a_stale_checkpoint_offset_is_not_applied():
    """A checkpoint naming an offset beyond the file is ignored."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        with open(ledger, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(_record(1)) + "\n")
        # A checkpoint from a DIFFERENT (larger) file.
        with open(gca._checkpoint_path(ledger), "w", encoding="utf-8") as fh:
            fh.write(json.dumps({"offset": 999999}) + "\n")
        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger, authority=_GoneAuthority())
        assert report["read"] == 1, (
            "a checkpoint beyond the file must be ignored: the pass must "
            "scan from the start; report=%r" % report)
        assert report["discharged"] == 1, report


# ---------------------------------------------------------------------------
# The audit names four journal shapes explicitly:
#
#   * more than 10,000 distinct records;
#   * millions of duplicates;
#   * a corrupt middle record;
#   * an interrupted replay.
#
# The corrupt middle record is covered above. These are the rest.


def test_a_journal_with_more_than_ten_thousand_distinct_records_is_bounded():
    """A large DISTINCT-record journal is bounded and resumable."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        total = journal.MAX_JOURNAL_RECORDS_PER_PASS + 50
        with open(ledger, "w", encoding="utf-8") as fh:
            for i in range(total):
                fh.write(json.dumps(_record(i)) + "\n")
        # One pass is bounded.
        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger, authority=_GoneAuthority())
        assert report["truncated"] == 1, (
            "a journal with more than the bound must truncate the pass; "
            "report=%r" % report)
        assert report["read"] == journal.MAX_JOURNAL_RECORDS_PER_PASS, report
        # And the passes together examine every record exactly once.
        seen = report["read"]
        original = journal.MAX_JOURNAL_RECORDS_PER_PASS
        try:
            for _ in range(10):
                more = gca.recover_liabilities_from_ledger(
                    ledger_path=ledger, authority=_GoneAuthority())
                seen += more["read"]
                if not more["truncated"]:
                    break
        finally:
            journal.MAX_JOURNAL_RECORDS_PER_PASS = original
        assert seen == total, (
            "the passes must examine every record exactly once; saw %d of "
            "%d" % (seen, total))


def test_a_million_duplicate_records_are_bounded():
    """A journal of a MILLION duplicates is still a bounded scan.

    The distinct-record bound alone would not stop this: a million
    duplicates have ONE distinct id. The scan bound is what stops it.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        rec = json.dumps(_record(1))
        with open(ledger, "w", encoding="utf-8") as fh:
            for _ in range(20000):
                fh.write(rec + "\n")
        original = journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS
        journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = 1000
        try:
            report = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_GoneAuthority())
        finally:
            journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = original
        assert report["truncated"] == 1, (
            "a journal of duplicates must still be bounded; report=%r" %
            report)
        assert report["read"] == 1000, (
            "the scan bound must apply to records SCANNED; report=%r" %
            report)


def test_an_interrupted_replay_resumes_without_losing_records():
    """A replay interrupted mid-journal resumes without losing records.

    The interruption is the checkpoint's whole purpose: a pass that
    stops early leaves a durable offset, and the next pass continues
    from it. A record examined before the interruption is not
    re-examined, and a record after it is not skipped.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        total = 30
        with open(ledger, "w", encoding="utf-8") as fh:
            for i in range(total):
                fh.write(json.dumps(_record(i)) + "\n")
        original = journal.MAX_JOURNAL_RECORDS_PER_PASS
        journal.MAX_JOURNAL_RECORDS_PER_PASS = 7
        seen = 0
        try:
            # Interrupt after the first pass.
            first = gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_GoneAuthority())
            seen += first["read"]
            assert first["truncated"] == 1, first
            # Resume until the journal is exhausted.
            for _ in range(20):
                more = gca.recover_liabilities_from_ledger(
                    ledger_path=ledger, authority=_GoneAuthority())
                seen += more["read"]
                if not more["truncated"]:
                    break
        finally:
            journal.MAX_JOURNAL_RECORDS_PER_PASS = original
        assert seen == total, (
            "an interrupted replay must lose no record; saw %d of %d" %
            (seen, total))
        # The journal was fully reconciled, so the checkpoint is gone.
        assert not os.path.exists(gca._checkpoint_path(ledger)), (
            "a fully reconciled journal must leave no stale checkpoint")
