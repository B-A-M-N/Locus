"""The durable liability journal must never LOSE a liability.

Three independently reproduced defects lived in the journal's
recovery and compaction paths:

1. The continuation checkpoint was captured AFTER the next record had
   already been read, so a bounded pass resumed PAST a record it had
   never processed. A bounded pass that silently drops one record per
   pass can never reconcile the journal, which directly contradicts the
   durable continuation guarantee.

2. An observer whose authority identity could NOT be established
   bypassed both identity checks, so a terminal answer from an
   unattributable observer DISCHARGED a recorded liability. Missing
   evidence is unknown, not matching evidence.

3. Compaction replaced the whole journal file without being
   synchronized with the append writer, so an append that committed
   between the compactor's read and its rename was erased -- after the
   appending caller had already been told the record was durable.

These tests pin the corrected behaviour:

* every record is eventually processed EXACTLY ONCE across passes;
* a missing authority identity never discharges a liability;
* a concurrent append survives compaction;
* a crash between the compaction's write and its rename leaves the
  journal intact.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading

import pytest

from gateway.runtime import go_capacity_authority as gca
from gateway.runtime import go_liability_journal as journal
from gateway.runtime import go_liability_journal as glj


class _IdentityAuthority:
    """An authority that reports a real identity, like the sidecar."""

    def __init__(self, instance_id: str = "inst-1", epoch: int = 9,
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


class _NoIdentityAuthority:
    """An observer whose identity lookup FAILS.

    It still answers "gone", so without the identity gate its answer
    would discharge the record.
    """

    def __init__(self, sink: list = None) -> None:
        self._socket_path = ""
        self.sink = sink if sink is not None else []

    def _observe_ticket(self, ticket):
        self.sink.append(ticket.reservation_id)
        return "gone", {}

    def snapshot(self):
        raise RuntimeError("health snapshot unavailable")


def _record(i: int, instance: str = "inst-1", epoch: int = 1) -> dict:
    return {
        "key": "lr-%d:a-%d" % (i, i),
        "logical_request_id": "lr-%d" % i,
        "attempt_id": "a-%d" % i,
        "idempotency_key": "idem-%d" % i,
        "reservation_id": "rsv-%d" % i,
        "queue_token": "",
        "epoch": epoch,
        "socket_domain": "",
        "authority_instance_id": instance,
        "op_id": "op-%d" % i,
        "fingerprint": "fp-%d" % i,
        "reason": "settle_failure",
    }


def _write(path: str, records) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")


# ---- 1. the continuation checkpoint ----

def test_every_record_is_processed_exactly_once_across_passes():
    """A bounded pass must not skip the record at the scan boundary.

    The scan bound is ONE record, so each pass may examine exactly one
    record. Every record must still be examined -- exactly once --
    across the passes. A checkpoint taken after the unread record was
    consumed would skip that record forever.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(i) for i in range(3)])

        seen: list = []
        authority = _IdentityAuthority(sink=seen)
        original = journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS
        journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = 1
        try:
            for _ in range(10):
                report = gca.recover_liabilities_from_ledger(
                    ledger_path=ledger, authority=authority)
                if not report["truncated"]:
                    break
        finally:
            journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = original

        assert sorted(seen) == ["rsv-0", "rsv-1", "rsv-2"], (
            "every record must be examined exactly once across the "
            "passes; examined=%r" % (seen,))


def test_the_checkpoint_names_the_next_unread_record():
    """The durable checkpoint names the record that was NOT processed.

    The offset must be the START of the next record: a checkpoint
    that names the position after it skips that record permanently.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(i) for i in range(3)])

        original = journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS
        journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = 1
        try:
            gca.recover_liabilities_from_ledger(
                ledger_path=ledger, authority=_IdentityAuthority())
        finally:
            journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = original

        checkpoint = gca._read_journal_checkpoint(ledger)
        offset = int(checkpoint.get("offset", 0) or 0)
        with open(ledger, "rb") as fh:
            data = fh.read()
        # The offset must be a record boundary, and the record that
        # starts there must be the SECOND record (the first was
        # processed by the pass).
        assert offset > 0, checkpoint
        assert data[:offset].count(b"\n") == 1, (
            "the checkpoint must name the start of the next record; "
            "offset=%d" % offset)
        tail = data[offset:].split(b"\n", 1)[0]
        assert json.loads(tail.decode("utf-8"))["reservation_id"] == "rsv-1"


def test_a_bounded_pass_never_re_processes_a_processed_record():
    """Consecutive passes cover the journal without repetition."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(i) for i in range(7)])

        seen: list = []
        authority = _IdentityAuthority(sink=seen)
        original = journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS
        journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = 2
        try:
            for _ in range(10):
                report = gca.recover_liabilities_from_ledger(
                    ledger_path=ledger, authority=authority)
                if not report["truncated"]:
                    break
        finally:
            journal.MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = original

        assert sorted(seen) == sorted("rsv-%d" % i for i in range(7)), (
            "the passes must cover the journal exactly once; "
            "examined=%r" % (seen,))


# ---- 2. the authority identity gate ----

def test_an_unverifiable_observer_never_discharges_a_liability():
    """A terminal answer from an UNATTRIBUTABLE observer is not proof.

    The observer's identity could not be established, so its "gone"
    answer cannot be attributed to the authority that issued the
    permit. The liability must be preserved.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1, instance="original-instance", epoch=4)])

        observed: list = []
        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger,
            authority=_NoIdentityAuthority(sink=observed))

        assert report["discharged"] == 0, (
            "an observer whose identity is unknown must never discharge "
            "a recorded liability; report=%r" % report)
        assert report["retained"] + report["durable_only"] == 1, (
            "the liability must remain accounted for; report=%r" % report)


def test_an_observer_without_an_instance_never_discharges():
    """A record naming an instance needs an observer naming one too."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1, instance="inst-A", epoch=3)])

        class _EmptyIdentity:
            def __init__(self):
                self._socket_path = ""

            def _observe_ticket(self, ticket):
                return "gone", {}

            def snapshot(self):
                return type("S", (), {"detail": {}})()

        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger, authority=_EmptyIdentity())
        assert report["discharged"] == 0, (
            "an observer that reports no instance must never discharge "
            "a liability; report=%r" % report)


def test_a_matching_observer_still_discharges():
    """The fix must not block the legitimate discharge."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1, instance="inst-A", epoch=3)])
        report = gca.recover_liabilities_from_ledger(
            ledger_path=ledger,
            authority=_IdentityAuthority("inst-A", 3, outcome="gone"))
        assert report["discharged"] == 1, (
            "the owning authority's terminal answer must still "
            "discharge the record; report=%r" % report)


# ---- 3. compaction versus a concurrent append ----

def test_a_concurrent_append_survives_compaction():
    """An append committed during a compaction must not be erased.

    The compactor replaces the whole file. An append that lands
    between its read and its rename must survive -- the appending
    caller was already told the record was durable.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        real_replace = os.replace

        def _append_then_replace(src, dst):
            # The append lands in the compaction's rename window.
            gca._append_ledger_records(ledger, [_record(2)])
            return real_replace(src, dst)

        os.replace = _append_then_replace
        try:
            report = gca.compact_liability_journal(ledger, [])
        finally:
            os.replace = real_replace

        assert report["failed"] == 0, report
        with open(ledger, "r", encoding="utf-8") as fh:
            content = fh.read()
        ids = [json.loads(line)["reservation_id"]
               for line in content.splitlines() if line.strip()]
        assert "rsv-2" in ids, (
            "a committed concurrent append must survive the "
            "compaction; final journal=%r" % (ids,))


def test_a_concurrent_append_from_another_thread_survives_compaction():
    """The same guarantee holds for a genuinely separate writer."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        appended = threading.Event()
        done = threading.Event()

        def _writer():
            # Wait until the compactor has taken the lock, then try to
            # append. Either order is safe: the append is either
            # serialized before the compaction (and its record is
            # read and kept) or after it (and it is appended to the
            # rewritten journal).
            appended.set()
            gca._append_ledger_records(ledger, [_record(2)])
            done.set()

        thread = threading.Thread(target=_writer)
        thread.start()
        appended.wait(5.0)
        report = gca.compact_liability_journal(ledger, [])
        done.wait(10.0)
        thread.join(10.0)

        assert report["failed"] == 0, report
        with open(ledger, "r", encoding="utf-8") as fh:
            content = fh.read()
        ids = [json.loads(line)["reservation_id"]
               for line in content.splitlines() if line.strip()]
        assert "rsv-2" in ids, (
            "a concurrent append must survive the compaction; "
            "final journal=%r" % (ids,))


def test_a_crash_before_the_rename_keeps_the_journal_intact():
    """A crash between the rewrite and the rename loses nothing.

    The rewrite is written to a temporary file and fsync'd; the
    rename is atomic. A crash before the rename leaves the ORIGINAL
    journal in place, with every record.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1), _record(2)])

        real_replace = os.replace

        def _crash(src, dst):
            raise OSError("simulated crash before the rename")

        os.replace = _crash
        try:
            report = gca.compact_liability_journal(ledger, [])
        finally:
            os.replace = real_replace

        assert report["failed"] == 1, report
        with open(ledger, "r", encoding="utf-8") as fh:
            content = fh.read()
        ids = [json.loads(line)["reservation_id"]
               for line in content.splitlines() if line.strip()]
        assert ids == ["rsv-1", "rsv-2"], (
            "a failed compaction must leave every record in place; "
            "final journal=%r" % (ids,))


def test_compaction_and_append_are_excluded_by_one_lock():
    """The append and the compaction take the SAME lock.

    Two different locks would not exclude each other, and the
    append/compaction interleaving would return.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])
        assert gca._journal_lock_path(ledger) == ledger + ".lock"

        # The lock file is created next to the journal, so both
        # operations agree on the same coordination point.
        lock = gca._JournalLock(ledger)
        with lock:
            assert os.path.exists(gca._journal_lock_path(ledger))


def test_an_unreadable_tail_refuses_the_compaction():
    """A tail that cannot be read must NOT be treated as an empty tail.

    An unreadable tail and an empty tail are different facts. Treating
    a failed read as "nothing new" would let the compaction rename over
    a committed append it could not see.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        real_read = glj._read_journal_tail

        def _unreadable(fd, offset):
            raise OSError("journal tail is unreadable")

        # The journal OWNS this helper: the compaction resolves it in
        # the journal module's scope, so the replacement must be made
        # there.
        glj._read_journal_tail = _unreadable
        try:
            report = gca.compact_liability_journal(ledger, [])
        finally:
            glj._read_journal_tail = real_read

        assert report["failed"] == 1, (
            "a compaction that cannot read the tail must refuse rather "
            "than rename; report=%r" % report)
        with open(ledger, "r", encoding="utf-8") as fh:
            content = fh.read()
        ids = [json.loads(line)["reservation_id"]
               for line in content.splitlines() if line.strip()]
        assert ids == ["rsv-1"], (
            "a refused compaction must leave every record in place; "
            "final journal=%r" % (ids,))


def test_the_tail_reader_distinguishes_empty_from_failed():
    """The tail reader raises on an unusable descriptor."""
    import pytest as _pytest
    with _pytest.raises(OSError):
        gca._read_journal_tail(None, 0)


# ---- the exclusion lock must fail CLOSED -------------------------------
#
# The lock exists to make an append and a compaction mutually
# exclusive. If the exclusion cannot be established -- the lock file
# cannot be created, opened, or locked -- then the operation that
# needed it must NOT run.
#
# Failing open was the defect: a permission error on the lock file
# silently degraded the lock to a no-op, so the append still
# acknowledged a durable handoff and the compaction still renamed over
# the journal, while the exclusion the contract claims was NOT
# established. The inode-tail handling reduces some race exposure, but
# it is not a substitute for mutual exclusion.


class _InjectedLockFault:
    """Make one lock-file operation fail, as the kernel would."""

    def __init__(self, exc: BaseException) -> None:
        self.exc = exc
        self._real_open = os.open

    def __enter__(self):
        real_open = self._real_open
        fault = self.exc

        def _open(path, flags, mode=0o777, **kwargs):
            if str(path).endswith(gca.JOURNAL_LOCK_SUFFIX):
                raise fault
            return real_open(path, flags, mode, **kwargs)

        os.open = _open
        return self

    def __exit__(self, exc_type, exc, tb):
        os.open = self._real_open
        return False


def test_an_append_fails_closed_when_the_lock_cannot_be_created():
    """An append must NOT acknowledge without its exclusion lock.

    The caller treats a True acknowledgment as permission to REMOVE
    the acknowledged liability from memory. Acknowledging a record
    whose durable copy could still be erased by a concurrent
    compaction is a durable-liability loss.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        with _InjectedLockFault(PermissionError(13, "Permission denied")):
            acknowledged = gca._append_ledger_records(
                ledger, [_record(2)])

        assert acknowledged is False, (
            "an append that could not obtain its exclusion lock must not "
            "acknowledge a durable handoff")
        with open(ledger, "r", encoding="utf-8") as fh:
            content = fh.read()
        ids = [json.loads(line)["reservation_id"]
               for line in content.splitlines() if line.strip()]
        assert ids == ["rsv-1"], (
            "the refused append must not have written anything; "
            "journal=%r" % (ids,))


def test_an_append_fails_closed_on_an_io_fault():
    """An EIO on the lock file is the same fail-closed condition."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        with _InjectedLockFault(OSError(5, "I/O error")):
            acknowledged = gca._append_ledger_records(
                ledger, [_record(2)])

        assert acknowledged is False, (
            "an I/O fault on the lock file must not be ignored")


def test_a_compaction_fails_closed_when_the_lock_cannot_be_created():
    """A compaction must NOT rename over the journal without its lock.

    The compaction replaces the whole file. Renaming while an append
    could not be excluded is exactly the loss the lock prevents, so a
    compaction that cannot take the lock refuses and leaves the
    journal untouched.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        record_id = gca._liability_record_id(_record(1))
        with _InjectedLockFault(PermissionError(13, "Permission denied")):
            report = gca.compact_liability_journal(ledger, [record_id])

        assert report["failed"] == 1, (
            "a compaction that could not obtain its exclusion lock must "
            "refuse; report=%r" % report)
        assert report["removed"] == 0, (
            "a refused compaction must remove nothing; report=%r" % report)
        with open(ledger, "r", encoding="utf-8") as fh:
            content = fh.read()
        ids = [json.loads(line)["reservation_id"]
               for line in content.splitlines() if line.strip()]
        assert ids == ["rsv-1"], (
            "a refused compaction must leave every record in place; "
            "final journal=%r" % (ids,))


def test_a_compaction_fails_closed_on_an_io_fault():
    """An EIO on the lock file refuses the compaction as well."""
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        record_id = gca._liability_record_id(_record(1))
        with _InjectedLockFault(OSError(5, "I/O error")):
            report = gca.compact_liability_journal(ledger, [record_id])

        assert report["failed"] == 1, (
            "an I/O fault on the lock file must refuse the compaction; "
            "report=%r" % report)
        with open(ledger, "r", encoding="utf-8") as fh:
            ids = [json.loads(line)["reservation_id"]
                   for line in fh.read().splitlines() if line.strip()]
        assert ids == ["rsv-1"], (
            "a refused compaction must leave every record in place; "
            "final journal=%r" % (ids,))


def test_the_lock_is_released_after_a_refused_operation():
    """A failed operation must not leave the journal permanently locked.

    Otherwise one injected fault would wedge every later append and
    compaction against the same journal.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        with _InjectedLockFault(PermissionError(13, "Permission denied")):
            gca.compact_liability_journal(ledger, ["rsv-1"])

        # The lock is usable again: the fault was injected, not a
        # permanent condition.
        record_id = gca._liability_record_id(_record(1))
        report = gca.compact_liability_journal(ledger, [record_id])
        assert report["failed"] == 0, (
            "the lock must be released after a refused compaction; "
            "report=%r" % report)
        assert report["removed"] == 1, report


def test_the_lock_reports_whether_the_exclusion_was_established():
    """The lock states whether the exclusion was actually established.

    A caller must be able to tell "excluded" from "unavailable"
    without inferring it from the absence of an exception.
    """
    with tempfile.TemporaryDirectory() as tmp:
        ledger = os.path.join(tmp, "ledger.jsonl")
        _write(ledger, [_record(1)])

        lock = gca._JournalLock(ledger)
        with lock:
            assert lock.supported is True, (
                "on a platform with advisory locking the exclusion must "
                "be reported as established")
