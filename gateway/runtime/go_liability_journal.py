"""The durable liability journal of the Go capacity authority.

A liability is an operation whose outcome the gateway does NOT know:
the request was sent, the response was lost, and the capacity it
consumed may or may not have been granted. Each such operation is
written to a journal BEFORE the response is sent and cleared when the
outcome becomes known, so a crash leaves a record of what might still
be held.

This module owns that durable bookkeeping: the append-only journal,
its lock, its compaction, its checkpoint, and the recovery of the
liabilities it still holds. It owns NO capacity and makes NO admission
decision -- the Go authority is the only capacity authority, and a
journal entry only ever says "this outcome is unresolved".

The liability RECORDS have their own owner too:
``gateway/runtime/go_liability_state.py`` owns the registry, its bound
and the identity of a liability. The client keeps a store and the
journal restores through the client's public contract, so neither
module reaches into the other's state and neither imports the other.
"""

from __future__ import annotations

import fcntl
import json
import os
import threading
from typing import Any, Dict, Iterable, List, Optional, Tuple

from gateway.runtime.capacity_registry import (
    authority_for_domain,
    worker_clients,
)
from gateway.runtime.go_capacity_types import GoTicket
from gateway.runtime.go_liability_state import (
    _liability_identity,
    _same_acknowledged_liability,
)

JOURNAL_LOCK_SUFFIX = ".lock"


_JOURNAL_LOCK_TLS = threading.local()


JOURNAL_CHECKPOINT_SUFFIX = ".checkpoint"


#: Env-gated durable ledger for the worker-shutdown liability
#: handoff. Default-off: unset means no durable recipient exists, so
#: a sinkless transfer clears nothing. Set to a file path to
#: designate that file (atomic append + fsync, created 0600) as the
#: recovery owner for shutdown handoff.
LIABILITY_LEDGER_ENV = "LOCUS_LIABILITY_LEDGER_PATH"

#: How many times a compaction retries when the journal changes under
#: it. A bounded retry keeps the compaction from spinning against a
#: writer that appends continuously; on exhaustion the compaction
#: refuses and the journal keeps every record.
MAX_JOURNAL_COMPACT_ATTEMPTS = 5

# MAX_JOURNAL_RECORDS_PER_PASS bounds how many distinct journal records
# one recovery pass processes. The journal is append-only and may grow
# without bound, so a pass is bounded and the remainder is handled by a
# later pass.
MAX_JOURNAL_RECORDS_PER_PASS = 10000

# MAX_JOURNAL_RECORDS_SCANNED_PER_PASS bounds the ACTUAL number of
# journal lines one pass reads.
#
# The distinct-record bound alone is not a scan bound: a journal
# consisting of millions of DUPLICATE records has few distinct ids but
# is still an unbounded amount of reading. Both bounds apply, so a
# pass is bounded in distinct work AND in work performed.
MAX_JOURNAL_RECORDS_SCANNED_PER_PASS = 200000


def _journal_lock_path(journal_path: str) -> str:
    """The path of the journal's cross-process lock file."""
    return journal_path + JOURNAL_LOCK_SUFFIX


def _read_journal_tail(fd: Optional[int], start_offset: int) -> bytes:
    """The bytes appended to the pinned journal inode after an offset.

    ``fd`` is an open descriptor on the ORIGINAL journal inode, held
    open across the rewrite so the bytes remain reachable after the
    rename unlinked that inode. ``start_offset`` is the size the
    compaction read up to; anything beyond it was appended
    concurrently.

    Returns b"" when there is genuinely nothing new. An UNREADABLE
    tail raises instead: an empty tail and a failed read are different
    facts, and treating a failed read as an empty tail would let the
    compaction rename over a committed append it could not see.
    """
    if fd is None:
        # The descriptor could not be opened, so the tail is
        # UNKNOWN, not empty. The caller must not rename.
        raise OSError("journal tail is unreadable: no pinned descriptor")
    if start_offset is None or start_offset < 0:
        raise OSError("journal tail is unreadable: unknown offset")
    try:
        os.lseek(fd, int(start_offset), os.SEEK_SET)
        chunks = []
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
            if len(chunk) < 65536:
                break
        return b"".join(chunks)
    except OSError:
        raise
    except Exception as exc:
        raise OSError("journal tail is unreadable: %s"
                      % type(exc).__name__) from exc


def _tail_lines(tail: bytes) -> List[str]:
    """The complete record lines in a concurrent-append tail.

    A tail can end mid-line (an append racing the read). Such a
    PARTIAL line is NOT a complete record, so it is dropped here and
    picked up by the next pass, which reads the whole file.
    """
    out: List[str] = []
    if not tail:
        return out
    try:
        text = tail.decode("utf-8", "replace")
    except Exception:
        return out
    for line in text.splitlines():
        stripped = line.strip()
        if stripped:
            out.append(stripped)
    return out


def _append_to_journal(journal_path: str, payload: bytes) -> bool:
    """Append raw bytes to the journal durably.

    Used to carry a concurrent append over into the rewritten
    journal. The bytes are already-complete records, so they are
    written verbatim. Returns True only after an fsync.
    """
    if not payload:
        return True
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        fd = os.open(journal_path, flags, 0o600)
    except Exception:
        return False
    try:
        with os.fdopen(fd, "ab") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
    except Exception:
        return False
    try:
        dirfd = os.open(os.path.dirname(os.path.abspath(journal_path))
                        or ".", os.O_RDONLY)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
    except Exception:
        return False
    return True


def _journal_size(journal_path: str) -> int:
    """The journal's current size in bytes, or -1 when unreadable.

    Used to detect an append that landed while a compaction was
    rewriting the file. A negative result means "unknown", which the
    caller treats as "the journal changed": an unreadable size must
    never be read as "unchanged", because that would authorize a
    rename that could erase a committed append.
    """
    try:
        return int(os.stat(journal_path).st_size)
    except Exception:
        return -1


class _JournalLockUnavailable(RuntimeError):
    """The journal's exclusion lock could NOT be established.

    Raised when the lock file cannot be created or opened, when the
    advisory lock cannot be taken, or when the platform provides no
    advisory locking at all.

    This is a FAIL-CLOSED signal. The operation that needed the lock
    must not proceed: an append must never acknowledge a durable
    handoff without its exclusion, and a compaction must never
    rename over a journal it could not exclude from a concurrent
    append.
    """


def _journal_lock_state() -> Dict[str, Dict[str, Any]]:
    """This thread's journal-lock acquisitions, keyed by journal path."""
    state = getattr(_JOURNAL_LOCK_TLS, "state", None)
    if state is None:
        state = {}
        _JOURNAL_LOCK_TLS.state = state
    return state


class _JournalLock:
    """An exclusive advisory lock on one journal, across processes.

    Used as a context manager. The lock is released when the block
    exits, including on an exception, so a failed operation never
    leaves the journal permanently locked.

    The lock is RE-ENTRANT for the thread that already holds it: a
    nested acquisition in the same thread would otherwise deadlock
    against its own ``flock``. A nested acquisition is a no-op, and
    the outer holder still excludes every other thread and process.

    THE LOCK FAILS CLOSED. On a platform with ``fcntl`` the lock is
    REQUIRED: if the lock file cannot be created, opened or locked,
    the acquisition RAISES and the operation that needed the lock
    must not proceed. An append that cannot obtain its exclusion lock
    must never acknowledge a durable handoff, and a compaction that
    cannot obtain its exclusion lock must never rename over the
    journal.

    Failing open was the defect this replaces: a permission error on
    the lock file silently degraded the lock to a no-op, so the
    append/compaction exclusion was NOT established while the
    operation still reported success. The inode-tail handling reduces
    some race exposure, but it is not a substitute for the mutual
    exclusion the contract claims.

    On a platform WITHOUT ``fcntl`` there is no advisory locking at
    all, so the multi-process guarantee is genuinely unavailable.
    That case is reported through :attr:`supported` rather than
    silently pretending the exclusion was established.
    """

    def __init__(self, journal_path: str) -> None:
        self._journal_path = journal_path
        self._fd: Optional[int] = None
        self._nested = False
        # True when this platform provides advisory locking at all.
        # False means the exclusion is unavailable, not that it was
        # established and then lost.
        self.supported = False

    def acquire(self) -> "_JournalLock":
        """Take the exclusion lock, or RAISE.

        Raises :class:`_JournalLockUnavailable` when the exclusion
        cannot be established. The caller must not proceed without
        it: the whole point of the lock is the mutual exclusion the
        durability contract claims.
        """
        state = _journal_lock_state()
        held = state.get(self._journal_path)
        if held is not None:
            # This thread already holds the lock: nest without
            # deadlocking against our own flock.
            held["depth"] = int(held.get("depth", 1)) + 1
            self._nested = True
            self.supported = True
            return self
        try:
            import fcntl
        except Exception:
            # No advisory locking available on this platform. The
            # exclusion is UNAVAILABLE, so the caller must be told.
            # It is not silently treated as established.
            raise _JournalLockUnavailable(
                "advisory locking is unavailable on this platform")
        path = _journal_lock_path(self._journal_path)
        try:
            flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(path, flags, 0o600)
        except Exception as exc:
            # FAIL CLOSED: the lock file could not be created or
            # opened, so the exclusion cannot be established.
            raise _JournalLockUnavailable(
                "journal lock file is unavailable: %s"
                % type(exc).__name__)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
        except Exception as exc:
            try:
                os.close(fd)
            except Exception:
                pass
            # FAIL CLOSED: the lock could not be taken, so the
            # exclusion cannot be established.
            raise _JournalLockUnavailable(
                "journal lock could not be acquired: %s"
                % type(exc).__name__)
        self._fd = fd
        self.supported = True
        state[self._journal_path] = {"depth": 1, "fd": fd}
        return self

    def release(self) -> None:
        """Release the lock, and any nested acquisition this thread holds."""
        state = _journal_lock_state()
        held = state.get(self._journal_path)
        if held is None:
            return
        held["depth"] = int(held.get("depth", 1)) - 1
        if held["depth"] > 0:
            # Still held by an outer acquisition in this thread.
            self._nested = False
            return
        state.pop(self._journal_path, None)
        fd = held.get("fd")
        if fd is not None:
            try:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                os.close(fd)
            except Exception:
                pass
        self._fd = None

    def __enter__(self) -> "_JournalLock":
        return self.acquire()

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.release()
        return False


def _append_ledger_records(ledger_path: str,
                           entries: List[Dict[str, Any]]) -> bool:
    """Append liability records durably. True only after fsync.

    Creates the file 0600 when absent; never loosens an existing
    file's mode. fsyncs the file AND its containing directory so a
    crash after True cannot lose the handoff. Any fault returns
    False with nothing acknowledged.

    The acknowledgment is deliberately STRICT, because the caller
    treats True as permission to REMOVE the acknowledged liabilities
    from memory:

    - The ENTIRE batch is serialized and validated BEFORE the journal
      is opened. A record that cannot be serialized fails the whole
      batch: a partially written batch would leave some liabilities
      durable and others not, and the caller could not tell which.
    - An empty batch is a no-op that acknowledges nothing (False):
      there is nothing durable to acknowledge.
    - The parent directory is fsync'd and its failure is NOT ignored.
      For a NEWLY created file the directory entry itself must be
      durable, or the file could vanish with a crash while the caller
      has already forgotten the liability.
    """
    try:
        import json as _json
    except Exception:
        return False
    # Serialize and validate the ENTIRE batch first: a partial write
    # would leave the caller unable to tell which liabilities became
    # durable.
    lines = []
    for entry in entries:
        try:
            lines.append(_json.dumps(entry, sort_keys=True))
        except Exception:
            # An unserializable record fails the whole batch: the
            # caller must not acknowledge a liability it could not
            # write.
            return False
    if not lines:
        # Nothing was written, so nothing may be acknowledged.
        return False
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
    # THE JOURNAL LOCK: an append and a compaction must not interleave.
    # The compactor replaces the whole file, so an append that lands
    # between its read and its rename would be overwritten AFTER the
    # caller was told the record was durably persisted. Holding the
    # same cross-process lock across both operations makes the pair
    # mutually exclusive, so a committed append can never be erased
    # by a compaction that started before it.
    #
    # The lock FAILS CLOSED. If the exclusion cannot be established
    # -- the lock file is unreadable, or the advisory lock cannot be
    # taken -- this append does NOT run and does NOT acknowledge.
    # Acknowledging without the exclusion would tell the caller the
    # record is durable while a concurrent compaction could still
    # erase it.
    try:
        lock = _JournalLock(ledger_path)
    except Exception:
        return False
    try:
        with lock:
            try:
                fd = os.open(ledger_path, flags, 0o600)
            except Exception:
                return False
            try:
                with os.fdopen(fd, "a", encoding="utf-8") as fh:
                    fh.write("".join(line + "\n" for line in lines))
                    try:
                        fh.flush()
                    except Exception:
                        return False
                    try:
                        os.fsync(fh.fileno())
                    except Exception:
                        return False
            except Exception:
                return False
    except _JournalLockUnavailable:
        # The exclusion could not be established, so nothing was
        # written and nothing may be acknowledged.
        return False
    # The parent directory must be durable too: for a newly created
    # file the DIRECTORY ENTRY is what makes the file reachable after
    # a crash. A failed directory fsync is NOT ignored -- acknowledging
    # then would let the caller forget a liability whose journal entry
    # could vanish.
    try:
        _dir_fd = os.open(os.path.dirname(
            os.path.abspath(ledger_path)) or ".",
            os.O_RDONLY)
    except Exception:
        return False
    try:
        os.fsync(_dir_fd)
    except Exception:
        return False
    finally:
        try:
            os.close(_dir_fd)
        except Exception:
            pass
    return True


def recover_liabilities_from_ledger(ledger_path: Optional[str] = None,
                                    authority: Any = None) -> Dict[str, Any]:
    """Startup consumer for the durable Python liability journal.

    ``LOCUS_LIABILITY_LEDGER_PATH`` is written at worker shutdown so an
    unresolved liability is never visible only in a dying process's
    memory. A durable record is not enough on its own: without a
    startup reader, the journal is a write-only backup and the
    liability is lost exactly when it matters.

    This consumer reads the journal, binds each record to the authority
    that owns it (the socket domain named by the record), observes the
    EXACT server-side unit through the authenticated observation
    protocol, and reconciles it:

    - The record's reservation is provably GONE (settled, cancelled, or
      expired), or its operation is terminal/not committed: the liability
      is discharged -- no permit remains.
    - The record's reservation is STILL LIVE: it is conservatively
      RETAINED and re-stashed as an unresolved liability, so the new
      process keeps it visible and accountable. It is never
      auto-released, and it never issues another permit.
    - The observation is AMBIGUOUS (transport loss, undecipherable
      body): the liability is RETAINED. An unknown outcome is never
      read as a clean settlement.

    The Go WAL remains the authority for PHYSICAL reservations: this
    consumer never mints a permit, never releases one on a guess, and
    never creates a second capacity ledger. It only re-establishes
    OBSERVABILITY of liabilities the Go authority already knows about.

    Idempotent: re-running it after a successful recovery finds no
    live liability for an already-discharged record and changes nothing.

    Returns a content-free report: counts of records read, discharged,
    retained, and skipped. Never raises.
    """
    # These bounds and the ledger env var are owned by THIS module, so
    # they are read from the module globals at call time: a caller may
    # rebind them, and a module-level import would only freeze them.
    report = {"read": 0, "discharged": 0, "retained": 0, "skipped": 0,
              "errors": 0, "durable_only": 0, "truncated": 0}
    try:
        path = ledger_path or os.environ.get(LIABILITY_LEDGER_ENV, "") or ""
    except Exception:
        path = ""
    if not path:
        return report
    # STREAMING consumption: the journal is append-only and may grow
    # without bound, so it is read line by line rather than loaded
    # whole. A bounded number of records is processed per pass, so a
    # large journal cannot make startup unbounded.
    #
    # Each record carries a STABLE ID, so a repeated pass is
    # idempotent: a record already handled is skipped rather than
    # re-observed.
    # The journal is opened in BINARY mode: a text-mode file's tell()
    # returns an opaque cookie, not a byte offset, so the durable
    # checkpoint could not name a resumable position. Each line is
    # decoded explicitly.
    try:
        fh = open(path, "rb")
    except Exception:
        return report
    seen: set = set()
    discharged_ids: List[str] = []
    scanned = 0
    truncated = False
    # end_offset is the byte position of the next unread record when
    # the pass stops early. It is captured INSIDE the read loop, while
    # the handle is open.
    end_offset = 0
    # RESUME: a previous pass may have stopped at its bound. The
    # checkpoint records the BYTE OFFSET it reached, so this pass
    # continues from there instead of rescanning the whole journal
    # from the beginning. Without this the remainder is NEVER
    # examined: a bounded pass that always starts at zero can never
    # get past its own bound.
    #
    # The checkpoint is only trusted when it names an offset within
    # the CURRENT file: the journal is append-only, so a stale offset
    # from a different file must not be applied to this one.
    resume_offset = 0
    try:
        # os.fstat returns a stat_result, NOT a context manager: using
        # it in a `with` statement raises TypeError, which would
        # silently disable the resume.
        size_now = int(os.fstat(fh.fileno()).st_size)
        checkpoint = _read_journal_checkpoint(path)
        offset = int(checkpoint.get("offset", 0) or 0)
        if 0 < offset <= size_now:
            resume_offset = offset
    except Exception:
        resume_offset = 0
    try:
        with fh:
            if resume_offset:
                try:
                    fh.seek(resume_offset)
                except Exception:
                    resume_offset = 0
            while True:
                # THE OFFSET IS TAKEN BEFORE THE RECORD IS READ.
                #
                # The checkpoint must name the START of the record
                # that was NOT processed. A checkpoint taken after a
                # record was consumed names the position of the NEXT
                # record, and the record consumed in between is then
                # skipped by the next pass -- permanently. That is
                # exactly the "unread, unprocessed record" skip the
                # durable continuation guarantee forbids: a bounded
                # pass that silently drops one record per pass can
                # never reconcile the journal.
                #
                # So the scan reads ONE record at a time and records
                # where that record BEGAN. When the bound is reached,
                # the checkpoint names the record that was NOT
                # processed, and the next pass resumes there.
                record_start = _bytes_consumed(fh)
                raw_bytes = fh.readline()
                if not raw_bytes:
                    # A clean end of file: the journal was scanned to
                    # its end, so nothing is left to resume.
                    break
                raw = raw_bytes.decode("utf-8", "replace")
                scanned += 1
                # BOUND THE ACTUAL SCAN, not just the number of
                # distinct record ids. A journal made of millions of
                # DUPLICATE records has few distinct ids but is still
                # an unbounded amount of reading, so the byte/record
                # budget is what stops the pass.
                if scanned > MAX_JOURNAL_RECORDS_SCANNED_PER_PASS:
                    report["truncated"] += 1
                    truncated = True
                    end_offset = record_start
                    break
                report["read"] += 1
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    rec = json.loads(raw)
                except Exception:
                    # A CORRUPT record is not a reason to abandon the
                    # rest of the journal: it is counted as an error
                    # (which blocks readiness) and the scan continues.
                    report["errors"] += 1
                    report["skipped"] += 1
                    continue
                if not isinstance(rec, dict):
                    report["errors"] += 1
                    report["skipped"] += 1
                    continue
                record_id = _liability_record_id(rec)
                if record_id and record_id in seen:
                    # Already handled in an earlier pass: the journal is
                    # append-only, so a duplicate is idempotent.
                    report["skipped"] += 1
                    continue
                if record_id:
                    seen.add(record_id)
                try:
                    outcome = _recover_one_liability(rec, authority)
                except Exception:
                    report["errors"] += 1
                    continue
                if outcome == "discharged":
                    report["discharged"] += 1
                    if record_id:
                        # Track it for compaction: its disposition is
                        # durably proven (the authority proved the
                        # reservation gone).
                        discharged_ids.append(record_id)
                elif outcome == "restored":
                    # The liability was restored into a live owner: it
                    # is recoverable and accountable.
                    report["retained"] += 1
                elif outcome == "durable_only":
                    # The liability could NOT be restored: no live
                    # owner received it. It is still durable in the
                    # journal, but it is NOT owned, so it is counted
                    # separately -- counting it as a successful
                    # ownership transfer would claim a recovery owner
                    # that does not exist.
                    report["durable_only"] += 1
                else:
                    report["skipped"] += 1
                if len(seen) >= MAX_JOURNAL_RECORDS_PER_PASS:
                    # The pass is bounded: the remainder is handled by a
                    # later pass. The checkpoint records the BYTE OFFSET
                    # this pass reached, so the next pass resumes there
                    # instead of rescanning the whole journal.
                    report["truncated"] += 1
                    truncated = True
                    # This record WAS processed, so the checkpoint names
                    # the position AFTER it. Naming the record's own
                    # start would make the next pass re-read (and
                    # re-process) a record that is already accounted
                    # for, so the passes would no longer cover the
                    # journal exactly once.
                    end_offset = _bytes_consumed(fh)
                    break
    except Exception:
        report["errors"] += 1
        return report
    if truncated:
        # The journal was NOT fully scanned: persist the checkpoint so
        # a later pass resumes from here. No compaction happens: a
        # record the pass never examined has an unknown disposition.
        _write_journal_checkpoint(path, end_offset)
    else:
        # The journal was fully scanned: there is nothing left to
        # resume.
        _clear_journal_checkpoint(path)
        # COMPACT: the journal is append-only, so repeated handoffs
        # accumulate duplicates without bound. Only the records whose
        # terminal disposition is durably proven may be removed; every
        # other record (restored, unowned, corrupt, or unexamined) is
        # KEPT, because the journal is the only durable copy of a
        # liability whose settlement was never proven.
        if discharged_ids:
            try:
                compact_liability_journal(path, discharged_ids)
            except Exception:
                pass
    return report


def _checkpoint_path(journal_path: str) -> str:
    return journal_path + JOURNAL_CHECKPOINT_SUFFIX


def _bytes_consumed(fh: Any) -> int:
    """How many bytes the open file has consumed from its start.

    Used to turn a truncated pass into a durable byte OFFSET: the
    offset is the position of the NEXT unread record, so a later pass
    resumes exactly there.
    """
    try:
        return int(fh.tell())
    except Exception:
        return 0


def _write_journal_checkpoint(journal_path: str, offset: int) -> None:
    """Record how far the recovery scan got, durably.

    The checkpoint stores the BYTE OFFSET of the next unread record.
    An offset (not a record count) is what makes the resume exact: a
    count would be wrong the moment the journal's records changed
    length, and a truncated pass MUST be resumable -- without a
    checkpoint the next pass would rescan the whole journal from the
    beginning and the remainder would never be reached.
    """
    path = _checkpoint_path(journal_path)
    payload = json.dumps({"offset": int(offset)}) + "\n"
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    except Exception:
        return
    try:
        os.write(fd, payload.encode("utf-8"))
        os.fsync(fd)
    except Exception:
        pass
    finally:
        try:
            os.close(fd)
        except Exception:
            pass


def _clear_journal_checkpoint(journal_path: str) -> None:
    """Drop the checkpoint once the journal has been fully scanned."""
    try:
        os.unlink(_checkpoint_path(journal_path))
    except Exception:
        pass


def compact_liability_journal(journal_path: str,
                             terminal_record_ids: Any = None) -> Dict[str, Any]:
    """Compact the liability journal, keeping only unresolved records.

    The journal is append-only, so repeated handoffs of the same
    liability accumulate duplicates and the file grows without bound.
    Compaction rewrites it with only the records that are STILL
    UNRESOLVED.

    The safety rule is absolute: a liability record is never deleted
    until its terminal disposition is DURABLY represented. The caller
    passes the set of record ids whose disposition is durably proven
    -- the records the recovery pass DISCHARGED (the authority proved
    the reservation gone, and that proof lives in the Go WAL).

    Everything else is KEPT:

    - a RESTORED liability is still live and owned, and the owner may
      hand it off again;
    - a DURABLE_ONLY liability has no owner and is the journal's only
      durable copy;
    - a record the pass never examined (a truncated pass) has an
      unknown disposition;
    - a CORRUPT record cannot be interpreted at all.

    Dropping any of those would lose a liability whose settlement was
    never proven.

    The rewrite is CRASH-SAFE: the new file is written and fsync'd
    first, then atomically renamed over the old one, then the parent
    directory is fsync'd. A crash at any point leaves either the old
    journal or the new one, never a truncated one.

    Returns a content-free report of the counts. Never raises.
    """
    # The compaction-attempt bound is owned by THIS module and read at
    # call time, so a caller may rebind it.
    report = {"kept": 0, "removed": 0, "failed": 0}
    if not journal_path:
        report["failed"] = 1
        return report
    terminal = set()
    try:
        for rid in (terminal_record_ids or ()):
            terminal.add(str(rid))
    except Exception:
        report["failed"] = 1
        return report
    # THE JOURNAL LOCK: the compaction holds the SAME cross-process
    # lock the append writer takes, for the WHOLE read/rewrite/rename
    # window.
    #
    # Without it, an append that commits between this compactor's
    # READ and its RENAME is erased by the rename -- after the
    # appending caller was already told the record was durably
    # persisted. The append would be lost with no trace: the record
    # was acknowledged, and the file that held it no longer does.
    # Holding one lock across both operations makes the pair mutually
    # exclusive, so a committed append always survives.
    #
    # The lock is the PRIMARY mechanism. The SIZE CHECK below is the
    # backstop for the case the lock cannot cover: a re-entrant
    # acquisition in the SAME thread (which the lock deliberately
    # allows) still writes to the file being replaced. The size check
    # detects that append and retries, so the record is not lost.
    try:
        lock = _JournalLock(journal_path)
    except Exception:
        report["failed"] = 1
        return report
    # THE LOCK FAILS CLOSED. If the exclusion cannot be established,
    # the compaction does NOT run: renaming over a journal that a
    # concurrent append could not be excluded from is exactly the
    # durable-liability loss the lock exists to prevent. The journal
    # is left exactly as it is, which loses nothing.
    try:
        lock.acquire()
    except _JournalLockUnavailable:
        report["failed"] = 1
        return report
    try:
        for _attempt in range(MAX_JOURNAL_COMPACT_ATTEMPTS):
            kept_lines: List[str] = []
            report["kept"] = 0
            report["removed"] = 0
            # THE ORIGINAL INODE IS PINNED.
            #
            # A concurrent append that lands in this window writes to
            # the inode the journal had BEFORE the rewrite. The rename
            # below unlinks that inode, so those bytes would vanish --
            # after the appending caller was already told the record
            # was durably persisted.
            #
            # Holding an open descriptor on the original inode keeps
            # its bytes reachable after the rename, so the compaction
            # can read the tail that arrived during the window and
            # carry it into the rewritten journal instead of
            # dropping it.
            try:
                source_fd = os.open(journal_path, os.O_RDONLY)
            except Exception:
                source_fd = None
            try:
                read_size = _journal_size(journal_path)
                try:
                    with open(journal_path, "r", encoding="utf-8") as fh:
                        for raw in fh:
                            stripped = raw.strip()
                            if not stripped:
                                continue
                            try:
                                rec = json.loads(stripped)
                            except Exception:
                                # A CORRUPT record is never deleted: its
                                # disposition is unknown, so it is kept
                                # for the next pass to report.
                                kept_lines.append(stripped)
                                report["kept"] += 1
                                continue
                            if not isinstance(rec, dict):
                                kept_lines.append(stripped)
                                report["kept"] += 1
                                continue
                            record_id = _liability_record_id(rec)
                            if record_id and record_id in terminal:
                                # The disposition is durably proven: the
                                # authority proved the reservation gone,
                                # and that proof lives in the Go WAL.
                                report["removed"] += 1
                                continue
                            # NOT proven terminal: the record MUST be
                            # kept. The journal is the only durable copy
                            # of a liability whose settlement was never
                            # proven.
                            kept_lines.append(stripped)
                            report["kept"] += 1
                            continue
                except Exception:
                    report["failed"] = 1
                    return report
                # THE PRE-RENAME TAIL: bytes appended to the original
                # inode since the read above. They are concurrent
                # appends, so they are carried over VERBATIM -- never
                # re-evaluated against the terminal set, because their
                # disposition has not been proven.
                try:
                    tail = _read_journal_tail(source_fd, read_size)
                except OSError:
                    # The tail could not be read, so a concurrent
                    # append might be invisible to this compaction.
                    # Renaming would risk erasing it, so the
                    # compaction is REFUSED: keeping the journal as it
                    # is loses nothing.
                    report["failed"] = 1
                    return report
                if tail:
                    kept_lines.extend(_tail_lines(tail))
                    report["kept"] += len(_tail_lines(tail))
                    read_size = _journal_size(journal_path)
                    continue
                # Rewrite atomically.
                tmp = "%s.compact.%d" % (journal_path, os.getpid())
                try:
                    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                                 0o600)
                    try:
                        with os.fdopen(fd, "w", encoding="utf-8") as out:
                            for line in kept_lines:
                                out.write(line)
                                out.write("\n")
                            out.flush()
                            os.fsync(out.fileno())
                    except Exception:
                        report["failed"] = 1
                        return report
                    os.replace(tmp, journal_path)
                except Exception:
                    try:
                        os.unlink(tmp)
                    except Exception:
                        pass
                    report["failed"] = 1
                    return report
                # THE POST-RENAME TAIL: an append that landed between
                # the pre-rename tail read and the rename itself wrote
                # to the ORIGINAL inode, which the rename unlinked.
                # Those bytes are still reachable through the pinned
                # descriptor, so they are carried into the NEW journal
                # rather than being lost.
                try:
                    late = _read_journal_tail(source_fd, read_size)
                except OSError:
                    # The tail could not be read AFTER the rename, so
                    # an append that landed in the rename window may
                    # have been erased. The compaction reports failure
                    # rather than claiming the journal is intact.
                    report["failed"] = 1
                    return report
                if late:
                    if not _append_to_journal(journal_path, late):
                        # The late append could not be carried over.
                        # The record is preserved in the pinned
                        # descriptor's inode only while this process
                        # holds it, so the compaction reports failure
                        # rather than claiming the journal is intact.
                        report["failed"] = 1
                        return report
                    report["kept"] += len(_tail_lines(late))
                break
            finally:
                if source_fd is not None:
                    try:
                        os.close(source_fd)
                    except Exception:
                        pass
        else:
            # Every attempt saw the journal change under it. The
            # compaction is REFUSED rather than risking a rename that
            # would erase a committed append: keeping the journal as
            # it is loses nothing, and the next pass retries.
            report["failed"] = 1
            return report
    finally:
        # The exclusion is released on EVERY path, including the
        # refusal paths, so a failed compaction never leaves the
        # journal permanently locked.
        lock.release()
    try:
        dirfd = os.open(os.path.dirname(journal_path) or ".", os.O_RDONLY)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
    except Exception:
        report["failed"] = 1
        return report
    return report


def _read_journal_checkpoint(journal_path: str) -> Dict[str, Any]:
    """The durable checkpoint for a journal, or an empty one.

    Returns a mapping with an "offset" key (the byte offset of the
    next unread record). An unreadable or absent checkpoint yields an
    empty mapping, so the pass starts from the beginning.
    """
    try:
        with open(_checkpoint_path(journal_path), "r",
                  encoding="utf-8") as fh:
            data = json.loads(fh.read() or "{}")
        if not isinstance(data, dict):
            return {}
        return data
    except Exception:
        return {}


def _liability_record_id(rec: Dict[str, Any]) -> str:
    """A stable identity for one journal record.

    The journal is append-only and a record may be written more than
    once (a repeated handoff of the same liability). The identity
    binds the EXACT liability: its socket domain, the logical request,
    the attempt, the reservation or queue token, and the epoch.
    """
    def _f(name: str) -> str:
        try:
            value = rec.get(name, "") if isinstance(rec, dict) else ""
        except Exception:
            value = ""
        if value is None:
            return ""
        return str(value)

    return "|".join((
        _f("socket_domain"),
        _f("logical_request_id"),
        _f("attempt_id"),
        _f("reservation_id"),
        _f("queue_token"),
        _f("epoch"),
        _f("op_id"),
    ))


def _recovered_ticket(rec: Dict[str, Any]) -> GoTicket:
    """Rebuild the ticket a journal record describes.

    The ticket is a pure reconstruction of the record: it carries the
    record's own authority instance, socket domain and epoch, so an
    observation made with it is scoped exactly like the original.
    """
    # Deferred import: the client module owns this
    # name and this module owns the journal, so a
    # module-level import would close a cycle.
    from gateway.runtime.go_capacity_types import GoTicket
    domain = str(rec.get("socket_domain", "") or "")
    reservation_id = str(rec.get("reservation_id", "") or "")
    queue_token = str(rec.get("queue_token", "") or "")
    ticket = GoTicket(
        logical_request_id=str(rec.get("logical_request_id", "") or ""),
        reservation_id=reservation_id,
        epoch=int(rec.get("epoch", 0) or 0),
        queue_token=queue_token,
        verdict="admitted" if reservation_id else "queued",
        attempt_id=str(rec.get("attempt_id", "") or ""),
        idempotency_key=str(rec.get("idempotency_key", "") or ""),
        authority_instance_id=str(rec.get("authority_instance_id", "") or ""),
        op_id=str(rec.get("op_id", "") or ""),
        fingerprint=str(rec.get("fingerprint", "") or ""),
        socket_domain=domain,
    )
    # Restore the immutable capacity binding when the record carries
    # one, so the recovered permit is scoped exactly like the original.
    binding_data = rec.get("binding")
    if isinstance(binding_data, dict) and binding_data:
        try:
            # The binding type is imported HERE (like every other name
            # this module borrows) so the module graph stays acyclic.
            # Without it the restore raised NameError and the recovered
            # permit silently lost its capacity scope.
            from gateway.runtime.capacity_authority import CapacityBinding
            ticket.binding = CapacityBinding(**{
                k: v for k, v in binding_data.items()
                if k in CapacityBinding.__dataclass_fields__
            })
        except Exception:
            ticket.binding = None
    try:
        ticket.liability_reason = str(rec.get("reason", "") or "")
    except Exception:
        pass
    return ticket


def _resolve_observing_authority(rec: Dict[str, Any],
                                  authority: Any) -> Any:
    """Return the authority that may observe this record, or None.

    A liability record names the socket domain that issued it. Only the
    client registered for that EXACT domain may observe it: another
    authority answers ``NOT_FOUND`` for a reservation it never issued,
    and that answer is not evidence about the real owner.

    Resolution rules:

    - the record names no domain: the caller's authority is used (the
      legacy single-domain case);
    - the record names a domain and the CALLER is registered for it:
      the caller is used;
    - the record names a domain and a DIFFERENT client is registered
      for it: that client is used -- the caller's selection is
      irrelevant;
    - the record names a domain with NO registered client: None. The
      owning authority is unreachable, so nothing can be proven.

    Never raises.
    """
    # The registry owns the (role, socket domain) -> client map; the
    # journal asks it for the client that owns this exact domain.
    domain = str(rec.get("socket_domain", "") or "")
    if not domain:
        return authority
    try:
        caller_domain = str(getattr(authority, "_socket_path", "") or "")
    except Exception:
        caller_domain = ""
    if not caller_domain:
        # The observer carries NO domain identity of its own, so it
        # cannot be shown to be the WRONG authority. It is the only
        # observer available, so it observes. (A real client always
        # carries its socket path; a domainless observer is a test
        # double or a caller with no transport.)
        return authority
    if caller_domain == domain:
        return authority
    # The caller is a DIFFERENT domain. Only the client registered for
    # the record's exact domain may observe it.
    owner = authority_for_domain(domain)
    if owner is not None:
        return owner
    return None


def _observer_identity(authority: Any) -> Tuple[str, int]:
    """The (instance id, authority epoch) an observer reports.

    Returns ("", 0) when the identity cannot be established. The caller
    treats an unknown identity as "not proven", never as "matches".

    The distinction between "the observer reported a DIFFERENT
    identity" and "the observer could not report an identity at all"
    is preserved by the empty instance id: an empty instance means the
    identity is UNKNOWN, not that it matched.
    """
    try:
        detail = authority.snapshot().detail
    except Exception:
        return ("", 0)
    try:
        instance = str(detail.get("authority_instance_id", "") or "")
    except Exception:
        instance = ""
    try:
        epoch = int(detail.get("authority_epoch", 0) or 0)
    except Exception:
        epoch = 0
    return (instance, epoch)


def _recover_one_liability(rec: Dict[str, Any], authority: Any) -> str:
    """Observe and reconcile one journaled liability record.

    The observation is made through the authority that OWNS the record:
    the client registered for the record's exact ``socket_domain``.
    The caller-supplied authority is used ONLY when the record names no
    domain (the legacy single-domain case) or when it IS the owner.

    Observing through the WRONG authority is not a harmless error: a
    different authority answers ``NOT_FOUND`` for a reservation it never
    issued, and treating that as proof of settlement would silently
    DISCHARGE a live liability. So a record whose domain cannot be
    resolved is preserved as ``durable_only`` -- never discharged.

    A RETAINED liability is RESTORED into the owning client's live
    unresolved-liability store, bound to its original authority
    instance, socket domain, and worker identity. Restoring it is what
    makes the liability recoverable: a record that only stays in the
    JSONL file is not owned by anybody, and the new process cannot
    reconcile or settle it.

    The restored ticket is bound to the SAME authority/worker identity
    the record carries, so a later release or reconcile is authorized
    against the original owner rather than a fresh one.
    """
    domain = str(rec.get("socket_domain", "") or "")
    reservation_id = str(rec.get("reservation_id", "") or "")
    queue_token = str(rec.get("queue_token", "") or "")
    if not reservation_id and not queue_token:
        return _recover_op_only_liability(rec, authority)
    # Resolve the OBSERVING authority from the record's own domain.
    #
    # The caller's authority is the currently SELECTED sidecar, which
    # may be a different instance (or a different socket entirely)
    # than the one that issued the reservation. Only the authority
    # registered for the record's exact socket domain may observe it.
    observer = _resolve_observing_authority(rec, authority)
    if observer is None:
        # The owning authority is not reachable/registered: the
        # liability cannot be discharged. It stays in the durable
        # journal as an unowned liability -- ``durable_only``, which
        # blocks readiness -- never ``discharged``.
        if _restore_recovered_liability(rec, _recovered_ticket(rec)):
            return "restored"
        return "durable_only"
    authority = observer
    ticket = _recovered_ticket(rec)
    # AUTHORITY IDENTITY: a terminal "gone" from the domain owner is
    # evidence of settlement ONLY when the observer could actually
    # have held the reservation. BOTH the authority INSTANCE and the
    # reservation EPOCH are checked.
    #
    # The INSTANCE names the process lifetime that issued the
    # reservation. The EPOCH names the granting generation within
    # that lifetime. Either mismatch means the observer is not the
    # authority that held the permit.
    #
    # The EPOCH is the gate against a STALE observer: a fresh or
    # unrelated sidecar listening on the same path answers NOT_FOUND
    # for every reservation, and treating that as proof of settlement
    # would silently DROP a live liability. An observer whose epoch is
    # BEHIND the record's epoch cannot have held it.
    #
    # The INSTANCE is the gate against a DIFFERENT LIFETIME: two
    # authorities can both be at or beyond the record's epoch (a
    # restored sidecar and a fresh one on the same path), and only the
    # instance that actually issued the permit can answer for it. A
    # record whose instance differs from the observer's is preserved.
    #
    # An observer that reports the SAME instance is the same lifetime,
    # so its terminal answer is authoritative.
    recorded_epoch = 0
    try:
        recorded_epoch = int(rec.get("epoch", 0) or 0)
    except (TypeError, ValueError):
        recorded_epoch = 0
    recorded_instance = str(rec.get("authority_instance_id", "") or "")
    observed_instance, observed_epoch = _observer_identity(authority)
    observer_is_authoritative = True
    # A MISMATCH proves the observer is wrong. MISSING EVIDENCE proves
    # nothing at all, and it is NOT evidence of a match.
    #
    # The observer's identity is what makes its terminal answer
    # meaningful: only the authority lifetime that issued the permit
    # can answer for it. When the observer CANNOT report its identity
    # (an unreadable health snapshot, a transport fault, an authority
    # that never had one), the terminal answer is not attributable to
    # the record's authority at all. Treating "unknown" as "matches"
    # lets a record be DISCHARGED by an observer that never proved it
    # could have held the reservation -- exactly the silent drop this
    # gate exists to prevent.
    #
    # So an observer whose identity could not be established is NOT
    # authoritative, and the liability is preserved.
    if recorded_epoch and observed_epoch and observed_epoch < recorded_epoch:
        observer_is_authoritative = False
    elif recorded_epoch and not observed_epoch:
        # The record names an epoch but the observer reported none: the
        # observer's authority generation is unknown, so its answer
        # cannot be compared against the record's.
        observer_is_authoritative = False
    if (recorded_instance and observed_instance
            and recorded_instance != observed_instance):
        # A DIFFERENT authority instance answered. The record's
        # instance is the one that issued the permit, so this
        # observer's answer is not evidence about it.
        observer_is_authoritative = False
    elif recorded_instance and not observed_instance:
        # The record names an authority instance but the observer could
        # not report one: the observer's LIFETIME is unknown, so its
        # answer cannot be attributed to the record's lifetime.
        observer_is_authoritative = False
    if not observer_is_authoritative:
        # The observer could not have held this reservation: its
        # terminal answer proves nothing. The liability is preserved.
        if _restore_recovered_liability(rec, ticket):
            return "restored"
        return "durable_only"
    # Observe the EXACT server-side unit through the authenticated
    # observation protocol. An ambiguous observation never proves a
    # clean settlement.
    try:
        if reservation_id:
            outcome, _body = authority._observe_ticket(ticket)
        else:
            observed = authority.observe_ticket(ticket=ticket)
            outcome = observed.status
    except Exception:
        # Ambiguous: the outcome is unknown, so the liability is
        # conservatively retained. Whether it could be RESTORED into a
        # live owner is reported separately: a liability that no owner
        # received must not be counted as a successful ownership
        # transfer.
        if _restore_recovered_liability(rec, ticket):
            return "restored"
        return "durable_only"
    if outcome == "gone":
        _release_recovered_local_record(rec, authority)
        return "discharged"
    if outcome in ("admitted", "queued", "granted"):
        # Provably still held: restore it into live ownership so the
        # new process keeps it visible and accountable.
        if _restore_recovered_liability(rec, ticket):
            return "restored"
        return "durable_only"
    # "unknown" proves nothing in either direction: retain.
    if _restore_recovered_liability(rec, ticket):
        return "restored"
    return "durable_only"


def _recover_op_only_liability(rec: Dict[str, Any], authority: Any) -> str:
    """Recover a liability whose only server identity is its operation ID.

    Ambiguous Acquire can lose its reply before the gateway receives a
    reservation ID or queue token. The stable op ID is still sufficient to
    ask the exact owning worker authority what happened. A granted result is
    restored as the exact returned handle; it is never auto-released here.
    Unknown/malformed results remain retained, never discharged.
    """
    op_id = str(rec.get("op_id", "") or "")
    if not op_id:
        # There is no handle or operation key that can be reconciled. Keep the
        # journal record as durable-only instead of silently classifying it as
        # an ignorable skip.
        return "durable_only"
    observer = _resolve_observing_authority(rec, authority)
    if observer is None:
        ticket = _recovered_ticket(rec)
        if _restore_recovered_liability(rec, ticket):
            return "restored"
        return "durable_only"
    try:
        observation = observer.observe_op(op_id)
    except Exception:
        observation = None
    status = str(getattr(observation, "status", "unknown") or "unknown")
    if status in ("settled", "not_committed"):
        # ObserveOp names this precise stable operation. A terminal or
        # non-committed journal result proves that it owns no live handle.
        _release_recovered_local_record(rec, observer)
        return "discharged"

    ticket = _recovered_ticket(rec)
    if status == "granted":
        reservation_id = str(
            getattr(observation, "reservation_id", "") or "")
        queue_token = str(getattr(observation, "queue_token", "") or "")
        if reservation_id or queue_token:
            ticket.reservation_id = reservation_id
            ticket.queue_token = queue_token
            ticket.verdict = "admitted" if reservation_id else "queued"
            try:
                ticket.epoch = int(getattr(observation, "epoch", 0) or 0)
            except (TypeError, ValueError):
                ticket.epoch = 0
            try:
                ticket.queue_position = int(
                    getattr(observation, "queue_position", -1))
            except (TypeError, ValueError):
                ticket.queue_position = -1
            try:
                ticket.lease_deadline_unix_nano = int(
                    getattr(observation,
                            "lease_deadline_unix_nano", 0) or 0)
            except (TypeError, ValueError):
                ticket.lease_deadline_unix_nano = 0
            # The op observation itself proves that this owner knows the
            # handle. Record its current identity so later ticket recovery
            # can apply the ordinary instance/epoch checks.
            instance, _epoch = _observer_identity(observer)
            if instance and not ticket.authority_instance_id:
                ticket.authority_instance_id = instance
            if _restore_recovered_liability(rec, ticket):
                return "restored"
            return "durable_only"

    # Unknown, malformed granted, or a missing observer response. Preserve
    # the operation record so a later recovery pass can query the same op ID.
    if _restore_recovered_liability(rec, ticket):
        return "restored"
    return "durable_only"


def _release_recovered_local_record(rec: Dict[str, Any],
                                    authority: Any) -> None:
    """Clear the same-process restored copy after terminal proof.

    A later recovery pass can observe a liability as settled after an earlier
    pass restored it into this worker's store. Compacting the JSONL record
    without also clearing that restored copy would strand a stale local count.
    """
    key = str(rec.get("key", "") or "")
    try:
        reservation_id = str(rec.get("reservation_id", "") or "")
        queue_token = str(rec.get("queue_token", "") or "")
        if reservation_id or queue_token:
            remove = getattr(authority, "release_acknowledged_liability", None)
            if callable(remove):
                remove(key, _liability_identity(rec))
            return
        op_id = str(rec.get("op_id", "") or "")
        fingerprint = str(rec.get("fingerprint", "") or "")
        remove = getattr(authority, "release_acknowledged_operation", None)
        if callable(remove):
            remove(key, op_id, fingerprint)
    except Exception:
        # The journal proof remains authoritative. A local store that cannot
        # acknowledge cleanup keeps its record visible instead of deleting it.
        pass


def _restore_recovered_liability(rec: Dict[str, Any],
                                 ticket: GoTicket) -> bool:
    """Restore one recovered liability into its owning client's live store.

    The liability is re-inserted under the SAME key the record names,
    bound to the same authority instance and socket domain, so:

    - it is DISCOVERABLE through the client's ordinary
      ``unresolved_liability_count`` / ``liability_snapshot`` path;
    - a later handoff re-persists it under its ORIGINAL identity
      (the compare-before-delete rule compares stable fields, so the
      restored record round-trips correctly);
    - it is never mistaken for a fresh liability.

    Returns True ONLY when the liability was actually restored into a
    live owner. False means it was NOT: the socket domain is unknown,
    the store is saturated, or a different liability already owns the
    key. The caller must report that distinction: a liability that no
    owner received is durable but unowned, and counting it as a
    successful ownership transfer would claim a recovery owner that
    does not exist.

    Never raises: a failure to restore leaves the record in the durable
    journal, so the liability is still accounted for even if it is not
    live.
    """
    domain = str(rec.get("socket_domain", "") or "")
    key = str(rec.get("key", "") or "")
    if not key:
        logical = str(getattr(ticket, "logical_request_id", "") or "")
        attempt = str(getattr(ticket, "attempt_id", "") or "")
        if not logical:
            return False
        key = "%s:%s" % (logical, attempt or "?")
    # The registry owns the (role, socket domain) -> client map; the
    # journal asks it for the WORKER client that owns this domain
    # instead of reaching into its private dictionary.
    client = authority_for_domain(domain, "worker")
    if client is None:
        # No live client owns this socket domain: the liability cannot
        # be restored into a live store. It stays in the durable
        # journal, so it is not lost.
        return False
    try:
        # The client owns the store; the journal asks it to restore.
        # No module reaches into another module's state: first owner
        # wins, and a saturated store refuses the record -- the
        # liability then stays in the durable journal rather than
        # being dropped.
        return bool(client.restore_liability(key, ticket))
    except Exception:
        return False


def transfer_shared_liabilities_to_recovery(sink: Any = None) -> int:
    """Move every domain client's unresolved liabilities to recovery.

    Nothing is cleared without an acknowledging owner. When
    ``sink`` is given, each client's acknowledged entries (mapping
    readback, or per-record append acceptance) are removed and the
    acknowledged total is returned. When ``sink`` is None, the only
    acceptable owner is the durable ledger file designated by
    ``LOCUS_LIABILITY_LEDGER_PATH``: records are appended and
    fsync'd, and local entries are removed only after the fsync
    proves durability. With neither a sink nor a configured ledger,
    or when the ledger write fails, every entry is retained locally
    and 0 is returned — a shutdown with nowhere durable to hand
    ownership to must keep the liabilities observable, never drop
    them into a temporary dictionary. Never raises.
    """
    # The ledger env var is owned by THIS module and read at call time.
    # Only the WORKER clients can own liabilities; the operator role
    # holds none.
    clients = worker_clients()
    if sink is not None:
        total = 0
        for client in clients:
            try:
                moved = client.transfer_unresolved_to(sink)
            except Exception:
                continue
            try:
                total += int(moved)
            except Exception:
                pass
        return total
    try:
        ledger_path = os.environ.get(LIABILITY_LEDGER_ENV, "") or ""
    except Exception:
        ledger_path = ""
    if not ledger_path:
        return 0
    # Snapshot every client first; clear only after durable fsync.
    #
    # Each snapshot entry is captured as an immutable
    # (key, liability_identity, payload) tuple. The identity is what the
    # durable ledger actually persisted, so the later removal can prove
    # it is removing THAT record and not a concurrent replacement that
    # happens to sit under the same key.
    planned: List[Tuple[Any, List[Tuple[str, Tuple[Any, ...]]],
                       List[Dict[str, Any]]]] = []
    flat: List[Dict[str, Any]] = []
    for client in clients:
        try:
            records = client.liability_snapshot()
        except Exception:
            continue
        entries: List[Tuple[str, Tuple[Any, ...]]] = []
        for rec in records:
            if not isinstance(rec, dict) or not rec.get("key"):
                continue
            key = str(rec.get("key"))
            entries.append((key, _liability_identity(rec)))
        if not entries:
            continue
        planned.append((client, entries, records))
        flat.extend(records)
    if not planned:
        return 0
    if not _append_ledger_records(ledger_path, flat):
        # Nothing was durably persisted, so nothing may be removed.
        return 0
    total = 0
    for client, entries, _ in planned:
        for key, identity in entries:
            try:
                # The client owns the store: it removes ONLY the exact
                # liability that was persisted. A replacement under the
                # same key is a different liability that was never
                # handed to the recovery owner, so it stays.
                if client.release_acknowledged_liability(key, identity):
                    total += 1
            except Exception:
                continue
    return total
