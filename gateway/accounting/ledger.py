"""Append-only spend ledger.

Retains, per provider attempt: the normalized observation, the computed cost
(exact Decimal), the price-table version that priced it, and the identity
references (client, provider, account, model, route, credential ID + VERSION,
attempt number, wasted-attempt flag).

Security invariant: a credential VALUE is never stored. Only
``credential_id`` and ``credential_version`` identity strings are recorded.

Thread-safety: the gateway is threaded, so all mutations and aggregations run
under one re-entrant lock.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
import weakref
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Union

__all__ = ["SpendEntry", "SpendQuery", "SpendLedger", "SqliteSpendLedger"]

from gateway.accounting.ledger_types import (
    SpendEntry, SpendQuery, IdempotencyConflictError, _parse_stored_ts,
    _store_ts, _audit_conflict, _canonical_key, _identity_observation,
    _row_to_entry,
)


#: Same-process exclusive-claim registry: ``realpath -> weakref`` of the
#: live holder. A second exclusive open of the same file in this process
#: shares the holder (reference counted) instead of creating an
#: independently enforced second handle whose in-process state would
#: silently split limits.
_EXCLUSIVE_HOLDERS: Dict[str, Any] = {}
_EXCLUSIVE_HOLDERS_LOCK = threading.Lock()






class SpendLedger:
    """Thread-safe, append-only spend ledger."""

    # Lifecycle states for dispatched physical attempts. ``dispatched``
    # means the gateway sent (or may have sent) the attempt; ``completed``
    # means its spend entry landed; ``uncertain`` means recovery found a
    # dispatch with no settlement -- explicitly NOT released-as-unspent.
    _DISPATCHED = "dispatched"
    _COMPLETED = "completed"
    _UNCERTAIN = "uncertain"

    def __init__(self, audit_log: Any = None) -> None:
        self._lock = threading.RLock()
        self._entries: List[SpendEntry] = []
        self._lifecycle: Dict[str, str] = {}
        self._lifecycle_meta: Dict[str, Dict[str, Any]] = {}
        # Optional audit sink for accounting anomalies (idempotency
        # conflicts). Must expose ``record(action, ...)``; failures
        # are swallowed so auditing can never break accounting.
        self._audit_log = audit_log

    # -- writes -------------------------------------------------------------

    def note_dispatch(
        self,
        attempt_id: str,
        *,
        provider: Optional[str] = None,
        account: Optional[str] = None,
        model: Optional[str] = None,
        estimate_usd: Optional[Decimal] = None,
        price_version: Optional[str] = None,
        client_identity: Optional[str] = None,
        logical_id: Optional[str] = None,
    ) -> None:
        """Record that an attempt was dispatched (durable intent marker).

        Called BEFORE the upstream call. A crash between dispatch and
        settlement leaves ``dispatched`` state behind instead of silence,
        so recovery can mark it UNCERTAIN rather than assume unspent.
        Never overwrites a terminal state (a replayed dispatch after
        completion stays completed).

        The keyword metadata quantifies the uncertain liability: after
        recovery, :meth:`outstanding_liabilities` reports the retained
        estimate with its scope identities so budget capacity stays
        conservative until an operator reconciles it. Metadata fills
        only previously-unset fields; it never overwrites recorded
        values.
        """
        if not attempt_id:
            return
        with self._lock:
            self._lifecycle.setdefault(attempt_id, self._DISPATCHED)
            meta = self._lifecycle_meta.setdefault(attempt_id, {})
            if "created_at" not in meta:
                meta["created_at"] = datetime.now(timezone.utc)
            for key, value in (
                ("provider", provider),
                ("account", account),
                ("model", model),
                ("estimate_usd", estimate_usd),
                ("price_version", price_version),
                ("client_identity", client_identity),
                ("logical_id", logical_id),
            ):
                if value is not None and meta.get(key) is None:
                    meta[key] = value

    def reconcile_unsettled(self) -> List[str]:
        """Mark dispatched-but-unsettled attempts UNCERTAIN; return them.

        Run at startup/recovery: every attempt still ``dispatched`` with
        no settled spend entry becomes ``uncertain`` -- explicitly flagged
        for operator review, never silently released as if no spending
        occurred. Completed attempts are untouched.
        """
        with self._lock:
            unsettled = sorted(
                aid for aid, state in self._lifecycle.items()
                if state == self._DISPATCHED
            )
            for aid in unsettled:
                self._lifecycle[aid] = self._UNCERTAIN
        return unsettled

    def attempt_state(self, attempt_id: str) -> Optional[str]:
        """Lifecycle state for an attempt, or None when unknown."""
        with self._lock:
            return self._lifecycle.get(attempt_id)

    def outstanding_liabilities(
        self,
        *,
        states: tuple = ("uncertain",),
    ) -> List[Dict[str, Any]]:
        """Unsettled attempts in ``states`` with their retained estimates.

        Each item carries ``attempt_id``, ``state``, scope identities
        (``provider``/``account``/``client_identity``), ``model``,
        ``estimate_usd`` (:class:`Decimal`, ``0`` when unquantified),
        ``price_version``, ``logical_id`` and ``created_at``. Only
        post-recovery ``uncertain`` rows are reported by default:
        live ``dispatched`` rows belong to attempts whose in-memory
        hold is still open, and counting both would double-reserve.
        Callers must therefore run :meth:`reconcile_unsettled` once at
        startup -- before serving -- and never mid-process.
        """
        with self._lock:
            out = []
            for attempt_id, state in self._lifecycle.items():
                if state not in states:
                    continue
                meta = self._lifecycle_meta.get(attempt_id, {})
                estimate = meta.get("estimate_usd")
                unquantified = estimate is None
                out.append({
                    "attempt_id": attempt_id,
                    "state": state,
                    "provider": meta.get("provider"),
                    "account": meta.get("account"),
                    "model": meta.get("model"),
                    "estimate_usd": (
                        estimate if isinstance(estimate, Decimal)
                        else Decimal(str(estimate))
                        if estimate is not None else Decimal("0")
                    ),
                    "unquantified": unquantified,
                    "price_version": meta.get("price_version"),
                    "client_identity": meta.get("client_identity"),
                    "logical_id": meta.get("logical_id"),
                    "created_at": meta.get("created_at"),
                })
        return out

    def _mark_completed(self, attempt_id: str) -> None:
        if attempt_id:
            self._lifecycle[attempt_id] = self._COMPLETED

    _TERMINAL_LIFECYCLE_STATES = frozenset({
        "completed", "confirmed_not_executed", "uncertain",
    })

    def settle_attempt_lifecycle(self, attempt_id: str, state: str) -> None:
        """Settle a dispatch marker to a terminal state.

        ``state`` is ``completed`` (executed with recorded usage),
        ``confirmed_not_executed`` (proven non-dispatch: pre-dispatch
        refusal or authoritative upstream non-execution), or
        ``uncertain``. Transitions are monotonic toward conservatism:
        a fresh/``dispatched`` marker accepts any terminal; a
        ``completed`` marker (spend entry landed) reopens ONLY to
        ``uncertain`` when liability is retained against it, never
        toward release; ``confirmed_not_executed`` (proven
        non-dispatch) and ``uncertain`` never move via this path --
        ``uncertain`` resolves to ``completed`` only through
        :meth:`record`, which writes the reconciling books. Unknown
        states raise :class:`ValueError`; there is no safe default
        terminal.
        """
        if state not in self._TERMINAL_LIFECYCLE_STATES:
            raise ValueError(
                "unknown lifecycle state %r; expected one of: %s"
                % (state, sorted(self._TERMINAL_LIFECYCLE_STATES)))
        if not attempt_id:
            return
        with self._lock:
            current = self._lifecycle.get(attempt_id)
            if current in ("confirmed_not_executed", "uncertain"):
                return
            if current == self._COMPLETED and state != "uncertain":
                return
            self._lifecycle[attempt_id] = state

    def record(self, entry: SpendEntry) -> SpendEntry:
        """Append one priced entry. Returns the entry for chaining."""
        with self._lock:
            self._entries.append(entry)
            self._mark_completed(entry.attempt_id)
        return entry

    def record_observation(
        self,
        observation,  # UsageObservation
        cost: Optional[Decimal],
        price_version: str,
    ) -> SpendEntry:
        """Append an observation together with its cost and price version."""
        entry = SpendEntry(
            observation=observation,
            cost=cost,
            priced=cost is not None,
            price_version=price_version,
            provider=observation.provider,
            account=observation.account,
            model=observation.model,
            route_id=observation.route_id,
            client_identity=observation.client_identity,
            credential_id=observation.credential_id,
            credential_version=observation.credential_version,
            attempt=observation.attempt,
            wasted=observation.wasted,
            recorded_at=observation.timestamp,
        )
        return self.record(entry)

    def record_idempotent(self, entry: SpendEntry) -> SpendEntry:
        """Append ``entry`` unless its ``attempt_id`` was already recorded.

        When ``entry.attempt_id`` is non-empty and an entry with that
        attempt_id is already recorded, the stored entry is compared
        against the incoming one: equivalent content returns the
        existing entry; differing provider/account/model/amount detail
        raises :class:`IdempotencyConflictError` instead of silently
        returning a mismatched record. Nothing is ever overwritten.
        Entries with an empty attempt_id are always appended. Returns
        the recorded (or previously recorded) entry.
        """
        with self._lock:
            if entry.attempt_id:
                for existing in self._entries:
                    if existing.attempt_id == entry.attempt_id:
                        if (_canonical_key(existing)
                                == _canonical_key(entry)):
                            return existing
                        _audit_conflict(
                            self._audit_log, entry.attempt_id,
                            existing, entry)
                        raise IdempotencyConflictError(
                            entry.attempt_id, existing, entry)
                self._entries.append(entry)
                self._mark_completed(entry.attempt_id)
            else:
                self._entries.append(entry)
        return entry

    # -- reads --------------------------------------------------------------

    def entries(self, query: Optional[SpendQuery] = None) -> List[SpendEntry]:
        """Snapshot of matching entries (new list, caller-owned)."""
        query = query or SpendQuery()
        with self._lock:
            snapshot = list(self._entries)
        out = []
        for e in snapshot:
            if query.client_identity is not None and e.client_identity != query.client_identity:
                continue
            if query.provider is not None and e.provider != query.provider:
                continue
            if query.account is not None and e.account != query.account:
                continue
            if query.route_id is not None and e.route_id != query.route_id:
                continue
            if query.model is not None and e.model != query.model:
                continue
            if query.credential_id is not None and e.credential_id != query.credential_id:
                continue
            if query.exclude_wasted and e.wasted:
                continue
            out.append(e)
        return out

    def sum_spend(
        self,
        query: Optional[SpendQuery] = None,
        *,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
    ) -> Decimal:
        """Exact Decimal sum of priced, non-None costs over the filters/period.

        Unpriced entries (cost is None) contribute nothing and are skipped.
        """
        total = Decimal("0")
        for e in self.entries(query):
            if e.cost is None:
                continue
            ts = e.recorded_at
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if start is not None and ts < start:
                continue
            if end is not None and ts >= end:
                continue
            total += e.cost
        return total

    def sum_spend_including_wasted(
        self, query: Optional[SpendQuery] = None, **period
    ) -> Decimal:
        """Same as sum_spend (wasted attempts are included by default — a
        wasted retry still consumed provider allowance)."""
        return self.sum_spend(query, **period)

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)
















from gateway.accounting.sqlite_connection import SqliteConnectionMixin
from gateway.accounting.sqlite_attempts import SqliteAttemptsMixin
from gateway.accounting.sqlite_records import SqliteRecordsMixin

class SqliteSpendLedger(SqliteConnectionMixin, SqliteAttemptsMixin, SqliteRecordsMixin):
    """Durable SQLite-backed spend ledger.

    Same interface as :class:`SpendLedger` (``record``,
    ``record_observation``, ``record_idempotent``, ``entries``,
    ``sum_spend``, ``sum_spend_including_wasted``, ``__len__``) plus an
    idempotent ``close()``.

    Storage rules: money is stored as exact Decimal text (never float);
    datetimes as ISO-8601 UTC text; ``cost=None`` as SQL NULL (skipped by
    sums, rows retained); observations are never serialized with secrets —
    only identity fields are stored, mirroring ``to_json`` (no
    ``raw_usage``, no credential value). ``attempt_id`` is stored as NULL
    when empty so the UNIQUE constraint dedupes only attributed attempts.

    Thread-safety: one lock guards a single shared connection opened with
    ``check_same_thread=False``. The database runs in WAL mode.
    """


    _SCHEMA = (
        "CREATE TABLE IF NOT EXISTS spend_entries ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "attempt_id TEXT UNIQUE, "
        "provider TEXT NOT NULL, "
        "account TEXT NOT NULL, "
        "model TEXT NOT NULL, "
        "route_id TEXT NOT NULL, "
        "client_identity TEXT NOT NULL, "
        "credential_id TEXT NOT NULL, "
        "credential_version TEXT NOT NULL, "
        "attempt INTEGER NOT NULL, "
        "wasted INTEGER NOT NULL, "
        "cost TEXT, "
        "priced INTEGER NOT NULL, "
        "price_version TEXT NOT NULL, "
        "recorded_at TEXT NOT NULL, "
        "usage_detail TEXT"
        ")"
    )

    _COLUMNS = (
        "attempt_id, provider, account, model, route_id, client_identity, "
        "credential_id, credential_version, attempt, wasted, cost, priced, "
        "price_version, recorded_at, usage_detail"
    )

    _INSERT = (
        "INSERT INTO spend_entries (attempt_id, provider, account, model, "
        "route_id, client_identity, credential_id, credential_version, "
        "attempt, wasted, cost, priced, price_version, recorded_at, "
        "usage_detail) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )

    _LIFECYCLE_SCHEMA = (
        "CREATE TABLE IF NOT EXISTS attempt_lifecycle ("
        "attempt_id TEXT PRIMARY KEY, "
        "state TEXT NOT NULL, "
        "updated_at TEXT NOT NULL, "
        "provider TEXT, "
        "account TEXT, "
        "model TEXT, "
        "estimate_usd TEXT, "
        "price_version TEXT, "
        "client_identity TEXT, "
        "logical_id TEXT, "
        "created_at TEXT"
        ")"
    )

    _LIFECYCLE_META_COLUMNS = (
        "provider",
        "account",
        "model",
        "estimate_usd",
        "price_version",
        "client_identity",
        "logical_id",
        "created_at",
    )

    _PROCESS_LOCK_SCHEMA = (
        "CREATE TABLE IF NOT EXISTS gateway_process_lock ("
        "id INTEGER PRIMARY KEY CHECK (id = 1), "
        "pid INTEGER NOT NULL, started_at TEXT NOT NULL, "
        "claim TEXT, proc_start TEXT)"
    )

    def __new__(
        cls,
        path: Union[str, Path, None] = None,
        *,
        in_memory: bool = False,
        audit_log: Any = None,
        exclusive: bool = False,
    ) -> "SqliteSpendLedger":
        if not (exclusive and not (
            in_memory or path is None or str(path) == ":memory:"
        )):
            return super().__new__(cls)
        key = os.path.realpath(os.fspath(path))
        with _EXCLUSIVE_HOLDERS_LOCK:
            ref = _EXCLUSIVE_HOLDERS.get(key)
            inst = ref() if ref is not None else None
            if inst is not None:
                try:
                    inst_lock = inst._lock
                except AttributeError:
                    if _EXCLUSIVE_HOLDERS.get(key) is ref:
                        del _EXCLUSIVE_HOLDERS[key]
                else:
                    # Registry-then-instance order: registry lock is
                    # held here, instance lock nested inside it.
                    with inst_lock:
                        if (not getattr(inst, "_closed", True)
                                and getattr(inst, "_conn", None)
                                is not None
                                and getattr(inst, "_creator_pid", None)
                                == os.getpid()):
                            inst._shared_refcount += 1
                            inst._shared_reused = True
                            return inst
                    # Stale (closed, dead conn, or fork-stale creator
                    # pid): drop the entry so a fresh holder is built
                    # below. The fresh claim fails closed against a
                    # live foreign owner's claim row.
                    if _EXCLUSIVE_HOLDERS.get(key) is ref:
                        del _EXCLUSIVE_HOLDERS[key]
            elif ref is not None:
                del _EXCLUSIVE_HOLDERS[key]
            # No live holder: run full construction while still
            # holding the registry lock, so concurrent exclusive
            # opens serialize here instead of racing a split
            # __new__/__init__ claim.
            fresh = super().__new__(cls)
            try:
                fresh._run_open(
                    path, audit_log=audit_log, exclusive=True)
            except Exception:
                try:
                    cur = _EXCLUSIVE_HOLDERS.get(key)
                    if cur is not None and cur() is fresh:
                        del _EXCLUSIVE_HOLDERS[key]
                except Exception:
                    pass
                raise
            return fresh

    def __init__(
        self,
        path: Union[str, Path, None] = None,
        *,
        in_memory: bool = False,
        audit_log: Any = None,
        exclusive: bool = False,
    ) -> None:
        """Open (creating if needed) the ledger database at ``path``.

        Pass ``in_memory=True`` (or ``path=":memory:"``) for a transient
        in-memory database with the same semantics. ``audit_log`` is an
        optional audit sink for idempotency conflicts (see
        :func:`_audit_conflict`); it never affects accounting behavior.

        ``exclusive=True`` claims single-process ownership of a FILE
        ledger: in-process spend holds are invisible to other processes
        sharing the file, so enforced multi-process operation would
        silently split limits. A second live process opening the same
        file exclusively fails closed instead. A dead holder's row is
        taken over (crash recovery then marks its dispatches uncertain
        through the normal reconcile path). A second exclusive open of
        the same file in the SAME process shares the live holder
        (reference counted) instead of splitting enforcement.
        Non-exclusive opens are unaffected.
        """
        if getattr(self, "_shared_reused", False):
            # __new__ attached us to the live same-process holder:
            # __init__ must not touch the shared connection.
            self._shared_reused = False
            return
        if getattr(self, "_constructed", False):
            # __new__ already ran full exclusive construction.
            return
        if exclusive and not (
            in_memory or path is None or str(path) == ":memory:"
        ):
            # Unreachable via normal construction (__new__ builds
            # file-exclusive holders atomically). Serialize here as
            # well so a manually split __new__/__init__ cannot race
            # a live holder's claim.
            with _EXCLUSIVE_HOLDERS_LOCK:
                self._run_open(
                    path, in_memory=in_memory, audit_log=audit_log,
                    exclusive=exclusive)
            return
        self._run_open(
            path, in_memory=in_memory, audit_log=audit_log,
            exclusive=exclusive)
