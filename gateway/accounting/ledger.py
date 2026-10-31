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


#: Same-process exclusive-claim registry: ``realpath -> weakref`` of the
#: live holder. A second exclusive open of the same file in this process
#: shares the holder (reference counted) instead of creating an
#: independently enforced second handle whose in-process state would
#: silently split limits.
_EXCLUSIVE_HOLDERS: Dict[str, Any] = {}
_EXCLUSIVE_HOLDERS_LOCK = threading.Lock()


@dataclass(frozen=True)
class SpendEntry:
    """One priced observation in the ledger."""

    observation: object            # gateway.accounting.usage.UsageObservation
    cost: Optional[Decimal]        # None when the model had no price
    priced: bool
    price_version: str             # "" when unpriced
    provider: str
    account: str
    model: str
    route_id: str
    client_identity: str
    credential_id: str             # identity only — never a credential value
    credential_version: str
    attempt: int
    wasted: bool
    recorded_at: datetime
    attempt_id: str = ""  # physical attempt name; "" means unattributed

    def to_json(self) -> str:
        """Serialized form. Must contain identity references only."""
        return json.dumps(
            {
                "provider": self.provider,
                "account": self.account,
                "model": self.model,
                "route_id": self.route_id,
                "client_identity": self.client_identity,
                "credential_id": self.credential_id,
                "credential_version": self.credential_version,
                "attempt": self.attempt,
                "wasted": self.wasted,
                "cost": None if self.cost is None else str(self.cost),
                "priced": self.priced,
                "price_version": self.price_version,
                "recorded_at": self.recorded_at.isoformat(),
                "attempt_id": self.attempt_id,
            },
            sort_keys=True,
        )


@dataclass(frozen=True)
class SpendQuery:
    """Filters for aggregation. Any field left None is not filtered on."""

    client_identity: Optional[str] = None
    provider: Optional[str] = None
    account: Optional[str] = None
    route_id: Optional[str] = None
    model: Optional[str] = None
    credential_id: Optional[str] = None
    exclude_wasted: bool = False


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


def _parse_stored_ts(text: str) -> datetime:
    """Parse an ISO-8601 stored timestamp. Naive values read as UTC."""
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _store_ts(value: datetime) -> str:
    """Render a datetime as ISO-8601 UTC text for storage."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.isoformat()


class IdempotencyConflictError(Exception):
    """A reused attempt ID carries different accounting content.

    Raised by ``record_idempotent`` when ``attempt_id`` is already stored
    but the incoming entry disagrees on canonical identity (provider,
    account, model, route, client, attempt, wasted) or monetary fields
    (cost, priced flag, price version, usage detail). The existing stored
    entry is returned as ``existing`` and the rejected one as
    ``incoming``; nothing is overwritten. Callers must audit-log the
    conflict -- it signals either a caller bug (ID reuse) or two
    processes racing the same physical attempt with different data.
    """

    def __init__(self, attempt_id: str, existing, incoming) -> None:
        super().__init__(
            "idempotent attempt %r conflicts with stored record "
            "(provider/account/model/amount differ); refusing to "
            "overwrite" % (attempt_id,))
        self.attempt_id = attempt_id
        self.existing = existing
        self.incoming = incoming


def _audit_conflict(audit_log: Any, attempt_id: str,
                    existing, incoming) -> None:
    """Record an idempotency conflict on the audit sink, if any.

    Never raises: auditing is best-effort diagnostics, and a broken
    sink must not mask or transform the conflict itself. Only canonical
    accounting identities are logged -- no usage detail, no secrets.
    """
    if audit_log is None:
        return
    try:
        audit_log.record(
            "accounting.idempotency_conflict",
            actor="spend-ledger",
            target=attempt_id,
            detail={
                "existing": {
                    "provider": existing.provider,
                    "account": existing.account,
                    "model": existing.model,
                    "cost": (None if existing.cost is None
                             else str(existing.cost)),
                    "priced": bool(existing.priced),
                },
                "incoming": {
                    "provider": incoming.provider,
                    "account": incoming.account,
                    "model": incoming.model,
                    "cost": (None if incoming.cost is None
                             else str(incoming.cost)),
                    "priced": bool(incoming.priced),
                },
            },
        )
    except Exception:
        pass


def _canonical_key(entry: SpendEntry) -> tuple:
    """Identity + monetary content compared for idempotent conflicts."""
    from gateway.accounting.usage import encode_usage_detail

    return (
        entry.provider,
        entry.account,
        entry.model,
        entry.route_id,
        entry.client_identity,
        entry.credential_id,
        entry.credential_version,
        int(entry.attempt),
        bool(entry.wasted),
        None if entry.cost is None else str(entry.cost),
        bool(entry.priced),
        entry.price_version,
        encode_usage_detail(entry.observation),
    )


def _identity_observation(
    provider: str,
    account: str,
    model: str,
    route_id: str,
    client_identity: str,
    credential_id: str,
    credential_version: str,
    attempt: int,
    wasted: bool,
    timestamp: datetime,
    usage_detail: Optional[str] = None,
):
    """Rebuild an observation, restoring token detail when available.

    Rows written with a ``usage_detail`` payload restore every canonical
    token count with its provenance; older rows (NULL detail) fall back
    to the identity-only shape. ``raw_usage`` is never restored: it is
    never written to storage, so prompt content and credential values
    cannot leak back out of the ledger.
    """
    from gateway.accounting.usage import UsageObservation, decode_usage_detail

    token_fields: dict = {}
    if usage_detail:
        try:
            token_fields = decode_usage_detail(usage_detail)
        except ValueError:
            token_fields = {}
    return UsageObservation(
        provider=provider,
        account=account,
        model=model,
        route_id=route_id,
        client_identity=client_identity,
        credential_id=credential_id,
        credential_version=credential_version,
        attempt=attempt,
        wasted=wasted,
        timestamp=timestamp,
        raw_usage={},
        **token_fields,
    )


def _row_to_entry(row) -> SpendEntry:
    """Convert a storage row tuple back into a :class:`SpendEntry`."""
    (
        attempt_id,
        provider,
        account,
        model,
        route_id,
        client_identity,
        credential_id,
        credential_version,
        attempt,
        wasted,
        cost_text,
        priced,
        price_version,
        recorded_at_text,
        usage_detail,
    ) = row
    recorded_at = _parse_stored_ts(recorded_at_text)
    cost = None if cost_text is None else Decimal(cost_text)
    return SpendEntry(
        observation=_identity_observation(
            provider,
            account,
            model,
            route_id,
            client_identity,
            credential_id,
            credential_version,
            int(attempt),
            bool(wasted),
            recorded_at,
            usage_detail,
        ),
        cost=cost,
        priced=bool(priced),
        price_version=price_version,
        provider=provider,
        account=account,
        model=model,
        route_id=route_id,
        client_identity=client_identity,
        credential_id=credential_id,
        credential_version=credential_version,
        attempt=int(attempt),
        wasted=bool(wasted),
        recorded_at=recorded_at,
        attempt_id=attempt_id if attempt_id else "",
    )


class SqliteSpendLedger:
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
    # Nullable metadata columns added after the base lifecycle table;
    # pre-existing databases gain them via ALTER TABLE on open.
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

    @staticmethod
    def _proc_start_time(pid: Any) -> Optional[str]:
        """Opaque process-start evidence for ``pid`` (``/proc`` based).

        Returns the raw starttime field so two observations of the same
        PID can be distinguished across PID reuse. ``None`` when the
        platform (or the target process) does not expose it; callers
        fall back to signal-based liveness in that case.
        """
        try:
            with open("/proc/%d/stat" % int(pid), "rb") as handle:
                data = handle.read()
        except (OSError, ValueError, OverflowError):
            return None
        rparen = data.rfind(b")")
        if rparen < 0:
            return None
        fields = data[rparen + 2:].split()
        if len(fields) < 20:
            return None
        try:
            return fields[19].decode("ascii")
        except (UnicodeDecodeError, ValueError):
            return None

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

    def _run_open(
        self,
        path: Union[str, Path, None] = None,
        *,
        in_memory: bool = False,
        audit_log: Any = None,
        exclusive: bool = False,
    ) -> None:
        """Run full construction: open, WAL, schema/migrations, claim.

        File-exclusive callers must hold ``_EXCLUSIVE_HOLDERS_LOCK``;
        the registry insert below assumes it (no nested acquire).
        The connection is private and unpublished until the insert,
        so no instance lock is held during the claim section.
        """
        self._shared_reused = False
        self._shared_refcount = 1
        self._audit_log = audit_log
        self._lock = threading.RLock()
        self._exclusive_path: Optional[str] = None
        self._exclusive_key: Optional[str] = None
        self._claim_token: Optional[str] = None
        self._conn: Optional[sqlite3.Connection] = None
        self._closed = True
        self._constructed = False
        self._creator_pid = os.getpid()
        # Contention telemetry: lock-wait and per-operation latency.
        # Updated only while holding the instance lock, so the counters
        # stay exact without the GIL. Read via diagnostics().
        self._lock_wait_total_s = 0.0
        self._lock_wait_count = 0
        self._lock_wait_max_s = 0.0
        self._op_total_s: Dict[str, float] = {}
        self._op_count: Dict[str, int] = {}
        self._op_max_s: Dict[str, float] = {}
        if in_memory or path is None or str(path) == ":memory:":
            name = ":memory:"
        else:
            target = Path(path)
            parent = target.parent
            if str(parent) not in ("", "."):
                parent.mkdir(parents=True, exist_ok=True)
            name = str(target)
        conn = sqlite3.connect(name, check_same_thread=False)
        self._conn = conn
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(self._SCHEMA)
            conn.execute(self._LIFECYCLE_SCHEMA)
            # Migrate pre-usage-detail databases: old rows keep working
            # (NULL detail reads back as identity-only observations).
            columns = {
                row[1] for row in
                conn.execute("PRAGMA table_info(spend_entries)")
            }
            if "usage_detail" not in columns:
                conn.execute(
                    "ALTER TABLE spend_entries "
                    "ADD COLUMN usage_detail TEXT")
            lifecycle_columns = {
                row[1] for row in
                conn.execute("PRAGMA table_info(attempt_lifecycle)")
            }
            for meta_col in self._LIFECYCLE_META_COLUMNS:
                if meta_col not in lifecycle_columns:
                    conn.execute(
                        "ALTER TABLE attempt_lifecycle "
                        f"ADD COLUMN {meta_col} TEXT")
            conn.commit()
            if exclusive and name != ":memory:":
                self._claim_exclusive_locked(name)
        except Exception:
            # A refused claim must not leak the connection the
            # failed constructor opened.
            try:
                conn.close()
            except Exception:
                pass
            self._conn = None
            raise
        self._closed = False
        self._constructed = True

    @staticmethod
    def _process_alive(pid: Any) -> bool:
        """True when ``pid`` names a running process (ESRCH-safe)."""
        try:
            pid_int = int(pid)
        except (TypeError, ValueError):
            return False
        if pid_int <= 0:
            return False
        try:
            os.kill(pid_int, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
        return True

    def _claim_exclusive_locked(self, name: str) -> None:
        """Claim single-process ownership of this ledger file.

        Caller holds ``_EXCLUSIVE_HOLDERS_LOCK`` (from ``__new__``
        or the ``__init__`` fallback) and holds no instance lock:
        the connection is still private and unpublished. The claim
        runs as one ``BEGIN IMMEDIATE`` transaction: concurrent
        claimants serialize on the database lock instead of racing a
        read-then-write. Ownership carries a unique claim token plus
        process-start evidence, so PID reuse can never be mistaken
        for a live holder, and ``close()`` only releases the row
        carrying our own token. The registry insert assumes the
        registry lock is held (no nested acquire).
        """
        assert self._conn is not None
        self._conn.execute(self._PROCESS_LOCK_SCHEMA)
        lock_columns = {
            row[1] for row in self._conn.execute(
                "PRAGMA table_info(gateway_process_lock)")
        }
        for missing in ("claim", "proc_start"):
            if missing not in lock_columns:
                self._conn.execute(
                    "ALTER TABLE gateway_process_lock "
                    f"ADD COLUMN {missing} TEXT")
        self._conn.commit()
        my_pid = os.getpid()
        my_start = self._proc_start_time(my_pid)
        my_claim = "%d:%s:%s" % (my_pid, my_start or "-", uuid.uuid4().hex)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT pid, claim, proc_start FROM gateway_process_lock "
                "WHERE id = 1"
            ).fetchone()
            if row is not None:
                holder_pid, _holder_claim, holder_start = row
                if self._holder_is_live(
                        holder_pid, holder_start, my_pid, my_start):
                    self._conn.execute("ROLLBACK")
                    raise RuntimeError(
                        "spend ledger %r is already owned by live process "
                        "%s; enforced multi-process operation is not "
                        "supported (spend holds are process-local)"
                        % (name, holder_pid))
            self._conn.execute(
                "INSERT OR REPLACE INTO gateway_process_lock "
                "(id, pid, started_at, claim, proc_start) VALUES (1, ?, "
                "strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), ?, ?)",
                (my_pid, my_claim, my_start),
            )
            self._conn.commit()
        except Exception:
            try:
                self._conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        self._exclusive_path = name
        self._exclusive_key = os.path.realpath(name)
        self._claim_token = my_claim
        # Caller holds _EXCLUSIVE_HOLDERS_LOCK: direct insert, no
        # nested acquire (registry-then-instance order preserved).
        assert self._exclusive_key is not None
        _EXCLUSIVE_HOLDERS[self._exclusive_key] = weakref.ref(self)

    def _holder_is_live(
        self,
        holder_pid: Any,
        holder_start: Any,
        my_pid: int,
        my_start: Optional[str],
    ) -> bool:
        """True when the lock row names a process that is still us/other-live.

        Process-start evidence defeats PID reuse: a row whose recorded
        start differs from the named PID's current start is a dead
        holder even when the PID itself is alive again. Rows without
        start evidence (pre-token databases) fall back to signal-based
        liveness, as does unreadable /proc evidence for a recorded
        start (ambiguous liveness refuses takeover). Our own PID is
        always live — same-process reopens
        share the holder through the registry instead of racing here.
        """
        try:
            holder_int = int(holder_pid)
        except (TypeError, ValueError):
            return False
        if holder_int == my_pid:
            # A live same-process holder is always reached through the
            # claim registry, never through a fresh claim. Our own PID
            # here means a stale row (previous unclean shutdown whose
            # PID number got recycled onto us, or a collected handle),
            # so only positively matching start evidence counts as live.
            return (holder_start is not None and my_start is not None
                    and str(holder_start) == str(my_start))
        if holder_start is not None:
            current_start = self._proc_start_time(holder_int)
            if current_start is None:
                # Unreadable /proc: liveness is ambiguous, so fall back to
                # signal-based liveness — alive-or-denied means live
                # (refuse takeover), ESRCH-dead means takeover is allowed.
                return self._process_alive(holder_int)
            if str(current_start) != str(holder_start):
                return False
            return self._process_alive(holder_int)
        return self._process_alive(holder_int)

    # -- internal -----------------------------------------------------------

    @contextmanager
    def _timed(self, kind: str):
        """Serialize on the instance lock while timing the wait and op.

        Lock-wait latency exposes contention; per-kind operation latency
        exposes slow transactions (including WAL commit and durable
        settlement). Counter updates happen while holding the lock, so
        they are exact with or without the GIL. Never nests: timed
        public methods call only plain (already-locked or lock-free)
        helpers, never another timed method.
        """
        acquire_start = time.monotonic()
        self._lock.acquire()
        waited = time.monotonic() - acquire_start
        op_start = time.monotonic()
        try:
            yield
        finally:
            elapsed = time.monotonic() - op_start
            self._lock_wait_total_s += waited
            self._lock_wait_count += 1
            if waited > self._lock_wait_max_s:
                self._lock_wait_max_s = waited
            self._op_total_s[kind] = (
                self._op_total_s.get(kind, 0.0) + elapsed)
            self._op_count[kind] = self._op_count.get(kind, 0) + 1
            if elapsed > self._op_max_s.get(kind, 0.0):
                self._op_max_s[kind] = elapsed
            self._lock.release()

    def diagnostics(self) -> Dict[str, Any]:
        """Contention snapshot for status views and benchmarks.

        Reports lock-wait totals/max and per-operation latency
        totals/max/counts. Content-free: counts and timings only, no
        spend content or credential material.
        """
        with self._lock:
            ops = {
                kind: {
                    "count": self._op_count.get(kind, 0),
                    "total_s": self._op_total_s.get(kind, 0.0),
                    "max_s": self._op_max_s.get(kind, 0.0),
                }
                for kind in self._op_count
            }
            return {
                "lock_wait_total_s": self._lock_wait_total_s,
                "lock_wait_count": self._lock_wait_count,
                "lock_wait_max_s": self._lock_wait_max_s,
                "operations": ops,
            }

    def _ensure_open(self) -> None:
        if (getattr(self, "_creator_pid", None) is not None
                and self._creator_pid != os.getpid()):
            raise RuntimeError(
                "SqliteSpendLedger handle was inherited across fork "
                "(created in process %s, now in process %s); handles "
                "cannot be shared across fork"
                % (self._creator_pid, os.getpid()))
        if self._closed or self._conn is None:
            raise RuntimeError("SqliteSpendLedger is closed")

    @staticmethod
    def _params(entry: SpendEntry) -> tuple:
        from gateway.accounting.usage import encode_usage_detail

        return (
            entry.attempt_id if entry.attempt_id else None,
            entry.provider,
            entry.account,
            entry.model,
            entry.route_id,
            entry.client_identity,
            entry.credential_id,
            entry.credential_version,
            int(entry.attempt),
            int(bool(entry.wasted)),
            None if entry.cost is None else str(entry.cost),
            int(bool(entry.priced)),
            entry.price_version,
            _store_ts(entry.recorded_at),
            encode_usage_detail(entry.observation),
        )

    def _fetch_by_attempt_id(self, attempt_id: str):
        assert self._conn is not None
        return self._conn.execute(
            "SELECT %s FROM spend_entries WHERE attempt_id = ?" % self._COLUMNS,
            (attempt_id,),
        ).fetchone()

    # -- writes -------------------------------------------------------------

    def _set_lifecycle_locked(self, attempt_id: str, state: str) -> None:
        assert self._conn is not None
        now = _store_ts(datetime.now(timezone.utc))
        self._conn.execute(
            "INSERT OR IGNORE INTO attempt_lifecycle "
            "(attempt_id, state, updated_at) VALUES (?, ?, ?)",
            (attempt_id, state, now),
        )
        self._conn.execute(
            "UPDATE attempt_lifecycle SET state = ?, updated_at = ? "
            "WHERE attempt_id = ?",
            (state, now, attempt_id),
        )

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

        Called BEFORE the upstream call so a crash between dispatch and
        settlement leaves ``dispatched`` state behind for recovery, which
        marks it UNCERTAIN instead of assuming unspent. Never overwrites a
        terminal state: a replayed dispatch after completion stays
        completed.

        The keyword metadata quantifies the uncertain liability (see the
        in-memory :meth:`SpendLedger.note_dispatch`): it is stored on
        first dispatch and fills only NULL columns afterwards, so
        :meth:`outstanding_liabilities` can keep budget capacity
        conservative across a restart.
        """
        if not attempt_id:
            return
        with self._timed("note_dispatch"):
            self._ensure_open()
            assert self._conn is not None
            now = _store_ts(datetime.now(timezone.utc))
            estimate = (
                None if estimate_usd is None else str(estimate_usd)
            )
            self._conn.execute(
                "INSERT OR IGNORE INTO attempt_lifecycle "
                "(attempt_id, state, updated_at, provider, account, "
                "model, estimate_usd, price_version, client_identity, "
                "logical_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (attempt_id, "dispatched", now, provider, account,
                 model, estimate, price_version, client_identity,
                 logical_id, now),
            )
            for column, value in (
                ("provider", provider),
                ("account", account),
                ("model", model),
                ("estimate_usd", estimate),
                ("price_version", price_version),
                ("client_identity", client_identity),
                ("logical_id", logical_id),
            ):
                if value is not None:
                    self._conn.execute(
                        "UPDATE attempt_lifecycle SET "
                        f"{column} = ? WHERE attempt_id = ? "
                        f"AND {column} IS NULL",
                        (value, attempt_id),
                    )
            self._conn.commit()

    def reconcile_unsettled(self) -> List[str]:
        """Mark dispatched-but-unsettled attempts UNCERTAIN; return them.

        Run at startup/recovery: every attempt still ``dispatched`` with
        no settled spend entry becomes ``uncertain`` -- explicitly flagged
        for operator review, never silently released as if no spending
        occurred. Completed attempts are untouched.
        """
        with self._timed("reconcile_unsettled"):
            self._ensure_open()
            assert self._conn is not None
            rows = self._conn.execute(
                "SELECT attempt_id FROM attempt_lifecycle "
                "WHERE state = 'dispatched' ORDER BY attempt_id"
            ).fetchall()
            unsettled = [row[0] for row in rows]
            now = _store_ts(datetime.now(timezone.utc))
            for aid in unsettled:
                self._conn.execute(
                    "UPDATE attempt_lifecycle SET state = 'uncertain', "
                    "updated_at = ? WHERE attempt_id = ?",
                    (now, aid),
                )
            self._conn.commit()
        return unsettled

    def attempt_state(self, attempt_id: str) -> Optional[str]:
        """Lifecycle state for an attempt, or None when unknown."""
        with self._timed("attempt_state"):
            self._ensure_open()
            assert self._conn is not None
            row = self._conn.execute(
                "SELECT state FROM attempt_lifecycle WHERE attempt_id = ?",
                (attempt_id,),
            ).fetchone()
        return row[0] if row is not None else None

    def settle_attempt_lifecycle(self, attempt_id: str, state: str) -> None:
        """Settle a dispatch marker to a terminal state (durable twin of
        :meth:`SpendLedger.settle_attempt_lifecycle`).

        Proven non-dispatch (pre-dispatch refusal, authoritative
        upstream non-execution) settles to ``confirmed_not_executed``
        so a later restart does NOT reconcile the marker to
        ``uncertain`` and quarantine a scope for money that provably
        never moved. Transition rules mirror
        :meth:`SpendLedger.settle_attempt_lifecycle` (monotonic toward
        conservatism: ``completed`` reopens only to ``uncertain``;
        ``confirmed_not_executed`` and ``uncertain`` never move here).
        """
        if state not in SpendLedger._TERMINAL_LIFECYCLE_STATES:
            raise ValueError(
                "unknown lifecycle state %r; expected one of: %s"
                % (state, sorted(
                    SpendLedger._TERMINAL_LIFECYCLE_STATES)))
        if not attempt_id:
            return
        with self._timed("settle_attempt_lifecycle"):
            self._ensure_open()
            assert self._conn is not None
            row = self._conn.execute(
                "SELECT state FROM attempt_lifecycle WHERE attempt_id = ?",
                (attempt_id,),
            ).fetchone()
            current = row[0] if row is not None else None
            if current in ("confirmed_not_executed", "uncertain"):
                return
            if current == "completed" and state != "uncertain":
                return
            self._set_lifecycle_locked(attempt_id, state)
            self._conn.commit()

    def outstanding_liabilities(
        self,
        *,
        states: tuple = ("uncertain",),
    ) -> List[Dict[str, Any]]:
        """Unsettled attempts in ``states`` with their retained estimates.

        Same contract as :meth:`SpendLedger.outstanding_liabilities`:
        post-recovery ``uncertain`` rows only, so live attempts whose
        in-memory hold is still open are never double-counted. Rows
        settled via :meth:`record` are ``completed`` and excluded.
        """
        if not states:
            return []
        with self._timed("outstanding_liabilities"):
            self._ensure_open()
            assert self._conn is not None
            placeholders = ", ".join("?" for _ in states)
            rows = self._conn.execute(
                "SELECT attempt_id, state, provider, account, model, "
                "estimate_usd, price_version, client_identity, "
                "logical_id, created_at, updated_at "
                "FROM attempt_lifecycle WHERE state IN "
                f"({placeholders}) ORDER BY attempt_id",
                tuple(states),
            ).fetchall()
        out = []
        for row in rows:
            (attempt_id, state, provider, account, model, estimate,
             price_version, client_identity, logical_id,
             created_at, updated_at) = row
            try:
                amount = Decimal(estimate) if estimate is not None else Decimal("0")
            except Exception:
                amount = Decimal("0")
                estimate = None
            unquantified = estimate is None
            stamp = created_at or updated_at
            try:
                at = _parse_stored_ts(stamp) if stamp else None
            except Exception:
                at = None
            out.append({
                "attempt_id": attempt_id,
                "state": state,
                "provider": provider,
                "account": account,
                "model": model,
                "estimate_usd": amount,
                "unquantified": unquantified,
                "price_version": price_version,
                "client_identity": client_identity,
                "logical_id": logical_id,
                "created_at": at,
            })
        return out

    def record(self, entry: SpendEntry) -> SpendEntry:
        """Append one priced entry. Returns the entry for chaining."""
        with self._timed("record"):
            self._ensure_open()
            assert self._conn is not None
            self._conn.execute(self._INSERT, self._params(entry))
            if entry.attempt_id:
                self._set_lifecycle_locked(entry.attempt_id, "completed")
            self._conn.commit()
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

        Attributed attempts dedupe on the UNIQUE ``attempt_id`` column
        (empty attempt_ids store as NULL and never collide). When the ID
        already exists, the stored row is compared against the incoming
        entry: equivalent content returns the stored entry; differing
        content raises :class:`IdempotencyConflictError` instead of
        silently returning a mismatched record. Nothing is overwritten.
        """
        if not entry.attempt_id:
            return self.record(entry)
        with self._timed("record_idempotent"):
            self._ensure_open()
            assert self._conn is not None
            existing_row = self._fetch_by_attempt_id(entry.attempt_id)
            if existing_row is not None:
                existing = _row_to_entry(existing_row)
                if _canonical_key(existing) == _canonical_key(entry):
                    return existing
                _audit_conflict(
                    self._audit_log, entry.attempt_id, existing, entry)
                raise IdempotencyConflictError(
                    entry.attempt_id, existing, entry)
            self._conn.execute(self._INSERT, self._params(entry))
            self._set_lifecycle_locked(entry.attempt_id, "completed")
            self._conn.commit()
            row = self._fetch_by_attempt_id(entry.attempt_id)
            assert row is not None
            return _row_to_entry(row)

    # -- reads --------------------------------------------------------------

    def entries(self, query: Optional[SpendQuery] = None) -> List[SpendEntry]:
        """Snapshot of matching entries (new list, caller-owned)."""
        query = query or SpendQuery()
        with self._timed("entries"):
            self._ensure_open()
            assert self._conn is not None
            rows = self._conn.execute(
                "SELECT %s FROM spend_entries ORDER BY id" % self._COLUMNS
            ).fetchall()
        out = []
        for row in rows:
            e = _row_to_entry(row)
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
        with self._timed("__len__"):
            self._ensure_open()
            assert self._conn is not None
            (count,) = self._conn.execute(
                "SELECT COUNT(*) FROM spend_entries"
            ).fetchone()
            return int(count)

    def close(self) -> None:
        """Close the database connection. Idempotent.

        Exclusive holders are reference counted: closing one shared
        same-process handle only releases the database when the last
        handle closes. The ownership row is deleted only when it still
        carries our claim token — a takeover row from a newer owner is
        never removed by a stale closer. A handle inherited across fork
        only detaches locally (marked closed, connection dropped) and
        never touches the database, the claim row, or the registry.
        """
        if (getattr(self, "_creator_pid", None) is not None
                and self._creator_pid != os.getpid()):
            self._conn = None
            self._closed = True
            return
        # Decide under the instance lock; registry removal happens
        # after releasing it (never nested reverse). Lock order is
        # registry-then-instance only.
        with self._timed("close"):
            if self._closed or self._conn is None:
                self._conn = None
                self._closed = True
                return
            if (self._exclusive_key is not None
                    and getattr(self, "_shared_refcount", 1) > 1):
                self._shared_refcount -= 1
                return
            conn = self._conn
            key = self._exclusive_key
            token = self._claim_token
            has_lock_table = (
                self._exclusive_path is not None
                and token is not None)
            self._conn = None
            self._exclusive_key = None
            self._claim_token = None
            self._closed = True
        if conn is not None:
            try:
                if has_lock_table:
                    try:
                        conn.execute(
                            "DELETE FROM gateway_process_lock "
                            "WHERE id = 1 AND claim = ?",
                            (token,),
                        )
                    except Exception:
                        pass
                try:
                    conn.commit()
                except Exception:
                    pass
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
        if key is not None:
            with _EXCLUSIVE_HOLDERS_LOCK:
                try:
                    ref = _EXCLUSIVE_HOLDERS.get(key)
                except Exception:
                    ref = None
                if ref is not None and ref() is self:
                    del _EXCLUSIVE_HOLDERS[key]

    def __enter__(self) -> "SqliteSpendLedger":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()
