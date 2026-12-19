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
    _row_to_entry, _reject_negative_cost,
)
from gateway.accounting.ledger_support import (
    _EXCLUSIVE_HOLDERS, _EXCLUSIVE_HOLDERS_LOCK,
)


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

    def durability_health(self) -> Dict[str, str]:
        """Report that this process-local ledger has no durable backing."""
        return {"state": "NOT_CONFIGURED", "evidence": "memory_ledger"}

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
        estimated_input_tokens: Optional[int] = None,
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
        if estimate_usd is not None and estimate_usd < 0:
            raise ValueError(
                "dispatch estimate must be non-negative, got %r"
                % (estimate_usd,))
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
                ("estimated_input_tokens", estimated_input_tokens),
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
        client_identity: Optional[str] = None,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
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
                if (client_identity is not None
                        and meta.get("client_identity") != client_identity):
                    continue
                created_at = meta.get("created_at")
                if isinstance(created_at, datetime):
                    stamp = created_at
                    if stamp.tzinfo is None:
                        stamp = stamp.replace(tzinfo=timezone.utc)
                    if start is not None and stamp < start:
                        continue
                    if end is not None and stamp >= end:
                        continue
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
                    "estimated_input_tokens": meta.get(
                        "estimated_input_tokens"),
                    "created_at": meta.get("created_at"),
                })
        return out

    def input_token_usage(
        self, client_identity: str, *, start: datetime, end: datetime
    ) -> tuple[int, bool]:
        """Return this client's daily input usage and whether any is unknown.

        Completed attempts use their observed input count, conservatively
        raised to the dispatch estimate. Uncertain attempts retain that
        estimate. Live dispatched attempts are excluded here because their
        reservation is held in AccountingService; startup recovery changes
        abandoned dispatches to uncertain before serving.
        """
        query = SpendQuery(client_identity=client_identity)
        amounts: Dict[str, int] = {}
        unknown_ids = set()
        unknown_legacy = False
        entries = self.entries(query)
        with self._lock:
            lifecycle_meta = {
                entry.attempt_id: dict(self._lifecycle_meta.get(
                    entry.attempt_id, {}))
                for entry in entries if entry.attempt_id
            }
        for entry in entries:
            stamp = lifecycle_meta.get(entry.attempt_id, {}).get(
                "created_at", entry.recorded_at)
            if not isinstance(stamp, datetime):
                stamp = entry.recorded_at
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            if stamp < start or stamp >= end:
                continue
            token = getattr(entry.observation, "input_tokens", None)
            value = int(token.value) if token is not None else None
            if entry.attempt_id:
                amounts[entry.attempt_id] = max(
                    amounts.get(entry.attempt_id, 0), value or 0)
                if value is None:
                    unknown_ids.add(entry.attempt_id)
            elif value is None:
                unknown_legacy = True
            else:
                amounts["entry:" + str(id(entry))] = value
        liabilities = self.outstanding_liabilities(
            states=(self._COMPLETED, self._UNCERTAIN),
            client_identity=client_identity, start=start, end=end)
        for item in liabilities:
            if item.get("client_identity") != client_identity:
                continue
            stamp = item.get("created_at")
            if not isinstance(stamp, datetime):
                if str(item.get("attempt_id") or "") not in amounts:
                    unknown_legacy = True
                continue
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            if stamp < start or stamp >= end:
                continue
            attempt_id = str(item.get("attempt_id") or "")
            estimate = item.get("estimated_input_tokens")
            if estimate is None:
                if attempt_id not in amounts:
                    unknown_ids.add(attempt_id)
            else:
                unknown_ids.discard(attempt_id)
                amounts[attempt_id] = max(
                    amounts.get(attempt_id, 0), int(estimate))
        return sum(amounts.values()), bool(unknown_ids or unknown_legacy)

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
        """Append one priced entry, idempotent on ``attempt_id``.

        A repeated ``attempt_id`` with equivalent content returns the
        stored entry; differing content raises
        :class:`IdempotencyConflictError`. This matches the durable
        ledger, so a retried write can never double-charge in one
        backend and fail in the other.
        """
        return self.record_idempotent(entry)

    def record_observation(
        self,
        observation,  # UsageObservation
        cost: Optional[Decimal],
        price_version: str,
        logical_id: str = "",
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
            logical_id=logical_id or "",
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
        _reject_negative_cost(entry)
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
                if entry.logical_id:
                    meta = self._lifecycle_meta.setdefault(
                        entry.attempt_id, {})
                    if not meta.get("logical_id"):
                        meta["logical_id"] = entry.logical_id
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
            if query.is_batch is not None:
                is_entry_batch = bool(e.route_id == "batch" or (e.attempt_id and e.attempt_id.startswith("batch-")))
                if query.is_batch != is_entry_batch:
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

    def sum_opencode_allowance(
        self, query: Optional[SpendQuery] = None, *,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
    ) -> Decimal:
        """Sum reported OpenCode Go allowance separately from cash spend."""
        total = Decimal("0")
        for entry in self.entries(query):
            if entry.provider != "opencode_go":
                continue
            amount = getattr(entry.observation, "opencode_allowance_usd", None)
            if amount is None:
                continue
            stamp = entry.recorded_at
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            if start is not None and stamp < start:
                continue
            if end is not None and stamp >= end:
                continue
            total += amount
        return total

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)


















from gateway.accounting.sqlite_ledger import SqliteSpendLedger
