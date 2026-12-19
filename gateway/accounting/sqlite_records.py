from __future__ import annotations

from gateway.accounting.ledger_support import *
from gateway.accounting.ledger_support import (
    _EXCLUSIVE_HOLDERS, _EXCLUSIVE_HOLDERS_LOCK, _row_to_entry, _canonical_key,
    _audit_conflict, _reject_negative_cost,
)

class SqliteRecordsMixin:
    def record(self, entry: SpendEntry) -> SpendEntry:
        """Append one priced entry, idempotent on ``attempt_id``.

        Matches :class:`SpendLedger.record`: a repeated ``attempt_id``
        with equivalent content returns the stored entry instead of
        double-charging, and differing content raises
        :class:`IdempotencyConflictError` instead of leaking a raw
        ``UNIQUE`` failure. Entries without an attempt id append.
        """
        if entry.attempt_id:
            return self.record_idempotent(entry)
        _reject_negative_cost(entry)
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

        Attributed attempts dedupe on the UNIQUE ``attempt_id`` column
        (empty attempt_ids store as NULL and never collide). When the ID
        already exists, the stored row is compared against the incoming
        entry: equivalent content returns the stored entry; differing
        content raises :class:`IdempotencyConflictError` instead of
        silently returning a mismatched record. Nothing is overwritten.
        """
        if not entry.attempt_id:
            return self.record(entry)
        _reject_negative_cost(entry)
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
            self._attribute_lifecycle_locked(
                entry.attempt_id, entry.logical_id)
            self._conn.commit()
            row = self._fetch_by_attempt_id(entry.attempt_id)
            assert row is not None
            return _row_to_entry(row)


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
        with self._timed("__len__"):
            self._ensure_open()
            assert self._conn is not None
            (count,) = self._conn.execute(
                "SELECT COUNT(*) FROM spend_entries"
            ).fetchone()
            return int(count)


