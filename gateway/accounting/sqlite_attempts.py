from __future__ import annotations

from gateway.accounting.ledger_support import *
from gateway.accounting.ledger_support import (
    _EXCLUSIVE_HOLDERS, _EXCLUSIVE_HOLDERS_LOCK, _store_ts, _parse_stored_ts,
    _row_to_entry,
)

class SqliteAttemptsMixin:
    _TERMINAL_LIFECYCLE_STATES = frozenset({
        "completed", "confirmed_not_executed", "uncertain",
    })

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
            entry.logical_id if entry.logical_id else None,
        )


    def _fetch_by_attempt_id(self, attempt_id: str):
        assert self._conn is not None
        return self._conn.execute(
            "SELECT %s FROM spend_entries WHERE attempt_id = ?" % self._COLUMNS,
            (attempt_id,),
        ).fetchone()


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

    def _attribute_lifecycle_locked(
        self, attempt_id: str, logical_id: str
    ) -> None:
        """Fill a lifecycle row's logical id when still unset.

        Called when a spend entry lands: a record following its dispatch
        marker keeps the marker's attribution, while a record with no
        prior marker (or a marker written without one) gains it here.
        Fill-only: never overwrites an existing value and never changes
        lifecycle state.
        """
        assert self._conn is not None
        if not attempt_id or not logical_id:
            return
        self._conn.execute(
            "UPDATE attempt_lifecycle SET logical_id = ? "
            "WHERE attempt_id = ? AND logical_id IS NULL",
            (logical_id, attempt_id),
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
        estimated_input_tokens: Optional[int] = None,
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
        if estimate_usd is not None and estimate_usd < 0:
            raise ValueError(
                "dispatch estimate must be non-negative, got %r"
                % (estimate_usd,))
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
                "logical_id, estimated_input_tokens, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (attempt_id, "dispatched", now, provider, account,
                 model, estimate, price_version, client_identity,
                 logical_id, estimated_input_tokens, now),
            )
            for column, value in (
                ("provider", provider),
                ("account", account),
                ("model", model),
                ("estimate_usd", estimate),
                ("price_version", price_version),
                ("client_identity", client_identity),
                ("logical_id", logical_id),
                ("estimated_input_tokens", estimated_input_tokens),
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
        if state not in self._TERMINAL_LIFECYCLE_STATES:
            raise ValueError(
                "unknown lifecycle state %r; expected one of: %s"
                % (state, sorted(
                    self._TERMINAL_LIFECYCLE_STATES)))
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
        client_identity: Optional[str] = None,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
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
            where = [f"state IN ({placeholders})"]
            params: List[Any] = list(states)
            if client_identity is not None:
                where.append("client_identity = ?")
                params.append(client_identity)
            if start is not None:
                where.append("(created_at IS NULL OR created_at >= ?)")
                params.append(_store_ts(start))
            if end is not None:
                where.append("(created_at IS NULL OR created_at < ?)")
                params.append(_store_ts(end))
            rows = self._conn.execute(
                "SELECT attempt_id, state, provider, account, model, "
                "estimate_usd, price_version, client_identity, "
                "logical_id, estimated_input_tokens, created_at, updated_at "
                "FROM attempt_lifecycle WHERE "
                + " AND ".join(where) + " ORDER BY attempt_id",
                tuple(params),
            ).fetchall()
        out = []
        for row in rows:
            (attempt_id, state, provider, account, model, estimate,
             price_version, client_identity, logical_id,
             estimated_input_tokens,
             created_at, updated_at) = row
            try:
                amount = Decimal(estimate) if estimate is not None else Decimal("0")
            except Exception:
                amount = Decimal("0")
                estimate = None
            unquantified = estimate is None
            try:
                estimated_input_tokens = (
                    None if estimated_input_tokens is None
                    else int(estimated_input_tokens))
            except (TypeError, ValueError, OverflowError):
                estimated_input_tokens = None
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
                "estimated_input_tokens": estimated_input_tokens,
                "created_at": at,
            })
        return out


    def input_token_usage(
        self, client_identity: str, *, start: datetime, end: datetime
    ) -> tuple[int, bool]:
        """Return persisted daily input usage and whether any is unknown."""
        amounts: Dict[str, int] = {}
        unknown_ids = set()
        unknown_legacy = False
        with self._timed("input_token_usage"):
            self._ensure_open()
            assert self._conn is not None
            columns = ", ".join(
                "spend_entries." + name.strip()
                for name in self._COLUMNS.split(","))
            select = (
                "SELECT %s, attempt_lifecycle.created_at "
                "FROM spend_entries LEFT JOIN attempt_lifecycle "
                "ON attempt_lifecycle.attempt_id = spend_entries.attempt_id "
            ) % columns
            window = (_store_ts(start), _store_ts(end))
            rows = self._conn.execute(
                select + "WHERE spend_entries.client_identity = ? AND "
                "spend_entries.recorded_at >= ? AND "
                "spend_entries.recorded_at < ? ORDER BY spend_entries.id",
                (client_identity, *window),
            ).fetchall()
            # An attempt is charged to its dispatch day even if completion
            # crosses UTC midnight. Fetch just rows dispatched in this day
            # too; the attempt-id map below deduplicates rows present in both
            # windows. Both lookups are supported by the per-client indexes.
            dispatch_rows = self._conn.execute(
                select + "WHERE spend_entries.client_identity = ? AND "
                "attempt_lifecycle.created_at >= ? AND "
                "attempt_lifecycle.created_at < ? ORDER BY spend_entries.id",
                (client_identity, *window),
            ).fetchall()
        combined = {}
        for raw_row in (*rows, *dispatch_rows):
            attempt_id = raw_row[0]
            key = ("attempt", attempt_id) if attempt_id else (
                "row", raw_row)
            combined[key] = raw_row
        for raw_row in combined.values():
            entry = _row_to_entry(raw_row[:-1])
            created_at = raw_row[-1]
            stamp = (
                _parse_stored_ts(created_at)
                if created_at else entry.recorded_at)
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
        for item in self.outstanding_liabilities(
                states=("completed", "uncertain"),
                client_identity=client_identity, start=start, end=end):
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


