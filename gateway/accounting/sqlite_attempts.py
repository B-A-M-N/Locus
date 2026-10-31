from __future__ import annotations

from gateway.accounting.ledger_support import *
from gateway.accounting.ledger_support import (
    _EXCLUSIVE_HOLDERS, _EXCLUSIVE_HOLDERS_LOCK, _store_ts, _parse_stored_ts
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


