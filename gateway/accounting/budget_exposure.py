"""Outstanding reservations and uncertain-spend exposure accounting."""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from gateway.accounting.budget_types import BudgetHold, _Limit, period_bounds

class BudgetExposureMixin:
    def _outstanding_for(
        self,
        limit: _Limit,
        start: datetime,
        end: datetime,
    ) -> Decimal:
        """Sum of outstanding holds AND retained uncertain liabilities
        applying to ``limit`` whose period window overlaps ``[start, end)``.
        Caller must hold ``self._lock``. This is the single capacity
        function used by both :meth:`check` and :meth:`reserve`; money
        that may already be spent (liabilities) constrains new
        reservations exactly like unreleased holds.

        An entry applies exactly when it would be counted by the limit's
        own ledger query (every filter the query sets must match the
        entry's identities), mirroring :meth:`_query_for` so capacity
        accounting stays consistent with ledger accounting.
        """
        query = self._query_for(limit)
        total = Decimal("0")
        # P0-03: one exposure, counted once. A retained in-memory
        # liability and its durable uncertain marker row describe the
        # SAME exposure (the marker is the crash-backup of the hold
        # the settle path just retained). Counting both would double
        # the fence. Shadowed rows are skipped below.
        shadowed_attempts = set()
        for liability in self._liabilities:
            attempt = getattr(liability, "attempt_id", None)
            if attempt:
                shadowed_attempts.add(attempt)
        for hold in self._holds:
            if hold.released:
                continue
            if query.is_batch is not None:
                is_hold_batch = bool(getattr(hold, "is_batch", False) or str(getattr(hold, "reservation_id", "")).startswith("res-batch") or str(getattr(hold, "attempt_id", "")).startswith("batch-"))
                if query.is_batch != is_hold_batch:
                    continue
            if (
                query.client_identity is not None
                and hold.client_identity != query.client_identity
            ):
                continue
            if (
                query.provider is not None
                and hold.provider != query.provider
            ):
                continue
            if (
                query.account is not None
                and hold.account != query.account
            ):
                continue
            hold_start, hold_end = period_bounds(limit.period, hold.at)
            if hold_start < end and start < hold_end:
                total += hold.amount
        for liability in self._liabilities:
            if query.is_batch is not None:
                is_liab_batch = bool(getattr(liability, "is_batch", False) or str(getattr(liability, "attempt_id", "")).startswith("batch-"))
                if query.is_batch != is_liab_batch:
                    continue
            if (
                query.client_identity is not None
                and liability.client_identity != query.client_identity
            ):
                continue
            if (
                query.provider is not None
                and liability.provider != query.provider
            ):
                continue
            if (
                query.account is not None
                and liability.account != query.account
            ):
                continue
            liab_start, liab_end = period_bounds(limit.period, liability.at)
            if liab_start < end and start < liab_end:
                total += liability.amount
        # Durable post-recovery liabilities: dispatched-but-unsettled
        # attempts the ledger flipped to UNCERTAIN at startup. In-memory
        # holds/liabilities are gone after a restart, so these rows are
        # the only record that the spend may already have happened.
        # Live ``dispatched`` rows are deliberately excluded -- their
        # in-memory hold is still open and counting both would
        # double-reserve (see the ledger contract). Likewise an
        # ``uncertain`` row shadowed by a live in-memory liability for
        # the same attempt is skipped -- same exposure, one count.
        outstanding = getattr(
            self._ledger, "outstanding_liabilities", None
        )
        if callable(outstanding):
            for row in outstanding():
                if row.get("attempt_id") in shadowed_attempts:
                    # The in-memory liability above already counts
                    # this exposure; the row is its crash-backup.
                    continue
                if query.is_batch is not None:
                    is_row_batch = bool(str(row.get("attempt_id") or "").startswith("batch-") or row.get("is_batch"))
                    if query.is_batch != is_row_batch:
                        continue
                if (
                    query.client_identity is not None
                    and row.get("client_identity")
                    != query.client_identity
                ):
                    continue
                if (
                    query.provider is not None
                    and row.get("provider") != query.provider
                ):
                    continue
                if (
                    query.account is not None
                    and row.get("account") != query.account
                ):
                    continue
                created = row.get("created_at")
                if created is None:
                    # Unknown dispatch time: count conservatively in
                    # every window until an operator reconciles it.
                    total += row.get("estimate_usd", Decimal("0"))
                    continue
                row_start, row_end = period_bounds(
                    limit.period, created
                )
                if row_start < end and start < row_end:
                    total += row.get("estimate_usd", Decimal("0"))
        return total

    def _has_unquantified(
        self,
        limit: _Limit,
        start: datetime,
        end: datetime,
    ) -> bool:
        """Whether an applicable durable liability lacks a valid amount.

        Same scope matching and period overlap as :meth:`_outstanding_for`,
        but reports the fail-closed recovery signal: an uncertain attempt
        whose dispatch marker carried no usable estimate. Caller must
        hold ``self._lock``.
        """
        query = self._query_for(limit)
        outstanding = getattr(
            self._ledger, "outstanding_liabilities", None
        )
        if not callable(outstanding):
            return False
        for row in outstanding():
            if not row.get("unquantified"):
                continue
            if query.is_batch is not None:
                is_row_batch = bool(str(row.get("attempt_id") or "").startswith("batch-") or row.get("is_batch"))
                if query.is_batch != is_row_batch:
                    continue
            if (
                query.client_identity is not None
                and row.get("client_identity")
                != query.client_identity
            ):
                continue
            if (
                query.provider is not None
                and row.get("provider") != query.provider
            ):
                continue
            if (
                query.account is not None
                and row.get("account") != query.account
            ):
                continue
            created = row.get("created_at")
            if created is None:
                return True
            row_start, row_end = period_bounds(limit.period, created)
            if row_start < end and start < row_end:
                return True
        return False

    def _release_hold(self, hold: BudgetHold) -> None:
        """Remove ``hold`` from the outstanding list (idempotent).

        Mutates the shared list in place: guards derived via
        :meth:`add_limit` alias the same list object, and rebinding
        ``self._holds`` here would leave those derived guards holding a
        stale list that still contains the released reservation.
        """
        with self._lock:
            self._holds[:] = [
                h
                for h in self._holds
                if h.reservation_id != hold.reservation_id
            ]

