"""Spend-budget guard facade and shared live reservation state."""
from __future__ import annotations

import threading
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

from gateway.accounting.ledger import SpendLedger
from gateway.accounting.budget_types import (
    AccountingDegradedError, BudgetDecision, BudgetExceededError, BudgetHold,
    BudgetPeriod, BudgetScope, UncertainLiability, _Limit, _as_utc,
    next_period_start, period_bounds,
)
from gateway.accounting.budget_queries import BudgetQueriesMixin
from gateway.accounting.budget_exposure import BudgetExposureMixin
from gateway.accounting.budget_check import BudgetCheckMixin
from gateway.accounting.budget_reservations import BudgetReservationsMixin

__all__ = [
    "BudgetPeriod", "BudgetScope", "BudgetDecision", "BudgetExceededError",
    "AccountingDegradedError", "BudgetGuard", "BudgetHold",
]

class BudgetGuard(
    BudgetQueriesMixin, BudgetExposureMixin, BudgetCheckMixin,
    BudgetReservationsMixin,
):
    """Checks budget policy and owns shared holds/liability state."""

    def __init__(
        self,
        ledger: SpendLedger,
        limits: Tuple[_Limit, ...] = (),
        *,
        now=None,
        deny_unquantified: bool = False,
    ) -> None:
        if not limits:
            raise ValueError("at least one limit is required")
        for lim in limits:
            if lim.limit < Decimal("0"):
                raise ValueError("limits must be non-negative")
        self._ledger = ledger
        self._limits = tuple(limits)
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._lock = threading.RLock()
        self._holds: List[BudgetHold] = []
        self._liabilities: List[UncertainLiability] = []
        self._degraded: List[Dict[str, Any]] = []
        # Fail-closed recovery posture: when True, any applicable
        # retained liability with NO valid estimated amount denies new
        # reservations on that scope until an operator reconciles it.
        # An unquantified uncertain attempt must never silently
        # contribute zero liability in enforced operation.
        self._deny_unquantified = bool(deny_unquantified)

    def add_limit(self, limit: _Limit) -> "BudgetGuard":
        """Return a new guard with one extra limit (immutable update).

        The new guard shares the ledger, clock, lock, outstanding-hold
        list, and uncertain-liability list with this guard, so
        reservations and retained liabilities remain visible across
        derived guards.
        """
        new = BudgetGuard(
            self._ledger, self._limits + (limit,), now=self._now
        )
        new._lock = self._lock
        new._holds = self._holds
        new._liabilities = self._liabilities
        new._degraded = self._degraded
        return new

    def with_policy(
        self,
        limits: Tuple[_Limit, ...],
        *,
        deny_unquantified: Optional[bool] = None,
    ) -> "BudgetGuard":
        """Return a new guard with replaced limits sharing live state.

        Policy-reload path: the rebuilt guard adopts new monetary
        limits on the SAME ledger while aliasing this guard's lock,
        outstanding-hold list, and uncertain-liability list. No hold
        is repointed, moved, or cleared: in-flight reservations stay
        exactly where they are, releases via either guard free the
        same shared capacity, and discarding the derived guard (a
        rejected reload candidate) changes nothing observable. This
        replaces the old transfer-at-preparation discipline, which
        mutated the active guard before the candidate was published.
        """
        new = BudgetGuard(
            self._ledger,
            tuple(limits),
            now=self._now,
            deny_unquantified=(
                self._deny_unquantified
                if deny_unquantified is None
                else deny_unquantified
            ),
        )
        new._lock = self._lock
        new._holds = self._holds
        new._liabilities = self._liabilities
        new._degraded = self._degraded
        return new

    def transfer_reservations_to(self, new: "BudgetGuard") -> None:
        """Move outstanding reservations into a rebuilt guard.

        Policy-reload path: the new guard (on the SAME ledger, usually
        with new limits/prices) adopts every unreleased hold and every
        retained liability, and live holds are repointed at it so their
        later ``release()`` frees the new guard's capacity instead of a
        dead list. The old guard keeps nothing outstanding afterwards.
        Raises :class:`ValueError` when the ledgers differ -- holds are
        ledger-bound and must never cross stores.
        """
        if new._ledger is not self._ledger:
            raise ValueError(
                "cannot transfer reservations across ledgers")
        with self._lock:
            live = [h for h in self._holds if not h.released]
            for hold in live:
                object.__setattr__(hold, "_guard", new)
            new._holds.extend(live)
            new._liabilities.extend(self._liabilities)
            new._degraded.extend(self._degraded)
            del self._holds[:]
            del self._liabilities[:]
            del self._degraded[:]
            new._lock = self._lock

    @property
    def degraded(self) -> bool:
        """Whether accounting correctness is currently unconfirmed."""
        with self._lock:
            return bool(self._degraded)

    def mark_degraded(self, info: Dict[str, Any]) -> None:
        """Mark budget guard degraded due to settlement persistence failure."""
        with self._lock:
            self._degraded.append(dict(info))

    def clear_degraded(self) -> None:
        """Clear degraded status."""
        with self._lock:
            del self._degraded[:]

    def retain_liability(
        self,
        *,
        reservation_id: str,
        attempt_id: str,
        client_identity: Optional[str],
        provider: Optional[str],
        account: Optional[str],
        amount: Decimal,
        is_batch: Optional[bool] = None,
        note: str = "",
        at: Optional[datetime] = None,
    ) -> UncertainLiability:
        """Retain a conservative spend liability for an uncertain attempt.

        Called when an attempt may have executed but its actual cost is
        unknown (dispatch succeeded, response lost). The estimate stays
        counted against capacity until an operator reconciles it via
        :meth:`resolve_liability`. Deduplicated by ``reservation_id``:
        repeated settlement of the same reservation retains once.
        """
        amount = Decimal(amount)
        if not amount.is_finite() or amount < Decimal("0"):
            raise ValueError(
                "liability amount must be finite and non-negative, "
                "got %r" % (amount,))
        if is_batch is None:
            is_batch = bool(attempt_id and attempt_id.startswith("batch-"))
        liability = UncertainLiability(
            reservation_id=reservation_id,
            attempt_id=attempt_id,
            client_identity=client_identity,
            provider=provider,
            account=account,
            is_batch=is_batch,
            amount=amount,
            at=_as_utc(at) if at is not None else _as_utc(self._now()),
            note=note,
        )
        with self._lock:
            for existing in self._liabilities:
                if (existing.reservation_id == reservation_id
                        and existing.attempt_id == attempt_id):
                    return existing
            self._liabilities.append(liability)
        return liability

    def outstanding_liabilities(self, *, limit: int = 64) -> List[Dict[str, Any]]:
        """The retained uncertain liabilities, bounded and content-free.

        Each item carries the reservation and attempt ids, the scope
        identities, the retained amount and when it was retained. This is
        the guard's own read-only projection of its own state, so the
        operator surfaces report what the enforcement owner holds -- they
        do not re-derive it from a private list.
        """
        with self._lock:
            items = list(self._liabilities)
        out: List[Dict[str, Any]] = []
        for item in items[:max(0, int(limit))]:
            out.append({
                "reservation_id": item.reservation_id,
                "attempt_id": item.attempt_id,
                "client_identity": item.client_identity,
                "provider": item.provider,
                "account": item.account,
                "is_batch": bool(item.is_batch),
                "amount": str(item.amount),
                "at": item.at.isoformat() if item.at is not None else "",
                "note": str(item.note or "")[:120],
            })
        return out

    def resolve_liability(self, attempt_id: str) -> int:
        """Drop retained liabilities for an attempt (operator reconcile).

        Returns the number removed. Reconciling to a known actual cost
        is the caller's job (record it via the ledger); this only frees
        the conservative hold so capacity reflects the reconciled books.
        """
        with self._lock:
            before = len(self._liabilities)
            self._liabilities[:] = [
                item for item in self._liabilities
                if item.attempt_id != attempt_id
            ]
            return before - len(self._liabilities)

    @staticmethod
    def client_daily(ledger: SpendLedger, client_identity: str, limit: Decimal, **kw) -> "BudgetGuard":
        return BudgetGuard(ledger, (
            _Limit(BudgetScope.CLIENT, BudgetPeriod.DAILY, limit, client_identity=client_identity),
        ), **kw)

    @staticmethod
    def client_monthly(ledger: SpendLedger, client_identity: str, limit: Decimal, **kw) -> "BudgetGuard":
        return BudgetGuard(ledger, (
            _Limit(BudgetScope.CLIENT, BudgetPeriod.MONTHLY, limit, client_identity=client_identity),
        ), **kw)

    @staticmethod
    def unbounded_global(ledger: SpendLedger, **kw) -> "BudgetGuard":
        """Guard that records holds without enforcing any ceiling.

        Disabled-enforcement mode: every request reserves against an
        infinite global limit (always ALLOW), so attempts are still
        accounted in the ledger while no budget can deny dispatch.
        """
        return BudgetGuard(ledger, (
            _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, Decimal("Infinity")),
        ), **kw)
