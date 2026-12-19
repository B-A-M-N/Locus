"""Typed budget decisions, holds, liabilities, and UTC time windows."""
from __future__ import annotations

import calendar
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Optional, Tuple


class BudgetPeriod(str, Enum):
    DAILY = "daily"
    MONTHLY = "monthly"


class BudgetScope(str, Enum):
    CLIENT = "client"
    PROVIDER = "provider"
    ACCOUNT = "account"
    GLOBAL = "global"
    BATCH = "batch"


@dataclass(frozen=True)
class BudgetDecision:
    """Explicit ALLOW/DENY with full accounting context."""

    allowed: bool
    scope: BudgetScope
    period: BudgetPeriod
    limit: Decimal
    spend_so_far: Decimal
    projected_spend: Decimal
    client_identity: Optional[str] = None
    provider: Optional[str] = None
    reason: str = ""
    diagnostic_reason: str = ""

    def __post_init__(self) -> None:
        if self.allowed and not self.reason:
            object.__setattr__(self, "reason", "allow")
        if not self.allowed and not self.reason:
            object.__setattr__(
                self,
                "reason",
                f"{self.scope.value} {self.period.value} limit "
                f"{self.limit} exceeded (spend {self.spend_so_far})",
            )
        if not self.allowed and not self.diagnostic_reason:
            object.__setattr__(self, "diagnostic_reason", "spend_limit_exceeded")


class BudgetExceededError(Exception):
    """Raised by :meth:`BudgetGuard.reserve` when a reservation would breach a limit.

    Carries the would-be denial as :attr:`decision` (a :class:`BudgetDecision`
    with ``allowed`` False). ``check()`` itself never raises this; it returns
    the decision instead.
    """

    def __init__(self, decision: BudgetDecision) -> None:
        super().__init__(f"budget exceeded: {decision.reason}")
        self.decision = decision
        self.diagnostic_reason = getattr(decision, "diagnostic_reason", "") or "spend_limit_exceeded"


class AccountingDegradedError(BudgetExceededError):
    """New billable dispatches are refused: accounting is degraded.

    Raised by spend-authorization gates (preflight/reserve) after a
    settlement persistence failure left an uncertain liability without
    a confirmed durable record. Subclasses
    :class:`BudgetExceededError` so existing denial handling
    (gateway 429, no upstream contact) applies; the decision reason
    names the failed phase and scope. Recording actuals stays
    available -- only new exposure is blocked -- until
    :meth:`AccountingService.recover` finishes the interrupted
    settlements.
    """


@dataclass(frozen=True)
class BudgetHold:
    """A recorded budget reservation.

    Frozen value (equality is by reservation content, not hold state).
    The hold remains outstanding — and counted by :meth:`BudgetGuard.check`
    for any queried window overlapping the hold's period window — until
    :meth:`release` is called. Supports idempotent release and use as a
    context manager (exiting the block releases the hold).
    """

    reservation_id: str
    amount: Decimal
    client_identity: Optional[str] = None
    provider: Optional[str] = None
    account: Optional[str] = None
    at: Optional[datetime] = None
    is_batch: bool = False
    _guard: Optional["BudgetGuard"] = field(
        default=None, compare=False, repr=False
    )
    _released: bool = field(default=False, compare=False, repr=False)

    @property
    def released(self) -> bool:
        """True once :meth:`release` has run."""
        return self._released

    def window_for(self, period: BudgetPeriod) -> Tuple[datetime, datetime]:
        """The hold's period window for ``period`` (derived from ``at``)."""
        if self.at is None:
            now = datetime.now(timezone.utc)
        else:
            now = self.at
        return period_bounds(period, now)

    def release(self) -> None:
        """Release the hold. Idempotent: later calls are no-ops."""
        if self._released:
            return
        guard = self._guard
        if guard is not None:
            guard._release_hold(self)
        object.__setattr__(self, "_released", True)

    def __enter__(self) -> "BudgetHold":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.release()
        return False


def _as_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def period_bounds(
    period: BudgetPeriod, at: datetime
) -> Tuple[datetime, datetime]:
    """UTC [start, end) window containing ``at``.

    DAILY: UTC calendar day. MONTHLY: UTC calendar month (correct across
    month boundaries and leap years).
    """
    at = _as_utc(at)
    if period is BudgetPeriod.DAILY:
        start = at.replace(hour=0, minute=0, second=0, microsecond=0)
        return start, start + timedelta(days=1)
    first_of_month = at.replace(
        day=1, hour=0, minute=0, second=0, microsecond=0
    )
    month = at.month
    year = at.year
    days = calendar.monthrange(year, month)[1]
    return first_of_month, first_of_month + timedelta(days=days)


def next_period_start(period: BudgetPeriod, at: datetime) -> datetime:
    """Start of the NEXT period (crosses month boundaries correctly)."""
    _, end = period_bounds(period, at)
    return end


@dataclass(frozen=True)
class _Limit:
    scope: BudgetScope
    period: BudgetPeriod
    limit: Decimal
    client_identity: Optional[str] = None
    provider: Optional[str] = None
    account: Optional[str] = None
    is_batch: bool = False


@dataclass(frozen=True)
class UncertainLiability:
    """Conservatively retained spend for an uncertain attempt.

    Frozen value. When an attempt may have executed with unknown cost,
    its estimate stays counted against capacity (like an outstanding
    hold that never auto-releases) until an operator reconciles it via
    :meth:`BudgetGuard.resolve_liability`. Scope attribution mirrors
    :class:`BudgetHold` so the same limit-matching applies.
    """

    reservation_id: str
    attempt_id: str
    client_identity: Optional[str] = None
    provider: Optional[str] = None
    account: Optional[str] = None
    amount: Decimal = Decimal("0")
    at: Optional[datetime] = None
    note: str = ""
    is_batch: bool = False


