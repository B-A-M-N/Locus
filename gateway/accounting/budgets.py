"""Spend budgets: daily/monthly limits, per-client and global.

Period rules (documented, UTC everywhere):

- All period arithmetic uses timezone-aware UTC datetimes. Observations whose
  timestamps are naive are interpreted as UTC (never local time).
- DAILY period: ``[start_of_day, next_start_of_day)`` in UTC, i.e. 00:00:00
  UTC to 00:00:00 UTC next day.
- MONTHLY period: ``[start_of_month, next_start_of_month)`` in UTC. A month
  boundary (Jan 31 -> Feb 1) is simply the calendar boundary in UTC; lengths
  differing between months never leak into the window arithmetic because both
  endpoints are computed from the calendar.

Decisions are typed (:class:`BudgetDecision`), never exceptions raised out of
arithmetic: ``decision.allowed`` is False with ``limit``, ``spend_so_far``,
``projected_spend``, ``period`` and ``scope`` filled in.
"""
from __future__ import annotations

import calendar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Optional, Tuple

from gateway.accounting.ledger import SpendLedger, SpendQuery

__all__ = [
    "BudgetPeriod",
    "BudgetScope",
    "BudgetDecision",
    "BudgetGuard",
]


class BudgetPeriod(str, Enum):
    DAILY = "daily"
    MONTHLY = "monthly"


class BudgetScope(str, Enum):
    CLIENT = "client"
    PROVIDER = "provider"
    ACCOUNT = "account"
    GLOBAL = "global"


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


class BudgetGuard:
    """Decides ALLOW/DENY against per-client and global/provider/account
    daily/monthly spend limits, reading spend from a :class:`SpendLedger`.

    ``check`` and ``check_preflight`` return a :class:`BudgetDecision`; they
    never raise for an over-budget condition.
    """

    def __init__(
        self,
        ledger: SpendLedger,
        limits: Tuple[_Limit, ...] = (),
        *,
        now=None,
    ) -> None:
        if not limits:
            raise ValueError("at least one limit is required")
        for lim in limits:
            if lim.limit < Decimal("0"):
                raise ValueError("limits must be non-negative")
        self._ledger = ledger
        self._limits = tuple(limits)
        self._now = now or (lambda: datetime.now(timezone.utc))

    def add_limit(self, limit: _Limit) -> "BudgetGuard":
        """Return a new guard with one extra limit (immutable update)."""
        return BudgetGuard(
            self._ledger, self._limits + (limit,), now=self._now
        )

    # -- construction helpers ------------------------------------------------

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

    # -- checking ------------------------------------------------------------

    def _limits_for(
        self,
        client_identity: Optional[str],
        provider: Optional[str],
        account: Optional[str],
    ) -> Tuple[_Limit, ...]:
        """Applicable limits: every global/account/provider limit that matches
        the request's scope attributes, plus the client's own limits."""
        applicable = []
        for lim in self._limits:
            if lim.scope is BudgetScope.GLOBAL:
                applicable.append(lim)
            elif lim.scope is BudgetScope.ACCOUNT and lim.account == account:
                applicable.append(lim)
            elif lim.scope is BudgetScope.PROVIDER and lim.provider == provider:
                applicable.append(lim)
            elif (
                lim.scope is BudgetScope.CLIENT
                and lim.client_identity == client_identity
            ):
                applicable.append(lim)
        return tuple(applicable)

    def check(
        self,
        *,
        client_identity: Optional[str] = None,
        provider: Optional[str] = None,
        account: Optional[str] = None,
        route_id: Optional[str] = None,
        projected_cost: Decimal = Decimal("0"),
        at: Optional[datetime] = None,
    ) -> BudgetDecision:
        """Evaluate every applicable limit; DENY on the first breach."""
        at_dt = _as_utc(at) if at is not None else _as_utc(self._now())
        best_allow: Optional[BudgetDecision] = None
        for lim in self._limits_for(client_identity, provider, account):
            query = SpendQuery(
                client_identity=(
                    lim.client_identity if lim.scope is BudgetScope.CLIENT else None
                ),
                provider=(
                    lim.provider if lim.scope in (BudgetScope.PROVIDER, BudgetScope.ACCOUNT) else None
                ),
                account=lim.account if lim.scope is BudgetScope.ACCOUNT else None,
                route_id=route_id,
            )
            start, end = period_bounds(lim.period, at_dt)
            spend = self._ledger.sum_spend(query, start=start, end=end)
            projected = spend + Decimal(projected_cost)
            allowed = projected <= lim.limit
            decision = BudgetDecision(
                allowed=allowed,
                scope=lim.scope,
                period=lim.period,
                limit=lim.limit,
                spend_so_far=spend,
                projected_spend=projected,
                client_identity=client_identity,
                provider=provider,
            )
            if not allowed:
                return decision
            if (
                best_allow is None
                or projected > best_allow.projected_spend
            ):
                best_allow = decision
        if best_allow is not None:
            return best_allow
        # No limit was applicable at all: trivially allow, no spend context.
        return BudgetDecision(
            allowed=True,
            scope=BudgetScope.GLOBAL,
            period=BudgetPeriod.DAILY,
            limit=Decimal("0"),
            spend_so_far=Decimal("0"),
            projected_spend=Decimal(projected_cost),
            client_identity=client_identity,
            provider=provider,
            reason="all applicable limits satisfied",
        )

    def check_observation(self, observation, table) -> BudgetDecision:
        """Pre-flight estimate then check, using the observation's identities."""
        from gateway.accounting.pricing import observation_cost

        estimate = observation_cost(observation, table)
        projected = estimate if estimate is not None else Decimal("0")
        return self.check(
            client_identity=observation.client_identity,
            provider=observation.provider,
            account=observation.account,
            route_id=observation.route_id,
            projected_cost=projected,
            at=observation.timestamp,
        )
