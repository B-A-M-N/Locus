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

Scope rules: there is no ``ROUTE`` member of :class:`BudgetScope`. The
``route_id`` parameter on :meth:`BudgetGuard.check` (and the ``route_id``
carried by observations) is accepted for API compatibility only and is never
used as a ledger filter: every scope aggregates via :meth:`BudgetGuard._query_for`.
"""

from __future__ import annotations

import calendar
import threading
import uuid

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import List, Optional, Tuple

from gateway.accounting.ledger import SpendLedger, SpendQuery

__all__ = [
    "BudgetPeriod",
    "BudgetScope",
    "BudgetDecision",
    "BudgetExceededError",
    "AccountingDegradedError",
    "BudgetGuard",
    "BudgetHold",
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


class BudgetExceededError(Exception):
    """Raised by :meth:`BudgetGuard.reserve` when a reservation would breach a limit.

    Carries the would-be denial as :attr:`decision` (a :class:`BudgetDecision`
    with ``allowed`` False). ``check()`` itself never raises this; it returns
    the decision instead.
    """

    def __init__(self, decision: BudgetDecision) -> None:
        super().__init__(f"budget exceeded: {decision.reason}")
        self.decision = decision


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


class BudgetGuard:
    """Decides ALLOW/DENY against per-client and global/provider/account
    daily/monthly spend limits, reading spend from a :class:`SpendLedger`.

    ``check`` and ``check_preflight`` return a :class:`BudgetDecision`; they
    never raise for an over-budget condition. ``reserve`` atomically records
    a :class:`BudgetHold` or raises :class:`BudgetExceededError`.
    """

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
            del self._holds[:]
            del self._liabilities[:]
            new._lock = self._lock

    def retain_liability(
        self,
        *,
        reservation_id: str,
        attempt_id: str,
        client_identity: Optional[str],
        provider: Optional[str],
        account: Optional[str],
        amount: Decimal,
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
        liability = UncertainLiability(
            reservation_id=reservation_id,
            attempt_id=attempt_id,
            client_identity=client_identity,
            provider=provider,
            account=account,
            amount=Decimal(amount),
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

    # -- scope-correct queries -------------------------------------------------

    def _query_for(self, limit: _Limit) -> SpendQuery:
        """Build the ledger query for ``limit`` using the limit's own fields.

        GLOBAL -> no filters; PROVIDER -> provider filter; ACCOUNT ->
        account filter plus a provider filter only when the limit sets one;
        CLIENT -> client-identity filter. There is no ROUTE scope in
        :class:`BudgetScope`, so ``route_id`` is never used as a filter
        (the ``route_id`` parameter on :meth:`check` exists only for API
        compatibility).
        """
        if limit.scope is BudgetScope.GLOBAL:
            return SpendQuery()
        if limit.scope is BudgetScope.PROVIDER:
            return SpendQuery(provider=limit.provider)
        if limit.scope is BudgetScope.ACCOUNT:
            if limit.provider is not None:
                return SpendQuery(
                    provider=limit.provider, account=limit.account
                )
            return SpendQuery(account=limit.account)
        if limit.scope is BudgetScope.CLIENT:
            return SpendQuery(client_identity=limit.client_identity)
        raise ValueError(f"unknown budget scope: {limit.scope!r}")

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

    # -- checking ------------------------------------------------------------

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
        """Evaluate every applicable limit; DENY on the first breach.

        ``route_id`` is accepted for API compatibility but is never used as
        a ledger filter: there is no ROUTE scope in :class:`BudgetScope`,
        so every scope aggregates via :meth:`_query_for`. Never raises for
        an over-budget condition. ``spend_so_far`` includes both ledger
        spend and outstanding holds whose period window overlaps the
        queried window.
        """
        _ = route_id  # API compatibility only; never a query filter.
        at_dt = _as_utc(at) if at is not None else _as_utc(self._now())
        projected_amount = Decimal(projected_cost)
        best_allow: Optional[BudgetDecision] = None
        with self._lock:
            for lim in self._limits_for(client_identity, provider, account):
                query = self._query_for(lim)
                start, end = period_bounds(lim.period, at_dt)
                if self._deny_unquantified and self._has_unquantified(
                    lim, start, end
                ):
                    return BudgetDecision(
                        allowed=False,
                        scope=lim.scope,
                        period=lim.period,
                        limit=lim.limit,
                        spend_so_far=lim.limit,
                        projected_spend=lim.limit + projected_amount,
                        client_identity=client_identity,
                        provider=provider,
                        reason=(
                            "unreconciled uncertain spend on this scope: "
                            "an attempt may have executed with unknown "
                            "cost; denied until an operator reconciles it"
                        ),
                    )
                spend = self._ledger.sum_spend(query, start=start, end=end)
                spend += self._outstanding_for(lim, start, end)
                projected = spend + projected_amount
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
            projected_spend=projected_amount,
            client_identity=client_identity,
            provider=provider,
            reason="all applicable limits satisfied",
        )

    # -- reservations ----------------------------------------------------------

    def reserve(
        self,
        *,
        client_identity: Optional[str] = None,
        provider: Optional[str] = None,
        account: Optional[str] = None,
        amount: Decimal,
        at: Optional[datetime] = None,
    ) -> BudgetHold:
        """Atomically reserve ``amount`` against every applicable limit.

        Under one lock, for every applicable limit, computes ledger spend
        in the limit window plus outstanding holds for that limit; if
        ``spend + amount`` exceeds any limit, raises
        :class:`BudgetExceededError` (carrying the would-be
        :class:`BudgetDecision` as ``.decision``) without recording any
        hold. Otherwise records holds for all applicable limits and returns
        the :class:`BudgetHold`.
        """
        if isinstance(amount, float):
            amount = Decimal(str(amount))
        else:
            amount = Decimal(amount)
        if amount < Decimal("0"):
            raise ValueError("reservation amount must be non-negative")
        at_dt = _as_utc(at) if at is not None else _as_utc(self._now())
        with self._lock:
            applicable = self._limits_for(
                client_identity, provider, account
            )
            for lim in applicable:
                query = self._query_for(lim)
                start, end = period_bounds(lim.period, at_dt)
                if self._deny_unquantified and self._has_unquantified(
                    lim, start, end
                ):
                    decision = BudgetDecision(
                        allowed=False,
                        scope=lim.scope,
                        period=lim.period,
                        limit=lim.limit,
                        spend_so_far=lim.limit,
                        projected_spend=lim.limit + amount,
                        client_identity=client_identity,
                        provider=provider,
                        reason=(
                            "unreconciled uncertain spend on this scope: "
                            "an attempt may have executed with unknown "
                            "cost; denied until an operator reconciles it"
                        ),
                    )
                    raise BudgetExceededError(decision)
                spend = self._ledger.sum_spend(
                    query, start=start, end=end
                )
                spend += self._outstanding_for(lim, start, end)
                projected = spend + amount
                if projected > lim.limit:
                    decision = BudgetDecision(
                        allowed=False,
                        scope=lim.scope,
                        period=lim.period,
                        limit=lim.limit,
                        spend_so_far=spend,
                        projected_spend=projected,
                        client_identity=client_identity,
                        provider=provider,
                    )
                    raise BudgetExceededError(decision)
            hold = BudgetHold(
                reservation_id=uuid.uuid4().hex,
                amount=amount,
                client_identity=client_identity,
                provider=provider,
                account=account,
                at=at_dt,
                _guard=self,
            )
            self._holds.append(hold)
            return hold

    def check_observation(self, observation, table) -> BudgetDecision:
        """Pre-flight estimate then check, using the observation's identities.

        An unquantified observation (no price, or incomplete usage whose
        cost cannot be proven) denies fail-closed: projecting $0 for
        unknown spend would authorize unbounded liability. The denial
        names the scope and the missing evidence.
        """
        from gateway.accounting.pricing import observation_cost

        estimate = observation_cost(observation, table)
        if estimate is None:
            return BudgetDecision(
                allowed=False,
                scope=BudgetScope.GLOBAL,
                period=BudgetPeriod.DAILY,
                limit=Decimal("0"),
                spend_so_far=Decimal("0"),
                projected_spend=Decimal("0"),
                client_identity=observation.client_identity,
                provider=observation.provider,
                reason=(
                    "unquantified spend: no price or incomplete usage "
                    "for this (provider, model); unpriced spend cannot "
                    "be proven within budget"
                ),
            )
        return self.check(
            client_identity=observation.client_identity,
            provider=observation.provider,
            account=observation.account,
            route_id=observation.route_id,
            projected_cost=estimate,
            at=observation.timestamp,
        )
