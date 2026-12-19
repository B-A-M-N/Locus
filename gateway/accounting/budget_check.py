"""Read-only budget decisions for requests and observations."""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Optional

from gateway.accounting.budget_types import (
    BudgetDecision, BudgetPeriod, BudgetScope, _as_utc, period_bounds,
)

class BudgetCheckMixin:
    def check(
        self,
        *,
        client_identity: Optional[str] = None,
        provider: Optional[str] = None,
        account: Optional[str] = None,
        route_id: Optional[str] = None,
        projected_cost: Decimal = Decimal("0"),
        is_batch: bool = False,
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
            for lim in self._limits_for(client_identity, provider, account, is_batch=is_batch):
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

