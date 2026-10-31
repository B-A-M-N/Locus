"""Atomic budget reservation operations."""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Optional

from gateway.accounting.budget_types import (
    BudgetDecision, BudgetExceededError, BudgetHold, _as_utc, period_bounds,
)

class BudgetReservationsMixin:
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

