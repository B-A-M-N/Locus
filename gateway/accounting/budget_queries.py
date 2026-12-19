"""Budget limit matching and ledger query construction."""
from __future__ import annotations

from typing import Optional, Tuple

from gateway.accounting.budget_types import BudgetScope, _Limit
from gateway.accounting.ledger import SpendQuery

class BudgetQueriesMixin:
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
        if limit.scope is BudgetScope.BATCH:
            return SpendQuery(is_batch=True)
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
        *,
        is_batch: bool = False,
    ) -> Tuple[_Limit, ...]:
        """Applicable limits: every global/account/provider limit that matches
        the request's scope attributes, plus the client's own limits.
        BATCH scope limits apply only when is_batch is True."""
        applicable = []
        for lim in self._limits:
            if lim.scope is BudgetScope.BATCH:
                if is_batch:
                    applicable.append(lim)
            elif lim.scope is BudgetScope.GLOBAL:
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

