"""Accounting service: the integration boundary for enforced budgets.

Orchestration interface::

    reservation = service.preflight(..., estimate=...)
    entry = service.record_attempt(observation, attempt_id=...)
    service.settle(reservation, outcome)

``preflight`` atomically reserves estimated spend against every applicable
budget scope (global, provider, account, client) and raises
:class:`BudgetExceededError` on denial. ``record_attempt`` persists every
upstream attempt — including wasted retries — with the ACTUAL observed
provider usage when available; estimates are never mislabeled as
provider-reported usage (provenance lives on the observation itself).
``settle`` releases the reservation exactly once (idempotent).

Strict monetary enforcement: an unpriced observation (no price for the
model) never silently counts as zero. Under ``strict_unpriced`` (the
default) preflight denies when the estimate is ``None``.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, List, Mapping, Optional

from gateway.accounting.budgets import (
    BudgetDecision,
    BudgetExceededError,
    BudgetGuard,
    BudgetHold,
    BudgetPeriod,
    BudgetScope,
)
from gateway.accounting.ledger import SpendEntry
from gateway.accounting.pricing import observation_cost
from gateway.accounting.usage import UsageObservation

__all__ = [
    "AccountingService",
    "BudgetReservation",
    "UnpricedEstimateDenied",
]


class UnpricedEstimateDenied(BudgetExceededError):
    """Strict-mode denial: no price exists for the model, so the spend
    cannot be proven within budget. A missing price never counts as zero."""


@dataclass(frozen=True)
class BudgetReservation:
    """Capacity held by :meth:`AccountingService.preflight`.

    Frozen value; the hold itself owns release mechanics. ``close()`` exists
    so a reservation can be registered directly with
    ``RequestResources.register_callback`` (scope exit releases it).
    """

    reservation_id: str
    amount: Decimal
    client_identity: Optional[str] = None
    provider: Optional[str] = None
    account: Optional[str] = None
    route_id: str = ""
    attempt_id: str = ""
    _hold: Optional[BudgetHold] = field(
        default=None, compare=False, repr=False
    )

    def release(self) -> None:
        """Release the held capacity. Idempotent."""
        if self._hold is not None:
            self._hold.release()

    def close(self) -> None:
        """ExitStack-compatible alias for :meth:`release`."""
        self.release()

    def __enter__(self) -> "BudgetReservation":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.release()
        return False


class AccountingService:
    """Enforced-budget orchestration over a ledger, guard, and price table.

    The guard and ledger are shared deployment-level objects; the price
    table is an immutable snapshot. All money math stays in :class:`Decimal`.
    """

    def __init__(
        self,
        ledger: Any,
        guard: BudgetGuard,
        price_table: Any,
        *,
        strict_unpriced: bool = True,
    ) -> None:
        self._ledger = ledger
        self._guard = guard
        self._prices = price_table
        self._strict_unpriced = strict_unpriced

    # -- orchestration ----------------------------------------------------

    def preflight(
        self,
        *,
        client_identity: Optional[str] = None,
        provider: Optional[str] = None,
        account: Optional[str] = None,
        route_id: str = "",
        model: str = "",
        estimate: Optional[Decimal],
        attempt_id: str = "",
    ) -> BudgetReservation:
        """Reserve ``estimate`` across every applicable budget scope.

        Raises :class:`BudgetExceededError` (or the
        :class:`UnpricedEstimateDenied` subclass) on denial, carrying the
        decision as ``.decision``. A ``None`` estimate is an unpriced
        observation: denied under strict mode, reserved as zero otherwise.
        """
        if estimate is None:
            if self._strict_unpriced:
                raise UnpricedEstimateDenied(
                    BudgetDecision(
                        allowed=False,
                        scope=BudgetScope.GLOBAL,
                        period=BudgetPeriod.DAILY,
                        limit=Decimal("0"),
                        spend_so_far=Decimal("0"),
                        projected_spend=Decimal("0"),
                        client_identity=client_identity,
                        provider=provider,
                        reason=(
                            "strict monetary enforcement: no price for "
                            f"model {model!r}; unpriced spend cannot be "
                            "proven within budget"
                        ),
                    )
                )
            amount = Decimal("0")
        else:
            amount = estimate if isinstance(estimate, Decimal) else Decimal(str(estimate))
        hold = self._guard.reserve(
            client_identity=client_identity,
            provider=provider,
            account=account,
            amount=amount,
        )
        return BudgetReservation(
            reservation_id=hold.reservation_id or uuid.uuid4().hex,
            amount=amount,
            client_identity=client_identity,
            provider=provider,
            account=account,
            route_id=route_id,
            attempt_id=attempt_id,
            _hold=hold,
        )

    def record_attempt(
        self,
        observation: UsageObservation,
        *,
        attempt_id: str = "",
    ) -> SpendEntry:
        """Persist one physical attempt with its actual observed usage.

        The cost comes from the price table's CURRENT version applied to the
        observation's own fields; REPORTED numbers stay reported (provenance
        is on the observation, never rewritten here). ``cost=None`` when the
        model has no price. The write is idempotent on ``attempt_id``: a
        restart that replays the same attempt never creates a duplicate
        charge — and never silently erases the original either.
        """
        cost = observation_cost(observation, self._prices)
        version = ""
        if cost is not None:
            result = self._prices.lookup(observation.model)
            version = getattr(result, "version", "") or ""
        entry = SpendEntry(
            observation=observation,
            cost=cost,
            priced=cost is not None,
            price_version=version,
            provider=observation.provider,
            account=observation.account,
            model=observation.model,
            route_id=observation.route_id,
            client_identity=observation.client_identity,
            credential_id=observation.credential_id,
            credential_version=observation.credential_version,
            attempt=observation.attempt,
            wasted=observation.wasted,
            recorded_at=observation.timestamp,
            attempt_id=attempt_id,
        )
        record = getattr(self._ledger, "record_idempotent", None)
        if callable(record):
            return record(entry)
        return self._ledger.record(entry)

    def note_dispatch(self, attempt_id: str) -> None:
        """Record an attempt dispatch on the underlying ledger, if supported.

        Called BEFORE the upstream call so a crash between dispatch and
        settlement leaves a recoverable marker. Ledgers without lifecycle
        tracking ignore it. This is the only path execution should use --
        callers must not reach past the service into the ledger.
        """
        note = getattr(self._ledger, "note_dispatch", None)
        if callable(note):
            note(attempt_id)

    def reconcile_unsettled(self) -> List[str]:
        """Mark dispatched-but-unsettled attempts UNCERTAIN; return them.

        Run at startup/recovery. Ledgers without lifecycle tracking
        report nothing unsettled.
        """
        reconcile = getattr(self._ledger, "reconcile_unsettled", None)
        if callable(reconcile):
            return list(reconcile())
        return []

    def settle(
        self,
        reservation: BudgetReservation,
        outcome: str = "completed",
    ) -> None:
        """Release a preflight reservation. Idempotent.

        Spend itself was recorded per attempt by :meth:`record_attempt`
        (actuals, including wasted retries); the hold is capacity only, so
        every terminal outcome — success, failure, uncertain — simply frees
        it. ``outcome`` is accepted for the orchestration contract and does
        not change settlement.
        """
        _ = outcome  # capacity release is outcome-independent by design
        reservation.release()

    # -- estimates with explicit provenance ---------------------------------

    def estimate_for(
        self,
        observation: UsageObservation,
    ) -> Optional[Decimal]:
        """Price an observation without recording anything.

        Returns ``None`` when unpriced. Callers must not present the result
        as provider-reported usage: the returned number is an estimate unless
        every contributing field on the observation is REPORTED.
        """
        return observation_cost(observation, self._prices)

    @staticmethod
    def estimate_provenance(observation: UsageObservation) -> Mapping[str, str]:
        """Per-field provenance names for an observation's token fields."""
        out = {}
        for name in (
            "input_tokens",
            "output_tokens",
            "cached_input_tokens",
            "cache_read_tokens",
            "cache_write_tokens",
        ):
            token = getattr(observation, name)
            out[name] = (
                token.provenance.value if token is not None else "absent"
            )
        return out
