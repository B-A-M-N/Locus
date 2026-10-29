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


class SettlementOutcome:
    """Explicit terminal outcomes for :meth:`AccountingService.settle`.

    The old contract accepted an opaque string and released the hold
    unconditionally -- an upstream that executed but whose response was
    lost ("failed", disconnect, truncation) silently freed its entire
    estimate as if no spending occurred. Outcomes now separate proof
    from ambiguity:

    - ``COMPLETED`` / ``EXECUTED_WITH_KNOWN_USAGE``: actual usage was
      recorded via :meth:`record_attempt`; release the hold.
    - ``CONFIRMED_NOT_EXECUTED``: proof of non-dispatch (pre-dispatch
      validation refused, connection never opened); release the hold.
    - ``EXECUTED_WITH_ESTIMATED_USAGE`` / ``UNCERTAIN_EXECUTION`` /
      ``UNCERTAIN_USAGE``: the attempt may have executed with unknown
      cost; retain the estimate as a conservative liability counted
      against capacity until an operator reconciles it via
      :meth:`BudgetGuard.resolve_liability`.

    Legacy ``"failed"`` normalizes to ``UNCERTAIN_EXECUTION``: an
    unexplained failure may have executed, so it must not silently
    release. Callers with proof of non-dispatch must pass
    ``CONFIRMED_NOT_EXECUTED`` explicitly. Unknown outcome strings
    raise :class:`ValueError` -- an unrecognized settlement has no
    safe default.
    """

    COMPLETED = "completed"
    CONFIRMED_NOT_EXECUTED = "confirmed_not_executed"
    EXECUTED_WITH_KNOWN_USAGE = "executed_with_known_usage"
    EXECUTED_WITH_ESTIMATED_USAGE = "executed_with_estimated_usage"
    UNCERTAIN_EXECUTION = "uncertain_execution"
    UNCERTAIN_USAGE = "uncertain_usage"

    _RELEASE = frozenset({
        COMPLETED, CONFIRMED_NOT_EXECUTED, EXECUTED_WITH_KNOWN_USAGE,
    })
    _RETAIN = frozenset({
        EXECUTED_WITH_ESTIMATED_USAGE, UNCERTAIN_EXECUTION, UNCERTAIN_USAGE,
    })

    @classmethod
    def normalize(cls, outcome: str) -> str:
        """Map a caller outcome to its canonical settlement behavior."""
        if outcome == "failed":
            return cls.UNCERTAIN_EXECUTION
        if outcome in cls._RELEASE or outcome in cls._RETAIN:
            return outcome
        raise ValueError(
            "unknown settlement outcome %r; expected one of: %s "
            "(or legacy 'completed'/'failed')" % (
                outcome, sorted(cls._RELEASE | cls._RETAIN)))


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

    @property
    def ledger(self) -> Any:
        """The underlying spend ledger (shared across policy reloads)."""
        return self._ledger

    @property
    def guard(self) -> Any:
        """The budget guard holding this service's reservations."""
        return self._guard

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

    @property
    def price_version(self) -> str:
        """Version of the price table behind this service.

        Stamped on dispatch markers so a restarted gateway knows which
        prices quantified the retained liability.
        """
        return getattr(self._prices, "version", "") or ""

    def note_dispatch(
        self,
        attempt_id: str,
        *,
        provider: Optional[str] = None,
        account: Optional[str] = None,
        model: Optional[str] = None,
        estimate: Optional[Decimal] = None,
        price_version: Optional[str] = None,
        client_identity: Optional[str] = None,
        logical_id: Optional[str] = None,
    ) -> None:
        """Record an attempt dispatch on the underlying ledger, if supported.

        Called BEFORE the upstream call so a crash between dispatch and
        settlement leaves a recoverable marker. Ledgers without lifecycle
        tracking ignore it. This is the only path execution should use --
        callers must not reach past the service into the ledger.

        The keyword metadata quantifies the uncertain liability: it is
        persisted with the dispatch marker so post-restart capacity
        stays conservative until an operator reconciles it.
        """
        note = getattr(self._ledger, "note_dispatch", None)
        if callable(note):
            note(
                attempt_id,
                provider=provider,
                account=account,
                model=model,
                estimate_usd=estimate,
                price_version=price_version,
                client_identity=client_identity,
                logical_id=logical_id,
            )

    def audit(self, action: str, **fields: Any) -> None:
        """Record an accounting anomaly without breaking the request.

        Forwards to the ledger's audit sink when one is configured;
        never raises. Settlement-error paths use this so a broken
        audit trail cannot replace the request's actual outcome either.
        """
        try:
            log = getattr(self._ledger, "_audit_log", None)
            record = getattr(log, "record", None)
            if callable(record):
                record(action, **fields)
        except Exception:
            pass

    def settle_attempt(self, attempt_id: str, evidence: Any) -> None:
        """Reconcile one attempt's dispatch marker from its evidence.

        Proven non-dispatch (``NOT_SENT``: pre-dispatch refusal, or
        ``NOT_EXECUTED``: authoritative upstream non-execution) settles
        the marker to ``confirmed_not_executed`` so crash recovery does
        not quarantine the scope. Executed attempts are already settled
        to ``completed`` by :meth:`record_attempt`; settling them again
        is a monotonic no-op. ``UNKNOWN`` (or unrecognized) evidence
        leaves the attempt marker ``dispatched`` here: the live
        liability is retained by :meth:`settle`, which durably marks
        the reservation marker ``uncertain``, and a restart
        reconciles any leftover ``dispatched`` attempt marker to
        ``uncertain``. No-op when the ledger has no
        lifecycle tracking.
        """
        name = getattr(evidence, "name", evidence)
        if name in ("NOT_SENT", "NOT_EXECUTED"):
            state: Optional[str] = "confirmed_not_executed"
        elif name in ("EXECUTED", "executed"):
            state = "completed"
        else:
            return
        settle = getattr(self._ledger, "settle_attempt_lifecycle", None)
        if callable(settle):
            settle(attempt_id, state)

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

        Spend itself is recorded per attempt by :meth:`record_attempt`
        (actuals, including wasted retries). The hold is released on
        every path (idempotent), but ambiguous outcomes additionally
        retain the estimate as a conservative liability on the guard,
        counted against capacity until reconciled -- an uncertain
        attempt is never silently released as zero spending. See
        :class:`SettlementOutcome` for the contract.
        """
        normalized = SettlementOutcome.normalize(outcome)
        attempt_id = (reservation.attempt_id
                      or reservation.reservation_id)
        try:
            if normalized in SettlementOutcome._RETAIN:
                self._guard.retain_liability(
                    reservation_id=reservation.reservation_id,
                    attempt_id=attempt_id,
                    client_identity=reservation.client_identity,
                    provider=reservation.provider,
                    account=reservation.account,
                    amount=reservation.amount,
                    note=normalized,
                )
                # The spend entry (if any) was recorded at zero cost,
                # so the lifecycle marker may read "completed": reopen
                # it to "uncertain" WITH the retained estimate, or a
                # restart would see settled books and lose the
                # liability with the dead process. note_dispatch first
                # ensures the row exists with scope/estimate metadata
                # (it only fills NULL columns, never moves state), then
                # the flip to uncertain carries the quantified
                # liability durably. Marker writes propagate on
                # failure -- the coordinator audits and keeps the
                # request outcome, and the hold below is still
                # released.
                self.note_dispatch(
                    attempt_id,
                    provider=reservation.provider,
                    account=reservation.account,
                    model=getattr(reservation, "model", None),
                    estimate=reservation.amount,
                    price_version=self.price_version or None,
                    client_identity=reservation.client_identity,
                )
                marker = getattr(
                    self._ledger, "settle_attempt_lifecycle", None)
                if callable(marker):
                    marker(attempt_id, "uncertain")
        finally:
            # The hold must never leak because liability retention
            # failed: release is idempotent and outcome-independent.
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
