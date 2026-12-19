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

import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from datetime import datetime, time as datetime_time, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Tuple

from gateway.accounting.budgets import (
    BudgetDecision,
    BudgetExceededError,
    BudgetGuard,
    BudgetHold,
    BudgetPeriod,
    BudgetScope,
)
from gateway.accounting.ledger import SpendEntry
from gateway.accounting.recovery import AccountingRecoveryMixin
from gateway.accounting.pricing import lookup_result, observation_cost
from gateway.accounting.usage import UsageObservation

__all__ = [
    "AccountingService",
    "BudgetReservation",
    "UnpricedEstimateDenied",
    "UnboundedOutputDenied",
]


def _utc_day_bounds(now: datetime) -> tuple[datetime, datetime]:
    """Calendar-day window used by durable daily quota accounting (UTC)."""
    current = now.astimezone(timezone.utc)
    start = datetime.combine(current.date(), datetime_time.min,
                             tzinfo=timezone.utc)
    return start, start + timedelta(days=1)


class UnpricedEstimateDenied(BudgetExceededError):
    """Strict-mode denial: no price exists for the model, so the spend
    cannot be proven within budget. A missing price never counts as zero."""


class UnboundedOutputDenied(UnpricedEstimateDenied):
    """Strict-mode denial: request has no enforceable output-token ceiling."""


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
    estimated_input_tokens: Optional[int] = None
    model: str = ""
    _release_input_tokens: Any = field(
        default=None, compare=False, repr=False)
    _hold: Optional[BudgetHold] = field(
        default=None, compare=False, repr=False
    )

    def release(self) -> None:
        """Release the held capacity. Idempotent."""
        if self._hold is not None:
            self._hold.release()
        if callable(self._release_input_tokens):
            self._release_input_tokens()

    def close(self) -> None:
        """ExitStack-compatible alias for :meth:`release`."""
        self.release()

    def __enter__(self) -> "BudgetReservation":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.release()
        return False


from gateway.accounting.settlement import (
    AccountingSettlementMixin, SettlementOutcome,
)


def cost_evidence_complete(result: Any, recorded: Any) -> bool:
    """Whether one finished attempt's money needs no retained liability.

    The single money-completeness decision shared by terminal
    settlement and retry reconciliation (C1-03):

    - positive proof of non-dispatch (``NOT_SENT``/``NOT_EXECUTED``
      evidence) is complete: nothing moved, nothing to retain;
    - an attempt with a *priced* actual on the books
      (``recorded.priced``) is complete: priced entries are
      provider-REPORTED actuals by construction (P0-03 --
      :meth:`record_attempt` never prices an estimated fill), so a
      reported zero-cost observation (``cost == 0``, ``priced`` true)
      resolves while estimated/missing/unpriced usage (``priced``
      false, ``cost None``) does not. The predicate is priced
      evidence, never ``cost > 0`` -- and never the transport's
      confidence: a priced book entry already counts the spend, so
      retaining the estimate on top would double-count it;
    - anything else (unknown execution, missing/unpriced record) is
      incomplete: the estimate stays retained.

    Never True without evidence.
    """
    evidence = getattr(getattr(result, "evidence", None), "name",
                       getattr(result, "evidence", None))
    if evidence in ("NOT_SENT", "NOT_EXECUTED"):
        return True
    return recorded is not None and bool(getattr(recorded, "priced", False))


class AccountingService(AccountingRecoveryMixin, AccountingSettlementMixin):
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
        input_token_limits: Optional[Mapping[str, int]] = None,
    ) -> None:
        self._ledger = ledger
        self._guard = guard
        self._prices = price_table
        self._strict_unpriced = strict_unpriced
        self._input_token_limits = {
            str(identity): int(limit)
            for identity, limit in (input_token_limits or {}).items()
            if int(limit) > 0
        }
        self._input_token_state = {
            "lock": threading.RLock(), "holds": {},
        }
        # Fail-closed settlement state: persistence failures are
        # recorded here with their phase/scope and the interrupted
        # (reservation, outcome) pair for retry. While non-empty, new
        # billable dispatches are refused (see _refuse_if_degraded).
        self._degraded: List[Dict[str, Any]] = []
        self._pending_settles: List[Tuple[Any, str]] = []
        # P0-04: one boundary for every degraded-state mutation.
        # ``recover()`` drains and merges under this lock so a
        # settlement that fails mid-recovery is never overwritten;
        # preflight holds it across the degraded check and the guard
        # reservation so the two stay consistent. RLock: audit hooks
        # must never deadlock a settlement already holding it. The
        # holder (and both lists) can be shared with a compatible
        # next-generation service -- see share_recovery_state_with.
        self._recovery_lock = threading.RLock()
        # P0-04 recovery serial: held across the WHOLE recover()
        # (drain, replay, merge). Concurrent recoveries queue instead
        # of interleaving, so a second recovery can never observe an
        # empty pending list and clear the degraded fence while the
        # first is still replaying ledger I/O. RLock (same-thread
        # re-entry only); always outermost -- leaf order is serial >
        # recovery_lock > guard/ledger, never inverted. Shared
        # alongside the lists by share_recovery_state_with so a
        # reload cannot recover around the generation it replaced.
        self._recovery_serial = threading.RLock()

    @property
    def ledger(self) -> Any:
        """The underlying spend ledger (shared across policy reloads)."""
        return self._ledger

    @property
    def guard(self) -> Any:
        """The budget guard holding this service's reservations."""
        return self._guard

    def durability_health(self) -> Dict[str, str]:
        """Return the ledger owner's bounded durability health evidence."""
        observer = getattr(self._ledger, "durability_health", None)
        if not callable(observer):
            return {"state": "UNKNOWN", "evidence": "ledger_health_unavailable"}
        try:
            result = observer()
        except Exception:
            return {"state": "UNKNOWN", "evidence": "ledger_health_unavailable"}
        if (not isinstance(result, dict)
                or result.get("state") not in {
                    "PASS", "FAIL", "UNKNOWN", "NOT_CONFIGURED"}
                or not isinstance(result.get("evidence"), str)):
            return {"state": "UNKNOWN", "evidence": "ledger_health_invalid"}
        return {"state": result["state"], "evidence": result["evidence"][:64]}

    @property
    def degraded(self) -> bool:
        """Whether accounting correctness is currently unconfirmed.

        True after a settlement persistence failure retained an
        uncertain liability only in memory. Cleared by :meth:`recover`
        once every interrupted settlement has been durably finished.
        """
        with self._recovery_lock:
            return bool(self._degraded)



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
        estimated_input_tokens: Optional[int] = None,
        unpriced_reason: Optional[str] = None,
    ) -> BudgetReservation:
        """Reserve ``estimate`` across every applicable budget scope.

        Raises :class:`BudgetExceededError` (or the
        :class:`UnpricedEstimateDenied` subclass) on denial, carrying the
        decision as ``.decision``. A ``None`` estimate is an unpriced
        observation: denied under strict mode, reserved as zero otherwise.
        While the service is degraded (an uncertain liability could not
        be durably persisted), raises
        :class:`AccountingDegradedError`: no new billable dispatch until
        :meth:`recover` finishes the interrupted settlements.
        """
        self._refuse_if_degraded(
            client_identity=client_identity, provider=provider,
            account=account, model=model)
        if estimate is None:
            if self._strict_unpriced:
                diag = unpriced_reason or "unpriced_model"
                if diag == "unbounded_output":
                    raise UnboundedOutputDenied(
                        BudgetDecision(
                            allowed=False,
                            scope=BudgetScope.GLOBAL,
                            period=BudgetPeriod.DAILY,
                            limit=Decimal("0"),
                            spend_so_far=Decimal("0"),
                            projected_spend=Decimal("0"),
                            client_identity=client_identity,
                            provider=provider,
                            diagnostic_reason="unbounded_output",
                            reason=(
                                "strict monetary enforcement: request has no enforceable "
                                "maximum output tokens; unbounded spend cannot be proven within budget"
                            ),
                        )
                    )
                if diag == "invalid_usage_estimate":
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
                            diagnostic_reason="invalid_usage_estimate",
                            reason=(
                                f"strict monetary enforcement: invalid usage estimate for model {model!r}; "
                                "cannot be proven within budget"
                            ),
                        )
                    )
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
                        diagnostic_reason="unpriced_model",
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
        # P0-04: a settlement failure published between the fast-path
        # check above and this reserve must still refuse the dispatch.
        # Recheck under the recovery lock and roll the fresh hold back
        # when degraded -- nothing dispatched yet, so releasing it is
        # exactly right. (The lock is never held across guard.reserve:
        # the settle path takes the guard lock before the recovery
        # lock, so the reverse order here would deadlock.)
        with self._recovery_lock:
            if self._degraded:
                hold.release()
                self._refuse_if_degraded(
                    client_identity=client_identity, provider=provider,
                    account=account, model=model)
                raise AssertionError("unreachable: degraded refuse raises")
        token_release = None
        token_limit = self._input_token_limits.get(
            str(client_identity or ""))
        if token_limit is not None:
            if (estimated_input_tokens is None
                    or isinstance(estimated_input_tokens, bool)
                    or int(estimated_input_tokens) < 0):
                hold.release()
                raise self._input_quota_error(
                    client_identity, token_limit, 0, 0,
                    "input token estimate is unavailable")
            tokens = int(estimated_input_tokens)
            state = self._input_token_state
            with state["lock"]:
                start, end = _utc_day_bounds(datetime.now(timezone.utc))
                used, unknown = self._ledger.input_token_usage(
                    str(client_identity), start=start, end=end)
                held = sum(
                    hold["tokens"]
                    for hold in state["holds"].get(
                        str(client_identity), {}).values()
                    if hold["start"] == start
                )
                projected = used + held + tokens
                if unknown or projected > token_limit:
                    hold.release()
                    reason = (
                        "daily input usage contains an unresolved attempt"
                        if unknown else "daily input token quota exceeded")
                    raise self._input_quota_error(
                        client_identity, token_limit, used + held,
                        projected, reason)
                state["holds"].setdefault(
                    str(client_identity), {})[hold.reservation_id] = {
                        "tokens": tokens, "start": start,
                    }

            def release_tokens() -> None:
                with state["lock"]:
                    current = state["holds"].get(str(client_identity), {})
                    current.pop(hold.reservation_id, None)
                    if not current:
                        state["holds"].pop(str(client_identity), None)

            token_release = release_tokens
        return BudgetReservation(
            reservation_id=hold.reservation_id or uuid.uuid4().hex,
            amount=amount,
            client_identity=client_identity,
            provider=provider,
            account=account,
            route_id=route_id,
            attempt_id=attempt_id,
            estimated_input_tokens=(
                int(estimated_input_tokens)
                if token_limit is not None else None),
            model=model,
            _hold=hold,
            _release_input_tokens=token_release,
        )

    @staticmethod
    def _input_quota_error(
        client_identity: Optional[str], limit: int, used: int,
        projected: int, reason: str = "daily input token quota exceeded",
    ) -> BudgetExceededError:
        return BudgetExceededError(BudgetDecision(
            allowed=False,
            scope=BudgetScope.CLIENT,
            period=BudgetPeriod.DAILY,
            limit=Decimal(limit),
            spend_so_far=Decimal(used),
            projected_spend=Decimal(projected),
            client_identity=client_identity,
            reason=reason,
        ))

    def share_input_token_state_with(self, previous: Any) -> None:
        """Retain live token reservations across a same-ledger policy reload."""
        if (previous is not None
                and getattr(previous, "ledger", None) is self._ledger):
            state = getattr(previous, "_input_token_state", None)
            if state is not None:
                self._input_token_state = state

    def record_attempt(
        self,
        observation: UsageObservation,
        *,
        attempt_id: str = "",
        logical_id: str = "",
    ) -> SpendEntry:
        """Persist one physical attempt with its actual observed usage.

        Most costs come from the price table's CURRENT version applied to the
        observation's own fields; OpenCode uses its reported charged cost and
        keeps list cost and Go allowance in separate typed usage fields.
        REPORTED token numbers stay reported (provenance is on the observation,
        never rewritten here). ``cost=None`` when the model has no price -- or
        when input/output is not fully provider-REPORTED (P0-03: priceability
        is not proof of actual usage; an estimated fill is provisional and
        cannot price into durable books). Unpriced observations keep counts and provenance
        for audit, and enforcement relies on the retained conservative
        liability instead of a released hold. The write is idempotent
        on ``attempt_id``: a restart that replays the same attempt never
        creates a duplicate charge — and never silently erases the
        original either.
        """
        reported = ()
        try:
            reported = tuple(
                getattr(observation, "reported_fields", lambda: ())())
        except Exception:
            reported = ()
        cost = None
        price_version = ""
        if str(observation.provider or "") in {"opencode_zen", "opencode_go"}:
            # OpenCode reports the actual amount charged separately from its
            # list price. A BYOK estimate is retained in typed usage detail,
            # never promoted to actual spend. Missing cost is unknown, not free.
            estimated = (
                observation.opencode_cost_estimated is True
                or (observation.opencode_cost_estimated is None
                    and observation.opencode_billing_source == "byok"))
            if observation.opencode_cost_usd is not None and not estimated:
                cost = observation.opencode_cost_usd
                price_version = "opencode-console-reported"
        elif "input_tokens" in reported and "output_tokens" in reported:
            cost = observation_cost(observation, self._prices)
        if cost is not None and not price_version:
            result = lookup_result(self._prices, observation)
            price_version = getattr(result, "version", "") or ""
        entry = SpendEntry(
            observation=observation,
            cost=cost,
            priced=cost is not None,
            price_version=price_version,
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
            logical_id=logical_id or "",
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
        estimated_input_tokens: Optional[int] = None,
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
                estimated_input_tokens=estimated_input_tokens,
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
