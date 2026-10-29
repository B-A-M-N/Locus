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
from gateway.accounting.pricing import lookup_result, observation_cost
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

    @property
    def degraded(self) -> bool:
        """Whether accounting correctness is currently unconfirmed.

        True after a settlement persistence failure retained an
        uncertain liability only in memory. Cleared by :meth:`recover`
        once every interrupted settlement has been durably finished.
        """
        with self._recovery_lock:
            return bool(self._degraded)

    def _refuse_if_degraded(
        self, *,
        client_identity: Optional[str] = None,
        provider: Optional[str] = None,
        account: Optional[str] = None,
        model: str = "",
    ) -> None:
        """Refuse new billable exposure while degraded (fail-closed)."""
        with self._recovery_lock:
            if not self._degraded:
                return
            latest = dict(self._degraded[-1])
        from gateway.accounting.budgets import AccountingDegradedError
        raise AccountingDegradedError(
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
                    "accounting degraded: settlement persistence failed "
                    "during %(phase)s for attempt %(attempt_id)s "
                    "(%(error)s); new billable dispatches are refused "
                    "until recover() finishes the interrupted "
                    "settlements" % {
                        "phase": latest.get("phase"),
                        "attempt_id": latest.get("attempt_id"),
                        "error": latest.get("error"),
                    }
                ),
            )
        )

    def recover(self) -> List[Dict[str, Any]]:
        """Finish interrupted settlements; clear degradation when clean.

        Replays every (:meth:`settle`-interrupted) reservation/outcome
        pair. Each phase is idempotent -- liability retention dedupes by
        (reservation, attempt), the dispatch note only fills NULL
        columns, and the uncertain flip is monotonic -- so a partially
        persisted settlement completes without duplicating charges.

        Thread-safe: concurrent recoveries are serialized on
        ``_recovery_serial`` (held across drain, replay, AND merge),
        so a second recovery can never observe an empty pending list
        and clear the degraded fence while the first is still
        replaying ledger I/O. The pending list is drained atomically,
        replays run outside ``_recovery_lock`` (ledger I/O must never
        block new dispatches), and the results MERGE with failures
        that arrived mid-recovery -- never overwrite them. Degraded
        entries clear only for reservations THIS recovery replayed
        successfully -- never on the mere emptiness of the pending
        list. Returns the failure records still outstanding (empty
        when the service is clean again).
        """
        with self._recovery_serial:
            with self._recovery_lock:
                # In-place drain (never rebind): a next-generation
                # service sharing this state must see the same list
                # object.
                batch = list(self._pending_settles)
                del self._pending_settles[:]
            remaining: List[Dict[str, Any]] = []
            replayed_ok: set = set()
            for record in batch:
                reservation = record["reservation"]
                outcome = record["outcome"]
                try:
                    self._settle_retained(reservation, outcome)
                except Exception:
                    remaining.append(record)
                    continue
                replayed_ok.add(reservation.reservation_id)
                reservation.release()
            with self._recovery_lock:
                # Merge, never overwrite: failures that arrived while
                # this recovery replayed ledger I/O join the
                # still-failing ones. Dedupe by reservation (latest
                # outcome wins); the lists are updated in place so a
                # generation sharing this state (see
                # share_recovery_state_with) sees the same objects.
                # A degraded entry clears only when its reservation
                # was replayed clean by THIS recovery -- an empty
                # pending list alone never clears the fence.
                merged: Dict[str, Dict[str, Any]] = {}
                for record in list(remaining) + list(
                        self._pending_settles):
                    merged[record["reservation"].reservation_id] = record
                self._pending_settles[:] = list(merged.values())
                pending_ids = set(merged)
                self._degraded[:] = [
                    failure for failure in self._degraded
                    if failure.get("reservation_id") in pending_ids
                    or failure.get("reservation_id") not in replayed_ok
                ]
                outstanding = [
                    {
                        "phase": failure.get("phase"),
                        "attempt_id": failure.get("attempt_id"),
                        "error": failure.get("error"),
                    }
                    for failure in self._degraded
                ]
        return outstanding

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
        model has no price -- or when the input/output pair is not fully
        provider-REPORTED (P0-03: priceability is not proof of actual
        usage; an estimated fill is a provisional number, never an
        authoritative actual, so it must not price into the durable
        books). Unpriced observations keep their counts and provenance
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
        if "input_tokens" in reported and "output_tokens" in reported:
            cost = observation_cost(observation, self._prices)
        version = ""
        if cost is not None:
            result = lookup_result(self._prices, observation)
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

    def share_recovery_state_with(self, previous: Any) -> bool:
        """Adopt a previous generation's unresolved recovery state.

        When the new service keeps the SAME ledger object (same books),
        the previous service's degraded/pending lists become this
        service's -- both generations then refuse, recover, and merge
        through one shared boundary, so a reload can neither silently
        clear degraded admission nor drop an interrupted settlement.
        The lists are adopted by reference (never copied or rebound).
        A different ledger means different books: returns False and
        shares nothing. Idempotent.
        """
        if previous is None or previous is self:
            return False
        if getattr(previous, "ledger", None) is not self._ledger:
            return False
        prev_lock = getattr(previous, "_recovery_lock", None)
        prev_pending = getattr(previous, "_pending_settles", None)
        prev_degraded = getattr(previous, "_degraded", None)
        prev_serial = getattr(previous, "_recovery_serial", None)
        if (prev_lock is None or not isinstance(prev_pending, list)
                or not isinstance(prev_degraded, list)
                or prev_serial is None):
            return False
        with prev_lock:
            if (prev_pending is self._pending_settles
                    and prev_degraded is self._degraded):
                self._recovery_serial = prev_serial
                return True
            # Own state is brand-new at build time, but merge for
            # safety rather than assuming it.
            for record in list(self._pending_settles):
                prev_pending.append(record)
            for failure in list(self._degraded):
                prev_degraded.append(failure)
            self._pending_settles = prev_pending
            self._degraded = prev_degraded
            self._recovery_lock = prev_lock
            self._recovery_serial = prev_serial
        return True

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
        (actuals, including wasted retries). Release outcomes free the
        hold immediately. Retain outcomes run a coordinated transition:
        the estimate is retained as a conservative liability on the
        guard, then the dispatch marker is durably flipped to
        uncertain -- and only after both persist is the hold released.
        A persistence failure raises WITHOUT releasing: the in-memory
        exposure stays counted, the service degrades (new billable
        dispatches are refused), and :meth:`recover` finishes the
        interrupted settlement without duplicating charges. Never
        silently releases an uncertain attempt as zero spending. See
        :class:`SettlementOutcome` for the contract.
        """
        normalized = SettlementOutcome.normalize(outcome)
        if normalized not in SettlementOutcome._RETAIN:
            reservation.release()
            return
        try:
            self._settle_retained(reservation, normalized)
        except Exception as persist_exc:
            self._enter_degraded_settle(reservation, normalized,
                                        persist_exc)
            raise
        reservation.release()

    def _settle_retained(self, reservation: Any, normalized: str) -> None:
        """Retain + durably mark one uncertain liability (idempotent).

        Phase 1 (in-memory retain) dedupes by (reservation, attempt).
        Phase 2 (durable marker) only fills NULL scope columns, and the
        flip to uncertain is monotonic. Re-running after a partial
        failure therefore completes the transition instead of doubling
        it. Raises on persistence failure; the caller decides the
        hold's fate (kept on failure, released on success).
        """
        attempt_id = (reservation.attempt_id
                      or reservation.reservation_id)
        self._guard.retain_liability(
            reservation_id=reservation.reservation_id,
            attempt_id=attempt_id,
            client_identity=reservation.client_identity,
            provider=reservation.provider,
            account=reservation.account,
            amount=reservation.amount,
            note=normalized,
        )
        # The spend entry (if any) was recorded at zero/unknown cost,
        # so the lifecycle marker may read "completed": reopen it to
        # "uncertain" WITH the retained estimate, or a restart would
        # see settled books and lose the liability with the dead
        # process. note_dispatch first ensures the row exists with
        # scope/estimate metadata (it only fills NULL columns, never
        # moves state), then the flip to uncertain carries the
        # quantified liability durably.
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

    def _enter_degraded_settle(self, reservation: Any, normalized: str,
                               persist_exc: Exception) -> None:
        """Record an interrupted retain-settlement (fail-closed)."""
        attempt_id = (reservation.attempt_id
                      or reservation.reservation_id)
        failure = {
            "phase": "settle_retained_persistence",
            "reservation_id": reservation.reservation_id,
            "attempt_id": attempt_id,
            "scope": "%s/%s" % (reservation.provider,
                                reservation.account),
            "amount": str(reservation.amount),
            "error": "%s: %s" % (type(persist_exc).__name__, persist_exc),
        }
        with self._recovery_lock:
            self._degraded.append(failure)
            self._pending_settles.append(
                {"reservation": reservation, "outcome": normalized})
        try:
            self.audit(
                "settle_failed",
                phase=failure["phase"],
                attempt_id=attempt_id,
                scope=failure["scope"],
                error=failure["error"],
            )
        except Exception:
            pass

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
