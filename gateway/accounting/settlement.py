"""Settlement outcomes and conservative budget liability handling."""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Mapping, Optional

from gateway.accounting.pricing import observation_cost, observation_cost_and_reason
from gateway.accounting.usage import UsageObservation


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



class AccountingSettlementMixin:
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
            if normalized == SettlementOutcome.CONFIRMED_NOT_EXECUTED:
                self._settle_confirmed_marker(reservation)
            reservation.release()
            return
        try:
            self._settle_retained(reservation, normalized)
        except Exception as persist_exc:
            self._enter_degraded_settle(reservation, normalized,
                                        persist_exc)
            raise
        reservation.release()

    def _settle_confirmed_marker(self, reservation: Any) -> None:
        """Settle a proven-non-dispatch marker alongside the release.

        The coordinator usually settles the dispatch marker first via
        :meth:`settle_attempt`, but scope-exit cleanup can settle
        ``CONFIRMED_NOT_EXECUTED`` on a reservation whose attempt
        marker is still ``dispatched``. Without this, a restart would
        reconcile the leftover marker to ``uncertain`` and quarantine
        a scope for money that provably never moved. The transition is
        monotonic (``completed``/``uncertain`` markers are untouched),
        and a marker-write failure is audited without blocking the
        hold release: the hold is proven unspent, while a leftover
        marker fails closed toward quarantine on restart.
        """
        try:
            attempt_id = (getattr(reservation, "attempt_id", "")
                          or getattr(reservation, "reservation_id", ""))
            settle_attempt = getattr(self, "settle_attempt", None)
            if callable(settle_attempt) and attempt_id:
                settle_attempt(attempt_id, "NOT_SENT")
        except Exception as exc:
            try:
                self.audit(  # type: ignore[attr-defined]
                    "settle_confirmed_marker_failed",
                    attempt_id=str(
                        getattr(reservation, "attempt_id", "")
                        or getattr(reservation, "reservation_id", "")),
                    error="%s: %s" % (type(exc).__name__, exc),
                )
            except Exception:
                pass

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
            estimated_input_tokens=(
                getattr(reservation, "estimated_input_tokens", None)),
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

    def estimate_with_reason(
        self,
        observation: UsageObservation,
    ) -> tuple[Optional[Decimal], Optional[str]]:
        """Price an observation and diagnose why if unpriced.

        Returns (cost, None) when priceable.
        Returns (None, reason) when unpriced, where reason is one of
        'unpriced_model', 'unbounded_output', 'invalid_usage_estimate'.
        """
        return observation_cost_and_reason(observation, self._prices)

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
