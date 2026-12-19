"""Request accounting operations and settlement policy."""

from __future__ import annotations

from typing import Any

from gateway.runtime.context import RequestPlan
from gateway.runtime.coordinator_support import physical_attempt_id


class CoordinatorAccountingMixin:
    def _accounting_service(self, plan: RequestPlan) -> Any:
        """The generation's accounting service, or None when unenforced."""
        generation = getattr(plan, "generation", None)
        return getattr(generation, "accounting_service", None)

    def check_budget(
        self,
        plan: RequestPlan,
        estimate: Any,
        *,
        client_identity: Any = None,
        provider: Any = None,
        account: Any = None,
        route_id: str = "",
        model: str = "",
        attempt_id: str = "",
        estimated_input_tokens: int | None = None,
        unpriced_reason: str | None = None,
    ) -> Any:
        """Reserve estimated spend for the plan before dispatch.

        Returns ``("reserved", BudgetReservation)`` or ``("skipped", None)``
        when the generation configures no accounting service. A typed
        ``BudgetExceededError`` propagates on denial -- the coordinator
        never invents its own quota policy.
        """
        service = self._accounting_service(plan)
        if service is None or getattr(plan, "is_metadata", False):
            return ("skipped", None)
        # Spend MUST follow the executable target: the provider/account
        # charged are the provider/account that will actually execute.
        # Explicit arguments win; then the bound target; then the legacy
        # route-derived fields (pre-routing plans only).
        target = getattr(plan, "target", None)
        env = route_id or getattr(getattr(plan, "route", None), "environment", "")
        from gateway.credentials import route_account_identity
        effective_account = (
            account
            if account is not None
            else (
                (getattr(target, "account", "") or None)
                or (route_account_identity(env) if env else None)
            )
        )
        effective_model = (
            model
            or getattr(plan, "target_model", "")
            or getattr(plan, "upstream_model_id", "")
            or getattr(plan, "route_model", "")
        )
        reservation = service.preflight(
            client_identity=(
                client_identity
                if client_identity is not None
                else getattr(plan, "client_identity", None)
                or getattr(getattr(plan, "principal", None), "name", None)
            ),
            provider=(
                provider
                if provider is not None
                else (getattr(target, "provider", "") or None)
                or getattr(plan, "target_provider", None)
                or getattr(plan, "route_provider", None)
            ),
            account=effective_account,
            route_id=env,
            model=effective_model,
            estimate=estimate,
            attempt_id=attempt_id,
            estimated_input_tokens=estimated_input_tokens,
            unpriced_reason=unpriced_reason,
        )
        return ("reserved", reservation)

    def record_attempt_usage(
        self, plan: RequestPlan, observation: Any, *, attempt_id: str = ""
    ) -> Any:
        """Persist one physical attempt (actuals, including wasted retries).

        Returns the ledger entry, or None when no accounting service is
        configured. Estimates keep their provenance on the observation;
        nothing is mislabeled as provider-reported here.
        """
        if getattr(plan, "is_metadata", False):
            return None
        service = self._accounting_service(plan)
        if service is None:
            return None
        return service.record_attempt(
            observation,
            attempt_id=attempt_id,
            logical_id=getattr(plan, "logical_request_id", "") or "",
        )

    def note_attempt_dispatch(
        self, plan: RequestPlan, *, attempt_id: str, reservation: Any = None
    ) -> None:
        """Mark an attempt dispatched BEFORE the upstream call.

        Leaves a recoverable ledger marker so a crash between dispatch
        and settlement reconciles to UNCERTAIN instead of assuming
        unspent. The marker carries the reservation's estimated
        liability with the executable target's identities, so a
        restarted gateway stays conservative until an operator
        reconciles the actuals. No-op when the generation configures
        no accounting service (or a ledger without lifecycle
        tracking).
        """
        if getattr(plan, "is_metadata", False):
            return
        service = self._accounting_service(plan)
        if service is None:
            return
        note = getattr(service, "note_dispatch", None)
        if not callable(note):
            return
        target = getattr(plan, "target", None)
        env = getattr(getattr(plan, "route", None), "environment", "")
        from gateway.credentials import route_account_identity
        reservation_amount = getattr(reservation, "amount", None)
        price_version = getattr(service, "price_version", "") or ""
        note(
            attempt_id,
            provider=(
                getattr(reservation, "provider", None)
                or (getattr(target, "provider", "") or None)
                or getattr(plan, "target_provider", None)
                or getattr(plan, "route_provider", None)
            ),
            account=(
                getattr(reservation, "account", None)
                or (getattr(target, "account", "") or None)
                or (route_account_identity(env) if env else None)
            ),
            model=(
                getattr(reservation, "model", "")
                or getattr(plan, "target_model", "")
                or getattr(plan, "upstream_model_id", "")
                or getattr(plan, "route_model", "")
            ),
            estimate=reservation_amount,
            price_version=price_version or None,
            client_identity=(
                getattr(reservation, "client_identity", None)
                or getattr(plan, "client_identity", None)
            ),
            logical_id=getattr(plan, "logical_request_id", None) or None,
            estimated_input_tokens=getattr(
                reservation, "estimated_input_tokens", None),
        )

    def record_attempt_result(
        self,
        plan: RequestPlan,
        result: Any,
        *,
        attempt_id: str,
        client_identity: Any = None,
        credential_id: str = "",
        credential_version: str = "",
        attempt: int = 1,
        wasted: bool = False,
    ) -> Any:
        """Persist one executed physical attempt from its AttemptResult.

        Builds the observation from the adapter's own token counts
        (provenance preserved: REPORTED stays reported, unobserved stays
        absent) and records it under the stable physical-attempt ID, so a
        restart replaying the same attempt never creates a duplicate
        charge. Returns the ledger entry, or None when unenforced.

        Proven non-dispatch (``NOT_SENT``/``NOT_EXECUTED``) writes NO
        spend record at all: the provider never executed, so there is
        no actual to persist -- and writing one would mark the ledger
        lifecycle ``completed``, after which monotonicity forbids the
        ``confirmed_not_executed`` settle below. The dispatch marker
        the coordinator wrote before the attempt settles straight from
        ``dispatched`` to ``confirmed_not_executed``. Lifecycle
        attempt state already carries the distinct non-dispatch
        evidence (see ``LogicalRequest.complete_attempt``); only the
        ledger books stay untouched.
        """
        evidence = getattr(result, "evidence", None)
        evidence_name = getattr(evidence, "name", evidence)
        if getattr(plan, "is_metadata", False):
            return None
        if evidence_name in ("NOT_SENT", "NOT_EXECUTED"):
            service = self._accounting_service(plan)
            settle_attempt = getattr(service, "settle_attempt", None)
            if callable(settle_attempt):
                settle_attempt(attempt_id, evidence)
            return None
        from gateway.accounting.usage import observation_from_attempt

        target = getattr(plan, "target", None)
        env = getattr(getattr(plan, "route", None), "environment", "")
        from gateway.credentials import route_account_identity
        effective_provider = (
            getattr(target, "provider", "")
            or getattr(plan, "target_provider", "")
            or getattr(plan, "route_provider", "")
            or ""
        )
        effective_account = (
            (getattr(target, "account", "") or "")
            or (route_account_identity(env) if env else "")
            or ""
        )
        observation = observation_from_attempt(
            result,
            provider=effective_provider,
            client_identity=(
                client_identity
                if client_identity is not None
                else getattr(plan, "client_identity", None)
                or getattr(getattr(plan, "principal", None), "name", None)
                or ""
            ),
            account=effective_account,
            model=(
                getattr(plan, "target_model", "")
                or getattr(plan, "upstream_model_id", "")
                or getattr(plan, "route_model", "")
            ),
            route_id=env,
            credential_id=credential_id,
            credential_version=credential_version,
            attempt=attempt,
            wasted=wasted,
        )
        recorded = self.record_attempt_usage(plan, observation, attempt_id=attempt_id)
        # UNKNOWN evidence deliberately leaves the dispatch marker
        # dispatched (liability retained); proven non-dispatch returned
        # before any record above.
        return recorded

    @staticmethod
    def _settlement_for(outcome: str, may_have_executed: bool) -> str:
        """Map a logical outcome to a typed accounting settlement.

        ``completed`` used recorded actuals; ``uncertain`` keeps its
        conservative liability. ``failed``/``cancelled`` settle as
        proven non-execution only when no attempt may have executed --
        otherwise they retain the estimate as uncertain liability.
        Every return is a :class:`SettlementOutcome` member, so the
        service never sees a legacy/generic string it must guess at.
        """
        from gateway.accounting.service import SettlementOutcome

        if outcome == "completed":
            return SettlementOutcome.COMPLETED
        if outcome == "uncertain":
            return SettlementOutcome.UNCERTAIN_EXECUTION
        if not may_have_executed:
            return SettlementOutcome.CONFIRMED_NOT_EXECUTED
        return SettlementOutcome.UNCERTAIN_EXECUTION

    @staticmethod
    def _money_is_resolved(result: Any, recorded: Any) -> bool:
        """Whether one finished attempt's money needs no retained liability.

        Delegates to
        :func:`gateway.accounting.service.cost_evidence_complete`, the
        single money-completeness decision (C1-03): proven
        non-dispatch, or a priced ledger actual on the books
        (reported zero-cost resolves; missing/unpriced usage does
        not). Never True without evidence.
        """
        from gateway.accounting.service import cost_evidence_complete

        return cost_evidence_complete(result, recorded)

    def _authorize_retry_attempt(
        self,
        plan: RequestPlan,
        current: Any,
        recorded: Any,
        result: Any,
        attempt_number: int,
    ) -> Any:
        """Reconcile attempt N, then authorize attempt N+1.

        Settles the hold that covered the finished attempt (release
        with recorded actuals or proven non-execution; retain as
        uncertain liability otherwise), then reserves fresh exposure
        for the next attempt on top of everything recorded so far --
        one logical budget context, cumulative enforcement. Returns
        the fresh reservation, ``current`` unchanged when there is no
        enforced budget to authorize against (no service, foreign
        reservation, or no exposure basis: legacy behavior), the string
        ``"denied"`` when the next attempt would breach a limit, or
        ``"unreconciled"`` when the finished attempt's money could not
        be persisted (fail-closed: the caller must not dispatch further
        on unreconciled money).
        """
        from gateway.accounting import BudgetExceededError
        from gateway.accounting.service import SettlementOutcome

        service = self._accounting_service(plan)
        if service is None or current is None:
            return current
        if getattr(service, "preflight", None) is None:
            # Observation-only accounting (no enforcement capability):
            # nothing to authorize against; preserve legacy behavior.
            return current
        amount = getattr(current, "amount", None)
        if amount is None:
            return current
        evidence = getattr(
            getattr(result, "evidence", None), "name", getattr(result, "evidence", None)
        )
        if evidence in ("NOT_SENT", "NOT_EXECUTED"):
            per_attempt = SettlementOutcome.CONFIRMED_NOT_EXECUTED
        elif self._money_is_resolved(result, recorded):
            per_attempt = SettlementOutcome.COMPLETED
        else:
            per_attempt = SettlementOutcome.UNCERTAIN_EXECUTION
        try:
            service.settle(current, per_attempt)
        except Exception:
            # P0-05: reconciliation persistence failed (the service is
            # now degraded and holds the exposure). Fail closed: no
            # further physical attempt may dispatch on unreconciled
            # money. The loop reports uncertainty, never non-execution.
            return "unreconciled"
        retry_model = (
            getattr(current, "model", "")
            or getattr(plan, "target_model", "")
            or getattr(plan, "upstream_model_id", "")
            or getattr(plan, "route_model", "")
        )
        target = getattr(plan, "target", None)
        env = getattr(getattr(plan, "route", None), "environment", "")
        from gateway.credentials import route_account_identity
        retry_provider = (
            getattr(current, "provider", "")
            or getattr(target, "provider", "")
            or getattr(plan, "target_provider", "")
            or getattr(plan, "route_provider", "")
            or ""
        )
        retry_account = (
            getattr(current, "account", "")
            or getattr(target, "account", "")
            or (route_account_identity(env) if env else "")
            or ""
        )
        try:
            _status, fresh = self.check_budget(
                plan,
                amount,
                provider=retry_provider or None,
                account=retry_account or None,
                model=retry_model,
                attempt_id=physical_attempt_id(
                    plan.logical_request_id, attempt_number + 1
                ),
                estimated_input_tokens=getattr(
                    current, "estimated_input_tokens", None),
            )
        except BudgetExceededError:
            return "denied"
        return fresh

    def settle_budget(
        self, plan: RequestPlan, reservation: Any, outcome: str = "completed"
    ) -> None:
        """Release a preflight reservation exactly once (idempotent)."""
        if reservation is None:
            return
        service = self._accounting_service(plan)
        if service is None:
            release = getattr(reservation, "release", None)
            if callable(release):
                release()
            return
        try:
            service.settle(reservation, outcome)
        except Exception as exc:
            # Settlement must never replace the request's actual
            # outcome: audit the failure (best effort, never raising)
            # and let the already-determined LogicalOutcome stand. The
            # hold itself is released by the service even when
            # liability retention fails, so nothing leaks here.
            audit = getattr(service, "audit", None)
            if callable(audit):
                audit(
                    "settle_failed",
                    reservation_id=getattr(reservation, "reservation_id", ""),
                    outcome=outcome,
                    error_type=type(exc).__name__,
                )
