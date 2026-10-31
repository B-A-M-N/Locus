from __future__ import annotations

import time
from dataclasses import dataclass, replace
from typing import Any, Optional

from gateway.runtime.context import (
    RequestPlan, RequestResources, RuntimeGeneration, new_logical_request_id,
)
from gateway.runtime.coordinator_support import *  # shared protocol helpers
from gateway.runtime.coordinator_support import _attempt_category

class CoordinatorPreparationMixin:
    def prepare_request(self) -> RuntimeGeneration:
        """Pin one generation for the whole logical request.

        Returns the active RuntimeGeneration, falling back to a snapshot
        built from the handler's legacy class attributes when no Runtime
        has been installed yet (migration period). Every binding the
        request path reads is shadowed onto the handler instance so a
        mid-flight reload can never mix two generations inside one
        logical request.
        """
        runtime = getattr(self.handler, "runtime", None)
        # Trust an attached runtime only when it belongs to the handler's
        # current manager: a directly swapped manager (or a runtime leaked
        # from an unrelated serving setup) must fall back to legacy
        # pinning, never to a stale generation.
        if (runtime is not None and getattr(runtime, "manager", None)
                is getattr(self.handler, "config_manager", None)):
            generation = runtime.generation
            # Shadow as instance attributes so a mid-flight reload can
            # never mix two generations inside one logical request.
            self.handler.config = generation.config
            controllers = getattr(generation, "controllers", None) or {}
            try:
                self.handler.admission_controller = controllers.get(
                    getattr(generation.config, "provider_id", None))
            except Exception:
                pass
            for _binding_name in self._PINNED_BINDINGS:
                if _binding_name == "admission_controller":
                    continue
                try:
                    setattr(self.handler, _binding_name,
                            getattr(generation, _binding_name))
                except AttributeError:
                    pass
            return generation
        manager = getattr(self.handler, "config_manager", None)
        if manager is not None:
            try:
                snapshot = manager.snapshot
                self.handler.config = snapshot.config
            except Exception:
                pass
            # No runtime installed: shadow the handler's own class
            # attributes, exactly as the legacy request path did, so
            # fixture-wired handlers behave identically.
            for _binding_name in self._PINNED_BINDINGS:
                try:
                    setattr(self.handler, _binding_name,
                            getattr(self.handler, _binding_name))
                except AttributeError:
                    pass
            return self._legacy_generation()
        for _binding_name in self._PINNED_BINDINGS:
            try:
                setattr(self.handler, _binding_name,
                        getattr(self.handler, _binding_name))
            except AttributeError:
                pass
        return self._legacy_generation()


    def resolve_plan(self, generation: RuntimeGeneration) -> Any:
        """Resolve inbound route and authenticate/authorize the caller.

        Returns a RequestPlan on success or a tuple
        ("error", status, code, message) / ("route_error", None) when the
        request must fail before any body is read. The exception contract
        mirrors the legacy request path exactly: typed configuration,
        identity, and authorization failures become typed tuples, and
        unexpected exceptions propagate.
        """
        from gateway.config import RouteProviderConfigError
        from gateway.security.auth import (
            ClientIdentityError,
            PrincipalError,
            RouteProviderUnconfigured,
        )

        handler = self.handler
        route = handler._select_route()
        if route is None:
            return ("route_error", None)
        # Bound before identity, exactly as the legacy path: identity
        # resolution reads the active route's controller.
        handler.active_route = route
        try:
            route_provider = handler._route_provider_fn(
                handler.config, route.environment)
        except (RouteProviderConfigError, RouteProviderUnconfigured) as exc:
            status = getattr(exc, "status", 500)
            code = getattr(exc, "code", "gateway_configuration_error")
            return ("error", status, code, str(exc))
        try:
            principal = handler._identify_client()
        except ClientIdentityError as exc:
            return ("error", 400, "invalid_client_identity", str(exc))
        except PrincipalError as exc:
            return ("error", exc.status, exc.code, str(exc))
        try:
            handler.principal_resolver.authorize(principal)
            handler._authorize_destination(principal, route)
            handler.principal_resolver.check_rate_limit(principal)
        except PrincipalError as exc:
            return ("error", exc.status, exc.code, str(exc))
        return RequestPlan(
            logical_request_id=new_logical_request_id(),
            generation=generation,
            route=route,
            principal=principal,
            route_provider=route_provider,
        )


    def reserve_resources(self, plan: RequestPlan) -> RequestResources:
        """Create the scoped resource owner for this logical request."""
        return RequestResources()


    def bind_executable_target(self, plan: RequestPlan,
                               decision: Any) -> RequestPlan:
        """Attach the router's authorized decision to the plan.

        Second half of request planning: runs after bounded body parsing,
        when capabilities and context requirements are known. Stores the
        already-validated ``RouteTarget`` as one immutable value and
        mirrors its identities onto the plan's string fields, so every
        downstream stage (credential, budget, execution) shares one
        executable target. Returns a NEW plan; the inbound plan is
        frozen and untouched.
        """
        target = decision.target
        return replace(
            plan,
            target=target,
            target_provider=getattr(target, "provider", "") or "",
            target_model=getattr(decision, "served_model", "") or "",
            upstream_model_id=getattr(target, "model_id", "") or "",
        )


    def resolve_execution(self, *, router: Any, requested_model: str,
                            permissions: Any, inbound_environment: str,
                            required_features: Any = (),
                            context_tokens: Any = None,
                            max_cost: Any = None) -> Any:
        """Accept the router's authorized decision or return typed failure.

        Returns ``("ok", RoutingDecision)`` or ``("routing_error", status,
        code, message)``; never implements routing policy itself.
        """
        from gateway.router.errors import RoutingError
        from gateway.router.execution import (
            resolve_executable_target,
            routing_http_status,
        )

        try:
            decision = resolve_executable_target(
                router=router,
                requested_model=requested_model,
                permissions=permissions,
                inbound_environment=inbound_environment,
                required_features=required_features,
                context_tokens=context_tokens,
                max_cost=max_cost,
            )
        except Exception as exc:
            from gateway.security.auth import PrincipalError

            if not isinstance(exc, (RoutingError, PrincipalError)):
                raise
            status, code = routing_http_status(exc)
            return ("routing_error", status, code, str(exc))
        return ("ok", decision)


    def _accounting_service(self, plan: RequestPlan) -> Any:
        """The generation's accounting service, or None when unenforced."""
        generation = getattr(plan, "generation", None)
        return getattr(generation, "accounting_service", None)


    def check_budget(self, plan: RequestPlan, estimate: Any, *,
                     client_identity: Any = None,
                     provider: Any = None,
                     account: Any = None,
                     route_id: str = "",
                     model: str = "",
                     attempt_id: str = "") -> Any:
        """Reserve estimated spend for the plan before dispatch.

        Returns ``("reserved", BudgetReservation)`` or ``("skipped", None)``
        when the generation configures no accounting service. A typed
        ``BudgetExceededError`` propagates on denial -- the coordinator
        never invents its own quota policy.
        """
        service = self._accounting_service(plan)
        if service is None:
            return ("skipped", None)
        # Spend MUST follow the executable target: the provider/account
        # charged are the provider/account that will actually execute.
        # Explicit arguments win; then the bound target; then the legacy
        # route-derived fields (pre-routing plans only).
        target = getattr(plan, "target", None)
        reservation = service.preflight(
            client_identity=(client_identity if client_identity is not None
                             else getattr(plan, "client_identity", None)
                             or getattr(getattr(plan, "principal", None),
                                        "name", None)),
            provider=(provider if provider is not None
                      else (getattr(target, "provider", "") or None)
                      or getattr(plan, "target_provider", None)
                      or getattr(plan, "route_provider", None)),
            account=(account if account is not None
                     else (getattr(target, "account", "") or None)),
            route_id=route_id
            or getattr(getattr(plan, "route", None), "environment", ""),
            model=model,
            estimate=estimate,
            attempt_id=attempt_id,
        )
        return ("reserved", reservation)


    def record_attempt_usage(self, plan: RequestPlan,
                             observation: Any, *,
                             attempt_id: str = "") -> Any:
        """Persist one physical attempt (actuals, including wasted retries).

        Returns the ledger entry, or None when no accounting service is
        configured. Estimates keep their provenance on the observation;
        nothing is mislabeled as provider-reported here.
        """
        service = self._accounting_service(plan)
        if service is None:
            return None
        return service.record_attempt(observation, attempt_id=attempt_id)


    def note_attempt_dispatch(self, plan: RequestPlan, *,
                              attempt_id: str,
                              reservation: Any = None) -> None:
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
        service = self._accounting_service(plan)
        if service is None:
            return
        note = getattr(service, "note_dispatch", None)
        if not callable(note):
            return
        target = getattr(plan, "target", None)
        reservation_amount = getattr(reservation, "amount", None)
        price_version = getattr(service, "price_version", "") or ""
        note(
            attempt_id,
            provider=(getattr(reservation, "provider", None)
                      or (getattr(target, "provider", "") or None)),
            account=(getattr(reservation, "account", None)
                     or (getattr(target, "account", "") or None)),
            model=(getattr(plan, "target_model", "")
                   or getattr(plan, "upstream_model_id", "")),
            estimate=reservation_amount,
            price_version=price_version or None,
            client_identity=(getattr(reservation, "client_identity", None)
                            or getattr(plan, "client_identity", None)),
        )


    def record_attempt_result(self, plan: RequestPlan, result: Any, *,
                                attempt_id: str,
                                client_identity: Any = None,
                                credential_id: str = "",
                                credential_version: str = "",
                                attempt: int = 1,
                                wasted: bool = False) -> Any:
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
        if evidence_name in ("NOT_SENT", "NOT_EXECUTED"):
            service = self._accounting_service(plan)
            settle_attempt = getattr(service, "settle_attempt", None)
            if callable(settle_attempt):
                settle_attempt(attempt_id, evidence)
            return None
        from gateway.accounting.usage import observation_from_attempt

        target = getattr(plan, "target", None)
        observation = observation_from_attempt(
            result,
            client_identity=(client_identity
                             if client_identity is not None
                             else getattr(plan, "client_identity", None)
                             or getattr(getattr(plan, "principal", None),
                                        "name", None) or ""),
            account=(getattr(target, "account", "") or ""),
            model=(getattr(plan, "target_model", "")
                   or getattr(plan, "upstream_model_id", "")),
            route_id=getattr(getattr(plan, "route", None),
                             "environment", ""),
            credential_id=credential_id,
            credential_version=credential_version,
            attempt=attempt,
            wasted=wasted,
        )
        recorded = self.record_attempt_usage(
            plan, observation, attempt_id=attempt_id)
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
        self, plan: RequestPlan, current: Any, recorded: Any,
        result: Any, attempt_number: int) -> Any:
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
        evidence = getattr(getattr(result, "evidence", None), "name",
                           getattr(result, "evidence", None))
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
        try:
            _status, fresh = self.check_budget(
                plan, amount,
                attempt_id=physical_attempt_id(
                    plan.logical_request_id, attempt_number + 1))
        except BudgetExceededError:
            return "denied"
        return fresh


    def settle_budget(self, plan: RequestPlan, reservation: Any,
                      outcome: str = "completed") -> None:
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
                    reservation_id=getattr(
                        reservation, "reservation_id", ""),
                    outcome=outcome,
                    error_type=type(exc).__name__,
                )
