"""gateway.runtime.coordinator — request orchestration stages.

Coordinates existing subsystems. Implements no model-selection rules,
credential-store mechanics, circuit-breaker transitions, or pricing
formulas. Wave 1: stage boundaries + generation pinning; the live
_handler still executes through these stages so behavior is unchanged.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, replace
from typing import Any, Optional


@dataclass(frozen=True)
class LogicalOutcome:
    """Normalized terminal outcome of one logical request execution.

    ``status`` is one of ``completed`` / ``failed`` / ``uncertain`` /
    ``cancelled``. ``result`` is the last :class:`AttemptResult`;
    ``attempt_ids`` are the stable ``<request>#a<n>`` identities shared
    by telemetry, accounting and the lifecycle. Immutable: the outcome
    is a value, not a handle.
    """

    status: str
    result: Any = None
    attempts: int = 0
    attempt_ids: Any = ()
    reason: str = ""


#: Adapter error-kind to legacy retry-classification category. Module-level
#: so the hot attempt path does not rebuild it per call.
_ERROR_CATEGORY_BY_KIND = {
    "rate_limited": "rate_limited",
    "auth_failure": "authentication",
    "quota_exhausted": "quota_exhausted",
    "invalid_request": "client_error",
    "capability_error": "capability_error",
    # Administrative refusal: deterministic for this deployment, never
    # a provider-health signal. Deliberately NOT in the transient set.
    "route_disabled": "route_disabled",
    # Known-bad credential: deterministic until requalified, never a
    # provider-health signal. Deliberately NOT in the transient set.
    "credential_unavailable": "credential_unavailable",
    "overload": "upstream_5xx",
    "upstream_outage": "transport",
    "protocol_violation": "transport",
    "incomplete_response": "incomplete_response",
    "edge_rejection": "edge_rejection",
    # Downstream delivery outcome, never a provider-health signal and
    # never a replay trigger on its own.
    "client_disconnected": "client_disconnected",
}


def physical_attempt_id(logical_request_id: str, attempt_number: int) -> str:
    """One constructor for physical-attempt identity.

    The coordinator loop, the HTTP relay (headers + terminal
    telemetry), dispatch markers, spending records and retry
    diagnostics must all name the same attempt the same way, or
    headers-phase and terminal observations update two different
    records. ``attempt_number`` is 1-based (``PhysicalAttempt.number``).
    """
    return "%s#a%d" % (logical_request_id, attempt_number)


def new_downstream_commit_state() -> dict:
    """Fresh explicit downstream commit state for one response.

    Four flags, all clear: ``header_committed`` (a status line went
    out), ``bytes_committed`` (body-byte count on the wire),
    ``write_failed`` (a downstream write raised), and
    ``downstream_disconnected`` (the client is gone). The HTTP relay
    owns one of these per response; the commitment reading below is
    the only replay/commitment question the loop may ask it.
    """
    return {
        "header_committed": False,
        "bytes_committed": 0,
        "write_failed": False,
        "downstream_disconnected": False,
    }


def downstream_output_committed(state: Any) -> bool:
    """Whether any downstream header or byte is committed.

    True once a status line went out OR any body byte did. Delivery
    failure and disconnect alone never read as committed: they
    describe HOW delivery ended, not THAT bytes went out. Tolerant of
    legacy relay states that lack the explicit keys (reads clear).
    """
    try:
        if state.get("header_committed"):
            return True
        return int(state.get("bytes_committed") or 0) > 0
    except Exception:
        return False


def _attempt_category(result: Any) -> str:
    """Map an AttemptResult to the legacy retry-classification category.

    The adapter's normalized error kind drives the mapping; without an
    error, truncation and status codes do. Non-transient by default --
    only the known-transient categories below (plus a bare 429) ever
    authorize a replay through ``evaluate_retry``.
    """
    error = getattr(result, "error", None)
    kind = getattr(getattr(error, "kind", None), "value", None) or ""
    if kind:
        return _ERROR_CATEGORY_BY_KIND.get(kind, "transport")
    if getattr(result, "terminal_incomplete", False):
        return "truncated"
    status = int(getattr(result, "status", 0) or 0)
    if status == 429:
        return "rate_limited"
    if status >= 500:
        return "upstream_5xx"
    return "transport"

from gateway.runtime.context import (
    RequestPlan,
    RequestResources,
    RuntimeGeneration,
    new_logical_request_id,
)


def map_admission_rejection(diagnostic: Any,
                            controller_status: Any) -> Any:
    """Map a controller admission diagnostic to a typed rejection.

    Pure function of the diagnostic snapshot: replicates the legacy
    request path's exact status/code/message/retry-after mapping
    (cooldown -> 429, circuit/model-pause/timeout/capacity -> 503
    variants). Imported here so the mapping is unit-testable without
    a handler; the coordinator calls it from ``acquire_admission``.
    """
    from gateway.runtime.context import AdmissionRejection

    diagnostic = dict(diagnostic or {})
    controller_status = dict(controller_status or {})
    reason = diagnostic.get("rejection_reason", "")
    rate_limited = reason == "rate_limit_backoff"
    circuit_open = reason == "provider_circuit_open"
    model_paused = reason == "model_paused"
    retry_after = max(
        1, int(float(diagnostic.get("retry_after_seconds", 0)) + 0.999))
    model_rate_limited = (
        model_paused and diagnostic.get("model_pause_reason") == "429")
    upstream_rate_limited = rate_limited or model_rate_limited
    if circuit_open:
        error_message = (
            "the requested provider route is temporarily unavailable")
        error_code = "ALL_PROVIDER_CIRCUITS_OPEN"
    elif rate_limited:
        error_message = "upstream rate limit cooldown is active"
        error_code = "UPSTREAM_RATE_LIMITED_COOLDOWN"
    elif model_rate_limited:
        error_message = "upstream model rate limit cooldown is active"
        error_code = "UPSTREAM_MODEL_RATE_LIMITED_COOLDOWN"
    elif model_paused:
        error_message = "model capacity is paused"
        error_code = "MODEL_CAPACITY_PAUSED"
    elif reason == "admission_timeout":
        error_message = "gateway queue wait exceeded its request budget"
        error_code = "GATEWAY_QUEUE_TIMEOUT"
    else:
        error_message = "gateway at capacity"
        error_code = "GATEWAY_AT_CAPACITY"
    return AdmissionRejection(
        reason=reason,
        downstream_status=429 if upstream_rate_limited else 503,
        error_code=error_code,
        error_message=error_message,
        retry_after=retry_after,
        upstream_rate_limited=upstream_rate_limited,
        diagnostic=diagnostic,
        controller_status=controller_status,
    )


    # -- stage 3b: admission (controller ticket + typed rejection) -----
class RequestCoordinator:
    """Bounded orchestration stages for one logical request."""

    def __init__(self, handler: Any):
        self.handler = handler

    # Bindings shadowed per request, mirroring the legacy handler's own
    # pinning loop plus the generation-owned execution constraints. The
    # instance shadows are request scoping: later class-attribute swaps
    # (reload) are invisible here.
    _PINNED_BINDINGS = (
        "environments",
        "admission_controllers",
        "admission_controller",
        "principal_resolver",
        "credential_manager",
        "model_router",
        "provider_adapter",
        "environment_adapters",
        "operational_views",
        "health_service",
        "lifecycle_v2",
        "coordinator_execute",
        "accounting_service",
        "uncertain_attempts",
    )

    # -- stage 1: pin the runtime generation for this request ------------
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

    # -- stage 2: resolve plan (route + principal, pre-body) -------------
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

    # -- stage 3: reserve scoped resources --------------------------------
    def reserve_resources(self, plan: RequestPlan) -> RequestResources:
        """Create the scoped resource owner for this logical request."""
        return RequestResources()

    # -- stage 2b: bind the executable target (post-body) ------------------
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

    # -- stage 3b: budget reservation (spend enforcement) -------------------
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

    def acquire_credential(self, plan: RequestPlan,
                           resources: RequestResources,
                           allow_passthrough: Any = None,
                           selected_credential: Any = None) -> Any:
        """Atomically lease the plan's executable credential into scope.

        Uses the EXECUTABLE target (``plan.target``) when routing has
        bound one -- provider AND account come from the target, never
        from the inbound route alone -- and falls back to the
        route-derived identity only for pre-routing plans. Uses
        ``lease_for_target`` (select + pin + secret under one lock) and
        registers the lease with ``resources`` immediately, so its
        lifetime ends in resource-scope cleanup -- never in a retry or
        error branch. Returns the ``CredentialBinding``.

        Passthrough policy: ``None`` (default) keeps the historical
        fallback only when no credential manager is configured; a
        configured manager with no assignable credential fails closed
        (typed local failure, zero upstream calls) instead of silently
        downgrading. Pass ``True`` explicitly only to reproduce the
        legacy inline fallback during migration; the managed-only policy
        decision itself belongs to validated configuration (P1-02).
        """
        from gateway.credentials.resolution import (
            credential_identity_for,
            ManagedCredentialUnavailable,
            resolve_credential_binding,
            route_account_identity,
        )
        from gateway.credentials.health import default_registry

        generation = plan.generation
        route = getattr(plan, "route", None)
        environment = getattr(route, "environment", "") or ""
        target = getattr(plan, "target", None)
        if target is not None and getattr(target, "provider", ""):
            provider = target.provider
            account = (getattr(target, "account", "")
                       or route_account_identity(environment))
        else:
            provider = (getattr(plan, "route_provider", "")
                        or getattr(plan, "target_provider", ""))
            account = route_account_identity(environment)
        manager = getattr(generation, "credential_manager", None)
        if allow_passthrough is None:
            allow_passthrough = manager is None
        # Fail fast on an exhausted/invalid credential: zero upstream
        # contact. The resolution layer re-checks after lease selection;
        # this pre-check covers the env-var path before any dispatch.
        if manager is None:
            try:
                _identity = credential_identity_for(
                    environment,
                    getattr(getattr(generation, "config", None),
                            "provider_id", ""))
                _ok, _state, _detail = default_registry().dispatchable(
                    _identity)
                if not _ok:
                    raise ManagedCredentialUnavailable(
                        f"credential {_identity} is {_state}: {_detail}"
                    )
            except ManagedCredentialUnavailable:
                raise
            except Exception as exc:
                # Health-lookup FAILURE (not an unobserved identity,
                # which returns ok=True): managed-only routes fail
                # closed on unknown health; other environments follow
                # the explicit degraded-operation policy (proceed
                # without health evidence -- the resolution layer
                # re-checks after lease selection).
                from gateway.credentials.resolution import (
                    MANAGED_ONLY_ENVIRONMENTS as _STRICT_ENVS)
                if environment in _STRICT_ENVS:
                    raise ManagedCredentialUnavailable(
                        "credential health unknown for environment "
                        "%r, failing closed: %s" % (
                            environment, type(exc).__name__)) from exc
                pass
        if manager is not None:
            from gateway.credentials.resolution import CredentialBinding
            select = getattr(manager, "select", None)
            lease_selected = getattr(manager, "_lease_for_selection", None)
            if not callable(select) or not callable(lease_selected):
                # Compatibility for credential-manager implementations that
                # expose only the established atomic lease_for_target API.
                # The live CredentialManager supports selection/revalidation;
                # this path also keeps explicit passthrough policy intact.
                binding = resolve_credential_binding(
                    manager, provider, account, environment,
                    getattr(getattr(generation, "config", None),
                            "provider_id", ""),
                    allow_passthrough=allow_passthrough,
                )
            else:
                if selected_credential is None:
                    # Direct coordinator callers (for example administrative
                    # probes) may not have an admission step. Select now; the
                    # request path passes its pre-admission selection explicitly
                    # and revalidates that exact version after waiting.
                    selected_credential = select(provider, account)
                if selected_credential is None:
                    # Preserve the configured passthrough policy when no
                    # managed credential is assignable; normal production
                    # requests still fail closed unless explicitly enabled.
                    binding = resolve_credential_binding(
                        manager, provider, account, environment,
                        getattr(getattr(generation, "config", None),
                                "provider_id", ""),
                        allow_passthrough=allow_passthrough,
                    )
                else:
                    lease = lease_selected(selected_credential)
                    if lease is None:
                        raise ManagedCredentialUnavailable(
                            "selected credential changed or became unavailable while "
                            "waiting for admission"
                        )
                    identity = selected_credential.credential_id
                    try:
                        _ok, _state, _detail = default_registry().dispatchable(
                            identity,
                            credential_version=selected_credential.version)
                    except Exception:
                        lease.release()
                        raise ManagedCredentialUnavailable(
                            "credential health could not be checked"
                        )
                    if not _ok:
                        lease.release()
                        raise ManagedCredentialUnavailable(
                            f"credential {identity} is {_state}: {_detail}"
                        )
                    try:
                        secret = lease.secret().reveal()
                    except Exception:
                        lease.release()
                        raise
                    binding = CredentialBinding(
                        mode="managed", lease=lease, secret=secret,
                        credential_health_identity=identity)
        else:
            binding = resolve_credential_binding(
                manager,
                provider,
                account,
                environment,
                getattr(getattr(generation, "config", None),
                        "provider_id", ""),
                allow_passthrough=allow_passthrough,
            )
        if binding.lease is not None:
            try:
                resources.register_lease(binding.lease)
            except Exception:
                # The scope was already closed (or registration itself
                # broke): the live lease must not escape unowned. Release
                # is idempotent, so scope cleanup stays safe too.
                binding.lease.release()
                raise
        return binding

    def select_credential_for_admission(self, plan: RequestPlan) -> tuple[str, Any]:
        """Select a stable credential identity without acquiring a lease.

        This runs before admission so queued requests own no secret or lease.
        The returned managed record is only a nonsecret selection token; the
        exact version is revalidated and leased after admission.
        """
        from gateway.credentials.resolution import (
            credential_identity_for, route_account_identity,
        )
        generation = plan.generation
        route = getattr(plan, "route", None)
        environment = getattr(route, "environment", "") or ""
        target = getattr(plan, "target", None)
        if target is not None and getattr(target, "provider", ""):
            provider = target.provider
            account = (getattr(target, "account", "")
                       or route_account_identity(environment))
        else:
            provider = (getattr(plan, "route_provider", "")
                        or getattr(plan, "target_provider", ""))
            account = route_account_identity(environment)
        manager = getattr(generation, "credential_manager", None)
        if manager is not None:
            record = manager.select(provider, account)
            return (getattr(record, "credential_id", "") if record else "",
                    record)
        provider_id = getattr(getattr(generation, "config", None),
                              "provider_id", "")
        return credential_identity_for(environment, provider_id), None

    def bind_executable_plan(self, plan: RequestPlan, body: bytes,
                             raw_model: Any, route_model: str,
                             method: str) -> Any:
        """Enforce model scope, resolve the executable target, bind it.

        Runs after the body is read but before admission: a denied or
        unroutable request must not consume a queue slot or contact the
        upstream. Returns ``("ok", new_plan, new_body, new_route_model,
        served_model)`` or ``("error", status, code, message)`` with the
        legacy path's exact mapping. The plan is immutable: binding
        returns a NEW plan, the inbound plan is untouched.
        """
        from gateway.security.auth import PrincipalError

        handler = self.handler
        try:
            handler._authorize_model(
                plan.principal, raw_model, route_model, method)
        except PrincipalError as exc:
            return ("error", exc.status, exc.code, str(exc))
        router = getattr(handler, "model_router", None)
        if router is None or not route_model:
            return ("ok", plan, body, route_model, route_model)
        permissions = (
            plan.principal.permissions
            if any(
                token.startswith(("provider:", "account:", "model:"))
                for token in plan.principal.permissions
            )
            else None
        )
        from gateway.router.execution import (
            apply_target_model,
            request_requirements,
        )
        from gateway.usage import estimate_tokens

        req_features, _ = request_requirements(body)
        routed = self.resolve_execution(
            router=router,
            requested_model=route_model,
            permissions=permissions,
            inbound_environment=getattr(plan.route, "environment", ""),
            required_features=req_features,
            context_tokens=estimate_tokens(
                body, handler.config.chars_per_token),
        )
        if routed[0] != "ok":
            _, status, code, message = routed
            return ("error", status, code, message)
        decision = routed[1]
        bound = self.bind_executable_target(plan, decision)
        target_model_id = getattr(decision.target, "model_id", "") or ""
        if target_model_id:
            body, _ = apply_target_model(body, target_model_id)
            route_model = target_model_id
        return ("ok", bound, body, route_model, decision.served_model)

    def acquire_admission(self, plan: RequestPlan, *, client: str,
                          priority: int, route_model: str,
                          timeout_s: float, log_entry: Any = None,
                          result_diagnostic: Any = None,
                          credential_identity: str = "") -> Any:
        """Admit the request through the generation's controller.

        Returns ``("admitted", event)`` on success, ``("disconnected",
        None)`` when the caller went away while queued, or
        ``("rejected", AdmissionRejection)`` carrying the exact legacy
        status/code/message mapping. The controller mechanics stay in
        the admission owner; only the call sequencing and the rejection
        contract move here. Admission happens AFTER routing/identity
        (a denied request must not consume a queue slot) and BEFORE
        credential acquisition (no lease is held while queued).
        """
        handler = self.handler
        if result_diagnostic is None:
            result_diagnostic = {}
        # One RPM unit per logical request: begin the request-owned
        # ticket here (after routing/identity, before any credential
        # is held) so the initial admission and every retry re-admit
        # share it. The shared decide skips RPM counting for ticketed
        # attempts; without a budget there is no RPM to count and the
        # legacy path is unchanged. A refused begin maps exactly like
        # the controller's own fail-fast RPM probe (same reason, same
        # retry hint keys), so callers cannot distinguish the two.
        logical = None
        try:
            controller = handler._ctl()
        except Exception:
            controller = None
        budget = getattr(controller, "shared_budget", None) \
            if controller is not None else None
        target = getattr(plan, "target", None)
        target_provider = getattr(target, "provider", "") or None
        target_account = getattr(target, "account", "") or None
        target_model = (
            getattr(target, "model_id", "")
            or getattr(plan, "target_model", "")
            or route_model
        )
        if budget is not None:
            try:
                logical = budget.begin_logical_request(
                    client,
                    provider=(target_provider or getattr(
                        controller, "shared_provider_id",
                        getattr(controller, "_provider_id", ""))),
                    model=target_model,
                    account=(target_account or getattr(
                        controller, "account", "")),
                )
            except Exception:
                logical = None
            if logical is None:
                reason = getattr(
                    budget, "last_rejection_reason", "") or \
                    "client_rate_limit"
                try:
                    retry_after = float(
                        controller._capacity_retry_after_seconds())
                except Exception:
                    retry_after = 0.0
                result_diagnostic["rejection_reason"] = reason
                result_diagnostic["retry_admission_reason"] = reason
                result_diagnostic["retry_after_seconds"] = retry_after
                diagnostic = controller.admission_diagnostic(
                    client, priority, route_model)
                diagnostic.update(result_diagnostic)
                return ("rejected", map_admission_rejection(
                    diagnostic, controller.get_status()))
        admission_kwargs = {
            "timeout": timeout_s,
            "result_diagnostic": result_diagnostic,
            "logical": logical,
            "provider": target_provider,
            "account": target_account,
        }
        if credential_identity:
            admission_kwargs["credential"] = credential_identity
        event = handler._admit_request(
            log_entry, client, priority, target_model, **admission_kwargs)
        if event is not None:
            try:
                event._logical_ticket = logical
            except Exception:
                pass
            return ("admitted", event)
        reason = result_diagnostic.get("rejection_reason", "")
        if reason == "client_disconnected":
            return ("disconnected", None)
        controller = handler._ctl()
        diagnostic = controller.admission_diagnostic(
            client, priority, route_model)
        diagnostic.update(result_diagnostic)
        return ("rejected", map_admission_rejection(
            diagnostic, controller.get_status()))

    # -- stage 3c: request-owned admission holder ------------------------
    # Direct re-admit parity (row 76): the logical request holds at most
    # ONE physical ticket at a time. The initial ticket is acquired by
    # stage 3b; the retry loop releases it before backoff/cooldown and
    # re-admits after; the request finally releases whatever is held.
    # The controller itself is ticket-idempotent, so a second release of
    # the same ticket is a counted no-op, never a double decrement.
    class AdmissionHolder:
        """Owns one logical request's current admission ticket.

        Tracks the live ticket, the priority it was admitted with, and
        release status. Shared by the accept path (initial attach), the
        coordinator retry loop (release before wait, re-admit after),
        and the request finally (release whatever is still held).
        """

        #: Retry priority: fresh requests keep preference, retries age
        #: into P1 so they cannot starve indefinitely (legacy parity).
        RETRY_PRIORITY = 1

        def __init__(self, handler: Any, *, client: str,
                     route_model: str, priority: int) -> None:
            self._handler = handler
            self.client = client
            self.route_model = route_model
            self.priority = priority
            self.provider: Optional[str] = None
            self.account: Optional[str] = None
            self.credential_identity = ""
            self.ticket: Any = None
            self.released = True
            # Request-owned logical-request ticket (one RPM unit per
            # logical request). Picked up from the initial admission
            # event; retried re-admissions pass the SAME ticket so the
            # shared budget never counts another unit. None on the
            # legacy path (no shared budget), where per-attempt
            # counting is unchanged.
            self.logical_ticket: Any = None
            # P1-02: unconfirmed-release diagnostics. ``release_error``
            # keeps the most recent controller failure (None after a
            # confirmed release); ``release_attempts`` counts every
            # controller call so operators can tell an idempotent
            # already-released no-op (no new attempt) from a retried
            # failure.
            self.release_attempts = 0
            self.release_error: Any = None

        @property
        def held(self) -> bool:
            return self.ticket is not None and not self.released

        def controller(self) -> Any:
            """The live admission controller (capacity is live state)."""
            return self._handler._ctl()

        def queue_wait_s(self) -> float:
            """Configured queue-wait bound for re-admission timeouts."""
            return self._handler._effective_queue_wait_seconds()

        def attach(self, ticket: Any) -> None:
            """Take ownership of an already-acquired ticket."""
            self.ticket = ticket
            self.released = False
            try:
                carried = getattr(ticket, "_logical_ticket", None)
            except Exception:
                carried = None
            if carried is not None:
                self.logical_ticket = carried
            self.provider = getattr(ticket, "_budget_provider", None)
            self.account = getattr(ticket, "_budget_account", None)
            self.credential_identity = getattr(
                ticket, "_budget_credential", "")

        def release(self, *, cancelled: bool = False) -> None:
            """Release the held ticket (idempotent, fail-closed).

            The holder is marked released only after the controller
            confirms the release. A controller failure keeps the
            ticket attached (``held`` stays True) and records the
            error on ``release_error``, so a later cleanup retries the
            SAME ticket: the controller's ticket-once guard turns a
            retried-after-success into a counted no-op, never a double
            decrement. Unknown release correctness therefore fails
            closed (capacity stays accounted occupied) instead of
            silently freeing capacity that may still be held.
            """
            if not self.held:
                return
            self.release_attempts += 1
            try:
                self._handler._ctl().release(
                    self.client, self.priority, self.route_model,
                    cancelled=cancelled, ticket=self.ticket)
            except Exception as exc:
                self.release_error = exc
                raise
            self.released = True
            self.release_error = None

        def close_logical(self) -> None:
            """Close the request-owned logical ticket, if any.

            Called once when the logical request finally settles
            (see ``settle_delegation``): marks the ticket closed on
            the shared budget that issued it. Never raises; physical
            capacity was already released and log completion must
            not depend on this bookkeeping.
            """
            ticket = self.logical_ticket
            self.logical_ticket = None
            if ticket is None:
                return
            try:
                budget = getattr(
                    self.controller(), "shared_budget", None)
            except Exception:
                budget = None
            if budget is None:
                return
            try:
                budget.complete_logical_request(ticket)
            except Exception:
                pass

        def reacquire(self, *, timeout_s: float,
                      wait_for_cooldown: bool, attempt: int,
                      log_entry: Any = None,
                      result_diagnostic: Any = None) -> Any:
            """Re-enter admission for a retry at the retry priority.

            Returns the new ticket, or None when re-admission fails
            (diagnostic carries the typed reason). On success the holder
            owns the new ticket; on failure the old (released) ticket
            stays released -- no phantom ownership.
            """
            if result_diagnostic is None:
                result_diagnostic = {}
            event = self._handler._admit_request(
                log_entry, self.client, self.RETRY_PRIORITY,
                self.route_model, timeout=timeout_s, attempt=attempt,
                wait_for_cooldown=wait_for_cooldown,
                result_diagnostic=result_diagnostic,
                logical=self.logical_ticket,
                provider=self.provider,
                account=self.account,
                credential=self.credential_identity)
            if event is not None:
                self.ticket = event
                self.priority = self.RETRY_PRIORITY
                self.released = False
            return event

    # -- stage 3d: retry re-admission (row 76: direct parity) ---------
    # Capacity reasons that mean "someone else holds the slots" (a
    # later re-admit may succeed) versus a cooldown that outruns the
    # retry budget (retrying is pointless). Mirrors the legacy
    # _proxy() mapping exactly.
    _CAPACITY_REASONS = frozenset({
        "admission_capacity", "model_capacity", "credential_capacity",
        "provider_circuit_open",
    })

    # Legacy per-attempt retry_decision vocabulary for abandoned
    # outcomes, keyed by gateway error code. Mirrors the deleted
    # loop's send_retry_failure call sites exactly.
    _RETRY_DECISION_FOR_ABANDON_CODE = {
        "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN": "cooldown_exceeds_budget",
        "GATEWAY_RETRY_BUDGET_EXHAUSTED": "retry_budget_exhausted",
        "GATEWAY_RETRY_ADMISSION_TIMEOUT": "admission_capacity_timeout",
        "GATEWAY_RETRY_ADMISSION_REJECTED": "admission_rejected",
    }

    def _reenter_for_retry(self, *, logical: Any, physical_number: int,
                           result: Any, retry_wait: Any,
                           cancel_check: Any, admission: Any,
                           retry_deadline_s: Any,
                           log_entry: Any = None) -> Any:
        """Release-then-wait-then-readmit for one retry.

        Releases the current physical ticket BEFORE any wait (never
        hold capacity through backoff/cooldown), then:

        * HTTP 429: no sleep; re-enter admission with
          ``wait_for_cooldown=True`` so the controller schedules the
          retry at its authoritative cooldown deadline, bounded by the
          remaining retry budget.
        * other transients: cancel-aware bounded exponential backoff,
          then re-admit (no cooldown wait).

        Returns None when the next attempt may dispatch, else the
        terminal ``(outcome, reason)``: ``"cancelled"`` on client
        disconnect, ``"abandoned"`` with a ``GATEWAY_RETRY_*`` code
        when re-admission fails. No new physical attempt is created on
        any failure path. Lifecycle records the wait (QUEUED), the
        re-admission (ADMITTED), the abandonment (REJECTED), or the
        cancellation -- never a fabricated provider failure.
        """
        handler = admission._handler
        status = int(getattr(result, "status", 0) or 0)
        is_429 = (status == 429)
        queue_wait = admission.queue_wait_s()
        if retry_deadline_s is not None:
            remaining = retry_deadline_s - time.monotonic()
        else:
            remaining = None

        def _cancelled(reason: str) -> Any:
            logical.cancel(reason)
            return ("cancelled", reason)

        def _abandoned(code: str, message: str,
                       diagnostic: Any) -> Any:
            reason = "%s: %s" % (code, message)
            try:
                logical.transition(RequestState.REJECTED, reason)
            except Exception:
                pass
            # Legacy per-attempt vocabulary: the deleted loop named
            # the retry decision independently of the gateway error
            # code. An explicit diagnostic decision (admission
            # timeout/rejection sites) wins; otherwise map the code.
            _decision = None
            try:
                _decision = diagnostic.get("retry_decision")
            except Exception:
                _decision = None
            if not _decision:
                _decision = self._RETRY_DECISION_FOR_ABANDON_CODE.get(
                    code, "admission_unavailable")
            return ("abandoned", "%s [retry_decision=%s]"
                    % (reason, _decision))

        # 429 pre-checks mirror the legacy loop: a cooldown that
        # outruns the budget, or no budget left at all, abandons before
        # any wait. Non-429 failures skip straight to ticket release.
        if is_429:
            if cancel_check is not None and cancel_check():
                return _cancelled("cancel requested before retry wait")
            readiness = admission.controller().retry_readiness(
                admission.client, admission.RETRY_PRIORITY,
                admission.route_model, retry_deadline_s)
            if readiness.get("cooldown_exceeds_retry_budget"):
                return _abandoned(
                    "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
                    "upstream rate limit cooldown exceeds this "
                    "request's retry budget", readiness)
            if remaining is not None and remaining <= 0:
                return _abandoned(
                    "GATEWAY_RETRY_BUDGET_EXHAUSTED",
                    "upstream returned 429 and the retry budget is "
                    "exhausted", readiness)

        # The upstream attempt is over: release BEFORE the wait so the
        # slot is usable by other requests during backoff/cooldown.
        admission.release()
        try:
            logical.transition(
                RequestState.QUEUED,
                "attempt %d failed: retry admission wait"
                % physical_number)
        except Exception:
            pass

        if not is_429:
            # Bounded exponential backoff (legacy _retry_delay shape),
            # slept in slices so cancellation lands during the wait
            # instead of after it.
            wait_s = 0.0
            if retry_wait is not None:
                try:
                    wait_s = (retry_wait(physical_number, None)
                              if callable(retry_wait) else retry_wait)
                except Exception:
                    wait_s = 0.0
            wait_s = max(0.0, float(wait_s or 0.0))
            if remaining is not None:
                wait_s = min(wait_s, max(0.0, remaining))
            end = time.monotonic() + wait_s
            while True:
                if cancel_check is not None and cancel_check():
                    return _cancelled(
                        "cancel requested during retry backoff")
                now = time.monotonic()
                if now >= end:
                    break
                time.sleep(min(0.05, end - now))
            if retry_deadline_s is not None and (
                    time.monotonic() >= retry_deadline_s):
                return _abandoned(
                    "GATEWAY_RETRY_BUDGET_EXHAUSTED",
                    "retry budget exhausted during backoff", {})

        # Re-enter admission at the retry priority, bounded by both the
        # remaining logical retry budget and the configured queue wait.
        if remaining is not None:
            remaining = retry_deadline_s - time.monotonic()
            timeout_s = max(0.001, min(queue_wait, remaining))
        else:
            timeout_s = max(0.001, queue_wait)
        diagnostic: Any = {}
        event = admission.reacquire(
            timeout_s=timeout_s,
            wait_for_cooldown=is_429,
            attempt=physical_number + 1,
            log_entry=log_entry,
            result_diagnostic=diagnostic)
        if event is None:
            if diagnostic.get("rejection_reason") == "client_disconnected":
                return _cancelled(
                    "client disconnected during retry admission wait")
            if is_429:
                readiness = admission.controller().retry_readiness(
                    admission.client, admission.RETRY_PRIORITY,
                    admission.route_model, retry_deadline_s)
                direct = diagnostic.get("rejection_reason", "")
                readiness["admission_attempt_rejection_reason"] = direct
                if (readiness.get("cooldown_exceeds_retry_budget")
                        and direct not in self._CAPACITY_REASONS):
                    return _abandoned(
                        "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
                        "upstream rate limit cooldown exceeds this "
                        "request's retry budget", readiness)
                timed_out = (
                    retry_deadline_s is not None
                    and time.monotonic() >= retry_deadline_s
                ) or direct == "admission_timeout"
                if timed_out:
                    readiness["retry_decision"] = (
                        "admission_capacity_timeout")
                    return _abandoned(
                        "GATEWAY_RETRY_ADMISSION_TIMEOUT",
                        "gateway could not admit a retry within the "
                        "available capacity", readiness)
                readiness["retry_decision"] = "admission_rejected"
                return _abandoned(
                    "GATEWAY_RETRY_ADMISSION_REJECTED",
                    "gateway could not admit a retry within the "
                    "available capacity", readiness)
            return _abandoned(
                "GATEWAY_RETRY_ADMISSION_TIMEOUT",
                "gateway retry admission timeout", diagnostic)
        try:
            logical.transition(
                RequestState.ADMITTED,
                "retry re-admitted at priority %d"
                % admission.RETRY_PRIORITY)
        except Exception:
            pass
        return None

    def decide_after_failure(self, logical: Any, attempt: Any, *,
                             idempotent: bool = True,
                             provider_supports_retry: bool = True,
                             policy: str = "default",
                             max_attempts: int = 3,
                             lifecycle_v2: bool = True) -> Any:
        """Lifecycle-authorized verdict for one failed physical attempt.

        The coordinator executes only attempts the ``LogicalRequest``
        authorizes. C2-01: non-replay of uncertain execution is the
        DEFAULT -- an UNKNOWN outcome terminates the logical request
        as UNCERTAIN (exactly once, via the lifecycle) instead of
        replaying. Pass ``lifecycle_v2=False`` only behind the explicit
        legacy compatibility policy (``FI_GW_LEGACY_UNKNOWN_RETRY``):
        UNKNOWN then retries per the legacy transient contract, with
        the documented double-execution risk. A refused decision or an
        exhausted budget refuses the retry. Returns ``("retry",
        decision)``, ``("uncertain", decision)`` or ``("refuse",
        decision)`` -- never a bare bool.
        """
        from gateway.lifecycle import RetryDecision

        decision = logical.evaluate_retry(
            attempt,
            idempotent=idempotent,
            provider_supports_retry=provider_supports_retry,
            policy=policy,
            max_attempts=max_attempts,
            # v2 ON (uncertain, never replay unobserved dispatches) is the
            # default; v2 OFF is the explicit legacy replay contract.
            retry_unknown=not lifecycle_v2,
        )
        if decision.action == RetryDecision.UNCERTAIN_OUTCOME:
            if logical.terminal_recorded:
                # The terminal outcome was already recorded exactly once;
                # a second terminal transition would raise, so refuse.
                return ("refuse", decision)
            logical.mark_transport_unknown(attempt, decision.reason)
            return ("uncertain", decision)
        if not decision.allowed:
            return ("refuse", decision)
        return ("retry", decision)

    # -- stage 4/5: execute + settle (coordinator-owned attempt loop) ----
    def execute_logical_request(
        self,
        plan: RequestPlan,
        resources: RequestResources,
        *,
        adapter: Any,
        target: Any,
        request: Any,
        credential: Any,
        required_features: Any = (),
        timeout: float = 60.0,
        max_body_bytes: Any = None,
        max_stream_bytes: Any = None,
        max_attempts: int = 3,
        idempotent: bool = True,
        policy: str = "default",
        provider_supports_retry: bool = True,
        reservation: Any = None,
        budget_ownership: Any = None,
        credential_id: str = "",
        credential_version: str = "",
        cancel_check: Any = None,
        execute: Any = None,
        retry_wait: Any = None,
        deliver: Any = None,
        output_committed: Any = None,
        admission: Any = None,
        retry_total_seconds: float = 0,
        log_entry: Any = None,
        adapter_terminal_detection: bool = False,
        lifecycle_v2: bool = True,
        guard_fuse_enabled: bool = True,
        stub_retry_budget: int = 2,
    ) -> Any:
        """Execute the authorized plan through lifecycle-authorized attempts.

        The coordinator owns the attempt loop; the ADAPTER owns each
        physical attempt (via ``gateway.providers.execution``); the
        LIFECYCLE owns every retry/terminal decision. The optional
        ``deliver`` hook is the handler-owned per-attempt completion --
        telemetry observation plus downstream relay -- called as
        ``deliver(attempt_id=..., attempt_number=...,
        result=...)`` after each attempt result is produced and before
        it is categorized, recorded, and fed to the lifecycle. It
        returns the (possibly amended) result: a relay that observed
        truncation or delivery failure must mark the result
        accordingly so accounting and retry decisions run on truth,
        not on headers. ``None`` (the default) skips delivery and
        preserves the existing record-only behavior. Even with
        delivery, success here records RESPONSE_STARTED then COMPLETED
        for the attempt, but never calls ``commit_output`` --
        downstream commitment is observed at the wire, not assumed.
        The optional ``output_committed`` probe reports exactly that
        wire observation (a zero-argument callable returning True once
        downstream headers or bytes have been committed); when it
        fires, the coordinator records the commitment on the logical
        request so no later attempt can replay committed output.

        Safety rules: an UNKNOWN execution outcome terminates UNCERTAIN
        (exactly once, via the lifecycle) and is never replayed; pass
        ``lifecycle_v2=False`` only for the explicit legacy contract
        (UNKNOWN retries per the legacy transient policy, with
        double-execution risk); a truncated 2xx is a failure, never a
        completed success; the
        budget reservation settles on every exit path. ``retry_wait``
        spaces redispatches (callable or seconds); None keeps legacy
        timing until the call site wires ``lifecycle.retry_delay``.
        ``admission`` is the request-owned ``AdmissionHolder``: when
        present, each retry releases its physical ticket before the wait
        and re-admits after (direct re-admit parity), so at most one
        physical ticket is held per logical request at any time. None
        preserves the hold-ticket behavior for callers that own admission
        elsewhere (unit tests).
        """
        from gateway.lifecycle import (
            ExecutionOutcome,
            LogicalRequest,
            ReplayBlocked,
            RequestState,
            TerminalAlreadyRecorded,
        )
        from gateway.providers.base import (
            AdapterCapabilitiesError,
            PreDispatchValidationError,
            ProviderError,
            ProviderErrorKind,
        )
        from gateway.providers.execution import AttemptResult, execute_attempt

        run_attempt = execute or execute_attempt
        logical = LogicalRequest(request_id=plan.logical_request_id)
        route_name = (
            getattr(getattr(plan, "route", None), "environment", "") or "")
        # Admission was acquired by stage 3b before this runs; these
        # transitions only record the already-authorized path.
        logical.transition(
            RequestState.AUTHORIZED, "coordinator: identity authorized")
        logical.transition(
            RequestState.ROUTED, "coordinator: executable target bound")
        logical.pin_selection(
            route_name, credential_id or "", credential_version or "")
        logical.transition(
            RequestState.QUEUED, "coordinator: admission acquired")
        logical.transition(
            RequestState.ADMITTED, "coordinator: execution starting")

        adapter_name = getattr(adapter, "name", "unknown") or "unknown"
        # Hoisted out of the hot attempt path: feature validation input
        # is fixed for the whole logical request.
        features = tuple(required_features or ())
        outcome = "failed"
        reason = "no attempts executed"
        last_result: Any = None
        # P0-01: strikes of classified warmup stubs this logical
        # request (fuse-only no-progress verdicts charge only the
        # guard's own backstop, never this counter -- legacy parity).
        stub_strikes = 0
        # One monotonic budget covers queue time, the first provider attempt,
        # backoff, re-admission, and later attempts. The handler records the
        # logical request start before admission; direct coordinator callers
        # start the same budget here.
        request_started_s = time.monotonic()
        if log_entry is not None:
            try:
                recorded_start = float(
                    getattr(log_entry, "monotonic_started", 0.0) or 0.0)
                if recorded_start > 0:
                    request_started_s = recorded_start
            except (TypeError, ValueError):
                pass
        retry_deadline_s: Any = (
            request_started_s + retry_total_seconds
            if retry_total_seconds > 0 else None)
        attempt_ids: list = []
        # Provenance for the terminal settlement: money may have moved
        # only when an attempt's evidence is not proven non-dispatch.
        # Unknown/None evidence counts as possibly executed (the
        # conservative direction); only NOT_SENT/NOT_EXECUTED prove
        # the provider never ran.
        may_have_executed = False
        # P0-03: one reservation does not authorize unlimited attempts.
        # The reservation that covered attempt N is reconciled before
        # attempt N+1 is authorized (see the retry branch); the terminal
        # settle below releases whatever hold is current then. The last
        # recorded ledger entry decides whether recorded spend already
        # accounts for the money (release) or uncertainty remains
        # (retain). ``terminal_override`` carries a money-state the
        # coarse outcome mapping cannot see (budget-denied retry after
        # fully recorded spend; re-admission abandon of a hold whose
        # attempt provably never dispatched).
        current_reservation = reservation
        recorded_entry: Any = None
        terminal_override: Any = None
        try:
            while True:
                if cancel_check is not None and cancel_check():
                    logical.cancel("cancel requested before next attempt")
                    outcome, reason = "cancelled", "cancel requested"
                    break
                if logical.cancellation_requested:
                    logical.cancel("cancellation requested")
                    outcome, reason = "cancelled", "cancellation requested"
                    break
                if (retry_deadline_s is not None
                        and time.monotonic() >= retry_deadline_s):
                    outcome = "failed"
                    reason = "end-to-end request budget expired before dispatch"
                    break
                try:
                    physical = logical.begin_attempt()
                except ReplayBlocked:
                    # Committed output must never replay: the last
                    # result stands as the terminal truth. The attempt
                    # provably executed (commitment implies dispatch),
                    # so uncertain liability is retained, never erased.
                    may_have_executed = True
                    break
                attempt_id = physical_attempt_id(
                    plan.logical_request_id, physical.number)
                attempt_ids.append(attempt_id)
                # Authoritative dispatch authorization (P0): the final
                # boundary before a physical upstream attempt. A route
                # disabled after credential acquisition and admission
                # still denies THIS dispatch -- each retry re-checks,
                # so a disable issued mid-retry takes effect on the
                # next attempt. Already-authorized in-flight attempts
                # settle normally; denial is for new dispatches only.
                # Proven pre-dispatch refusal: no ledger dispatch
                # marker, no socket, evidence NOT_SENT, no replay.
                from gateway.credentials.route_state import (
                    RouteDisabledError as _RouteDisabled,
                    disable_version as _route_version,
                    require_route_enabled as _require_route,
                )
                try:
                    dispatch_generation = (
                        _require_route(route_name)
                        if (route_name or "").strip() else 0)
                except _RouteDisabled as exc:
                    result = AttemptResult(
                        adapter_name=adapter_name,
                        target=target,
                        request=request,
                        error=ProviderError(
                            kind=ProviderErrorKind.ROUTE_DISABLED,
                            message="refused before dispatch: %s" % (exc,),
                        ),
                        evidence=ExecutionOutcome.NOT_SENT,
                        route_disable_generation=(
                            _route_version(route_name)),
                    )
                    last_result = result
                    reason = ("route disabled, no dispatch: %s"
                              % (result.error.message,))
                    if log_entry is not None:
                        try:
                            log_entry.gateway_error_code = (
                                "ROUTE_DISABLED")
                            log_entry.retry_decision = (
                                "no_retry_route_disabled")
                        except Exception:
                            pass
                    try:
                        logical.transition(
                            RequestState.FAILED,
                            "route disabled before dispatch; no replay")
                    except Exception:
                        pass
                    outcome = "failed"
                    break
                # P0-1: recheck credential eligibility against the BOUND
                # identity before every dispatch, including retries. A
                # provider-confirmed exhaustion recorded after the
                # initial check (or during an earlier attempt) must
                # stop the next attempt locally: no ledger dispatch
                # marker, no socket, evidence NOT_SENT, no replay.
                # Empty credential_id means a legacy/test caller that
                # never bound an identity: nothing to recheck.
                _cred_id = credential_id or ""
                if _cred_id:
                    try:
                        from gateway.credentials.health import (
                            default_registry as _health_registry)
                        _ck_ok, _ck_state, _ck_detail = (
                            _health_registry().dispatchable(
                                _cred_id,
                                credential_version=credential_version or None))
                    except Exception:
                        _ck_ok, _ck_state, _ck_detail = True, "", ""
                    if not _ck_ok:
                        result = AttemptResult(
                            adapter_name=adapter_name,
                            target=target,
                            request=request,
                            error=ProviderError(
                                kind=ProviderErrorKind
                                .CREDENTIAL_UNAVAILABLE,
                                message=(
                                    "refused before dispatch: "
                                    "credential %s is %s: %s"
                                    % (_cred_id, _ck_state,
                                       _ck_detail)),
                            ),
                            evidence=ExecutionOutcome.NOT_SENT,
                        )
                        last_result = result
                        reason = ("credential ineligible, no dispatch: "
                                  "%s" % (result.error.message,))
                        if log_entry is not None:
                            try:
                                log_entry.gateway_error_code = (
                                    "CREDENTIAL_UNAVAILABLE")
                                log_entry.retry_decision = (
                                    "no_retry_credential_unavailable")
                            except Exception:
                                pass
                        try:
                            logical.transition(
                                RequestState.FAILED,
                                "credential ineligible before dispatch; "
                                "no replay")
                        except Exception:
                            pass
                        outcome = "failed"
                        break
                attempt_timeout = timeout
                if retry_deadline_s is not None:
                    remaining_s = retry_deadline_s - time.monotonic()
                    if remaining_s <= 0:
                        logical.complete_attempt(
                            physical, status=0,
                            outcome_category="request_deadline",
                            execution_outcome=ExecutionOutcome.NOT_SENT)
                        outcome = "failed"
                        reason = (
                            "end-to-end request budget expired before dispatch")
                        break
                    attempt_timeout = min(float(timeout), remaining_s)
                self.note_attempt_dispatch(
                    plan, attempt_id=attempt_id,
                    # P0-02: the marker must cite the reservation that
                    # actually authorized THIS attempt (reauthorized on
                    # retry), never the original logical reservation.
                    reservation=current_reservation)
                if budget_ownership is not None:
                    # P0-03: dispatch is now possible; scope cleanup
                    # from here on retains uncertain liability instead
                    # of proving non-execution.
                    budget_ownership.mark_dispatched()
                try:
                    result = run_attempt(
                        adapter=adapter,
                        target=target,
                        request=request,
                        credential=credential,
                        required_features=features,
                        timeout=attempt_timeout,
                        deadline_monotonic=retry_deadline_s,
                        max_body_bytes=max_body_bytes,
                        max_stream_bytes=max_stream_bytes,
                        adapter_terminal_detection=adapter_terminal_detection,
                    )
                except (AdapterCapabilitiesError,
                        PreDispatchValidationError) as exc:
                    # Proven pre-dispatch refusal: no socket was opened,
                    # so non-dispatch is certain. Local failure, no replay.
                    kind = (ProviderErrorKind.CAPABILITY_ERROR
                            if isinstance(exc, AdapterCapabilitiesError)
                            else ProviderErrorKind.INVALID_REQUEST)
                    result = AttemptResult(
                        adapter_name=adapter_name,
                        target=target,
                        request=request,
                        error=ProviderError(
                            kind=kind,
                            message="refused before dispatch: %s" % (exc,),
                        ),
                        evidence=ExecutionOutcome.NOT_SENT,
                    )
                except Exception as exc:
                    # The boundary raised AFTER (or around) an unknown
                    # dispatch point: conservative UNKNOWN, never NOT_SENT.
                    result = AttemptResult(
                        adapter_name=adapter_name,
                        target=target,
                        request=request,
                        error=ProviderError(
                            kind=ProviderErrorKind.UNKNOWN,
                            message="attempt raised: %s: %s" % (
                                type(exc).__name__, exc),
                        ),
                        evidence=ExecutionOutcome.UNKNOWN,
                    )
                deliver_error = ""
                if deliver is not None:
                    try:
                        amended = deliver(
                            attempt_id=attempt_id,
                            attempt_number=physical.number,
                            result=result,
                        )
                    except Exception as exc:
                        # C1-02: a delivery/observation failure must
                        # not rewrite the attempt's execution history.
                        # The adapter-produced result stands (its
                        # evidence still drives dispatch truth below);
                        # the delivery failure is recorded in the
                        # reason and never settles as proven
                        # non-execution.
                        deliver_error = "%s: %s" % (
                            type(exc).__name__, exc)
                        amended = None
                    if amended is not None:
                        result = amended
                # Pin the authorizing policy generation on the final
                # result (delivery may have replaced the object above):
                # dispatch records cite the exact route-policy version
                # that authorized this attempt. Best-effort; never
                # breaks the attempt record.
                try:
                    if getattr(result, "route_disable_generation", 0) in (
                            0, None):
                        result.route_disable_generation = (
                            dispatch_generation)
                except Exception:
                    pass
                if output_committed is not None:
                    try:
                        committed = bool(output_committed())
                    except Exception:
                        # The wire observation itself failed: commitment
                        # is UNCERTAIN, and uncertain commitment never
                        # permits replay. Assume committed (block any
                        # further attempt) rather than risk
                        # double-delivering bytes the downstream may
                        # already hold.
                        committed = True
                    if committed:
                        try:
                            logical.commit_output(
                                "downstream output committed")
                        except (TerminalAlreadyRecorded, ReplayBlocked):
                            pass
                        except Exception:
                            # C1-02: the commitment record itself
                            # failed -- lifecycle state is now
                            # untrustworthy, so no further attempt may
                            # dispatch. Terminal UNCERTAIN retains the
                            # liability; last_result carries the
                            # adapter truth for the outcome.
                            last_result = result
                            outcome = "uncertain"
                            reason = ("output-commitment recording "
                                      "failed; no further attempts")
                            break
                last_result = result
                evidence_name = getattr(
                    getattr(result, "evidence", None), "name",
                    getattr(result, "evidence", None))
                if evidence_name not in ("NOT_SENT", "NOT_EXECUTED"):
                    may_have_executed = True
                category = _attempt_category(result)
                succeeded = (
                    result.error is None
                    and 200 <= int(result.status or 0) < 300
                    and not result.terminal_incomplete
                )
                try:
                    # Credential-scoped health: a provider-confirmed
                    # quota/auth rejection marks THAT key unavailable
                    # for new dispatches (other keys unaffected); a
                    # success clears a transient cooldown -- but only
                    # when this attempt started at or after the last
                    # state change, so an older in-flight success can
                    # never clear a newer cooldown.
                    # Best-effort: never breaks the attempt record.
                    from gateway.credentials.health import default_registry
                    _err_kind = getattr(
                        getattr(getattr(result, "error", None),
                                "kind", None), "value", "") or ""
                    if _err_kind in ("quota_exhausted", "auth_failure",
                                     "rate_limited") or succeeded:
                        # P0-1: record against the BOUND identity only.
                        # The old env-var guess is removed: an empty
                        # credential_id means a legacy/test caller with
                        # no bound identity, and inventing one here
                        # would attribute one credential's exhaustion
                        # to an unrelated identity sharing the
                        # environment. No identity: no health update.
                        _identity = credential_id or ""
                        if _identity:
                            _registry = default_registry()
                            if _err_kind == "quota_exhausted":
                                _registry.mark_exhausted(
                                    _identity,
                                    "provider reported quota exhaustion",
                                    credential_version=(
                                        credential_version or None))
                            elif _err_kind == "auth_failure":
                                _registry.mark_auth_failed(
                                    _identity,
                                    "provider rejected the credential",
                                    credential_version=(
                                        credential_version or None))
                            elif _err_kind == "rate_limited":
                                _retry_after = 60.0
                                try:
                                    _retry_after = float(
                                        getattr(result.error, "retry_after",
                                                60.0) or 60.0)
                                except (TypeError, ValueError):
                                    _retry_after = 60.0
                                _registry.mark_rate_limited(
                                    _identity, retry_after_s=_retry_after,
                                    credential_version=(
                                        credential_version or None))
                            elif succeeded:
                                _registry.note_success(
                                    _identity,
                                    observed_at=getattr(
                                        physical, "started_at", None),
                                    credential_version=(
                                        credential_version or None))
                except Exception:
                    pass
                try:
                    logical.complete_attempt(
                        physical,
                        status=result.status or None,
                        outcome_category=category,
                        execution_outcome=result.evidence,
                    )
                    recorded_entry = self.record_attempt_result(
                        plan,
                        result,
                        attempt_id=attempt_id,
                        credential_id=credential_id,
                        credential_version=credential_version,
                        attempt=physical.number,
                        # Waste is about outcome, not order: failed
                        # attempts (including the first) are waste; the
                        # attempt that produces the useful response is
                        # not.
                        wasted=(not succeeded),
                    )
                except Exception as exc:
                    # C1-02: lifecycle finalization or usage
                    # persistence failed after a possible dispatch.
                    # Terminal UNCERTAIN (liability retained, never
                    # proven non-execution) on untrustworthy outcome
                    # state -- never a retry, never non-execution.
                    outcome = "uncertain"
                    reason = ("attempt outcome recording failed: %s: "
                              "%s" % (type(exc).__name__, exc))
                    break
                if succeeded:
                    if deliver_error:
                        # P1-03: upstream succeeded but downstream
                        # delivery failed. The provider truth stands --
                        # the attempt record, usage and spend above are
                        # already persisted and provider-health success
                        # was already observed -- but the logical
                        # request did NOT complete end-to-end. Never
                        # retry: downstream commitment is possible or
                        # uncertain, so redispatch could double-deliver.
                        logical.transition(
                            RequestState.RESPONSE_STARTED,
                            "upstream response accepted",
                        )
                        logical.transition(
                            RequestState.FAILED,
                            "downstream delivery failed: %s"
                            % deliver_error[:200],
                        )
                        outcome, reason = (
                            "failed",
                            "delivery failed: %s (upstream %s accepted)"
                            % (deliver_error, result.status),
                        )
                        break
                    logical.transition(
                        RequestState.RESPONSE_STARTED,
                        "upstream response accepted",
                    )
                    logical.transition(
                        RequestState.COMPLETED,
                        "attempt %d completed" % physical.number,
                    )
                    outcome, reason = "completed", ""
                    break
                if result.terminal_incomplete:
                    reason = ("truncated upstream response "
                              "(status=%s)" % (result.status,))
                else:
                    reason = (
                        result.error.message if result.error is not None
                        else "upstream failure (status=%s)" % (result.status,)
                    )
                if deliver_error:
                    # C1-02: keep provider execution and downstream
                    # delivery outcomes separate -- the upstream truth
                    # above stands, the delivery failure is appended,
                    # never substituted.
                    reason = (("%s; delivery failed: %s"
                               % (reason, deliver_error))
                              if reason else
                              "delivery failed: %s" % deliver_error)
                if (getattr(getattr(getattr(result, "error", None),
                                    "kind", None), "value", "")
                        == "incomplete_response"):
                    # An explicit provider terminal says execution occurred
                    # but did not complete. Never replay it, including when
                    # the client is idempotent or legacy unknown-retry is on.
                    if log_entry is not None:
                        try:
                            log_entry.retry_decision = "no_retry_incomplete"
                            log_entry.gateway_error_code = (
                                "UPSTREAM_RESPONSE_INCOMPLETE")
                        except Exception:
                            pass
                    try:
                        logical.transition(
                            RequestState.FAILED,
                            "provider returned an incomplete terminal response")
                    except Exception:
                        pass
                    outcome, reason = (
                        "failed", "UPSTREAM_RESPONSE_INCOMPLETE: " + reason)
                    break
                stub_reason = ""
                guard_verdict = getattr(result, "guard_verdict", None)
                if (guard_verdict is not None and bool(
                        getattr(guard_verdict, "no_progress", False))):
                    # P0-01: non-progressing completion (classified
                    # warmup stub or unclassified no-progress). Never
                    # a success even at HTTP 200. The fuse tier trips
                    # first, then the stub budget bites; otherwise fall
                    # through to the standard retry machinery (nothing
                    # was committed downstream on the precommit path,
                    # and "transport" stays retryable).
                    try:
                        committed_now = (
                            bool(output_committed())
                            if output_committed is not None else False)
                    except Exception:
                        # Uncertain commitment never replays.
                        committed_now = True
                    stub_reason = str(
                        getattr(guard_verdict, "stub_reason", "")
                        or "")
                    if log_entry is not None:
                        try:
                            if stub_reason:
                                log_entry.stub_reason = stub_reason
                            log_entry.guard_disposition = str(
                                getattr(guard_verdict, "disposition",
                                        "") or "")
                            log_entry.guard_detector = str(
                                getattr(guard_verdict, "detector", "")
                                or "")
                            log_entry.guard_fingerprint = str(
                                getattr(guard_verdict, "fingerprint",
                                        "") or "")
                            log_entry.guard_reason = str(
                                getattr(guard_verdict, "guard_reason",
                                        "") or "")
                            try:
                                attempts_rec = getattr(
                                    log_entry, "physical_attempts",
                                    None) or []
                                if attempts_rec:
                                    last_rec = attempts_rec[-1]
                                    if (stub_reason and not last_rec.get(
                                            "stub_reason")):
                                        last_rec["stub_reason"] = (
                                            stub_reason)
                                    if not last_rec.get(
                                            "guard_disposition"):
                                        last_rec["guard_disposition"] = (
                                            log_entry.guard_disposition)
                                        last_rec["guard_detector"] = (
                                            log_entry.guard_detector)
                            except Exception:
                                pass
                        except Exception:
                            pass
                    from gateway.streaming import is_local_precommit_failure
                    if not committed_now and is_local_precommit_failure(guard_verdict):
                        logical.transition(RequestState.FAILED,
                                           "local precommit failure; no replay")
                        outcome, reason = (
                            "failed", "GATEWAY_PRECOMMIT_FAILED: "
                            "unclassified upstream completion; no replay")
                        break
                    if committed_now:
                        # Committed output can never replay: terminal
                        # failure, spend already recorded above.
                        try:
                            logical.transition(
                                RequestState.FAILED,
                                "non-progressing completion after "
                                "downstream commitment")
                        except Exception:
                            pass
                        outcome, reason = (
                            "failed",
                            "non-progressing completion after downstream "
                            "commitment; not replayed",
                        )
                        break
                    if (bool(getattr(guard_verdict, "tripped", False))
                            and guard_fuse_enabled):
                        try:
                            logical.transition(
                                RequestState.FAILED,
                                "runaway fuse tripped")
                        except Exception:
                            pass
                        wasted = 0
                        try:
                            wasted = int(getattr(
                                guard_verdict, "wasted_tokens", 0)
                                or 0)
                        except Exception:
                            wasted = 0
                        if log_entry is not None:
                            try:
                                log_entry.fuse_tripped = True
                                log_entry.fuse_wasted_tokens = wasted
                                log_entry.retry_decision = "fuse_tripped"
                                log_entry.failure_category = (
                                    "provider_stub_runaway")
                                log_entry.final_gateway_outcome = (
                                    "suspended_runaway")
                            except Exception:
                                pass
                        outcome, reason = (
                            "failed",
                            "GATEWAY_RUNAWAY_NO_PROGRESS: runaway "
                            "no-progress backstop tripped",
                        )
                        break
                    if stub_reason:
                        stub_strikes += 1
                        if stub_strikes >= max(
                                1, int(stub_retry_budget or 0)):
                            budget = max(
                                1, int(stub_retry_budget or 0))
                            try:
                                logical.transition(
                                    RequestState.FAILED,
                                    "stub budget exhausted")
                            except Exception:
                                pass
                            if log_entry is not None:
                                try:
                                    log_entry.retry_decision = (
                                        "stub_budget_exhausted")
                                    log_entry.failure_category = (
                                        "provider_stub")
                                    log_entry.upstream_outcome = (
                                        "stub_budget_exhausted")
                                    log_entry.final_gateway_outcome = (
                                        "stub_budget_exhausted")
                                    log_entry.error = (
                                        "provider returned %s %d "
                                        "times; refusing further "
                                        "attempts"
                                        % (stub_reason, budget))
                                    try:
                                        attempts_rec = getattr(
                                            log_entry,
                                            "physical_attempts",
                                            None) or []
                                        if attempts_rec and not (
                                                attempts_rec[-1].get(
                                                    "retry_decision")):
                                            attempts_rec[-1][
                                                "retry_decision"] = (
                                                "stub_budget_exhausted")
                                    except Exception:
                                        pass
                                except Exception:
                                    pass
                            outcome, reason = (
                                "failed",
                                "GATEWAY_PROVIDER_STUB: provider "
                                "returned %s %d times; refusing "
                                "further attempts"
                                % (stub_reason, budget),
                            )
                            break
                    # Strike/fuse budgets allow another attempt: the
                    # standard lifecycle + re-admission machinery below
                    # authorizes it (or refuses with its own typed
                    # outcome).
                verdict, _decision = self.decide_after_failure(
                    logical,
                    physical,
                    idempotent=idempotent,
                    provider_supports_retry=provider_supports_retry,
                    policy=policy,
                    max_attempts=max_attempts,
                    lifecycle_v2=lifecycle_v2,
                )
                if stub_reason and verdict == "refuse":
                    # A no-progress completion is a classified provider
                    # response even when large-request retry policy is zero.
                    # Surface it as a gateway stub failure instead of
                    # collapsing it into the generic upstream-transport 502.
                    try:
                        logical.transition(
                            RequestState.FAILED,
                            "provider stub retry refused by request policy")
                    except Exception:
                        pass
                    if log_entry is not None:
                        try:
                            log_entry.retry_decision = "stub_retry_refused"
                            log_entry.failure_category = "provider_stub"
                            log_entry.final_gateway_outcome = "provider_stub"
                        except Exception:
                            pass
                    outcome, reason = (
                        "failed",
                        "GATEWAY_PROVIDER_STUB: provider returned %s; "
                        "retry is unavailable for this request"
                        % stub_reason,
                    )
                    break
                if verdict == "retry":
                    # P0-03: money is cumulative across physical
                    # attempts. Reconcile attempt N (actuals are already
                    # in the ledger; uncertain exposure is retained as
                    # liability), then authorize attempt N+1 on top of
                    # everything recorded so far. A denial ends the
                    # logical request here -- no further physical attempt
                    # may dispatch on this reservation.
                    authorized = self._authorize_retry_attempt(
                        plan, current_reservation, recorded_entry,
                        last_result, physical.number)
                    if authorized == "unreconciled":
                        logical.transition(
                            RequestState.FAILED,
                            "budget reconcile failed for attempt %d; "
                            "accounting degraded, no further attempts"
                            % physical.number,
                        )
                        outcome, reason = (
                            "uncertain",
                            "budget reconciliation failed; accounting "
                            "degraded, no further attempts dispatched",
                        )
                        break
                    if authorized == "denied":
                        logical.transition(
                            RequestState.FAILED,
                            "retry denied: budget exhausted for attempt %d"
                            % (physical.number + 1),
                        )
                        outcome, reason = (
                            "abandoned",
                            "GATEWAY_RETRY_BUDGET_EXHAUSTED: "
                            "recorded spend plus the next attempt's "
                            "exposure exceeds the budget; attempt %d "
                            "not dispatched"
                            % (physical.number + 1),
                        )
                        if self._money_is_resolved(
                                last_result, recorded_entry):
                            # The finished attempt's spend is fully
                            # accounted (recorded actuals or proven
                            # non-execution): the terminal settle must
                            # release, not retain on top of the books.
                            from gateway.accounting.service import (
                                SettlementOutcome,
                            )
                            terminal_override = (
                                SettlementOutcome.COMPLETED)
                        break
                    reauthorized = (
                        authorized is not None
                        and authorized is not current_reservation)
                    if reauthorized:
                        current_reservation = authorized
                    # Direct re-admit parity (row 76): when the call
                    # site hands over admission ownership, the physical
                    # ticket is released BEFORE any wait and re-admitted
                    # after -- at most one ticket per logical request.
                    if admission is not None:
                        abandoned = self._reenter_for_retry(
                            logical=logical,
                            physical_number=physical.number,
                            result=result,
                            retry_wait=retry_wait,
                            cancel_check=cancel_check,
                            admission=admission,
                            retry_deadline_s=retry_deadline_s,
                            log_entry=log_entry,
                        )
                        if abandoned is not None:
                            outcome, reason = abandoned
                            if reauthorized:
                                # The fresh hold above covered an attempt
                                # that provably never dispatched
                                # (re-admission failed): release it as
                                # non-execution at terminal settle, never
                                # retain it as uncertain liability.
                                from gateway.accounting.service import (
                                    SettlementOutcome,
                                )
                                terminal_override = (
                                    SettlementOutcome
                                    .CONFIRMED_NOT_EXECUTED)
                            break
                        continue
                    # Retry Discipline: never hammer a failing upstream
                    # with a zero-delay redispatch. The wait itself is a
                    # policy input (lifecycle.retry_delay at the call
                    # site): a callable receives (attempt_number,
                    # decision) and returns seconds; a bare number sleeps
                    # that long. Default None preserves legacy timing
                    # until the call site wires the policy.
                    if retry_wait is not None:
                        wait_s = (retry_wait(physical.number, _decision)
                                  if callable(retry_wait) else retry_wait)
                        if retry_deadline_s is not None:
                            remaining_s = max(
                                0.0, retry_deadline_s - time.monotonic())
                            wait_s = min(float(wait_s or 0.0), remaining_s)
                        if wait_s and wait_s > 0:
                            time.sleep(wait_s)
                    continue
                if verdict == "uncertain":
                    outcome = "uncertain"
                    break
                logical.transition(
                    RequestState.FAILED,
                    "attempt %d failed: %s"
                    % (physical.number, reason[:200]),
                )
                outcome = "failed"
                break
        finally:
            from gateway.accounting.service import SettlementOutcome
            terminal = terminal_override or self._settlement_for(
                outcome, may_have_executed)
            if (terminal_override is None
                    and terminal == SettlementOutcome.UNCERTAIN_EXECUTION
                    and outcome != "uncertain"
                    and self._money_is_resolved(
                        last_result, recorded_entry)):
                # The last attempt's spend is fully accounted --
                # recorded actuals or proven non-execution -- so
                # retaining the estimate on top of the books would
                # double-count it. Release instead. (A lifecycle-
                # UNKNOWN outcome keeps its retain: the transport may
                # have moved money the books cannot see.)
                terminal = SettlementOutcome.COMPLETED
            if (terminal_override is None
                    and terminal == SettlementOutcome.COMPLETED
                    and outcome == "completed"
                    and current_reservation is not None
                    and not self._money_is_resolved(
                        last_result, recorded_entry)):
                # C1-03: a 2xx whose spend was never durably recorded
                # (missing/unpriced usage) must not release the hold
                # as COMPLETED. Retain the conservative exposure --
                # successful HTTP delivery is not proven financial
                # settlement. Observation-only requests (no
                # reservation) keep their legacy COMPLETED path.
                terminal = SettlementOutcome.UNCERTAIN_EXECUTION
            try:
                self.settle_budget(plan, current_reservation, terminal)
            finally:
                if budget_ownership is not None:
                    # P0-03: the coordinator settled (release or
                    # retained liability, both durable-or-degraded);
                    # scope cleanup from here on is a no-op and can
                    # never release a retained uncertain liability.
                    budget_ownership.mark_settled()
        return LogicalOutcome(
            status=outcome,
            result=last_result,
            attempts=len(attempt_ids),
            attempt_ids=tuple(attempt_ids),
            reason=reason,
        )

    def settle_request(self, outcome: Any, resources: RequestResources) -> None:
        """Release every acquired resource exactly once."""
        try:
            resources.close()
        except Exception:
            pass

    def settle_delegation(self, holder: Any, resources: Any,
                          log_entry: Any) -> None:
        """Common cleanup for the delegated (coordinator-executed) path.

        Releases the currently held admission ticket (initial or
        re-admitted), closes the request scope (credential lease and any
        remaining registrations; the budget hold was already settled with
        typed semantics inside ``execute_logical_request``, and scope
        close only frees the idempotent hold -- never uncertain
        liability), then finalizes the request log exactly once
        (``_complete_request_log`` is idempotent, so the legacy loop's
        own finally stays safe on the fallback path, which never calls
        this). Every step runs: a ticket-release failure still closes
        resources and completes the log.
        """
        handler = self.handler
        cancelled = (
            getattr(log_entry, "cancellation_cause", "") ==
            "client_disconnected")
        try:
            if holder is not None:
                holder.release(cancelled=cancelled)
                holder.close_logical()
        finally:
            try:
                if resources is not None:
                    resources.close()
            finally:
                complete = getattr(
                    handler, "_complete_request_log", None)
                if complete is not None:
                    complete(log_entry)

    # -- internals ---------------------------------------------------------
    def _legacy_generation(self) -> RuntimeGeneration:
        from gateway.config import freeze_config

        handler = self.handler
        config = getattr(handler, "config", None)
        # Pin an immutable snapshot, not the live mutable handler config:
        # otherwise a reload mid-request mixes the new config with the
        # old generation's components. Freeze a copy; the handler's own
        # object is left untouched for the legacy path.
        if config is not None:
            try:
                config = freeze_config(config)
            except Exception:
                pass
        try:
            from gateway.providers.base import (
                snapshot_transport_policy_from_env as _snap_tp_legacy,
            )
            _legacy_tp = _snap_tp_legacy()
            _legacy_loop = bool(getattr(
                _legacy_tp, "allow_loopback_plaintext", False))
            _legacy_insec = bool(getattr(
                _legacy_tp, "allow_insecure_upstream_auth", False))
            _legacy_reuse = bool(getattr(
                _legacy_tp, "allow_upstream_connection_reuse", False))
        except Exception:
            _legacy_loop = False
            _legacy_insec = False
            _legacy_reuse = False
        return RuntimeGeneration(
            generation=getattr(config, "generation", 0) or 0,
            config=config,
            environments=dict(getattr(handler, "environments", {}) or {}),
            controllers=dict(getattr(handler, "admission_controllers", {}) or {}),
            principal_resolver=getattr(handler, "principal_resolver", None),
            credential_manager=getattr(handler, "credential_manager", None),
            model_router=getattr(handler, "model_router", None),
            provider_adapter=getattr(handler, "provider_adapter", None),
            environment_adapters=dict(
                getattr(handler, "environment_adapters", None) or {}),
            operational_views=getattr(handler, "operational_views", None),
            health_service=getattr(handler, "health_service", None),
            shared_budget=None,
            transport_allow_loopback_plaintext=_legacy_loop,
            transport_allow_insecure_auth=_legacy_insec,
            transport_allow_connection_reuse=_legacy_reuse,
            source="legacy-handler",
        )
