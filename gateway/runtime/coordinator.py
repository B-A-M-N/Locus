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
    "overload": "upstream_5xx",
    "upstream_outage": "transport",
    "protocol_violation": "transport",
    "edge_rejection": "edge_rejection",
}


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
        """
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
        # Proven non-dispatch must reconcile the dispatch marker the
        # coordinator wrote before the attempt: without this, a later
        # restart would reconcile a pre-dispatch refusal to UNCERTAIN
        # and quarantine a scope for money that provably never moved.
        # UNKNOWN evidence deliberately leaves the marker dispatched.
        evidence = getattr(result, "evidence", None)
        evidence_name = getattr(evidence, "name", evidence)
        if evidence_name in ("NOT_SENT", "NOT_EXECUTED"):
            service = self._accounting_service(plan)
            settle_attempt = getattr(service, "settle_attempt", None)
            if callable(settle_attempt):
                settle_attempt(attempt_id, evidence)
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
                           allow_passthrough: Any = None) -> Any:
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
            resolve_credential_binding,
            route_account_identity,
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
        if allow_passthrough is None:
            allow_passthrough = manager is None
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
                          result_diagnostic: Any = None) -> Any:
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
        event = handler._admit_request(
            log_entry,
            client,
            priority,
            route_model,
            timeout=timeout_s,
            result_diagnostic=result_diagnostic,
        )
        if event is not None:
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

    def decide_after_failure(self, logical: Any, attempt: Any, *,
                             idempotent: bool = True,
                             provider_supports_retry: bool = True,
                             policy: str = "default",
                             max_attempts: int = 3) -> Any:
        """Lifecycle-authorized verdict for one failed physical attempt.

        The coordinator executes only attempts the ``LogicalRequest``
        authorizes. An UNKNOWN outcome terminates the logical request as
        UNCERTAIN (exactly once, via the lifecycle) instead of replaying;
        a refused decision or an exhausted budget refuses the retry. Returns
        ``("retry", decision)``, ``("uncertain", decision)`` or
        ``("refuse", decision)`` -- never a bare bool.
        """
        from gateway.lifecycle import RetryDecision

        decision = logical.evaluate_retry(
            attempt,
            idempotent=idempotent,
            provider_supports_retry=provider_supports_retry,
            policy=policy,
            max_attempts=max_attempts,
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
        credential_id: str = "",
        credential_version: str = "",
        cancel_check: Any = None,
        execute: Any = None,
        retry_wait: Any = None,
        deliver: Any = None,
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

        Safety rules: an UNKNOWN execution outcome terminates UNCERTAIN
        (exactly once, via the lifecycle) and is never replayed; a
        truncated 2xx is a failure, never a completed success; the
        budget reservation settles on every exit path. ``retry_wait``
        spaces redispatches (callable or seconds); None keeps legacy
        timing until the call site wires ``lifecycle.retry_delay``.
        """
        from gateway.lifecycle import (
            ExecutionOutcome,
            LogicalRequest,
            RequestState,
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
        attempt_ids: list = []
        # Provenance for the terminal settlement: money may have moved
        # only when an attempt's evidence is not proven non-dispatch.
        # Unknown/None evidence counts as possibly executed (the
        # conservative direction); only NOT_SENT/NOT_EXECUTED prove
        # the provider never ran.
        may_have_executed = False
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
                physical = logical.begin_attempt()
                attempt_id = "%s#a%d" % (
                    plan.logical_request_id, physical.number)
                attempt_ids.append(attempt_id)
                self.note_attempt_dispatch(
                    plan, attempt_id=attempt_id, reservation=reservation)
                try:
                    result = run_attempt(
                        adapter=adapter,
                        target=target,
                        request=request,
                        credential=credential,
                        required_features=features,
                        timeout=timeout,
                        max_body_bytes=max_body_bytes,
                        max_stream_bytes=max_stream_bytes,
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
                if deliver is not None:
                    amended = deliver(
                        attempt_id=attempt_id,
                        attempt_number=physical.number,
                        result=result,
                    )
                    if amended is not None:
                        result = amended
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
                logical.complete_attempt(
                    physical,
                    status=result.status or None,
                    outcome_category=category,
                    execution_outcome=result.evidence,
                )
                self.record_attempt_result(
                    plan,
                    result,
                    attempt_id=attempt_id,
                    credential_id=credential_id,
                    credential_version=credential_version,
                    attempt=physical.number,
                    # Waste is about outcome, not order: failed attempts
                    # (including the first) are waste; the attempt that
                    # produces the useful response is not.
                    wasted=(not succeeded),
                )
                if succeeded:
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
                verdict, _decision = self.decide_after_failure(
                    logical,
                    physical,
                    idempotent=idempotent,
                    provider_supports_retry=provider_supports_retry,
                    policy=policy,
                    max_attempts=max_attempts,
                )
                if verdict == "retry":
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
            self.settle_budget(
                plan, reservation,
                self._settlement_for(outcome, may_have_executed))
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
            source="legacy-handler",
        )
