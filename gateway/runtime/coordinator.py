"""gateway.runtime.coordinator — request orchestration stages.

Coordinates existing subsystems. Implements no model-selection rules,
credential-store mechanics, circuit-breaker transitions, or pricing
formulas. Wave 1: stage boundaries + generation pinning; the live
_handler still executes through these stages so behavior is unchanged.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Optional

from gateway.runtime.context import (
    RequestPlan,
    RequestResources,
    RuntimeGeneration,
    new_logical_request_id,
)


class RequestCoordinator:
    """Bounded orchestration stages for one logical request."""

    def __init__(self, handler: Any):
        self.handler = handler

    # -- stage 1: pin the runtime generation for this request ------------
    def prepare_request(self) -> RuntimeGeneration:
        """Pin one generation for the whole logical request.

        Returns the active RuntimeGeneration, falling back to a snapshot
        built from the handler's legacy class attributes when no Runtime
        has been installed yet (migration period).
        """
        runtime = getattr(self.handler, "runtime", None)
        if runtime is not None:
            generation = runtime.generation
            # Shadow as an instance attribute so a mid-flight reload can
            # never mix two generations inside one logical request.
            self.handler.config = generation.config
            return generation
        manager = getattr(self.handler, "config_manager", None)
        if manager is not None:
            try:
                snapshot = manager.snapshot
                self.handler.config = snapshot.config
            except Exception:
                pass
        return self._legacy_generation()

    # -- stage 2: resolve plan (route + principal, pre-body) -------------
    def resolve_plan(self, generation: RuntimeGeneration) -> Any:
        """Resolve inbound route and authenticate/authorize the caller.

        Returns a RequestPlan on success or a tuple
        ("error", status, code, message) when the request must fail
        before any body is read.
        """
        handler = self.handler
        route = handler._select_route()
        if route is None:
            return ("route_error", None)
        try:
            route_provider = handler._route_provider_fn(
                handler.config, route.environment)
        except Exception as exc:
            status = getattr(exc, "status", 500)
            code = getattr(exc, "code", "gateway_configuration_error")
            return ("error", status, code, str(exc))
        try:
            principal = handler._identify_client()
        except Exception as exc:
            status = getattr(exc, "status", 400)
            code = getattr(exc, "code", "invalid_client_identity")
            return ("error", status, code, str(exc))
        try:
            handler.principal_resolver.authorize(principal)
            handler._authorize_destination(principal, route)
            handler.principal_resolver.check_rate_limit(principal)
        except Exception as exc:
            status = getattr(exc, "status", 403)
            code = getattr(exc, "code", "forbidden")
            return ("error", status, code, str(exc))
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

    def acquire_credential(self, plan: RequestPlan,
                           resources: RequestResources) -> Any:
        """Atomically lease the plan's executable credential into scope.

        Uses ``lease_for_target`` (select + pin + secret under one lock)
        and registers the lease with ``resources`` immediately, so its
        lifetime ends in resource-scope cleanup — never in a retry or
        error branch. Returns the ``CredentialBinding`` (managed, or
        passthrough when the plan's environment permits it).
        """
        from gateway.credentials.resolution import resolve_credential_binding

        generation = plan.generation
        binding = resolve_credential_binding(
            generation.credential_manager,
            plan.route_provider or plan.target_provider,
            plan.route.environment
            if hasattr(plan.route, "environment") else "",
            plan.route.environment
            if hasattr(plan.route, "environment") else "",
            generation.config.provider_id
            if generation.config is not None else "",
            allow_passthrough=True,
        )
        if binding.lease is not None:
            resources.register_lease(binding.lease)
        return binding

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

    # -- stage 4/5: execute + settle (delegated in Wave 1) ----------------
    def execute_logical_request(self, plan: RequestPlan,
                                resources: RequestResources) -> Any:
        """Execute the already-authorized plan (Wave 1: handler-owned)."""
        raise NotImplementedError(
            "Wave 1: _proxy() still drives execution; full move lands in R2b")

    def settle_request(self, outcome: Any, resources: RequestResources) -> None:
        """Release every acquired resource exactly once."""
        try:
            resources.close()
        except Exception:
            pass

    # -- internals ---------------------------------------------------------
    def _legacy_generation(self) -> RuntimeGeneration:
        handler = self.handler
        config = getattr(handler, "config", None)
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
