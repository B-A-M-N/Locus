from __future__ import annotations

from dataclasses import replace
from typing import Any

from gateway.runtime.context import (
    RequestPlan, RequestResources, RuntimeGeneration, new_logical_request_id,
)

class CoordinatorPreparationMixin:
    def _runtime_for_request(self) -> Any:
        """Return the application runtime only when manager ownership agrees."""
        server = getattr(self.handler, "server", None)
        application = getattr(server, "application", None)
        runtime = getattr(application, "runtime", None)
        if runtime is None:
            runtime = getattr(self.handler, "runtime", None)
        if (runtime is not None and getattr(runtime, "manager", None)
                is getattr(self.handler, "config_manager", None)):
            return runtime
        return None

    def prepare_request(self) -> RuntimeGeneration:
        """Pin one generation for the whole logical request.

        Returns the active RuntimeGeneration, falling back to a snapshot
        built from the handler's legacy class attributes when no Runtime
        has been installed yet (migration period). Every binding the
        request path reads is shadowed onto the handler instance so a
        mid-flight reload can never mix two generations inside one
        logical request.
        """
        runtime = self._runtime_for_request()
        if runtime is not None:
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
                    if _binding_name == "admission_controllers":
                        setattr(self.handler, _binding_name, controllers)
                        continue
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
        runtime = self._runtime_for_request()
        if runtime is not None and runtime.publication_failure:
            return (
                "error", 503, "runtime_publication_incomplete",
                "gateway runtime publication is incomplete; dispatch is "
                "temporarily unavailable",
            )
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
            context_capacity=getattr(decision, "context_capacity", "unknown"),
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
