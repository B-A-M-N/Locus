from __future__ import annotations

from dataclasses import replace
from typing import Any

from gateway.runtime.context import (
    RequestPlan, RequestResources, RuntimeGeneration, new_logical_request_id,
)
from gateway.security.identity import RequestIdentity

class CoordinatorPreparationMixin:
    def _runtime_for_request(self) -> Any:
        """Return the explicitly bound application runtime when available.

        Production request coordinators receive the server's application
        reference at construction. Direct fixture callers retain the legacy
        discovery/adoption path until their bindings migrate.
        """
        application = getattr(self, "application", None)
        if application is not None:
            return getattr(application, "runtime", None)
        runtime = getattr(self.handler, "runtime", None)
        runtime_manager = getattr(runtime, "manager", None)
        handler_manager = getattr(self.handler, "config_manager", None)
        explicitly_bound = (
            getattr(self.handler, "__dict__", {}).get("runtime") is runtime)
        manager_bound = (
            runtime_manager is not None and runtime_manager is handler_manager)
        if runtime is not None and (explicitly_bound or manager_bound):
            return runtime
        return None

    def prepare_request(self) -> RuntimeGeneration:
        """Pin one generation for the whole logical request.

        Returns the active RuntimeGeneration, falling back to a snapshot
        built from the handler's legacy class attributes when no Runtime
        has been installed yet (migration period). Compatibility bindings
        are shadowed onto the handler instance where existing adapters still
        require them; live model-router consumers read their plan's generation
        directly so a reload cannot mix router revisions.
        """
        runtime = self._runtime_for_request()
        if runtime is not None:
            generation = runtime.generation
            controllers = getattr(generation, "controllers", None) or {}
            # Only an explicitly attached serving application establishes
            # production request-generation ownership. Direct fixtures keep
            # the legacy mirror path until they migrate to that boundary.
            self.handler._request_generation = (
                generation if self.application is not None else None)
            # Shadow as instance attributes so a mid-flight reload can
            # never mix two generations inside one logical request.
            if self.application is None:
                # Legacy fixtures still consume handler config. Production
                # consumers must use the config carried by their RequestPlan;
                # do not project generation state onto the HTTP handler.
                self.handler.config = generation.config
            if self.application is None:
                # Preserve compatibility for directly constructed legacy
                # coordinators, which still resolve admission from mirrors.
                self.handler.admission_controller = controllers.get(
                    getattr(generation.config, "provider_id", None))
            bindings = self._PINNED_BINDINGS
            if self.application is not None:
                # Live routing consumers read the router directly from the
                # pinned plan generation. Admission helpers likewise read
                # generation.controllers directly; neither service is
                # mirrored onto the production handler.
                bindings = tuple(
                    name for name in bindings
                    if name not in {
                        "environments", "coordinator_execute",
                        "model_router", "admission_controller",
                        "admission_controllers", "principal_resolver",
                        "provider_adapter", "environment_adapters",
                        "adapter_terminal_detection", "lifecycle_v2",
                        "accounting_service", "health_service",
                        "operational_views",
                        "uncertain_attempts",
                    })
            for _binding_name in bindings:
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
            self.handler._request_generation = None
            return self._legacy_generation()
        for _binding_name in self._PINNED_BINDINGS:
            try:
                setattr(self.handler, _binding_name,
                        getattr(self.handler, _binding_name))
            except AttributeError:
                pass
        self.handler._request_generation = None
        return self._legacy_generation()

    def _legacy_generation(self) -> RuntimeGeneration:
        """Build an immutable compatibility snapshot from handler bindings."""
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
            _legacy_reuse_providers = tuple(getattr(
                _legacy_tp, "upstream_connection_reuse_providers", ()) or ())
        except Exception:
            _legacy_loop = False
            _legacy_insec = False
            _legacy_reuse = False
            _legacy_reuse_providers = ()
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
            adapter_terminal_detection=bool(
                getattr(handler, "adapter_terminal_detection", False)),
            lifecycle_v2=bool(getattr(handler, "lifecycle_v2", True)),
            transport_allow_loopback_plaintext=_legacy_loop,
            transport_allow_insecure_auth=_legacy_insec,
            transport_allow_connection_reuse=_legacy_reuse,
            transport_connection_reuse_providers=_legacy_reuse_providers,
            source="legacy-handler",
        )

    def resolve_plan(self, generation: RuntimeGeneration,
                     method: str,
                     allow_degraded: bool = False) -> Any:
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
        from gateway.security.endpoint_policy import (
            UnsupportedEndpointMethod as _UnsupportedEndpointMethod,
            resolve_endpoint_policy as _resolve_endpoint_policy,
            is_local_only as _is_local_only,
        )

        handler = self.handler
        runtime = self._runtime_for_request()
        if not allow_degraded and runtime is not None and runtime.publication_failure:
            return (
                "error", 503, "runtime_publication_incomplete",
                "gateway runtime publication is incomplete; dispatch is "
                "temporarily unavailable",
            )
        route_config = getattr(generation, "config", None)
        if route_config is None:
            return (
                "error", 503, "runtime_generation_config_missing",
                "the pinned runtime generation has no configuration",
            )
        route = handler._select_route(route_config)
        if route is None:
            return ("route_error", None)
        # Bound before identity, exactly as the legacy path: identity
        # resolution reads the active route's controller.
        handler.active_route = route
        if self.application is not None:
            route_controller = getattr(
                generation, "controllers", None)
            route_controller = (route_controller or {}).get(route.environment)
            if route_controller is None:
                return (
                    "error", 503, "admission_controller_unavailable",
                    "the pinned runtime generation has no admission "
                    "controller for the selected route",
                )
            route_policy_config = getattr(route_controller, "config", None)
            if route_policy_config is None:
                return (
                    "error", 503, "admission_controller_unavailable",
                    "the pinned route admission controller has no "
                    "effective configuration",
                )
        else:
            route_controller = None
            route_policy_config = None
        try:
            route_provider = handler._route_provider_fn(
                route_config, route.environment)
        except (RouteProviderConfigError, RouteProviderUnconfigured) as exc:
            status = getattr(exc, "status", 500)
            code = getattr(exc, "code", "gateway_configuration_error")
            return ("error", status, code, str(exc))
        try:
            if self.application is not None:
                # The serving application already pinned this resolver for
                # authorization below. Use that exact owner for authentication
                # rather than looking it up again through a handler mirror.
                principal = RequestIdentity._identify_client(
                    handler,
                    principal_resolver=getattr(
                        generation, "principal_resolver", None),
                    config=route_policy_config)
            else:
                # Direct legacy coordinators retain their compatibility
                # dispatch point and handler-bound resolver behavior.
                principal = handler._identify_client()
        except ClientIdentityError as exc:
            return ("error", 400, "invalid_client_identity", str(exc))
        except PrincipalError as exc:
            return ("error", exc.status, exc.code, str(exc))
        principal_resolver = getattr(
            generation, "principal_resolver", None)
        if principal_resolver is None and self.application is None:
            principal_resolver = handler.principal_resolver
        if principal_resolver is None:
            from gateway.security.auth import PrincipalResolverUnavailable
            return ("error", PrincipalResolverUnavailable.status,
                    PrincipalResolverUnavailable.code,
                    "the pinned runtime generation has no principal resolver")
        try:
            principal_resolver.authorize(principal)
            if not handler._is_neutral_unified_ingress(
                    route, route_policy_config or route_config):
                if self.application is not None:
                    handler._authorize_destination(
                        principal, route, config=route_policy_config)
                else:
                    handler._authorize_destination(principal, route)
            principal_resolver.check_rate_limit(principal)
        except PrincipalError as exc:
            return ("error", exc.status, exc.code, str(exc))

        _original_path = handler.path
        try:
            _endpoint_policy = _resolve_endpoint_policy(
                method, route, provider=route_provider)
        except _UnsupportedEndpointMethod as exc:
            return ("error", 405, "method_not_allowed", str(exc),
                    {"Allow": ", ".join(exc.allowed_methods)})

        # Local-only endpoints should not reach _proxy; treat as route error
        if _endpoint_policy is None and not _is_local_only(_original_path):
            return ("route_error", None)

        if self.application is not None:
            access_policy = handler._effective_access_policy(
                principal, environment=route.environment,
                config=route_policy_config)
        else:
            access_policy = handler._effective_access_policy(principal)
        return RequestPlan(
            logical_request_id=new_logical_request_id(),
            generation=generation,
            route=route,
            principal=principal,
            access_policy=access_policy,
            route_provider=route_provider,
            endpoint_policy=_endpoint_policy,
        )


    def reserve_resources(self, plan: RequestPlan) -> RequestResources:
        """Create the scoped resource owner for this logical request."""
        return RequestResources()

    def admission_controller_for_plan(self, plan: RequestPlan) -> Any:
        """Resolve the admission owner from the plan's pinned generation.

        A serving application must have an exact controller for the selected
        route. Direct legacy fixtures retain their handler binding until they
        migrate to an application-backed plan.
        """
        generation = getattr(plan, "generation", None)
        route = getattr(plan, "route", None)
        environment = str(getattr(route, "environment", "") or "")
        controllers = getattr(generation, "controllers", None) or {}
        controller = controllers.get(environment) if environment else None
        if controller is not None:
            return controller
        if self.application is not None:
            raise RuntimeError(
                "no admission controller configured for pinned request route")
        return self.handler._ctl()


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
                           routing_mode: str = "provider_routes",
                           required_features: Any = (),
                           context_tokens: Any = None,
                           max_cost: Any = None,
                           affinity_hint: Any = None,
                           adapter_features_for: Any = None,
                           cache_scores: Any = None) -> Any:
        """Accept the router's authorized decision or return typed failure.

        Returns ``("ok", RoutingDecision)`` or ``("routing_error", status,
        code, message)``; never implements routing policy itself.
        ``adapter_features_for`` (a (provider, environment) -> feature-set
        lookup) is forwarded only in ``provider_passthrough`` mode so unknown
        model-level capability claims can be checked against the
        candidate's own provider adapter; ``None`` keeps strict
        registry-only evaluation.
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
                routing_mode=routing_mode,
                required_features=required_features,
                context_tokens=context_tokens,
                max_cost=max_cost,
                affinity_hint=affinity_hint,
                adapter_features_for=adapter_features_for,
                cache_scores=cache_scores,
            )
        except Exception as exc:
            from gateway.security.auth import PrincipalError

            if not isinstance(exc, (RoutingError, PrincipalError)):
                raise
            status, code = routing_http_status(exc)
            return ("routing_error", status, code, str(exc))
        return ("ok", decision)
