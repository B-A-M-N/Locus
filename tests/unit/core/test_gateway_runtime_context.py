"""Wave 1: runtime context — pinning, plans, scoped resource cleanup."""

import threading
from types import SimpleNamespace

import fi_gateway
from gateway.admission_route_state import CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS
from gateway.config import GatewayConfig
from gateway.runtime.context import (
    RequestPlan,
    RequestResources,
    RuntimeGeneration,
    new_logical_request_id,
)
from gateway.runtime.coordinator import RequestCoordinator


def _minimal_config(**overrides):
    from gateway.config import ClientCredential

    kwargs = dict(
        upstream="http://127.0.0.1:9",
        provider_id="test",
        status_api_key="s",
        client_credentials=(ClientCredential("ci", "secret-one"),),
    )
    kwargs.update(overrides)
    return GatewayConfig(**kwargs)


def test_generations_are_immutable_snapshots():
    config = _minimal_config()
    gen = RuntimeGeneration(
        generation=1, config=config,
        transport_connection_reuse_providers=(
            "FreeInference", "freeinference"))
    assert gen.transport_connection_reuse_providers == ("freeinference",)
    try:
        gen.generation = 2  # type: ignore[misc]
    except Exception:
        pass
    else:
        raise AssertionError("RuntimeGeneration must be frozen")
    assert gen.generation == 1


def test_logical_request_ids_are_unique():
    assert new_logical_request_id() != new_logical_request_id()


def test_resources_release_lease_exactly_once():
    released = []

    class FakeLease:
        def __init__(self):
            self.count = 0

        def release(self):
            self.count += 1
            released.append(1)

    resources = RequestResources()
    lease = FakeLease()
    with resources:
        resources.register_lease(lease)
    assert lease.count == 1
    # Idempotent scope exit: closing again must not double-release.
    resources.close()
    assert lease.count == 1


def test_coordinator_prepare_pins_generation_without_runtime():
    handler = fi_gateway.GatewayHandler.__new__(fi_gateway.GatewayHandler)
    handler.config = _minimal_config()
    handler.environments = {"primary": "http://127.0.0.1:9"}
    handler.admission_controllers = {}
    handler.config_manager = None
    handler.runtime = None
    handler.credential_manager = None
    handler.model_router = None
    handler.provider_adapter = None
    handler.environment_adapters = None
    handler.operational_views = None
    handler.health_service = None
    coord = RequestCoordinator(handler)
    gen = coord.prepare_request()
    # Pinned snapshot: equal in value, but never the live mutable object.
    assert gen.config == handler.config
    assert gen.config is not handler.config
    assert gen.source == "legacy-handler"


def test_control_body_bounds():
    from gateway.runtime.http import (
        CONTROL_BODY_MAX_BYTES,
        ControlBodyError,
        read_control_body,
    )

    class FakeRFile:
        def read(self, n):
            return b"x" * n

    class FakeHandler:
        headers = {"Content-Length": "-3"}
        rfile = FakeRFile()
        connection = None
        config = None

    try:
        read_control_body(FakeHandler())
    except ControlBodyError as exc:
        assert exc.status == 400
    else:
        raise AssertionError("negative length must be rejected")

    class BigHandler(FakeHandler):
        headers = {"Content-Length": str(CONTROL_BODY_MAX_BYTES + 1)}

    try:
        read_control_body(BigHandler())
    except ControlBodyError as exc:
        assert exc.status == 413
    else:
        raise AssertionError("oversize control body must be rejected")


def test_resources_reject_registration_after_close():
    from gateway.runtime.context import RequestResources

    with RequestResources() as resources:
        pass
    import pytest

    with pytest.raises(RuntimeError):
        resources.register_lease(_FakeLease())
    with pytest.raises(RuntimeError):
        resources.register_reservation(_FakeHold())
    assert resources.release_errors == []


def test_lease_release_failure_is_recorded_not_swallowed():
    from gateway.runtime.context import RequestResources

    class _BadLease:
        released = False

        def release(self):
            type(self).released = True
            raise OSError("revocation endpoint down")

    with RequestResources() as resources:
        resources.register_lease(_BadLease())
    assert _BadLease.released
    # One unconfirmed release, identified by kind -- never silent.
    assert len(resources.release_errors) == 1
    kind, detail = resources.release_errors[0]
    assert kind == "credential-lease"
    assert "OSError" in detail


class _FakeLease:
    released = False

    def release(self):
        type(self).released = True


class _FakeHold:
    def __init__(self):
        self.released = False

    def release(self):
        self.released = True

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()
        return False


class _StubRoute:
    environment = "primary"
    forwarded_path = "/v1/chat/completions"


class _StubPrincipal:
    name = "tester"
    permissions = ()


class _StubResolver:
    def __init__(self, fail=None):
        self.fail = fail
        self.authorized = []
        self.rate_limited = []

    def authorize(self, principal):
        if self.fail == "authorize":
            from gateway.security.auth import AuthorizationDenied
            raise AuthorizationDenied("denied")
        self.authorized.append(principal)

    def check_rate_limit(self, principal):
        if self.fail == "rate":
            from gateway.security.auth import QuotaExceeded
            raise QuotaExceeded("limited")
        self.rate_limited.append(principal)


def _stub_handler(**overrides):
    handler = fi_gateway.GatewayHandler.__new__(fi_gateway.GatewayHandler)
    handler.config = _minimal_config()
    handler.environments = {"primary": "http://127.0.0.1:9"}
    handler.admission_controllers = {}
    # RequestCoordinator resolves the controller for the selected route
    # before reading its config. Keep this fixture self-contained instead
    # of inheriting a controller left on GatewayHandler by another test.
    handler.admission_controller = SimpleNamespace(config=handler.config)
    handler.config_manager = None
    handler.runtime = None
    handler.credential_manager = None
    handler.model_router = None
    handler.provider_adapter = None
    handler.environment_adapters = None
    handler.operational_views = None
    handler.health_service = None
    handler.active_route = None
    handler.path = "/v1/chat/completions"
    for key, value in overrides.items():
        setattr(handler, key, value)
    return handler


class TestResolvePlanContract:
    def _coordinator(self, **overrides):
        handler = _stub_handler(**overrides)
        handler._select_route = lambda config=None: _StubRoute()
        handler._route_provider_fn = staticmethod(
            lambda config, env: "freeinference")
        return RequestCoordinator(handler), handler

    def test_plan_binds_active_route_before_identity(self):
        seen = {}

        class _H:
            pass

        coord, handler = self._coordinator()
        orig_identify = fi_gateway.GatewayHandler._identify_client

        def _identify(self):
            seen["active"] = self.active_route
            return _StubPrincipal()

        handler._identify_client = _identify.__get__(handler)
        handler.principal_resolver = _StubResolver()
        generation = coord.prepare_request()
        plan = coord.resolve_plan(generation, method="POST")
        assert not isinstance(plan, tuple)
        assert plan.route.environment == "primary"
        assert plan.route_provider == "freeinference"
        assert plan.principal.name == "tester"
        assert seen["active"] is plan.route
        assert handler.active_route is plan.route

    def test_plan_selects_route_from_pinned_generation_config(self):
        from gateway.runtime.handler_request import GatewayRequestMixin

        coord, handler = self._coordinator()
        pinned_config = _minimal_config(
            provider_id="pinned-provider",
            upstreams={"staging": "http://staging.invalid"})
        handler.config = _minimal_config()
        handler.path = "/staging/v1/chat/completions"
        handler._select_route = GatewayRequestMixin._select_route.__get__(
            handler, type(handler))
        handler._route_provider_fn = staticmethod(
            lambda config, _env: config.provider_id)
        handler._identify_client = lambda: _StubPrincipal()
        handler._is_neutral_unified_ingress = lambda *_args: True
        handler._effective_access_policy = lambda _principal: object()
        controller = SimpleNamespace(config=_minimal_config(
            provider_id="stale-controller-provider"))
        generation = RuntimeGeneration(
            generation=9, config=pinned_config,
            controllers={"staging": controller},
            principal_resolver=_StubResolver())
        handler._request_generation = generation

        plan = coord.resolve_plan(generation, method="POST")

        assert not isinstance(plan, tuple)
        assert plan.generation is generation
        assert plan.route.environment == "staging"
        assert plan.route.upstream_root == "http://staging.invalid"
        assert plan.route_provider == "pinned-provider"

    def test_production_plan_fails_closed_without_pinned_config(self):
        from gateway.runtime.application import GatewayApplication

        handler = _stub_handler()
        stale_config = handler.config
        controller = SimpleNamespace(config=stale_config)
        generation = RuntimeGeneration(
            generation=9, config=None, controllers={"primary": controller},
            principal_resolver=_StubResolver())
        runtime = SimpleNamespace(
            generation=generation, publication_failure=False)
        coordinator = RequestCoordinator(
            handler, application=GatewayApplication(runtime=runtime))

        result = coordinator.resolve_plan(generation, method="POST")

        assert result == (
            "error", 503, "runtime_generation_config_missing",
            "the pinned runtime generation has no configuration",
        )
        assert handler.config is stale_config

    def test_admission_holder_binds_controller_from_pinned_plan(self):
        from dataclasses import replace
        from gateway.runtime.application import GatewayApplication

        handler = _stub_handler()
        handler._ctl = lambda: (_ for _ in ()).throw(
            AssertionError("production admission consulted handler mirror"))
        pinned_controller = SimpleNamespace()
        config = _minimal_config()
        generation = RuntimeGeneration(
            generation=15, config=config,
            controllers={"primary": pinned_controller})
        application = GatewayApplication(runtime=SimpleNamespace(
            generation=generation, publication_failure=False))
        coordinator = RequestCoordinator(handler, application=application)
        plan = RequestPlan(
            logical_request_id="admission-controller-pin",
            generation=generation, route=_StubRoute(),
            principal=_StubPrincipal(), route_provider="test")

        controller = coordinator.admission_controller_for_plan(plan)
        holder = RequestCoordinator.AdmissionHolder(
            handler, client="tester", route_model="m", priority=0,
            admission_controller=controller)

        assert controller is pinned_controller
        assert holder.controller() is pinned_controller

        missing_generation = RuntimeGeneration(
            generation=16, config=config, controllers={})
        missing_plan = replace(plan, generation=missing_generation)
        try:
            coordinator.admission_controller_for_plan(missing_plan)
        except RuntimeError as exc:
            assert "no admission controller" in str(exc)
        else:
            raise AssertionError("missing production controller must fail closed")

    def test_admission_holder_retries_through_pinned_controller(self):
        from gateway.runtime.coordinator_admission import AdmissionHolder

        pinned_controller = SimpleNamespace()
        seen = {}
        event = object()

        def admit(*_args, **kwargs):
            seen.update(kwargs)
            return event

        handler = SimpleNamespace(
            _ctl=lambda: (_ for _ in ()).throw(
                AssertionError("retry consulted handler controller mirror")),
            _effective_queue_wait_seconds=lambda *, controller: 2.0,
            _admit_request=admit,
        )
        holder = AdmissionHolder(
            handler, client="tester", route_model="m", priority=0,
            admission_controller=pinned_controller)

        result = holder.reacquire(
            timeout_s=1.0, wait_for_cooldown=False, attempt=2)

        assert result is event
        assert seen["controller"] is pinned_controller

    def test_gateway_response_headers_use_pinned_controller(self):
        from gateway.runtime.handler_proxy import GatewayProxyMixin

        class Controller:
            def get_status(self):
                return {
                    "health_state": "staging_busy",
                    "queued": 7,
                    "model_capacity": {
                        "m": {"active": 3, "concurrency_limit": 5},
                    },
                }

        handler = SimpleNamespace(_ctl=lambda: (_ for _ in ()).throw(
            AssertionError("response header consulted handler mirror")))

        headers = GatewayProxyMixin._gateway_response_headers(
            handler, "m", 2, request_id="request-1",
            controller=Controller())

        assert headers["X-Locus-Gateway-State"] == "staging_busy"
        assert headers["X-Locus-Gateway-Queue-Depth"] == "7"
        assert headers["X-Locus-Gateway-Model-Active"] == "3"
        assert headers["X-Locus-Gateway-Request-ID"] == "request-1"

    def test_production_identity_uses_the_resolver_pinned_for_authorization(self):
        from gateway.security.identity import RequestIdentity

        class Resolver(_StubResolver):
            def __init__(self, name):
                super().__init__()
                self.name = name
                self.resolved = []

            def resolve_cooperative(self, label, *, source):
                principal = SimpleNamespace(name=self.name, permissions=())
                self.resolved.append((label, source, principal))
                return principal

        handler = _stub_handler()
        handler.path = "/v1/chat/completions"
        handler.headers = {"X-Locus-Local-Client": "caller"}
        handler._select_route = lambda config=None: _StubRoute()
        handler._route_provider_fn = staticmethod(
            lambda _config, _env: "freeinference")
        handler._identify_client = RequestIdentity._identify_client.__get__(
            handler)
        handler._is_neutral_unified_ingress = lambda *_args: True
        handler._effective_access_policy = (
            lambda _principal, **_kwargs: object())
        handler._ctl = lambda: (_ for _ in ()).throw(
            AssertionError("production identity consulted handler controller"))

        active_resolver = Resolver("active")
        stale_resolver = Resolver("stale")
        config = _minimal_config()
        controller = SimpleNamespace(config=config)
        generation = RuntimeGeneration(
            generation=11, config=config, controllers={"primary": controller},
            principal_resolver=active_resolver)
        stale_generation = RuntimeGeneration(
            generation=10, config=config, controllers={"primary": controller},
            principal_resolver=stale_resolver)
        handler._request_generation = stale_generation
        handler.principal_resolver = stale_resolver
        application = SimpleNamespace(
            runtime=SimpleNamespace(
                generation=generation, publication_failure=False))
        coordinator = RequestCoordinator(handler, application=application)

        plan = coordinator.resolve_plan(generation, method="POST")

        assert not isinstance(plan, tuple)
        assert plan.principal.name == "active"
        assert len(active_resolver.resolved) == 1
        assert active_resolver.authorized == [plan.principal]
        assert active_resolver.rate_limited == [plan.principal]
        assert stale_resolver.resolved == []
        assert stale_resolver.authorized == []

        missing = RuntimeGeneration(
            generation=12, config=config, controllers={"primary": controller},
            principal_resolver=None)
        denied = coordinator.resolve_plan(missing, method="POST")
        assert denied[:3] == (
            "error", 503, "principal_resolver_unavailable")
        assert stale_resolver.resolved == []

    def test_production_identity_uses_route_controller_policy_override(self):
        from gateway.runtime.application import GatewayApplication
        from gateway.security.auth import PrincipalResolver
        from gateway.config import GATEWAY_CREDENTIAL_HEADER

        handler = _stub_handler()
        handler.path = "/v1/chat/completions"
        handler.headers = {GATEWAY_CREDENTIAL_HEADER: "secret-one"}
        handler._select_route = lambda _config=None: _StubRoute()
        handler._route_provider_fn = staticmethod(
            lambda _config, _env: "primary")
        handler._ctl = lambda: (_ for _ in ()).throw(
            AssertionError("production identity consulted handler controller"))

        base_config = _minimal_config(
            provider_id="primary", client_identity_mode="cooperative")
        effective_config = _minimal_config(
            provider_id="primary", client_identity_mode="authenticated")
        controller = SimpleNamespace(config=effective_config)
        generation = RuntimeGeneration(
            generation=21, config=base_config,
            controllers={"primary": controller},
            principal_resolver=PrincipalResolver(),
        )
        coordinator = RequestCoordinator(
            handler,
            application=GatewayApplication(runtime=SimpleNamespace(
                generation=generation, publication_failure=False)),
        )

        plan = coordinator.resolve_plan(generation, method="POST")

        assert not isinstance(plan, tuple)
        assert plan.principal.identity_mode == "authenticated"
        assert plan.principal.name == "ci"

    def test_client_label_failure_is_typed_tuple(self):
        from gateway.security.auth import ClientIdentityError

        coord, handler = self._coordinator()

        def _identify(self):
            raise ClientIdentityError("bad label")

        handler._identify_client = _identify.__get__(handler)
        handler.principal_resolver = _StubResolver()
        result = coord.resolve_plan(coord.prepare_request(), method="POST")
        assert result[0] == "error"
        assert result[1] == 400
        assert result[2] == "invalid_client_identity"

    def test_unexpected_identity_error_propagates(self):
        coord, handler = self._coordinator()

        def _identify(self):
            raise RuntimeError("boom")

        handler._identify_client = _identify.__get__(handler)
        handler.principal_resolver = _StubResolver()
        try:
            coord.resolve_plan(coord.prepare_request(), method="POST")
        except RuntimeError:
            pass
        else:
            raise AssertionError("unexpected errors must propagate")

    def test_authorization_denial_is_typed_tuple(self):
        coord, handler = self._coordinator()
        handler._identify_client = (
            lambda self: _StubPrincipal()).__get__(handler)
        handler.principal_resolver = _StubResolver(fail="authorize")
        result = coord.resolve_plan(coord.prepare_request(), method="POST")
        assert result[0] == "error"
        assert result[1] == 403


class TestPrepareRequestShadowing:
    def test_runtime_path_shadows_generation_bindings(self):
        from gateway.runtime.composition import Runtime

        config = _minimal_config(provider_id="primary")
        generation = RuntimeGeneration(
            generation=7,
            config=config,
            environments={"primary": "http://127.0.0.1:9"},
            controllers={"primary": object()},
            lifecycle_v2=True,
        )
        runtime = Runtime(generation=generation)
        handler = _stub_handler()
        handler.runtime = runtime
        coord = RequestCoordinator(handler)
        pinned = coord.prepare_request()
        assert pinned is generation
        assert handler.config is config
        assert handler.admission_controller is generation.controllers["primary"]
        assert handler.environments is generation.environments
        assert handler.lifecycle_v2 is True


class TestBindExecutablePlan:
    def _plan(self, **overrides):
        from gateway.runtime.context import RequestPlan

        handler = _stub_handler(**overrides)
        generation = RequestCoordinator(handler).prepare_request()
        return RequestCoordinator(handler), handler, RequestPlan(
            logical_request_id="test-1",
            generation=generation,
            route=_StubRoute(),
            principal=_StubPrincipal(),
            route_provider="freeinference",
        )

    def test_no_router_passes_body_through(self):
        coord, handler, plan = self._plan()
        handler._authorize_model = lambda *a: None
        result = coord.bind_executable_plan(
            plan, b'{"model":"m"}', "m", "m", "POST")
        assert result[0] == "ok"
        _, bound, body, route_model, served = result
        assert bound.target is None
        assert body == b'{"model":"m"}'
        assert route_model == served == "m"

    def test_model_denial_is_typed_tuple(self):
        from gateway.security.auth import AuthorizationDenied

        coord, handler, plan = self._plan()

        def _deny(principal, raw, route_model, method):
            raise AuthorizationDenied("no scope")

        handler._authorize_model = _deny
        result = coord.bind_executable_plan(
            plan, b'{"model":"m"}', "m", "m", "POST")
        assert result[0] == "error"
        assert result[1] == 403

    def test_unknown_model_is_404_without_upstream(self):
        from dataclasses import replace
        from gateway.router.errors import UnknownRequestModelError

        coord, handler, plan = self._plan()
        handler._authorize_model = lambda *a: None

        class _Router:
            def resolve(self, *a, **k):
                raise UnknownRequestModelError("no-such-model")

        handler.model_router = _Router()
        plan = replace(
            plan,
            generation=replace(
                plan.generation, model_router=handler.model_router))
        result = coord.bind_executable_plan(
            plan, b'{"model":"no-such-model"}',
            "no-such-model", "no-such-model", "POST")
        assert result[0] == "error"
        assert result[1] == 404
        assert result[2] == "model_not_routed"


class _StubSecret:
    def __init__(self, value):
        self._value = value

    def reveal(self):
        return self._value


class _StubLease:
    def __init__(self, record, secret):
        self.record = record
        self._secret = secret
        self.released = []

    def secret(self):
        return _StubSecret(self._secret)

    def release(self):
        self.released.append(1)


class _StubCredentialManager:
    def __init__(self, lease):
        self._lease = lease
        self.calls = []

    def lease_for_target(self, provider, account):
        self.calls.append((provider, account))
        return self._lease


def _cred_plan(generation, target=None):
    from gateway.runtime.context import RequestPlan

    return RequestPlan(
        logical_request_id="cred-1",
        generation=generation,
        route=_StubRoute(),
        principal=_StubPrincipal(),
        route_provider="freeinference",
        target=target,
    )


class TestAcquireCredentialParity:
    def _generation(self, manager):
        from gateway.runtime.context import RuntimeGeneration

        return RuntimeGeneration(
            generation=1,
            config=_minimal_config(),
            credential_manager=manager,
        )

    def test_no_manager_matches_env_resolution(self, monkeypatch):
        from gateway.runtime.context import RequestResources

        monkeypatch.setenv("FI_GW_PRIMARY_API_KEY", "env-key")
        coord = RequestCoordinator(_stub_handler())
        plan = _cred_plan(self._generation(None))
        binding = coord.acquire_credential(plan, RequestResources())
        assert binding.mode == "env"
        assert binding.lease is None
        assert binding.secret == "env-key"

    def test_managed_lease_is_registered_immediately(self):
        from gateway.runtime.context import RequestResources

        lease = _StubLease(object(), "managed-secret")
        manager = _StubCredentialManager(lease)
        handler = _stub_handler()
        coord = RequestCoordinator(handler)
        plan = _cred_plan(self._generation(manager))
        resources = RequestResources()
        binding = coord.acquire_credential(plan, resources)
        assert binding.mode == "managed"
        assert binding.lease is lease
        assert binding.secret == "managed-secret"
        assert manager.calls == [("freeinference", "primary")]
        resources.close()
        assert lease.released == [1]

    def test_bound_target_selects_exact_identity(self):
        import types

        from gateway.runtime.context import RequestResources

        lease = _StubLease(object(), "s")
        manager = _StubCredentialManager(lease)
        coord = RequestCoordinator(_stub_handler())
        target = types.SimpleNamespace(provider="other", account="other-acct")
        plan = _cred_plan(self._generation(manager), target=target)
        coord.acquire_credential(plan, RequestResources())
        assert manager.calls == [("other", "other-acct")]

    def test_missing_managed_falls_back_only_when_asked(self):
        from gateway.credentials.resolution import (
            ManagedCredentialUnavailable,
        )
        from gateway.runtime.context import RequestResources

        manager = _StubCredentialManager(None)
        coord = RequestCoordinator(_stub_handler())
        plan = _cred_plan(self._generation(manager))
        fallback = coord.acquire_credential(
            plan, RequestResources(), allow_passthrough=True)
        assert fallback.mode == "passthrough"
        assert fallback.secret == ""
        try:
            coord.acquire_credential(plan, RequestResources())
        except ManagedCredentialUnavailable:
            pass
        else:
            raise AssertionError("managed miss must fail closed by default")


class TestCredentialReferenceBinding:
    """F01: a declared credential_id is an executable binding, not metadata.

    Two credentials for the SAME provider/account, one model bound to
    each: neither may execute with the other's credential, and a
    declared reference that no longer resolves to an ACTIVE record must
    fail closed rather than fall back to another lineage.
    """

    def _two_credentials(self):
        from gateway.credentials.manager import CredentialManager
        from gateway.credentials.store import SecretValue

        manager = CredentialManager()
        rec_a = manager.register(
            "freeinference", "primary", SecretValue.wrap("secret-A"))
        rec_b = manager.register(
            "freeinference", "primary", SecretValue.wrap("secret-B"))
        return manager, rec_a, rec_b

    def _plan_for(self, manager, credential_id):
        import types

        from gateway.runtime.context import RequestPlan

        generation = RuntimeGeneration(
            generation=1,
            config=_minimal_config(),
            credential_manager=manager,
        )
        target = types.SimpleNamespace(
            provider="freeinference", account="primary",
            credential_id=credential_id, model_id="m",
            environment="primary", upstream_root="",
            forwarded_path="", registry_model="m",
        )
        return RequestPlan(
            logical_request_id="f01",
            generation=generation,
            route=_StubRoute(),
            principal=_StubPrincipal(),
            route_provider="freeinference",
            target=target,
        )

    def test_each_bound_model_leases_its_own_credential(self):
        from gateway.runtime.context import RequestResources

        manager, rec_a, rec_b = self._two_credentials()
        coord = RequestCoordinator(_stub_handler())

        plan_a = self._plan_for(manager, rec_a.credential_id)
        resources_a = RequestResources()
        binding_a = coord.acquire_credential(plan_a, resources_a)
        assert binding_a.mode == "managed"
        assert binding_a.secret == "secret-A"
        assert binding_a.lease is not None
        assert binding_a.lease.record.credential_id == rec_a.credential_id
        resources_a.close()

        plan_b = self._plan_for(manager, rec_b.credential_id)
        resources_b = RequestResources()
        binding_b = coord.acquire_credential(plan_b, resources_b)
        assert binding_b.mode == "managed"
        assert binding_b.secret == "secret-B"
        assert binding_b.lease is not None
        assert binding_b.lease.record.credential_id == rec_b.credential_id
        resources_b.close()

    def test_neither_model_uses_the_other_credential(self):
        from gateway.runtime.context import RequestResources

        manager, rec_a, rec_b = self._two_credentials()
        coord = RequestCoordinator(_stub_handler())

        for declared, forbidden in (
                (rec_a.credential_id, "secret-B"),
                (rec_b.credential_id, "secret-A")):
            plan = self._plan_for(manager, declared)
            resources = RequestResources()
            binding = coord.acquire_credential(plan, resources)
            assert binding.secret != forbidden, (
                "the model bound to %s must never lease %s"
                % (declared, forbidden))
            resources.close()

    def test_a_stale_reference_fails_closed(self):
        from gateway.credentials.resolution import (
            ManagedCredentialUnavailable,
        )
        from gateway.runtime.context import RequestResources

        manager, rec_a, _rec_b = self._two_credentials()
        # Revoke A: the model declaring it must no longer execute, even
        # though B remains assignable for the same provider/account.
        manager.revoke(rec_a.credential_id, actor="test")
        coord = RequestCoordinator(_stub_handler())
        plan = self._plan_for(manager, rec_a.credential_id)
        try:
            coord.acquire_credential(plan, RequestResources())
        except ManagedCredentialUnavailable:
            pass
        else:
            raise AssertionError(
                "a declared reference revoked from the manager must fail "
                "closed, never substitute another credential")

    def test_an_unknown_reference_fails_closed(self):
        from gateway.credentials.resolution import (
            ManagedCredentialUnavailable,
        )
        from gateway.runtime.context import RequestResources

        manager, _rec_a, _rec_b = self._two_credentials()
        coord = RequestCoordinator(_stub_handler())
        plan = self._plan_for(manager, "crd-does-not-exist")
        try:
            coord.acquire_credential(plan, RequestResources())
        except ManagedCredentialUnavailable:
            pass
        else:
            raise AssertionError(
                "a declared reference absent from the manager must fail "
                "closed, never substitute another credential")

    def test_pre_admission_selection_honors_the_reference(self):
        """The admission-scope selection token names the declared lineage."""
        manager, rec_a, rec_b = self._two_credentials()
        coord = RequestCoordinator(_stub_handler())

        identity_a, record_a = coord.select_credential_for_admission(
            self._plan_for(manager, rec_a.credential_id))
        assert identity_a == rec_a.credential_id
        assert record_a is not None
        assert record_a.credential_id == rec_a.credential_id
        assert record_a.version == rec_a.version

        identity_b, record_b = coord.select_credential_for_admission(
            self._plan_for(manager, rec_b.credential_id))
        assert identity_b == rec_b.credential_id
        assert record_b is not None
        assert record_b.credential_id == rec_b.credential_id
        assert record_b.version == rec_b.version

    def test_a_stale_reference_is_not_selected_for_admission(self):
        manager, rec_a, _rec_b = self._two_credentials()
        manager.revoke(rec_a.credential_id, actor="test")
        coord = RequestCoordinator(_stub_handler())
        identity, record = coord.select_credential_for_admission(
            self._plan_for(manager, rec_a.credential_id))
        assert identity == ""
        assert record is None


    def test_same_lineage_rotation_continues_a_queued_request(self):
        """F04: rotation within the lineage must not fail a queued request.

        Admission was charged to the logical credential id, which a
        same-lineage rotation does not change: the post-admission lease
        carries the CURRENT version of that lineage instead of failing,
        and the leased secret is the rotated one.
        """
        from gateway.credentials.store import SecretValue
        from gateway.runtime.context import RequestResources

        manager, rec_a, _rec_b = self._two_credentials()
        coord = RequestCoordinator(_stub_handler())
        plan = self._plan_for(manager, rec_a.credential_id)

        # Pre-admission selection charges admission to this identity.
        identity, selected = coord.select_credential_for_admission(plan)
        assert identity == rec_a.credential_id

        # Rotate the lineage while the request queues: stage v2, promote it.
        staged = manager.stage_candidate(
            "freeinference", "primary", SecretValue.wrap("secret-A-v2"),
            lineage_id=rec_a.credential_id, actor="test")
        manager.promote(staged.credential_id, staged.version, actor="test")
        assert staged.version > rec_a.version

        # The queued request revalidates and leases the CURRENT version.
        resources = RequestResources()
        binding = coord.acquire_credential(
            plan, resources, selected_credential=selected)
        assert binding.mode == "managed"
        assert binding.secret == "secret-A-v2"
        assert binding.lease is not None
        assert binding.lease.record.credential_id == rec_a.credential_id
        assert binding.lease.record.version == staged.version
        resources.close()

    def test_a_different_lineage_never_replaces_a_queued_request(self):
        """F04: a replacement with a DIFFERENT identity must fail closed.

        Admission charged to the old lineage is not transferable: a
        new-lineage credential for the same provider/account is not a
        continuation of the queued request.
        """
        from gateway.credentials.store import SecretValue
        from gateway.runtime.context import RequestResources
        from gateway.credentials.resolution import (
            ManagedCredentialUnavailable,
        )

        manager, rec_a, _rec_b = self._two_credentials()
        coord = RequestCoordinator(_stub_handler())
        plan = self._plan_for(manager, rec_a.credential_id)

        _identity, selected = coord.select_credential_for_admission(plan)
        assert selected is not None

        # Revoke the selected lineage and register a replacement for the
        # same provider/account: a DIFFERENT logical credential.
        manager.revoke(rec_a.credential_id, actor="test")
        replacement = manager.register(
            "freeinference", "primary", SecretValue.wrap("secret-new"))

        resources = RequestResources()
        try:
            coord.acquire_credential(
                plan, resources, selected_credential=selected)
        except ManagedCredentialUnavailable:
            pass
        else:
            raise AssertionError(
                "a different lineage must not silently replace a queued "
                "request charged to the revoked credential")
        finally:
            resources.close()

    def test_a_selection_newer_than_the_manager_is_refused(self):
        """A selection the manager cannot confirm is never re-leased.

        A selection naming a version NEWER than the manager's active
        version cannot be a rotation continuation: the lineage was
        demoted or the token came from another authority. Re-leasing it
        would silently regress the active key.
        """
        import types
        from gateway.runtime.context import RequestResources
        from gateway.credentials.resolution import (
            ManagedCredentialUnavailable,
        )

        manager, rec_a, _rec_b = self._two_credentials()
        coord = RequestCoordinator(_stub_handler())
        plan = self._plan_for(manager, rec_a.credential_id)

        forged = types.SimpleNamespace(
            credential_id=rec_a.credential_id,
            version=rec_a.version + 5,
            provider=rec_a.provider,
            account=rec_a.account,
        )
        resources = RequestResources()
        try:
            coord.acquire_credential(
                plan, resources, selected_credential=forged)
        except ManagedCredentialUnavailable:
            pass
        else:
            raise AssertionError(
                "a selection newer than the manager's active version must "
                "not be re-leased")
        finally:
            resources.close()


class TestMapAdmissionRejection:
    def _map(self, reason, **extra):
        from gateway.runtime.coordinator import map_admission_rejection

        diagnostic = {"rejection_reason": reason}
        diagnostic.update(extra)
        return map_admission_rejection(
            diagnostic, {"health_state": "ok"})

    def test_cooldown_denies_429(self):
        rej = self._map("rate_limit_backoff", retry_after_seconds=2.2)
        assert rej.downstream_status == 429
        assert rej.error_code == "UPSTREAM_RATE_LIMITED_COOLDOWN"
        assert rej.retry_after == 3
        assert rej.upstream_rate_limited is True

    def test_model_pause_variants(self):
        rej = self._map("model_paused", model_pause_reason="429")
        assert (rej.downstream_status, rej.error_code) == (
            429, "UPSTREAM_MODEL_RATE_LIMITED_COOLDOWN")
        rej = self._map("model_paused", model_pause_reason="capacity")
        assert (rej.downstream_status, rej.error_code) == (
            503, "MODEL_CAPACITY_PAUSED")

    def test_circuit_timeout_capacity(self):
        assert self._map("provider_circuit_open").error_code == (
            "ALL_PROVIDER_CIRCUITS_OPEN")
        assert self._map("admission_timeout").error_code == (
            "GATEWAY_QUEUE_TIMEOUT")
        assert self._map("at_capacity").error_code == "GATEWAY_AT_CAPACITY"
        assert self._map("").downstream_status == 503

    def test_unknown_circuit_deadline_never_advertises_one_second(self):
        """A one-second Retry-After is what produced the retry storm.

        An outstanding recovery probe has no knowable completion time, so
        the gateway cannot publish an instant. The advertised value must be
        the bounded recheck floor, never a fabricated one second -- and a
        diagnostic that carries no typed signal at all must not be read as
        permission to advertise one.
        """
        floor = int(CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS)

        unknown = self._map(
            "provider_circuit_open",
            retry_after_seconds=0.0,
            circuit_retry_state="provider_circuit_probe_in_flight",
            circuit_retry_deadline_known=False,
        )
        assert unknown.retry_after == floor

        missing_signal = self._map("provider_circuit_open")
        assert missing_signal.retry_after == floor

    def test_known_circuit_deadline_is_published_exactly(self):
        """A scheduled probe is a promise the gateway keeps."""
        known = self._map(
            "provider_circuit_open",
            retry_after_seconds=25.0,
            circuit_retry_state="provider_circuit_open",
            circuit_retry_deadline_known=True,
        )
        assert known.retry_after == 25

    def test_terminal_drain_and_shutdown_override_stale_readiness(self):
        draining = self._map(
            "gateway_draining", retry_admission_reason="ready")
        assert (draining.downstream_status, draining.error_code) == (
            503, "GATEWAY_DRAINING")
        assert draining.diagnostic["retry_admission_reason"] == (
            "gateway_draining")

        shutdown = self._map(
            "controller_shutdown", retry_admission_reason="ready")
        assert (shutdown.downstream_status, shutdown.error_code) == (
            503, "GATEWAY_SHUTTING_DOWN")
        assert shutdown.diagnostic["retry_admission_reason"] == (
            "controller_shutdown")

    def test_capacity_overrides_stale_readiness(self):
        rejection = self._map(
            "admission_capacity", retry_admission_reason="ready")
        assert rejection.error_code == "GATEWAY_AT_CAPACITY"
        assert rejection.diagnostic["retry_admission_reason"] == (
            "admission_capacity")

    def test_rejection_is_immutable_value(self):
        import dataclasses

        rej = self._map("rate_limit_backoff")
        with __import__("pytest").raises(dataclasses.FrozenInstanceError):
            rej.error_code = "X"
        assert rej.diagnostic["rejection_reason"] == "rate_limit_backoff"


class TestAcquireAdmission:
    def _coord(self, event=None, diagnostic=None, status=None):
        handler = _stub_handler()

        class _Ctl:
            def admission_diagnostic(self, client, priority, model):
                return dict(diagnostic or {})

            def get_status(self):
                return dict(status or {"health_state": "ok"})

        ctl = _Ctl()
        handler._ctl = lambda: ctl
        handler._admit_request = lambda *a, **k: event
        return RequestCoordinator(handler)

    def _plan(self):
        from gateway.runtime.context import RequestPlan

        handler = _stub_handler()
        generation = RequestCoordinator(handler).prepare_request()
        return RequestPlan(
            logical_request_id="adm-1",
            generation=generation,
            route=_StubRoute(),
            principal=_StubPrincipal(),
            route_provider="freeinference",
        )

    def test_admitted_returns_event(self):
        coord = self._coord(event=object())
        kind, event = coord.acquire_admission(
            self._plan(), client="c", priority=1, route_model="m",
            timeout_s=1.0, result_diagnostic={})
        assert kind == "admitted"
        assert event is not None

    def test_disconnect_maps_cleanly(self):
        coord = self._coord(
            event=None, diagnostic={"rejection_reason": "client_disconnected"})
        kind, payload = coord.acquire_admission(
            self._plan(), client="c", priority=1, route_model="m",
            timeout_s=1.0,
            result_diagnostic={"rejection_reason": "client_disconnected"})
        assert (kind, payload) == ("disconnected", None)

    def test_rejection_carries_mapping(self):
        coord = self._coord(
            event=None,
            diagnostic={"rejection_reason": "rate_limit_backoff",
                        "retry_after_seconds": 1.2})
        kind, rej = coord.acquire_admission(
            self._plan(), client="c", priority=1, route_model="m",
            timeout_s=1.0, result_diagnostic={})
        assert kind == "rejected"
        assert rej.downstream_status == 429
        assert rej.error_code == "UPSTREAM_RATE_LIMITED_COOLDOWN"


class TestBudgetOwnership:
    """P0-03: preflight holds are owned from acquisition, with
    dispatch-aware scope cleanup (never a blind release)."""

    def _ownership(self):
        from gateway.runtime.context import (
            BudgetOwnership,
            RequestResources,
        )

        settled = []

        class FakeService:
            def settle(self, reservation, outcome):
                settled.append((reservation, outcome))

        resources = RequestResources()
        ownership = resources.register_budget_ownership(
            object(), FakeService())
        return resources, ownership, settled

    def test_never_dispatched_settles_not_executed(self):
        resources, ownership, settled = self._ownership()
        assert ownership.state == "pre_dispatch"
        resources.close()
        assert ownership.state == "settled"
        assert [outcome for _, outcome in settled] == [
            "confirmed_not_executed"]

    def test_dispatched_unsettled_retains_uncertain_liability(self):
        resources, ownership, settled = self._ownership()
        ownership.mark_dispatched()
        assert ownership.state == "dispatch_possible"
        resources.close()
        assert [outcome for _, outcome in settled] == [
            "uncertain_execution"]

    def test_coordinator_settled_is_a_scope_noop(self):
        resources, ownership, settled = self._ownership()
        ownership.mark_dispatched()
        ownership.mark_settled()
        assert ownership.state == "settled"
        resources.close()
        assert settled == []

    def test_cleanup_is_idempotent(self):
        resources, ownership, settled = self._ownership()
        ownership.mark_dispatched()
        ownership.cleanup()
        ownership.cleanup()
        resources.close()
        assert [outcome for _, outcome in settled] == [
            "uncertain_execution"]

    def test_release_errors_do_not_escape_scope(self):
        from gateway.runtime.context import RequestResources

        class BadService:
            def settle(self, reservation, outcome):
                raise RuntimeError("ledger down")

        resources = RequestResources()
        resources.register_budget_ownership(object(), BadService())
        resources.close()  # must not raise
        assert resources.release_errors
        assert resources.release_errors[0][0] == "budget-ownership"


def test_the_handler_telemetry_state_is_per_instance():
    """Two handlers do not share the telemetry lock or the flags.

    The telemetry lock and the degradation flags were CLASS-level
    mutable state: one handler's degraded telemetry silenced every
    other handler's, and the lock serialised unrelated handlers. The
    state belongs to the handler that owns it.
    """
    from gateway.runtime.entrypoint import GatewayHandler

    first = GatewayHandler.__new__(GatewayHandler)
    second = GatewayHandler.__new__(GatewayHandler)
    first._init_telemetry_state()
    second._init_telemetry_state()
    assert first.log_lock is not second.log_lock
    first.log_degraded = True
    first.log_failure_reported = True
    assert second.log_degraded is False
    assert second.log_failure_reported is False

    # The class still carries the DEFAULTS for the doubles that never
    # ran __init__, and the class-level flags are not the state a
    # constructed handler uses.
    assert GatewayHandler.log_degraded is False
    assert GatewayHandler.log_failure_reported is False
