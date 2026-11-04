"""Wave 1: runtime context — pinning, plans, scoped resource cleanup."""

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
    handler.config_manager = None
    handler.runtime = None
    handler.credential_manager = None
    handler.model_router = None
    handler.provider_adapter = None
    handler.environment_adapters = None
    handler.operational_views = None
    handler.health_service = None
    handler.active_route = None
    for key, value in overrides.items():
        setattr(handler, key, value)
    return handler


class TestResolvePlanContract:
    def _coordinator(self, **overrides):
        handler = _stub_handler(**overrides)
        handler._select_route = lambda: _StubRoute()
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
        plan = coord.resolve_plan(generation)
        assert not isinstance(plan, tuple)
        assert plan.route.environment == "primary"
        assert plan.route_provider == "freeinference"
        assert plan.principal.name == "tester"
        assert seen["active"] is plan.route
        assert handler.active_route is plan.route

    def test_client_label_failure_is_typed_tuple(self):
        from gateway.security.auth import ClientIdentityError

        coord, handler = self._coordinator()

        def _identify(self):
            raise ClientIdentityError("bad label")

        handler._identify_client = _identify.__get__(handler)
        handler.principal_resolver = _StubResolver()
        result = coord.resolve_plan(coord.prepare_request())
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
            coord.resolve_plan(coord.prepare_request())
        except RuntimeError:
            pass
        else:
            raise AssertionError("unexpected errors must propagate")

    def test_authorization_denial_is_typed_tuple(self):
        coord, handler = self._coordinator()
        handler._identify_client = (
            lambda self: _StubPrincipal()).__get__(handler)
        handler.principal_resolver = _StubResolver(fail="authorize")
        result = coord.resolve_plan(coord.prepare_request())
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
        from gateway.router.errors import UnknownRequestModelError

        coord, handler, plan = self._plan()
        handler._authorize_model = lambda *a: None

        class _Router:
            def resolve(self, *a, **k):
                raise UnknownRequestModelError("no-such-model")

        handler.model_router = _Router()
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
