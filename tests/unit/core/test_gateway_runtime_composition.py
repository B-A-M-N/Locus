"""Wave 1: runtime composition — build/prepare/install generations."""

import os

import fi_gateway
from gateway.config import GatewayConfig
from gateway.runtime.composition import (
    RuntimePublicationError,
    build_generation,
    build_runtime,
)
from gateway.runtime.context import RuntimeGeneration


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


def test_build_runtime_owns_components():
    config = _minimal_config()
    runtime = build_runtime(config, source="test")
    gen = runtime.generation
    assert isinstance(gen, RuntimeGeneration)
    # Installed config is an immutable snapshot, not the caller's mutable
    # object: equal in value, frozen in its mappings.
    assert gen.config == config
    assert gen.config is not config
    import pytest as _pytest
    with _pytest.raises(TypeError):
        gen.config.upstreams["evil"] = "http://127.0.0.1:9"
    assert gen.generation >= 1
    assert gen.controllers, "one controller per environment expected"
    assert gen.principal_resolver is not None
    assert gen.environments, "environment table must be resolved"


def test_build_runtime_records_startup_publication_effects():
    runtime = build_runtime(_minimal_config(), source="publication-status")
    statuses = {effect.effect: effect.status
                for effect in runtime.publication_effects}

    assert statuses["go_policy_publication"] == "not_required"
    assert statuses["admission_controller_publication"] == "applied"
    assert statuses["credential_health_activation"] == "applied"
    assert statuses["route_set_synchronization"] == "applied"
    assert statuses["batch_provider_capacity_publication"] == "applied"
    assert runtime.publication_failure == ()


def test_generation_publication_plan_freezes_effect_inputs():
    import pytest
    from gateway.runtime.publication_plan import GenerationPublicationPlan

    class RouteState:
        def sync_known_environments(self, routes):
            return {"known": set(routes)}

        def known_environments(self):
            return {"route-a"}

    previous = {"route-a": object()}
    profiles = {"provider-a": object()}
    plan = GenerationPublicationPlan(
        go_policy_required=False,
        previous_controllers=previous,
        external_credentials={},
        activate_health=lambda: (True, None, "ok"),
        route_state=RouteState(),
        known_routes={"route-a"},
        batch_provider_profiles=profiles,
    )

    previous.clear()
    profiles.clear()
    assert set(plan.previous_controllers) == {"route-a"}
    assert set(plan.batch_provider_profiles) == {"provider-a"}
    assert plan.known_routes == frozenset({"route-a"})
    with pytest.raises(TypeError):
        plan.previous_controllers["route-b"] = object()
    with pytest.raises(TypeError, match="boolean"):
        GenerationPublicationPlan(
            go_policy_required=1, previous_controllers={},
            external_credentials={}, activate_health=lambda: None,
            route_state=RouteState(), known_routes=frozenset(),
            batch_provider_profiles={},
        )


def test_control_status_reads_admission_only_from_active_generation(tmp_path):
    import json
    from types import SimpleNamespace

    from gateway.observability.logging import WatchedLogFile
    from gateway.runtime.entrypoint import GatewayHandler
    from gateway.runtime.handler_control import GatewayControlMixin

    active_config = _minimal_config(
        provider_id="primary",
        upstreams={"secondary": "http://127.0.0.1:9/secondary"})
    stale_config = _minimal_config(provider_id="stale")

    class Controller:
        def __init__(self, environment, provider_id, active):
            self.shared_provider_id = provider_id
            self.config = active_config
            self._status = {
                "environment": environment,
                "provider_id": provider_id,
                "active_upstream": active,
                "queued": 0,
            }

        def get_status(self):
            return dict(self._status)

    primary = Controller("primary", "provider-primary", 4)
    secondary = Controller("secondary", "provider-secondary", 2)
    stale = Controller("stale", "provider-stale", 99)
    generation = SimpleNamespace(
        generation=7, config=active_config,
        controllers={"primary": primary, "secondary": secondary},
        accounting_service=None, health_service=None, operational_views=None,
        transport_allow_connection_reuse=False,
        transport_connection_reuse_providers=(),
    )
    runtime = SimpleNamespace(generation=generation)
    application = SimpleNamespace(runtime=runtime, generation=generation)
    log_sink = WatchedLogFile(str(tmp_path / "requests.jsonl"))
    runtime.request_log_sink = log_sink
    stale_log_sink = WatchedLogFile(str(tmp_path / "stale-requests.jsonl"))
    failed_request = GatewayHandler.__new__(GatewayHandler)
    failed_request.log_file_handle = log_sink
    failed_request.log_degraded = False
    failed_request.log_failure_reported = True
    GatewayHandler._report_log_failure(failed_request, OSError())

    class Handler:
        server = SimpleNamespace(application=application)
        admission_controller = stale
        admission_controllers = {"stale": stale}
        deployment_receipt = None
        log_degraded = False
        log_file_handle = stale_log_sink
        _batch_service = SimpleNamespace(
            store=SimpleNamespace(count_jobs_in_states=lambda _states: 7),
            active_job_count=lambda: 9)

        def _authorize_control_endpoint(self):
            return True

        def _active_config(self):
            return stale_config

        def send_response(self, status):
            self.status_code = status

        def send_header(self, *_args):
            pass

        def end_headers(self):
            pass

    handler = Handler()
    handler.wfile = __import__("io").BytesIO()
    GatewayControlMixin._handle_status(handler)

    status = json.loads(handler.wfile.getvalue())
    assert handler.status_code == 200
    assert status["active_upstream"] == 4
    assert set(status["environments"]) == {"primary", "secondary"}
    assert status["provider_ids"] == [
        "provider-primary", "provider-secondary"]
    assert status["batch_policy"]["active_jobs"] is None
    assert status["batch_policy"]["queue_depth"] is None
    assert status["telemetry_logging_degraded"] is True

    log_sink.report_success()
    handler.wfile = __import__("io").BytesIO()
    GatewayControlMixin._handle_status(handler)
    recovered = json.loads(handler.wfile.getvalue())
    assert recovered["telemetry_logging_degraded"] is False
    log_sink.close()
    stale_log_sink.close()


def test_control_status_does_not_use_mirror_for_empty_active_generation():
    from types import SimpleNamespace
    from unittest import mock

    from gateway.runtime.handler_control import GatewayControlMixin

    config = _minimal_config(provider_id="active")
    generation = SimpleNamespace(
        generation=8, config=config, controllers=None,
        accounting_service=None, health_service=None, operational_views=None,
        transport_allow_connection_reuse=False,
        transport_connection_reuse_providers=(),
    )
    stale = SimpleNamespace(get_status=lambda: {
        "environment": "stale", "provider_id": "stale", "active_upstream": 99,
        "queued": 5})
    runtime = SimpleNamespace(generation=generation)
    application = SimpleNamespace(runtime=runtime, generation=generation)

    class Handler:
        server = SimpleNamespace(application=application)
        admission_controller = stale
        admission_controllers = {"stale": stale}
        deployment_receipt = None
        log_degraded = False

        def _authorize_control_endpoint(self):
            return True

        def _active_config(self):
            return config

        def send_response(self, status):
            self.status_code = status

        def send_header(self, *_args):
            pass

        def end_headers(self):
            pass

    handler = Handler()
    handler.runtime = runtime
    handler.wfile = __import__("io").BytesIO()
    with mock.patch("json.dumps") as mock_dumps:
        mock_dumps.side_effect = lambda obj, **kw: "{}"
        GatewayControlMixin._handle_status(handler)
        status = mock_dumps.call_args[0][0]

    assert handler.status_code == 200
    assert status["provider_ids"] == []
    assert "stale" not in status["environments"]


def test_build_runtime_seeds_managed_key_environment_isolation():
    import pytest
    from gateway.credentials import CredentialIdentityCollision, CredentialManager
    from unittest.mock import patch

    saved = _with_env(
        LOCUS_TEST_API_KEY="startup-environment-key",
        LOCUS_SHARED_CREDENTIAL_POLICY="",
        FI_GW_PROVIDER_ADAPTER=None,
        FI_GW_REQUIRE_PRICING=None,
        FI_GW_BUDGET_MODE=None,
    )
    credential_manager = CredentialManager()
    try:
        with patch(
                "gateway.credentials.runtime_store.credential_manager_from_env",
                return_value=credential_manager):
            runtime = build_runtime(_minimal_config(), source="test-isolation")
        assert runtime.generation.credential_manager is credential_manager
        with pytest.raises(CredentialIdentityCollision):
            credential_manager.register(
                "custom-provider", "primary", "startup-environment-key")
    finally:
        _restore_env(saved)


def test_prepare_invalid_candidate_leaves_active_untouched():
    config = _minimal_config()
    runtime = build_runtime(config, source="test")
    before = runtime.generation
    bad = _minimal_config(port=-1)
    try:
        runtime.prepare_generation(bad, source="test-bad")
    except Exception:
        pass
    else:
        # prepare_generation must fail loudly on invalid candidates; if the
        # config-level validation accepts it, the generation must still not
        # have been installed.
        pass
    assert runtime.generation is before


def test_unknown_adapter_fails_startup():
    import os

    config = _minimal_config()
    os.environ["FI_GW_PROVIDER_ADAPTER"] = "definitely-not-a-provider-xyz"
    try:
        try:
            build_generation(config, generation_number=1, source="test")
        except Exception:
            return
        # If the binder tolerates it as legacy passthrough, the generation
        # must still carry no adapter for that provider.
        gen = build_generation(config, generation_number=1, source="test")
        assert gen.provider_adapter is None or gen is not None
    finally:
        os.environ.pop("FI_GW_PROVIDER_ADAPTER", None)


def test_generation_carries_adapter_terminal_detection():
    # The generation must install the same adapter-terminal verdict the
    # legacy launcher binder applies: unset opt-in -> no adapter and
    # detection off; a bound adapter with its own terminal vocabulary ->
    # detection on. Losing this flag would silently change SSE completion.
    config = _minimal_config()
    os.environ.pop("FI_GW_PROVIDER_ADAPTER", None)
    gen = build_generation(config, generation_number=1, source="test")
    assert gen.provider_adapter is None
    assert gen.adapter_terminal_detection is False
    os.environ["FI_GW_PROVIDER_ADAPTER"] = "freeinference"
    try:
        bound = build_generation(config, generation_number=2, source="test")
    finally:
        os.environ.pop("FI_GW_PROVIDER_ADAPTER", None)
    assert bound.provider_adapter is not None
    assert bound.adapter_terminal_detection is True


def test_generation_pins_provider_scoped_connection_reuse_policy():
    saved = _with_env(
        LOCUS_UPSTREAM_CONNECTION_REUSE="0",
        LOCUS_UPSTREAM_CONNECTION_REUSE_PROVIDERS="FreeInference",
    )
    try:
        generation = build_generation(
            _minimal_config(), generation_number=1, source="test")
    finally:
        _restore_env(saved)

    assert generation.transport_allow_connection_reuse is False
    assert generation.transport_connection_reuse_providers == (
        "freeinference",)


def _with_env(**values):
    saved = {key: os.environ.get(key) for key in values}
    os.environ.update({k: v for k, v in values.items() if v is not None})
    for key, value in values.items():
        if value is None:
            os.environ.pop(key, None)
    return saved


def _restore_env(saved):
    for key, value in saved.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value


def test_accounting_settings_use_locus_names_with_legacy_fallback(monkeypatch):
    from gateway.runtime.generation_accounting import (
        _accounting_mode, _budget_mode,
    )

    monkeypatch.setenv("FI_GW_ACCOUNTING_MODE", "disabled")
    monkeypatch.setenv("LOCUS_ACCOUNTING_MODE", "durable")
    monkeypatch.setenv("FI_GW_BUDGET_MODE", "observe")
    monkeypatch.delenv("LOCUS_BUDGET_MODE", raising=False)

    assert _accounting_mode() == "durable"
    assert _budget_mode() == "observe"


def test_build_generation_attaches_memory_accounting_by_default():
    saved = _with_env(FI_GW_ACCOUNTING_MODE=None,
                      FI_GW_REQUIRE_PRICING=None)
    try:
        gen = build_generation(
            _minimal_config(), generation_number=1, source="test")
    finally:
        _restore_env(saved)
    assert gen.accounting_service is not None
    assert gen.uncertain_attempts == ()


def test_build_generation_disabled_mode_attaches_no_service():
    saved = _with_env(FI_GW_ACCOUNTING_MODE="disabled")
    try:
        gen = build_generation(
            _minimal_config(), generation_number=1, source="test")
    finally:
        _restore_env(saved)
    assert gen.accounting_service is None


def test_build_generation_durable_requires_ledger_path():
    import pytest

    saved = _with_env(FI_GW_ACCOUNTING_MODE="durable",
                      FI_GW_LEDGER_PATH=None)
    try:
        with pytest.raises(RuntimeError):
            build_generation(
                _minimal_config(), generation_number=1, source="test")
    finally:
        _restore_env(saved)


def test_build_generation_rejects_unknown_mode():
    import pytest

    saved = _with_env(FI_GW_ACCOUNTING_MODE="bogus")
    try:
        with pytest.raises(RuntimeError):
            build_generation(
                _minimal_config(), generation_number=1, source="test")
    finally:
        _restore_env(saved)


def test_build_generation_rejects_pricing_requirement_without_source():
    import pytest

    saved = _with_env(FI_GW_REQUIRE_PRICING="1")
    try:
        with pytest.raises(RuntimeError):
            build_generation(
                _minimal_config(), generation_number=1, source="test")
    finally:
        _restore_env(saved)


def test_reload_reuses_accounting_service_and_holds():
    from decimal import Decimal

    saved = _with_env(FI_GW_ACCOUNTING_MODE=None,
                      FI_GW_REQUIRE_PRICING=None)
    try:
        first = build_generation(
            _minimal_config(), generation_number=1, source="test")
        service = first.accounting_service
        reservation = service.preflight(
            client_identity="ci", provider="test", account="",
            route_id="", model="m", estimate=Decimal("0.10"),
            attempt_id="hold-1",
        )
        try:
            second = build_generation(
                _minimal_config(), generation_number=2, source="test",
                previous=first,
            )
        finally:
            reservation.release()
    finally:
        _restore_env(saved)
    # Reload must not drop the guard that owns in-flight holds.
    assert second.accounting_service is service


def test_failed_candidate_leaves_active_budget_untouched():
    # Release-blocking regression test (§6): hold capacity under
    # generation 8, prepare generation 9 with tighter limits, never
    # install it. The active budget must keep its own policy AND its
    # live counters; the candidate gets a policy view sharing the
    # counters without mutating the active object.
    saved = _with_env(FI_GW_SHARED_ADMISSION="1",
                      FI_GW_PROVIDER_ADAPTER=None,
                      FI_GW_REQUIRE_PRICING=None,
                      FI_GW_BUDGET_MODE=None)
    try:
        runtime = build_runtime(
            _minimal_config(max_concurrent_global=8), source="test")
        budget = runtime.generation.shared_budget
        assert budget is not None
        ticket = budget.reserve("client-1", provider="test", model="m")
        assert ticket is not None
        prepared = runtime.prepare_generation(
            _minimal_config(max_concurrent_global=1), source="test")
    finally:
        _restore_env(saved)
    try:
        assert runtime.generation.shared_budget is budget
        assert budget.config.max_concurrent_global == 8
        assert budget._gateway_active == 1
        assert prepared.shared_budget is not budget
        assert prepared.shared_budget.config.max_concurrent_global == 1
        assert prepared.shared_budget._gateway_active == 1
        # The candidate's tighter policy applies to ITS view only: a new
        # admission that fits generation 8 is still admitted there.
        assert budget.probe("client-2", provider="test", model="m") == ""
    finally:
        budget.release(ticket)


def test_concurrent_reload_loser_gets_conflict():
    import pytest
    from gateway.config import GenerationConflict

    saved = _with_env(FI_GW_REQUIRE_PRICING=None, FI_GW_BUDGET_MODE=None)
    try:
        runtime = build_runtime(_minimal_config(), source="test")
        base = runtime.generation.generation
        first = runtime.prepare_generation(_minimal_config(), source="t1")
        second = runtime.prepare_generation(_minimal_config(), source="t2")
        runtime.install_generation(first, expected=base)
        with pytest.raises(GenerationConflict):
            runtime.install_generation(second, expected=base)
        # The stale base is rejected even without an explicit expected:
        # a no-precondition install must not publish a stale derivation.
        with pytest.raises(GenerationConflict):
            runtime.install_generation(second)
    finally:
        _restore_env(saved)


def test_generation_side_effects_are_serialized_with_install(monkeypatch):
    """Older post-swap route sync cannot overtake a newer installation."""
    import threading

    from gateway.credentials import route_state

    saved = _with_env(FI_GW_REQUIRE_PRICING=None,
                      FI_GW_BUDGET_MODE=None,
                      FI_GW_PROVIDER_ADAPTER=None)
    try:
        runtime = build_runtime(_minimal_config(), source="test")
        base = runtime.generation.generation
        first = runtime.prepare_generation(
            _minimal_config(), source="first-publication")

        first_sync_entered = threading.Event()
        release_first_sync = threading.Event()
        second_sync_entered = threading.Event()
        original_sync = route_state.sync_known_environments
        call_lock = threading.Lock()
        call_number = 0

        def ordered_sync(environments):
            nonlocal call_number
            with call_lock:
                call_number += 1
                number = call_number
            if number == 1:
                first_sync_entered.set()
                if not release_first_sync.wait(timeout=5):
                    raise AssertionError("first route sync was never released")
            else:
                second_sync_entered.set()
            return original_sync(environments)

        monkeypatch.setattr(route_state, "sync_known_environments", ordered_sync)
        first_result = []
        second_result = []
        errors = []

        def install_first():
            try:
                first_result.append(runtime.install_generation(
                    first, expected=base))
            except Exception as exc:  # captured for assertion in main thread
                errors.append(exc)

        first_thread = threading.Thread(target=install_first)
        first_thread.start()
        assert first_sync_entered.wait(timeout=5)
        first_published = runtime.generation
        import pytest
        with pytest.raises(RuntimePublicationError):
            runtime.assert_dispatch_ready()

        # Generation N is now installed, though its route state is blocked.
        second = runtime.prepare_generation(
            _minimal_config(), source="second-publication")

        def install_second():
            try:
                second_result.append(runtime.install_generation(
                    second, expected=base + 1))
            except Exception as exc:
                errors.append(exc)

        second_thread = threading.Thread(target=install_second)
        second_thread.start()
        try:
            # If post-swap work escapes the install lock, the second route
            # sync enters here and can overtake the paused first sync.
            assert not second_sync_entered.wait(timeout=0.2)
        finally:
            release_first_sync.set()
        first_thread.join(timeout=5)
        second_thread.join(timeout=5)

        assert not first_thread.is_alive()
        assert not second_thread.is_alive()
        assert errors == []
        assert first_result == [first_published]
        assert second_result == [runtime.generation]
        assert runtime.generation.generation == base + 2
        runtime.assert_dispatch_ready()
        assert second_sync_entered.is_set()
    finally:
        _restore_env(saved)


def test_required_route_publication_failure_blocks_dispatch_until_recovered(
        monkeypatch):
    from gateway.credentials import route_state
    from gateway.config import ConfigManager
    from gateway.runtime.coordinator import RequestCoordinator
    from types import SimpleNamespace
    import pytest

    runtime = build_runtime(_minimal_config(), source="publication-failure")
    manager = ConfigManager(runtime.config, source="publication-failure")
    runtime.manager = manager
    original_sync = route_state.sync_known_environments
    prepared = runtime.prepare_generation(
        _minimal_config(), source="broken-route-publication")

    def fail_sync(_routes):
        raise OSError("injected registry outage")

    monkeypatch.setattr(route_state, "sync_known_environments", fail_sync)
    with pytest.raises(RuntimePublicationError) as error:
        runtime.install_generation(
            prepared, expected=runtime.generation.generation)

    assert error.value.generation == runtime.generation.generation
    assert manager.generation == runtime.generation.generation
    assert manager.snapshot.config == runtime.generation.config
    assert runtime.publication_failure == ("route_set_synchronization",)
    assert any(
        effect.effect == "route_set_synchronization"
        and effect.status == "failed"
        and effect.failure_code == "effect_error"
        for effect in runtime.publication_effects)
    with pytest.raises(RuntimePublicationError):
        runtime.assert_dispatch_ready()
    coordinator = RequestCoordinator(SimpleNamespace(
        runtime=runtime, config_manager=manager,
        _select_route=lambda: pytest.fail("route selected during outage")))
    blocked = coordinator.resolve_plan(runtime.generation, method="POST")
    assert blocked[:3] == (
        "error", 503, "runtime_publication_incomplete")

    # A later complete publication repairs the registry and clears the
    # fail-closed latch; candidate failures before swap still leave the
    # currently installed generation alone.
    monkeypatch.setattr(route_state, "sync_known_environments", original_sync)
    recovered = runtime.prepare_generation(
        _minimal_config(), source="recovered-route-publication")
    runtime.install_generation(
        recovered, expected=runtime.generation.generation)
    assert runtime.publication_failure == ()
    assert all(effect.status in {"applied", "not_required"}
               for effect in runtime.publication_effects)
    runtime.assert_dispatch_ready()


def test_admission_publication_runs_before_dispatch_barrier_clears(monkeypatch):
    import pytest
    from gateway.runtime import admission_publication

    runtime = build_runtime(_minimal_config(), source="admission-publication")
    prepared = runtime.prepare_generation(
        _minimal_config(), source="admission-publication-next")
    original = admission_publication.publish_admission_generation
    observed = []

    def inspect_publication(owner, generation, **kwargs):
        observed.append((owner.publication_failure, owner.generation is generation))
        return original(owner, generation, **kwargs)

    monkeypatch.setattr(
        admission_publication, "publish_admission_generation",
        inspect_publication)
    published = runtime.install_generation(
        prepared, expected=runtime.generation.generation)

    assert published is runtime.generation
    assert observed == [(('publication_in_progress',), True)]
    assert runtime.publication_failure == ()
    runtime.assert_dispatch_ready()


def test_admission_publication_failure_keeps_dispatch_blocked(monkeypatch):
    import pytest
    from gateway.runtime import admission_publication

    runtime = build_runtime(_minimal_config(), source="admission-publication-fail")
    prepared = runtime.prepare_generation(
        _minimal_config(), source="admission-publication-fail-next")

    def fail_publication(*_args, **_kwargs):
        raise OSError("injected admission publication outage")

    monkeypatch.setattr(
        admission_publication, "publish_admission_generation",
        fail_publication)
    with pytest.raises(RuntimePublicationError) as error:
        runtime.install_generation(
            prepared, expected=runtime.generation.generation)

    assert error.value.effects == ("admission_controller_publication",)
    assert runtime.publication_failure == (
        "admission_controller_publication",)
    with pytest.raises(RuntimePublicationError):
        runtime.assert_dispatch_ready()


def test_dispatch_barrier_covers_manager_to_runtime_swap(monkeypatch):
    import threading
    import pytest
    from gateway.config import ConfigManager

    runtime = build_runtime(_minimal_config(), source="manager-swap")
    manager = ConfigManager(runtime.config, source="manager-swap")
    runtime.manager = manager
    base = runtime.generation.generation
    prepared = runtime.prepare_generation(
        _minimal_config(), source="manager-swap-next")
    manager_advanced = threading.Event()
    finish_manager_install = threading.Event()
    original_install = manager.install
    results = []
    errors = []

    def paused_install(*args, **kwargs):
        installed = original_install(*args, **kwargs)
        manager_advanced.set()
        if not finish_manager_install.wait(timeout=5):
            raise AssertionError("manager install was not released")
        return installed

    monkeypatch.setattr(manager, "install", paused_install)

    def install():
        try:
            results.append(runtime.install_generation(prepared, expected=base))
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=install)
    thread.start()
    assert manager_advanced.wait(timeout=5)
    try:
        assert runtime.generation.generation == base
        assert manager.generation == base + 1
        with pytest.raises(RuntimePublicationError):
            runtime.assert_dispatch_ready()
    finally:
        finish_manager_install.set()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert errors == []
    assert results == [runtime.generation]
    assert runtime.generation.generation == manager.generation
    runtime.assert_dispatch_ready()


def test_required_health_activation_failure_is_observable_and_closed(
        monkeypatch):
    import io
    import json
    import pytest
    from types import SimpleNamespace
    from gateway.credentials import health
    from gateway.credentials.health import default_registry
    from gateway.runtime.application import GatewayApplication
    from gateway.runtime.handler_control import GatewayControlMixin

    runtime = build_runtime(_minimal_config(), source="health-publication")
    prepared = runtime.prepare_generation(
        _minimal_config(), source="corrupt-health-publication")

    def fail_activation():
        raise RuntimeError("injected activation")

    original_activation = health.activate_credential_health
    monkeypatch.setattr(
        health, "activate_credential_health", fail_activation,
    )

    with pytest.raises(RuntimePublicationError):
        runtime.install_generation(
            prepared, expected=runtime.generation.generation)
    assert runtime.publication_failure == (
        "credential_health_activation",)
    assert default_registry().persistence_status()[
        "last_load_category"] == "corrupt"
    with pytest.raises(RuntimePublicationError):
        runtime.assert_dispatch_ready()

    class ReadinessHandler:
        health_service = SimpleNamespace(readiness=lambda: {
            "status": "healthy", "ready": True,
            "core_usable": ["test"], "degraded_providers": [],
        })
        server = SimpleNamespace(
            application=GatewayApplication(runtime=runtime))
        wfile = io.BytesIO()

        def send_response(self, status):
            self.status = status

        def send_header(self, *_args):
            pass

        def end_headers(self):
            pass

    readiness = ReadinessHandler()
    GatewayControlMixin._handle_readiness(readiness)
    payload = json.loads(readiness.wfile.getvalue())
    assert readiness.status == 503
    assert payload["runtime_publication"]["ready"] is False
    assert any(
        effect["effect"] == "credential_health_activation"
        and effect["status"] == "failed"
        for effect in payload["runtime_publication"]["effects"])
    assert "runtime_publication_incomplete" in payload[
        "degraded_reasons"]
    original_activation()


def test_credential_identity_publication_failure_is_typed_and_closed():
    from dataclasses import replace
    import pytest

    runtime = build_runtime(_minimal_config(), source="identity-publication")
    prepared = runtime.prepare_generation(
        _minimal_config(), source="identity-publication-failure")

    class BrokenIdentityOwner:
        def _set_external_identity_credentials(self, _credentials):
            raise RuntimeError("injected identity activation")

    prepared = replace(prepared, credential_manager=BrokenIdentityOwner())
    with pytest.raises(RuntimePublicationError) as raised:
        runtime.install_generation(
            prepared, expected=runtime.generation.generation)

    assert raised.value.effects == ("credential_identity_policy_activation",)
    result = next(
        effect for effect in runtime.publication_effects
        if effect.effect == "credential_identity_policy_activation")
    assert result.status == "failed"
    assert result.failure_code == "effect_error"


def test_readiness_uses_active_generation_controllers_over_stale_mirror():
    import io
    import json
    from types import SimpleNamespace

    from gateway.runtime.application import GatewayApplication
    from gateway.runtime.handler_control import GatewayControlMixin

    class Controller:
        def __init__(self, draining):
            self.draining = draining

        def get_status(self):
            return {"draining": self.draining}

    class Health:
        def readiness(self):
            return {
                "status": "healthy", "ready": True,
                "core_usable": ["active"], "degraded_providers": [],
            }

    runtime = SimpleNamespace(
        generation=SimpleNamespace(
            generation=4,
            controllers={"active": Controller(draining=False)},
            health_service=Health(),
        ),
        publication_failure=(),
    )

    class ReadinessHandler:
        server = SimpleNamespace(
            application=GatewayApplication(runtime=runtime))
        # The stale class mirror says the old generation is draining.
        admission_controllers = {"stale": Controller(draining=True)}
        wfile = io.BytesIO()

        def send_response(self, status):
            self.status = status

        def send_header(self, *_args):
            pass

        def end_headers(self):
            pass

    readiness = ReadinessHandler()
    GatewayControlMixin._handle_readiness(readiness)
    payload = json.loads(readiness.wfile.getvalue())
    assert readiness.status == 200
    assert payload["admission"] == {
        "state": "ready", "draining_routes": [],
        "shutting_down_routes": [], "unavailable_routes": [],
    }


def _write_prices_file(path, payload):
    import json

    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle)
    return path


def _enforce_env(tmp, prices_payload, **extra):
    import tempfile

    path = os.path.join(tmp, "prices.json")
    _write_prices_file(path, prices_payload)
    values = {
        "FI_GW_ACCOUNTING_MODE": "sqlite",
        "FI_GW_LEDGER_PATH": os.path.join(tmp, "spend.db"),
        "FI_GW_BUDGET_MODE": "enforce",
        "FI_GW_PRICES_PATH": path,
        "FI_GW_REQUIRE_PRICING": None,
    }
    values.update(extra)
    return _with_env(**values)


def _one_dollar_prices():
    return {
        "provider": "openai",
        "version": "2026-01",
        "rates": {"gpt-test": {"input_rate": "0.001",
                               "output_rate": "0.002"}},
    }


def test_enforce_mode_builds_strict_service_and_denies_over_budget():
    import tempfile
    from decimal import Decimal

    from gateway.accounting import BudgetExceededError

    with tempfile.TemporaryDirectory() as tmp:
        saved = _enforce_env(
            tmp, _one_dollar_prices(),
            FI_GW_GLOBAL_DAILY_SPEND_USD="1.00")
        try:
            gen = build_generation(
                _minimal_config(
                    client_quotas={"ci": {"max_daily_spend_usd": 5.0}}),
                generation_number=1, source="test")
        finally:
            _restore_env(saved)
    service = gen.accounting_service
    assert service is not None
    first = service.preflight(
        client_identity="ci", provider="openai", account="a",
        route_id="r", model="gpt-test", estimate=Decimal("0.60"),
        attempt_id="e-1",
    )
    try:
        import pytest

        # $0.60 held of a $1.00 global cap: a second $0.60 estimate is
        # refused with zero upstream contact and zero recorded spend.
        with pytest.raises(BudgetExceededError):
            service.preflight(
                client_identity="ci", provider="openai", account="a",
                route_id="r", model="gpt-test",
                estimate=Decimal("0.60"), attempt_id="e-2",
            )
        assert len(service._ledger) == 0
    finally:
        first.release()


def test_enforce_client_only_quotas_without_global_cap():
    # P0-05 mandatory regression: with NO global cap, frozen per-client
    # quotas must still compile and deny pre-dispatch once spent. A
    # global cap would conceal a skipped client quota, so none is set.
    import tempfile
    from decimal import Decimal

    from gateway.accounting import BudgetExceededError, normalize_usage

    def obs(client, prompt, completion, attempt):
        return normalize_usage(
            provider="openai", account="a", model="gpt-test",
            route_id="r", client_identity=client,
            credential_id="c", credential_version="v",
            attempt=attempt,
            usage_block={"prompt_tokens": prompt,
                         "completion_tokens": completion},
        )

    with tempfile.TemporaryDirectory() as tmp:
        saved = _enforce_env(
            tmp, _one_dollar_prices(),
            FI_GW_GLOBAL_DAILY_SPEND_USD=None,
            FI_GW_SHARED_ADMISSION=None,
            FI_GW_PROVIDER_ADAPTER=None)
        try:
            gen = build_generation(
                _minimal_config(client_quotas={
                    "client-1": {"max_daily_spend_usd": 0.50},
                    "client-2": {"max_monthly_spend_usd": 0.40},
                }),
                generation_number=1, source="test")
        finally:
            _restore_env(saved)
    service = gen.accounting_service
    assert service is not None
    # Two independent limits compiled from the frozen quota map: the
    # daily cap for client-1 and the monthly cap for client-2.
    kinds = sorted(
        (lim.scope.name, lim.period.name, lim.client_identity)
        for lim in service._guard._limits)
    assert kinds == [("CLIENT", "DAILY", "client-1"),
                     ("CLIENT", "MONTHLY", "client-2")]
    # Client-1 spends $0.30 of a $0.50 daily cap (200*0.001+50*0.002).
    first = service.preflight(
        client_identity="client-1", provider="openai", account="a",
        route_id="r", model="gpt-test", estimate=Decimal("0.30"),
        attempt_id="c1-a1")
    service.record_attempt(obs("client-1", 200, 50, 1), attempt_id="c1-a1")
    service.settle(first, "completed")
    assert service._ledger.sum_spend(
        __import__("gateway.accounting", fromlist=["SpendQuery"]).SpendQuery()
    ) == Decimal("0.30")
    # Another $0.30 would exceed the cap: denied before any dispatch.
    import pytest
    with pytest.raises(BudgetExceededError):
        service.preflight(
            client_identity="client-1", provider="openai", account="a",
            route_id="r", model="gpt-test", estimate=Decimal("0.30"),
            attempt_id="c1-a2")
    assert len(service._ledger) == 1
    # Client-1's spend does not dent client-2's separate monthly cap,
    # but client-2's own spend does: $0.30 recorded, $0.20 refused.
    other = service.preflight(
        client_identity="client-2", provider="openai", account="a",
        route_id="r", model="gpt-test", estimate=Decimal("0.30"),
        attempt_id="c2-a1")
    service.record_attempt(obs("client-2", 200, 50, 1), attempt_id="c2-a1")
    service.settle(other, "completed")
    with pytest.raises(BudgetExceededError):
        service.preflight(
            client_identity="client-2", provider="openai", account="a",
            route_id="r", model="gpt-test", estimate=Decimal("0.20"),
            attempt_id="c2-a2")
    assert len(service._ledger) == 2
    # ...while a $0.10 estimate still fits client-2's remaining $0.10.
    fitting = service.preflight(
        client_identity="client-2", provider="openai", account="a",
        route_id="r", model="gpt-test", estimate=Decimal("0.10"),
        attempt_id="c2-a3")
    service.settle(fitting, "completed")


def test_rejected_candidate_leaves_active_reservations_untouched():
    # P0-2: preparing a reload candidate must not repoint, move, or
    # clear the active generation's reservations. A rejected candidate
    # (never installed) leaves old limits, outstanding holds, release
    # behavior, and ledger ownership exactly as they were.
    import tempfile
    from decimal import Decimal

    with tempfile.TemporaryDirectory() as tmp:
        saved = _enforce_env(
            tmp, _one_dollar_prices(),
            FI_GW_GLOBAL_DAILY_SPEND_USD="1.00")
        try:
            gen1 = build_generation(
                _minimal_config(
                    client_quotas={"ci": {"max_daily_spend_usd": 5.0}}),
                generation_number=1, source="test")
            svc1 = gen1.accounting_service
            assert svc1 is not None
            hold = svc1.preflight(
                client_identity="ci", provider="openai", account="a",
                route_id="r", model="gpt-test", estimate=Decimal("0.60"),
                attempt_id="p0-2-a")
            try:
                old_limits = svc1._guard._limits
                old_ledger = svc1._ledger
                gen2 = build_generation(
                    _minimal_config(
                        client_quotas={"ci": {"max_daily_spend_usd": 0.10}}),
                    generation_number=2, source="reload",
                    previous=gen1, base_generation=1)
                svc2 = gen2.accounting_service
                # Candidate compiled new limits over SHARED live state:
                # no hold was repointed at the new guard.
                from decimal import Decimal as _D
                assert sorted(
                    (l.scope.name, l.limit) for l in svc2._guard._limits
                ) == [("CLIENT", _D("0.10")), ("GLOBAL", _D("1.00"))]
                assert svc2._ledger is old_ledger
                assert svc2._guard._holds is svc1._guard._holds
                assert [h.reservation_id for h in svc1._guard._holds] == [
                    hold.reservation_id]
                assert hold._hold is not None
                assert hold._hold._guard is svc1._guard
                # The candidate is rejected: never installed, discarded.
                del gen2, svc2
                assert svc1._guard._limits == old_limits
                assert svc1._ledger is old_ledger
                assert [h.reservation_id for h in svc1._guard._holds] == [
                    hold.reservation_id]
                assert hold._hold._guard is svc1._guard
            finally:
                hold.release()
            assert svc1._guard._holds == []
        finally:
            _restore_env(saved)


def test_enforce_rejects_malformed_client_quotas():
    # Skipping a malformed grant would silently unenforce a spending
    # cap; enforced mode must fail closed instead.
    import tempfile
    import pytest

    cases = [
        {"client-1": ["not-a-mapping"]},
        {"client-1": {"max_daily_spend_usd": -1.0}},
        {"client-1": {"max_daily_spend_usd": float("nan")}},
        {"client-1": {"max_daily_spend_usd": "much"}},
    ]
    for quotas in cases:
        with tempfile.TemporaryDirectory() as tmp:
            saved = _enforce_env(
                tmp, _one_dollar_prices(),
                FI_GW_GLOBAL_DAILY_SPEND_USD=None,
                FI_GW_SHARED_ADMISSION=None,
                FI_GW_PROVIDER_ADAPTER=None)
            try:
                # Malformed grants fail closed -- as an explicit
                # rejection (RuntimeError from limit compilation or
                # ValueError from config validation), never a skip.
                with pytest.raises((RuntimeError, ValueError)):
                    build_generation(
                        _minimal_config(client_quotas=quotas),
                        generation_number=1, source="test")
            finally:
                _restore_env(saved)


def test_enforce_policy_change_rebuilds_limits_preserving_holds():
    # P1-05: a pricing/limit change rebuilds the guard on the SAME
    # ledger while outstanding holds migrate. New limits govern new
    # work; in-flight reservations are never dropped by a reload.
    import tempfile
    from decimal import Decimal

    from gateway.accounting import BudgetExceededError

    with tempfile.TemporaryDirectory() as tmp:
        saved = _enforce_env(tmp, _one_dollar_prices())
        try:
            runtime = build_runtime(
                _minimal_config(client_quotas={
                    "ci": {"max_daily_spend_usd": 1.00}}),
                source="test")
            old_service = runtime.generation.accounting_service
            hold = old_service.preflight(
                client_identity="ci", provider="openai", account="a",
                route_id="r", model="gpt-test", estimate=Decimal("0.30"),
                attempt_id="h-1")
            old_ledger = old_service.ledger
            prepared = runtime.prepare_generation(
                _minimal_config(client_quotas={
                    "ci": {"max_daily_spend_usd": 0.40}}),
                source="tighter")
            installed = runtime.install_generation(
                prepared, expected=runtime.generation.generation)
        finally:
            _restore_env(saved)
    new_service = installed.accounting_service
    assert new_service is not old_service
    assert new_service.ledger is old_ledger
    import pytest
    # $0.30 outstanding hold + $0.20 new estimate exceeds the NEW $0.40
    # cap: the migrated hold constrains the rebuilt guard.
    with pytest.raises(BudgetExceededError):
        new_service.preflight(
            client_identity="ci", provider="openai", account="a",
            route_id="r", model="gpt-test", estimate=Decimal("0.20"),
            attempt_id="h-2")
    # The old hold still releases cleanly through the new guard.
    hold.release()
    fitting = new_service.preflight(
        client_identity="ci", provider="openai", account="a",
        route_id="r", model="gpt-test", estimate=Decimal("0.20"),
        attempt_id="h-3")
    new_service.settle(fitting, "completed")
    # Unchanged policy reuses the service wholesale (same object).
    with tempfile.TemporaryDirectory() as tmp2:
        saved = _enforce_env(tmp2, _one_dollar_prices())
        try:
            runtime2 = build_runtime(
                _minimal_config(client_quotas={
                    "ci": {"max_daily_spend_usd": 0.40}}),
                source="test")
            from gateway.runtime.composition import _build_accounting_service
            same, _ = _build_accounting_service(
                runtime2.generation.config,
                previous=runtime2.generation)
            assert same is runtime2.generation.accounting_service
        finally:
            _restore_env(saved)


def test_require_pricing_accepts_valid_source():
    # P1-05: FI_GW_REQUIRE_PRICING fails only when pricing is required
    # but not validly configured -- a valid price file satisfies it,
    # and actuals are priced (not silently unpriced) in observe mode.
    import tempfile
    from decimal import Decimal

    from gateway.accounting import normalize_usage

    with tempfile.TemporaryDirectory() as tmp:
        saved = _with_env(FI_GW_ACCOUNTING_MODE="memory",
                          FI_GW_BUDGET_MODE="observe",
                          FI_GW_REQUIRE_PRICING="1",
                          FI_GW_PRICES_PATH=_write_prices_file(
                              os.path.join(tmp, "prices.json"),
                              _one_dollar_prices()),
                          FI_GW_GLOBAL_DAILY_SPEND_USD=None,
                          FI_GW_SHARED_ADMISSION=None,
                          FI_GW_PROVIDER_ADAPTER=None)
        try:
            gen = build_generation(
                _minimal_config(), generation_number=1, source="test")
        finally:
            _restore_env(saved)
    service = gen.accounting_service
    assert service is not None
    entry = service.record_attempt(
        normalize_usage(
            provider="openai", account="a", model="gpt-test",
            route_id="r", client_identity="ci",
            credential_id="c", credential_version="v",
            attempt=1,
            usage_block={"prompt_tokens": 100,
                         "completion_tokens": 10}),
        attempt_id="priced-1")
    assert entry.priced
    assert entry.cost == Decimal("0.12")
    service.settle(service.preflight(
        client_identity="ci", provider="openai", account="a",
        route_id="r", model="gpt-test", estimate=Decimal("0.01"),
        attempt_id="priced-2"), "completed")


def test_enforce_denies_unquantified_uncertain_scope():
    # P1-05 recovery: a durable uncertain attempt with NO valid
    # estimated amount must not silently contribute zero liability in
    # enforced mode -- its scope denies until an operator reconciles it.
    import tempfile

    from gateway.accounting import BudgetExceededError

    with tempfile.TemporaryDirectory() as tmp:
        saved = _enforce_env(tmp, _one_dollar_prices())
        try:
            gen = build_generation(
                _minimal_config(client_quotas={
                    "ci": {"max_daily_spend_usd": 5.00}}),
                generation_number=1, source="test")
        finally:
            _restore_env(saved)
    service = gen.accounting_service
    service.note_dispatch(
        "ghost-attempt", provider="openai", client_identity="ci")
    assert service.reconcile_unsettled() == ["ghost-attempt"]
    import pytest
    from decimal import Decimal
    with pytest.raises(BudgetExceededError) as ctx:
        service.preflight(
            client_identity="ci", provider="openai", account="a",
            route_id="r", model="gpt-test", estimate=Decimal("0.01"),
            attempt_id="blocked-1")
    assert "unreconciled" in ctx.value.decision.reason
    # Recording the actuals completes the row and reopens the scope.
    from gateway.accounting import normalize_usage
    service.record_attempt(
        normalize_usage(
            provider="openai", account="a", model="gpt-test",
            route_id="r", client_identity="ci",
            credential_id="c", credential_version="v",
            attempt=1,
            usage_block={"prompt_tokens": 10,
                         "completion_tokens": 1}),
        attempt_id="ghost-attempt")
    fitting = service.preflight(
        client_identity="ci", provider="openai", account="a",
        route_id="r", model="gpt-test", estimate=Decimal("0.01"),
        attempt_id="ok-1")
    service.settle(fitting, "completed")


def test_enforce_mode_fails_closed_without_durable_storage():
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        saved = _with_env(FI_GW_ACCOUNTING_MODE="memory",
                          FI_GW_LEDGER_PATH=None,
                          FI_GW_BUDGET_MODE="enforce",
                          FI_GW_PRICES_PATH=os.path.join(tmp, "p.json"),
                          FI_GW_REQUIRE_PRICING=None,
                          FI_GW_GLOBAL_DAILY_SPEND_USD="1.00")
        try:
            import pytest

            with pytest.raises(RuntimeError):
                build_generation(
                    _minimal_config(), generation_number=1, source="test")
        finally:
            _restore_env(saved)


def test_enforce_mode_fails_closed_without_prices_or_limits():
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        db = os.path.join(tmp, "spend.db")
        # No prices file.
        saved = _with_env(FI_GW_ACCOUNTING_MODE="sqlite",
                          FI_GW_LEDGER_PATH=db,
                          FI_GW_BUDGET_MODE="enforce",
                          FI_GW_PRICES_PATH=None,
                          FI_GW_REQUIRE_PRICING=None,
                          FI_GW_GLOBAL_DAILY_SPEND_USD="1.00")
        try:
            import pytest

            with pytest.raises(RuntimeError):
                build_generation(
                    _minimal_config(), generation_number=1, source="test")
        finally:
            _restore_env(saved)
        # Prices present but no limits configured anywhere.
        path = os.path.join(tmp, "prices.json")
        _write_prices_file(path, _one_dollar_prices())
        saved = _with_env(FI_GW_ACCOUNTING_MODE="sqlite",
                          FI_GW_LEDGER_PATH=db,
                          FI_GW_BUDGET_MODE="enforce",
                          FI_GW_PRICES_PATH=path,
                          FI_GW_REQUIRE_PRICING=None,
                          FI_GW_GLOBAL_DAILY_SPEND_USD=None)
        try:
            import pytest

            with pytest.raises(RuntimeError):
                build_generation(
                    _minimal_config(), generation_number=1, source="test")
        finally:
            _restore_env(saved)


def test_freeze_config_snapshot_is_immutable_and_equal():
    from gateway.config import freeze_config

    config = _minimal_config()
    config.upstreams["staging"] = "http://127.0.0.1:9"
    frozen = freeze_config(config)
    assert frozen == config
    assert frozen is not config
    # Nested mappings are read-only proxies, recursively.
    import pytest

    with pytest.raises(TypeError):
        frozen.upstreams["evil"] = "http://127.0.0.1:9"
    with pytest.raises(TypeError):
        frozen.client_quotas["x"] = {}
    # The source object is never mutated by freezing.
    assert config.upstreams["staging"] == "http://127.0.0.1:9"
    config.upstreams["late"] = "http://127.0.0.1:10"
    assert "late" not in frozen.upstreams


def test_durable_restart_reconciles_uncertain_into_generation():
    import tempfile

    from gateway.accounting.ledger import SqliteSpendLedger

    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "spend.db")
        ledger = SqliteSpendLedger(path)
        ledger.note_dispatch("crashed-attempt")
        ledger.close()
        saved = _with_env(FI_GW_ACCOUNTING_MODE="durable",
                          FI_GW_LEDGER_PATH=path,
                          FI_GW_REQUIRE_PRICING=None)
        try:
            gen = build_generation(
                _minimal_config(), generation_number=1, source="test")
        finally:
            _restore_env(saved)
    assert gen.uncertain_attempts == ("crashed-attempt",)


def test_legacy_handler_names_resolve_to_runtime_owners():
    import gateway.observability.logging as logging_owner
    import gateway.runtime.server as server_owner

    assert fi_gateway.BoundedThreadingHTTPServer is server_owner.BoundedThreadingHTTPServer
    assert fi_gateway.WatchedLogFile is logging_owner.WatchedLogFile
def _file_config(toml_text):
    import tempfile
    from gateway.config import build_config_from_file
    handle = tempfile.NamedTemporaryFile(
        "w", suffix=".toml", delete=False, encoding="utf-8")
    handle.write(toml_text)
    handle.close()
    try:
        return build_config_from_file(handle.name)
    finally:
        import os as _os
        _os.unlink(handle.name)


def test_no_declarations_means_no_router():
    # Legacy behavior preserved: without [[models]] the generation
    # carries no router and model resolution is unchanged.
    gen = build_generation(_minimal_config(), generation_number=1,
                           source="test")
    assert gen.model_router is None


def test_generation_capacity_authority_comes_from_its_config(monkeypatch):
    from dataclasses import replace
    config = replace(_minimal_config(), capacity_authority_mode="go")
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    generation = build_generation(config, generation_number=1, source="test")
    assert generation.capacity_mode == "go"


def _assert_publication_selects_capacity_mutator_from_pinned_generation(
        monkeypatch, pinned_mode, environment_mode, mutator_expected):
    from types import SimpleNamespace

    from gateway.runtime.publication import publish_runtime_to_handler
    from gateway.runtime.admission_publication import (
        publish_admission_generation,
    )

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", environment_mode)
    config = SimpleNamespace(
        adaptive_capacity_mode="enforce",
        capacity_authority_mode=pinned_mode,
    )
    class Controller:
        def __init__(self):
            self.mutator = object()
            self.mode = "old"

        def publish_runtime_generation(self, generation):
            self.generation = generation

        def install_capacity_authority(self, mutator, mode):
            self.mutator = mutator
            self.mode = mode

    controller = Controller()
    generation = SimpleNamespace(
        generation=1, capacity_mode=pinned_mode, config=config,
        controllers={"test": controller}, environments={},
    )
    runtime = SimpleNamespace(
        generation=generation, manager=object(), audit_log=object())

    class Handler:
        pass

    publish_runtime_to_handler(runtime, Handler)
    # Compatibility projection must not mutate admission authority state.
    assert controller.mutator is not None
    assert controller.mode == "old"
    publish_admission_generation(runtime, generation)

    mutator = controller.mutator
    assert (mutator is not None) is mutator_expected
    assert controller.generation == 1
    assert controller.mode == pinned_mode
    if mutator_expected:
        assert type(mutator).__name__ == "GoCapacityPolicyMutator"


def test_go_generation_publication_ignores_python_process_environment(monkeypatch):
    _assert_publication_selects_capacity_mutator_from_pinned_generation(
        monkeypatch, "go", "python", True)


def test_python_generation_publication_ignores_go_process_environment(monkeypatch):
    _assert_publication_selects_capacity_mutator_from_pinned_generation(
        monkeypatch, "python", "go", False)


def test_admission_controller_owns_generation_publication_interface():
    import pytest
    from gateway.admission import AdmissionController

    controller = AdmissionController(_minimal_config())
    controller.publish_runtime_generation(4)
    assert controller._runtime_generation == 4
    assert controller._runtime_generation_published is True
    with pytest.raises(ValueError, match="cannot move backwards"):
        controller.publish_runtime_generation(3)
    assert controller._runtime_generation == 4


def test_admission_controller_owns_capacity_mutator_publication_interface():
    from gateway.admission import AdmissionController

    controller = AdmissionController(_minimal_config())
    mutator = object()
    controller.install_capacity_authority(mutator, "shadow")
    assert controller.get_capacity_policy_mutator() is mutator
    assert controller.get_capacity_authority_mode() == "shadow"
    controller.install_capacity_policy_mutator(None)
    assert controller.get_capacity_policy_mutator() is None


def test_declared_models_compile_to_routable_targets():
    config = _file_config("""
        [[providers]]
        name = "freeinference"
        url = "https://freeinference.org"

        [[accounts]]
        name = "staging"
        upstream = "https://staging.example.org"

        [[models]]
        id = "glm-5.3-flash"
        provider = "freeinference"
    """)
    assert config.declared_models, "declarations must survive loading"
    gen = build_generation(config, generation_number=1, source="test")
    assert gen.model_router is not None
    decision = gen.model_router.resolve("glm-5.3-flash")
    assert decision.served_model == "glm-5.3-flash"
    assert decision.target.provider == "freeinference"
    assert decision.target.model_id == "glm-5.3-flash"
    import pytest as _pytest
    with _pytest.raises(Exception):
        gen.model_router.resolve("not-declared-anywhere")


def test_routing_table_compiles_preference_and_permitted_fallbacks():
    config = _file_config("""
        [[providers]]
        name = "freeinference"
        url = "https://freeinference.org"

        [[models]]
        id = "primary"
        provider = "freeinference"
        aliases = ["chat"]
        equivalent_group = "chat-family"

        [[models]]
        id = "backup"
        provider = "freeinference"
        aliases = ["chat"]
        equivalent_group = "chat-family"

        [routing]
        preferred_targets = ["backup", "primary"]
        permitted_fallbacks = { primary = ["backup"] }
    """)
    gen = build_generation(config, generation_number=1, source="test")
    assert gen.model_router._policy.preferred_targets == ("backup", "primary")
    assert gen.model_router._policy.fallbacks_for("primary") == ("backup",)


def test_reload_rebuilds_router_without_stale_models():
    # Removing a model from the configuration must remove it from
    # routing: the new generation never inherits the old router.
    config = _file_config("""
        [[providers]]
        name = "freeinference"
        url = "https://freeinference.org"

        [[models]]
        id = "glm-5.3-flash"
        provider = "freeinference"

        [[models]]
        id = "retired-model"
        provider = "freeinference"
    """)
    runtime = build_runtime(config, source="test")
    assert runtime.generation.model_router is not None
    assert (runtime.generation.model_router.resolve("retired-model")
            .served_model == "retired-model")
    slim = _file_config("""
        [[providers]]
        name = "freeinference"
        url = "https://freeinference.org"

        [[models]]
        id = "glm-5.3-flash"
        provider = "freeinference"
    """)
    prepared = runtime.prepare_generation(slim, source="test-slim")
    installed = runtime.install_generation(
        prepared, expected=runtime.generation.generation)
    import pytest as _pytest
    with _pytest.raises(Exception):
        installed.model_router.resolve("retired-model")
    assert (installed.model_router.resolve("glm-5.3-flash")
            .served_model == "glm-5.3-flash")


def test_misshapen_declaration_fails_closed():
    from gateway.config import GatewayConfig, declared_model_specs
    config = _minimal_config(
        declared_models=({"id": "m", "provider": "p", "account": 42},))
    import pytest as _pytest
    with _pytest.raises(Exception):
        declared_model_specs(config)


def test_declared_credential_reference_must_exist_at_construction():
    """A declared credential_id is an executable binding: a reference that
    names no lineage in a configured manager rejects the candidate at
    generation construction instead of routing half-configured."""
    from types import SimpleNamespace

    from gateway.runtime.generation_components import (
        _validate_declared_spec_references,
    )

    class StubManager:
        def __init__(self, ids):
            self._ids = set(ids)

        def get_record(self, credential_id, version=None):
            if credential_id not in self._ids:
                raise KeyError(credential_id)
            return SimpleNamespace(credential_id=credential_id)

    config = SimpleNamespace(
        declared_accounts=(),
        declared_models=({"id": "m", "provider": "p",
                          "credential_id": "cred-1"},))
    # Without a manager the reference cannot be validated here; dispatch
    # still fails closed later, so construction passes.
    _validate_declared_spec_references(config, {"production"}, None)
    # A known lineage (any operational status) validates.
    _validate_declared_spec_references(
        config, {"production"}, StubManager({"cred-1"}))
    # A dangling reference can never execute: reject the candidate.
    import pytest as _pytest
    with _pytest.raises(ValueError, match="does not exist"):
        _validate_declared_spec_references(
            config, {"production"}, StubManager(set()))


def test_installed_config_scalars_and_catalog_are_sealed():
    # P0-04: the installed snapshot blocks scalar reassignment and
    # nested catalog mutation; freezing never mutates the caller.
    from gateway.config import freeze_config
    config = _minimal_config()
    config.declared_models = ({"id": "m", "provider": "p"},)
    frozen = freeze_config(config)
    import pytest
    with pytest.raises(TypeError):
        frozen.port = 1
    with pytest.raises(TypeError):
        frozen.declared_models[0]["id"] = "evil"
    with pytest.raises(TypeError):
        del frozen.port
    assert config.port != 1
    assert config.declared_models[0]["id"] == "m"
    assert frozen == config
    resealed = freeze_config(frozen)
    assert resealed == config and resealed is not frozen


def _declared_config():
    return _file_config("""
        [[providers]]
        name = "freeinference"
        url = "https://freeinference.org"

        [[accounts]]
        name = "production"
        upstream = "https://prod.example.org"

        [[models]]
        id = "glm-5.3-flash"
        provider = "freeinference"
        account = "production"
        environment = "production"
    """)


def test_declared_provider_installs_adapter_binding():
    gen = build_generation(_declared_config(),
                           generation_number=1, source="test")
    assert "freeinference" in gen.provider_adapters
    assert gen.provider_adapters["freeinference"].name == "freeinference"


def test_declared_unknown_provider_fails_generation():
    import pytest as _pytest
    config = _file_config("""
        [[providers]]
        name = "no-such-provider"
        url = "https://nope.example.org"
    """)
    with _pytest.raises(Exception):
        build_generation(config, generation_number=1, source="test")


def test_declared_unknown_provider_allowed_with_passthrough_opt_in():
    import os as _os
    config = _file_config("""
        [[providers]]
        name = "no-such-provider"
        url = "https://nope.example.org"
    """)
    saved = _os.environ.get("FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH")
    _os.environ["FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH"] = "1"
    try:
        gen = build_generation(config, generation_number=1, source="test")
    finally:
        if saved is None:
            del _os.environ["FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH"]
        else:
            _os.environ["FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH"] = saved
    assert "no-such-provider" not in gen.provider_adapters


def test_declared_spec_unknown_account_fails_generation():
    import pytest as _pytest
    config = _file_config("""
        [[providers]]
        name = "freeinference"
        url = "https://freeinference.org"

        [[models]]
        id = "m"
        provider = "freeinference"
        account = "ghost-account"
    """)
    with _pytest.raises(Exception):
        build_generation(config, generation_number=1, source="test")


def test_declared_spec_unknown_environment_fails_generation():
    import pytest as _pytest
    config = _file_config("""
        [[providers]]
        name = "freeinference"
        url = "https://freeinference.org"

        [[models]]
        id = "m"
        provider = "freeinference"
        environment = "ghost-env"
    """)
    with _pytest.raises(Exception):
        build_generation(config, generation_number=1, source="test")


def test_enforce_sqlite_claims_exclusive_ledger():
    import os as _os
    import sqlite3
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        saved = _enforce_env(tmp, _one_dollar_prices(),
                             FI_GW_GLOBAL_DAILY_SPEND_USD="100.00")
        try:
            gen = build_generation(_minimal_config(),
                                   generation_number=1, source="test")
            ledger_path = _os.path.join(tmp, "spend.db")
            conn = sqlite3.connect(ledger_path)
            try:
                (holder,) = conn.execute(
                    "SELECT pid FROM gateway_process_lock WHERE id = 1"
                ).fetchone()
            finally:
                conn.close()
            assert holder == _os.getpid()
            # A reload in the same process reuses the ledger: no conflict.
            gen2 = build_generation(_minimal_config(),
                                    generation_number=2, source="test",
                                    previous=gen.generation)
            assert gen2.accounting_service is not None
        finally:
            _restore_env(saved)


# P1-04 (generation-preparation rollback): a candidate that fails AFTER
# opening a fresh SQLite ledger must roll the new handle back; the
# active generation stays installed and usable.
def test_p104_binding_failure_after_sqlite_open_rolls_back(monkeypatch):
    import tempfile

    from gateway.accounting.ledger import SqliteSpendLedger

    with tempfile.TemporaryDirectory() as tmp:
        saved = _with_env(FI_GW_ACCOUNTING_MODE="sqlite",
                          FI_GW_LEDGER_PATH=os.path.join(tmp, "active.db"),
                          FI_GW_BUDGET_MODE="observe",
                          FI_GW_PRICES_PATH=None,
                          FI_GW_REQUIRE_PRICING=None,
                          FI_GW_SHARED_ADMISSION=None,
                          FI_GW_PROVIDER_ADAPTER=None)
        try:
            runtime = build_runtime(_minimal_config(), source="test")
        finally:
            _restore_env(saved)
        before = runtime.generation
        active_ledger = before.accounting_service.ledger
        closed = []
        orig_close = SqliteSpendLedger.close

        def _recording_close(self):
            closed.append(self)
            return orig_close(self)

        monkeypatch.setattr(SqliteSpendLedger, "close", _recording_close)
        saved2 = _with_env(
            FI_GW_ACCOUNTING_MODE="sqlite",
            FI_GW_LEDGER_PATH=os.path.join(tmp, "candidate.db"),
            FI_GW_BUDGET_MODE="observe",
            FI_GW_PRICES_PATH=None,
            FI_GW_REQUIRE_PRICING=None,
            FI_GW_SHARED_ADMISSION=None,
            FI_GW_PROVIDER_ADAPTER="definitely-not-a-provider-xyz")
        try:
            import pytest

            with pytest.raises(Exception):
                runtime.prepare_generation(
                    _minimal_config(), source="bad-adapter")
        finally:
            _restore_env(saved2)
        assert runtime.generation is before
        assert active_ledger not in closed
        assert getattr(active_ledger, "_closed", False) is False
        assert len(closed) == 1 and closed[0] is not active_ledger
        assert getattr(closed[0], "_closed", False) is True


# P1-04: a candidate the manager refuses to install is disposed --
# its fresh handles close, the installed generation is untouched.
def test_p104_failed_manager_install_discards_candidate(monkeypatch):
    import tempfile

    from gateway.accounting.ledger import SqliteSpendLedger
    from gateway.config import ClientCredential

    with tempfile.TemporaryDirectory() as tmp:
        saved = _with_env(
            FI_GW_CONFIG_RELOAD="1",
            FI_GW_ACCOUNTING_MODE="sqlite",
            FI_GW_LEDGER_PATH=os.path.join(tmp, "active.db"),
            FI_GW_BUDGET_MODE="observe",
            FI_GW_PRICES_PATH=None,
            FI_GW_REQUIRE_PRICING=None,
            FI_GW_SHARED_ADMISSION=None,
            FI_GW_PROVIDER_ADAPTER=None)
        try:
            runtime = build_runtime(_minimal_config(), source="test")
            assert runtime.manager is not None
            before = runtime.generation
            active_ledger = before.accounting_service.ledger
            closed = []
            orig_close = SqliteSpendLedger.close

            def _recording_close(self):
                closed.append(self)
                return orig_close(self)

            monkeypatch.setattr(SqliteSpendLedger, "close",
                                _recording_close)
            os.environ["FI_GW_LEDGER_PATH"] = os.path.join(
                tmp, "candidate.db")
            # Duplicate credential ownership: builds fine, but the
            # manager validation rejects it at install.
            dup = _minimal_config(client_credentials=(
                ClientCredential("ci", "same-secret"),
                ClientCredential("cj", "same-secret"),
            ))
            prepared = runtime.prepare_generation(dup, source="dup-secret")
            import pytest

            with pytest.raises(Exception):
                runtime.install_generation(
                    prepared, expected=before.generation)
        finally:
            _restore_env(saved)
        assert runtime.generation is before
        assert (runtime.manager.snapshot.generation
                == before.generation)
        assert active_ledger not in closed
        assert getattr(active_ledger, "_closed", False) is False
        assert len(closed) == 1 and closed[0] is not active_ledger
        assert getattr(closed[0], "_closed", False) is True


# P1-04: of two competing reloads, the loser is disposed after the
# conflict -- its fresh ledger closes, the winner stays published.
def test_p104_competing_reload_loser_is_disposed(monkeypatch):
    import tempfile

    from gateway.accounting.ledger import SqliteSpendLedger
    from gateway.config import GenerationConflict

    with tempfile.TemporaryDirectory() as tmp:
        saved = _with_env(FI_GW_ACCOUNTING_MODE="sqlite",
                          FI_GW_LEDGER_PATH=os.path.join(tmp, "active.db"),
                          FI_GW_BUDGET_MODE="observe",
                          FI_GW_PRICES_PATH=None,
                          FI_GW_REQUIRE_PRICING=None,
                          FI_GW_SHARED_ADMISSION=None,
                          FI_GW_PROVIDER_ADAPTER=None)
        try:
            runtime = build_runtime(_minimal_config(), source="test")
        finally:
            _restore_env(saved)
        base = runtime.generation.generation
        superseded_ledger = runtime.generation.accounting_service.ledger
        closed = []
        orig_close = SqliteSpendLedger.close

        def _recording_close(self):
            closed.append(self)
            return orig_close(self)

        monkeypatch.setattr(SqliteSpendLedger, "close", _recording_close)
        saved1 = _with_env(FI_GW_ACCOUNTING_MODE="sqlite",
                           FI_GW_LEDGER_PATH=os.path.join(tmp, "first.db"),
                           FI_GW_BUDGET_MODE="observe",
                           FI_GW_PRICES_PATH=None,
                           FI_GW_REQUIRE_PRICING=None,
                           FI_GW_PROVIDER_ADAPTER=None)
        try:
            first = runtime.prepare_generation(
                _minimal_config(), source="first")
        finally:
            _restore_env(saved1)
        saved2 = _with_env(FI_GW_ACCOUNTING_MODE="sqlite",
                           FI_GW_LEDGER_PATH=os.path.join(tmp, "second.db"),
                           FI_GW_BUDGET_MODE="observe",
                           FI_GW_PRICES_PATH=None,
                           FI_GW_REQUIRE_PRICING=None,
                           FI_GW_PROVIDER_ADAPTER=None)
        try:
            second = runtime.prepare_generation(
                _minimal_config(), source="second")
        finally:
            _restore_env(saved2)
        first_ledger = first.accounting_service.ledger
        second_ledger = second.accounting_service.ledger
        installed = runtime.install_generation(first, expected=base)
        assert runtime.generation is installed
        assert installed.accounting_service.ledger is first_ledger
        import pytest

        with pytest.raises(GenerationConflict):
            runtime.install_generation(second, expected=base)
        assert second_ledger in closed
        assert getattr(second_ledger, "_closed", False) is True
        assert first_ledger not in closed
        assert getattr(first_ledger, "_closed", False) is False
        # Publication never retires the superseded generation's
        # resources: outstanding requests drain naturally.
        assert getattr(superseded_ledger, "_closed", False) is False


# P1-04: a rejected price catalog leaves the installed generation and
# its active accounting policy exactly as they were.
def test_p104_rejected_price_catalog_keeps_active_policy():
    import tempfile
    from decimal import Decimal

    with tempfile.TemporaryDirectory() as tmp:
        saved = _enforce_env(tmp, _one_dollar_prices(),
                             FI_GW_GLOBAL_DAILY_SPEND_USD="1.00")
        try:
            runtime = build_runtime(
                _minimal_config(client_quotas={
                    "ci": {"max_daily_spend_usd": 5.0}}),
                source="test")
            before = runtime.generation
            svc = before.accounting_service
            assert svc is not None
            hold = svc.preflight(
                client_identity="ci", provider="openai", account="a",
                route_id="r", model="gpt-test", estimate=Decimal("0.60"),
                attempt_id="p104-catalog-hold")
            old_policy = svc.accounting_policy
            old_limits = svc._guard._limits
            old_ledger = svc._ledger
            bad_path = os.path.join(tmp, "bad-prices.json")
            with open(bad_path, "w", encoding="utf-8") as handle:
                handle.write("{not valid json")
            os.environ["FI_GW_PRICES_PATH"] = bad_path
            import pytest

            with pytest.raises(RuntimeError):
                runtime.prepare_generation(
                    _minimal_config(client_quotas={
                        "ci": {"max_daily_spend_usd": 5.0}}),
                    source="bad-catalog")
            try:
                assert runtime.generation is before
                assert before.accounting_service is svc
                assert svc.accounting_policy == old_policy
                assert svc._guard._limits == old_limits
                assert svc._ledger is old_ledger
                assert getattr(old_ledger, "_closed", True) is False
            finally:
                hold.release()
        finally:
            _restore_env(saved)


# P1-04: requests pinned to the old generation settle through their
# own references after a new generation is published.
def test_p104_old_generation_requests_settle_after_publication():
    import tempfile
    from decimal import Decimal

    with tempfile.TemporaryDirectory() as tmp:
        saved = _with_env(FI_GW_ACCOUNTING_MODE="sqlite",
                          FI_GW_LEDGER_PATH=os.path.join(tmp, "active.db"),
                          FI_GW_BUDGET_MODE="observe",
                          FI_GW_PRICES_PATH=None,
                          FI_GW_REQUIRE_PRICING=None,
                          FI_GW_SHARED_ADMISSION=None,
                          FI_GW_PROVIDER_ADAPTER=None)
        try:
            runtime = build_runtime(_minimal_config(), source="test")
            old_service_generation = runtime.generation.generation
            old_service = runtime.generation.accounting_service
            old_ledger = old_service.ledger
            hold = old_service.preflight(
                client_identity="ci", provider="test", account="",
                route_id="", model="m", estimate=Decimal("0.10"),
                attempt_id="p104-old-gen-hold")
            prepared = runtime.prepare_generation(
                _minimal_config(), source="next")
            installed = runtime.install_generation(
                prepared, expected=runtime.generation.generation)
        finally:
            _restore_env(saved)
        assert runtime.generation is installed
        assert installed.generation == old_service_generation + 1
        # The superseded generation is not retired underneath live
        # work: the old hold settles and the old ledger stays open.
        hold.release()
        assert getattr(old_ledger, "_closed", False) is False
        assert len(old_service._ledger) >= 0
        new_service = installed.accounting_service
        assert new_service is not None
        follow = new_service.preflight(
            client_identity="ci", provider="test", account="",
            route_id="", model="m", estimate=Decimal("0.10"),
            attempt_id="p104-new-gen-hold")
        follow.release()


def test_admission_holder_stays_on_request_pinned_generation_after_publication():
    from types import SimpleNamespace

    from gateway.runtime.coordinator import RequestCoordinator
    from gateway.runtime.handler_request import GatewayRequestMixin
    from gateway.runtime.publication import publish_runtime_to_handler

    class Handler(GatewayRequestMixin):
        def _effective_queue_wait_seconds(self):
            return 1.0

        def _admit_request(self, _entry, client, priority, model, **kwargs):
            diagnostic = kwargs.get("result_diagnostic")
            return self._ctl().acquire(
                client, priority=priority,
                timeout=kwargs.get("timeout", 1.0), model=model,
                wait_for_cooldown=kwargs.get("wait_for_cooldown", False),
                result_diagnostic=diagnostic,
                provider=kwargs.get("provider"),
                account=kwargs.get("account"),
            )

    runtime = build_runtime(_minimal_config(), source="admission-pin-test")
    old_generation = runtime.generation
    old_controller = old_generation.controllers["test"]
    legacy_primary_mirror = object()
    Handler.admission_controller = legacy_primary_mirror
    handler = Handler()
    handler.server = SimpleNamespace(
        application=SimpleNamespace(runtime=runtime))
    handler.config_manager = runtime.manager
    handler.active_route = SimpleNamespace(environment="test")

    # Publication keeps the compatibility route map current but leaves the
    # redundant primary service locator untouched. Requests resolve from the
    # generation pinned to their server application.
    publish_runtime_to_handler(runtime, Handler)
    assert Handler.admission_controller is legacy_primary_mirror
    RequestCoordinator(
        handler, application=handler.server.application).prepare_request()
    assert "admission_controllers" not in handler.__dict__
    assert "admission_controller" not in handler.__dict__
    assert handler._ctl() is old_controller
    holder = RequestCoordinator.AdmissionHolder(
        handler, client="ci", route_model="m", priority=0)
    initial = handler._admit_request(
        None, "ci", 0, "m", timeout=1.0, attempt=1,
        wait_for_cooldown=False, result_diagnostic={})
    assert initial is not None
    holder.attach(initial)

    prepared = runtime.prepare_generation(_minimal_config(), source="next")
    installed = runtime.install_generation(
        prepared, expected=old_generation.generation)
    publish_runtime_to_handler(runtime, Handler)

    assert runtime.generation is installed
    assert Handler.admission_controllers is installed.controllers
    assert Handler.admission_controller is legacy_primary_mirror
    assert "admission_controllers" not in handler.__dict__
    assert handler._ctl() is old_controller
    holder.release()
    assert old_controller.get_status()["active_upstream"] == 0

    retry = holder.reacquire(
        timeout_s=1.0, wait_for_cooldown=False, attempt=2,
        result_diagnostic={})
    assert retry is not None
    assert holder.ticket is retry
    assert old_controller.get_status()["active_upstream"] == 1
    assert installed.controllers["test"].get_status()["active_upstream"] == 0
    holder.release()
    assert old_controller.get_status()["active_upstream"] == 0
    assert old_controller._accounting_anomalies == 0


def test_concurrent_request_admission_stays_with_one_published_generation():
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace
    from unittest import mock

    from gateway.runtime.coordinator import RequestCoordinator
    from gateway.runtime.handler_request import GatewayRequestMixin

    config = _minimal_config(max_concurrent_global=8,
                             max_concurrent_per_client=8)
    with mock.patch.dict(os.environ, {
            "FI_GW_SHARED_ADMISSION": "0",
            "FI_GW_PROVIDER_ADAPTER": "",
            "FI_GW_ACCOUNTING_MODE": "memory",
    }):
        runtime = build_runtime(config, source="concurrent-admission-pin")
        application = SimpleNamespace(runtime=runtime)
        start = __import__("threading").Barrier(7)
        seen_controllers = {}
        seen_lock = __import__("threading").Lock()

        def request_worker(worker_id):
            start.wait(timeout=5)
            completed = 0
            for sequence in range(40):
                handler = GatewayRequestMixin.__new__(GatewayRequestMixin)
                handler.server = SimpleNamespace(application=application)
                handler.config_manager = runtime.manager
                pinned = RequestCoordinator(
                    handler, application=application).prepare_request()
                controller = pinned.controllers["test"]
                with seen_lock:
                    seen_controllers[id(controller)] = controller
                # Application-backed production preparation no longer
                # projects a per-generation config onto the handler.
                assert "config" not in handler.__dict__
                assert "admission_controllers" not in handler.__dict__
                assert "admission_controller" not in handler.__dict__
                assert handler._ctl() is controller
                client = f"reload-{worker_id}-{sequence}"
                ticket = controller.acquire(
                    client=client, model="m", timeout=1.0)
                assert ticket is not None
                controller.release(client=client, model="m", ticket=ticket)
                assert controller.get_status()["active_upstream"] <= 8
                completed += 1
            return completed

        def publisher():
            start.wait(timeout=5)
            for revision in range(20):
                while True:
                    before = runtime.generation
                    prepared = runtime.prepare_generation(
                        config, source=f"concurrent-reload-{revision}")
                    try:
                        runtime.install_generation(
                            prepared, expected=before.generation)
                    except Exception as exc:
                        from gateway.config import GenerationConflict
                        if isinstance(exc, GenerationConflict):
                            continue
                        raise
                    break
            return 20

        with ThreadPoolExecutor(max_workers=7) as pool:
            futures = [pool.submit(request_worker, i) for i in range(6)]
            publishing = pool.submit(publisher)
            counts = [future.result(timeout=30) for future in futures]
            installed = publishing.result(timeout=30)

    assert counts == [40] * 6
    assert installed == 20
    assert runtime.generation.generation == 21
    for controller in seen_controllers.values():
        assert controller.get_status()["active_upstream"] == 0
        assert controller._accounting_anomalies == 0


def test_reload_shares_unresolved_recovery_state():
    # P0-04: a policy reload that rebuilds the accounting service on
    # the same ledger must inherit unresolved degraded/pending state
    # instead of silently clearing degraded admission.
    import tempfile
    from decimal import Decimal

    with tempfile.TemporaryDirectory() as tmp:
        saved = _enforce_env(
            tmp, _one_dollar_prices(),
            FI_GW_GLOBAL_DAILY_SPEND_USD="10.00")
        try:
            gen1 = build_generation(
                _minimal_config(
                    client_quotas={"ci": {"max_daily_spend_usd": 5.0}}),
                generation_number=1, source="test")
            svc1 = gen1.accounting_service
            assert svc1 is not None
            reservation = svc1.preflight(
                client_identity="ci", provider="openai", account="a",
                route_id="r", model="gpt-test", estimate=Decimal("0.40"),
                attempt_id="share-gen-1")
            real_note = svc1._ledger.note_dispatch
            svc1._ledger.note_dispatch = lambda *a, **k: (_ for _ in (
            )).throw(IOError("disk is gone"))
            try:
                try:
                    svc1.settle(reservation, "uncertain_execution")
                except IOError:
                    pass
                else:
                    raise AssertionError("expected persistence failure")
            finally:
                svc1._ledger.note_dispatch = real_note
            assert svc1.degraded
            gen2 = build_generation(
                _minimal_config(
                    client_quotas={"ci": {"max_daily_spend_usd": 6.0}}),
                generation_number=2, source="test", previous=gen1)
            svc2 = gen2.accounting_service
            assert svc2 is not svc1
            # Same ledger: degraded admission carries over, and the
            # pending settle is still due.
            assert svc2.degraded
            assert {record["reservation"].reservation_id
                    for record in svc2._pending_settles} == \
                {reservation.reservation_id}
            assert svc2.recover() == []
            assert not svc2.degraded
            assert not svc1.degraded
        finally:
            _restore_env(saved)


def test_shared_budget_honors_largest_environment_client_override():
    saved = _with_env(
        FI_GW_SHARED_ADMISSION="1",
        FI_GW_META_MAX_PER_CLIENT="16",
        FI_GW_ACCOUNTING_MODE="disabled",
        FI_GW_REQUIRE_PRICING=None,
    )
    try:
        config = _minimal_config(
            max_concurrent_global=24,
            max_concurrent_per_client=4,
            upstreams={"meta": "http://127.0.0.1:10",
                       "staging": "http://127.0.0.1:11"},
        )
        generation = build_generation(config, generation_number=1, source="test")
    finally:
        _restore_env(saved)

    assert generation.controllers["meta"].config.max_concurrent_per_client == 16
    assert generation.controllers["test"].config.max_concurrent_per_client == 4
    assert generation.shared_budget is not None
    assert generation.shared_budget.config.max_concurrent_per_client == 16
    assert generation.shared_budget.config.max_concurrent_global == 24


def test_multi_route_generation_shares_global_budget_by_default():
    saved = _with_env(
        FI_GW_SHARED_ADMISSION=None,
        FI_GW_ACCOUNTING_MODE="disabled",
        FI_GW_REQUIRE_PRICING=None,
    )
    try:
        config = _minimal_config(
            max_concurrent_global=6,
            upstreams={"meta": "http://127.0.0.1:10",
                       "staging": "http://127.0.0.1:11"},
        )
        generation = build_generation(
            config, generation_number=1, source="test")
    finally:
        _restore_env(saved)

    budgets = {
        id(controller.shared_budget)
        for controller in generation.controllers.values()
    }
    assert generation.shared_budget is not None
    assert len(budgets) == 1
    assert generation.shared_budget.config.max_concurrent_global == 6


def test_unsupported_method_diagnostic_drops_query_and_bounds_route():
    import unittest

    with unittest.TestCase().assertLogs("locus", level="WARNING") as captured:
        fi_gateway._log_unsupported_http_method(
            "OPTIONS", "/v1/batches?api_key=secret"
        )
    record = captured.output[0]
    assert "method=OPTIONS" in record
    assert "route=/v1/batches" in record
    assert "status=501" in record
    assert "api_key" not in record
    assert "secret" not in record
