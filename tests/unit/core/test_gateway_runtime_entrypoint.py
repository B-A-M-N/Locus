"""Gateway runtime publication and production application injection proofs.

Startup and reload publish through ``Runtime``; the serving HTTP server owns
an immutable ``GatewayApplication`` reference that production request
coordinators receive explicitly. Handler mirrors remain for compatibility
while their consumers migrate.
"""

import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.request

import pytest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))


def _pin_env(monkeypatch, **overrides):
    base = {
        "FI_GW_CONFIG_RELOAD": "1",
        "FI_GW_SHARED_ADMISSION": "",
        "FI_GW_OPERATIONAL_VIEWS": "",
        "FI_GW_PROVIDER_ADAPTER": "",
        "FI_GW_ENVIRONMENT_PROVIDERS": "",
        "FI_GW_LIFECYCLE_V2": "",
        "FI_GW_ACCOUNTING_MODE": "memory",
        "FI_GW_REQUIRE_PRICING": "",
        "FI_GW_STATUS_API_KEY": "entrypoint-key",
    }
    base.update(overrides)
    for key, value in base.items():
        monkeypatch.setenv(key, value)


def _test_config():
    from fi_gateway import GatewayConfig

    return GatewayConfig(
        upstream="http://127.0.0.1:9",
        log_enabled=False,
        status_api_key="entrypoint-key",
    )


class TestPublishMirror:
    def test_gateway_handler_default_resolver_is_per_instance(self):
        from gateway.runtime.entrypoint import GatewayHandler

        class _NoopHandler(GatewayHandler):
            def handle(self):
                pass

        def construct(handler_type):
            request, peer = socket.socketpair()
            try:
                return handler_type(request, ("local", 0), object())
            finally:
                request.close()
                peer.close()

        first = construct(_NoopHandler)
        second = construct(_NoopHandler)

        assert first.principal_resolver is not second.principal_resolver
        assert "principal_resolver" in first.__dict__
        assert "principal_resolver" in second.__dict__

        explicit_resolver = object()

        class _ConfiguredHandler(_NoopHandler):
            principal_resolver = explicit_resolver

        configured = construct(_ConfiguredHandler)
        assert configured.principal_resolver is explicit_resolver

    def test_mirror_attaches_identical_generation_objects(self, monkeypatch):
        _pin_env(monkeypatch)
        from gateway.runtime.composition import (
            build_runtime, publish_runtime_to_handler)

        runtime = build_runtime(_test_config(), source="test")
        generation = runtime.generation

        class _Handler:
            principal_resolver = object()
            provider_adapter = object()
            environment_adapters = {"legacy": object()}

        legacy_resolver = _Handler.principal_resolver
        legacy_provider_adapter = _Handler.provider_adapter
        legacy_environment_adapters = _Handler.environment_adapters

        publish_runtime_to_handler(runtime, _Handler)
        assert _Handler.runtime is runtime
        assert _Handler.config is generation.config
        assert _Handler.config_manager is runtime.manager
        assert _Handler.operational_audit_log is runtime.audit_log
        assert _Handler.environments is generation.environments
        assert _Handler.admission_controllers is generation.controllers
        assert not hasattr(_Handler, "admission_controller")
        assert _Handler.principal_resolver is legacy_resolver
        assert not hasattr(_Handler, "credential_manager")
        assert not hasattr(_Handler, "model_router")
        assert _Handler.provider_adapter is legacy_provider_adapter
        assert _Handler.environment_adapters is legacy_environment_adapters
        assert not hasattr(_Handler, "adapter_terminal_detection")
        assert not hasattr(_Handler, "operational_views")
        assert not hasattr(_Handler, "health_service")
        assert not hasattr(_Handler, "lifecycle_v2")
        assert not hasattr(_Handler, "transport_allow_loopback_plaintext")
        assert not hasattr(_Handler, "transport_allow_insecure_auth")
        assert not hasattr(_Handler, "accounting_service")
        assert not hasattr(_Handler, "uncertain_attempts")

    def test_installed_config_is_frozen_and_stamped(self, monkeypatch):
        _pin_env(monkeypatch)
        from gateway.config import FrozenGatewayConfig
        from gateway.runtime.composition import build_runtime

        runtime = build_runtime(_test_config(), source="test")
        assert isinstance(runtime.generation.config, FrozenGatewayConfig)
        with pytest.raises(Exception):
            runtime.generation.config.port = 9999


class TestExplicitApplicationBinding:
    def test_coordinator_uses_the_passed_application_generation(self):
        from types import SimpleNamespace

        from gateway.runtime.application import GatewayApplication
        from gateway.runtime.context import RuntimeGeneration
        from gateway.runtime.handler_request import GatewayRequestMixin
        from gateway.security.identity import RequestIdentity

        active_config = SimpleNamespace(provider_id="active")
        active_resolver = object()
        stale_resolver = object()
        active_generation = RuntimeGeneration(
            generation=7, config=active_config,
            controllers={"active": object()},
            principal_resolver=active_resolver)
        active_runtime = SimpleNamespace(
            generation=active_generation,
            manager=object(),
            publication_failure=(),
        )
        application = GatewayApplication(runtime=active_runtime)
        stale_runtime = SimpleNamespace(
            generation=RuntimeGeneration(
                generation=2,
                config=SimpleNamespace(provider_id="stale"),
            ),
            manager=object(),
            publication_failure=(),
        )
        handler = GatewayRequestMixin.__new__(GatewayRequestMixin)
        handler.server = SimpleNamespace(application=application)
        handler.runtime = stale_runtime
        handler.config_manager = stale_runtime.manager
        handler.principal_resolver = stale_resolver

        coordinator = handler._new_request_coordinator()

        assert coordinator.prepare_request() is active_generation
        assert "config" not in handler.__dict__
        assert not hasattr(handler, "admission_controllers")
        assert not hasattr(handler, "admission_controller")
        assert handler._ctl() is active_generation.controllers["active"]
        assert handler.principal_resolver is stale_resolver
        assert RequestIdentity._principal_resolver_for_request(
            handler) is active_resolver
        assert "model_router" not in handler.__dict__

    def test_identity_uses_generation_resolver_over_stale_handler_mirror(self):
        from types import SimpleNamespace

        from gateway.runtime.context import RuntimeGeneration
        from gateway.security.identity import RequestIdentity

        class Resolver:
            def __init__(self, result):
                self.result = result
                self.labels = []

            def resolve_cooperative(self, label, *, source):
                self.labels.append((label, source))
                return self.result

        active_principal = object()
        active_resolver = Resolver(active_principal)
        stale_resolver = Resolver(object())
        handler = RequestIdentity()
        handler._request_generation = RuntimeGeneration(
            generation=1, config=SimpleNamespace(),
            principal_resolver=active_resolver)
        handler.principal_resolver = stale_resolver
        handler.headers = {"X-Locus-Local-Client": "dashboard-operator"}
        handler._ctl = lambda: SimpleNamespace(config=SimpleNamespace(
            client_identity_mode="cooperative"))

        assert handler._identify_client() is active_principal
        assert active_resolver.labels == [
            ("dashboard-operator", "client_label")]
        assert stale_resolver.labels == []

    def test_identity_fails_closed_when_generation_has_no_resolver(self):
        from types import SimpleNamespace

        from gateway.runtime.context import RuntimeGeneration
        from gateway.security.auth import PrincipalResolverUnavailable
        from gateway.security.identity import RequestIdentity

        class StaleResolver:
            def resolve_cooperative(self, *_args, **_kwargs):
                raise AssertionError("stale handler resolver was used")

        handler = RequestIdentity()
        handler._request_generation = RuntimeGeneration(
            generation=2, config=SimpleNamespace(), principal_resolver=None)
        handler.principal_resolver = StaleResolver()
        handler.headers = {"X-Locus-Local-Client": "dashboard-operator"}
        handler._ctl = lambda: SimpleNamespace(config=SimpleNamespace(
            client_identity_mode="cooperative"))

        with pytest.raises(PrincipalResolverUnavailable) as raised:
            handler._identify_client()
        assert raised.value.status == 503
        assert raised.value.code == "principal_resolver_unavailable"

    def test_direct_fixture_keeps_legacy_runtime_adoption(self):
        from types import SimpleNamespace

        from gateway.runtime.coordinator import RequestCoordinator

        manager = object()
        generation = SimpleNamespace(
            generation=1,
            config=SimpleNamespace(provider_id="active"),
            controllers={"active": object()},
        )
        runtime = SimpleNamespace(manager=manager, generation=generation)
        handler = SimpleNamespace(
            server=None, runtime=runtime, config_manager=manager)

        coordinator = RequestCoordinator(handler)
        assert coordinator._runtime_for_request() is runtime
        assert coordinator.prepare_request() is generation
        assert handler._request_generation is None
        assert handler.admission_controller is generation.controllers["active"]
        assert handler.admission_controllers is generation.controllers

    def test_class_runtime_without_manager_is_not_adopted_by_fixture(self):
        from types import SimpleNamespace

        from gateway.runtime.coordinator import RequestCoordinator
        from gateway.runtime.handler_request import GatewayRequestMixin

        class Handler(GatewayRequestMixin):
            runtime = SimpleNamespace(
                manager=None,
                generation=SimpleNamespace(
                    generation=99,
                    config=SimpleNamespace(provider_id="unrelated-class"),
                    controllers={"unrelated-class": object()},
                ),
            )
            config_manager = None
            config = SimpleNamespace(provider_id="fixture")
            admission_controller = object()
            admission_controllers = {"fixture": admission_controller}
            adapter_terminal_detection = True
            lifecycle_v2 = False

        handler = Handler.__new__(Handler)
        coordinator = RequestCoordinator(handler)
        assert coordinator._runtime_for_request() is None
        legacy_generation = coordinator.prepare_request()
        assert legacy_generation.generation == 0
        assert dict(legacy_generation.controllers) == {
            "fixture": Handler.admission_controller}
        assert "unrelated-class" not in legacy_generation.controllers
        assert legacy_generation.adapter_terminal_detection is True
        assert legacy_generation.lifecycle_v2 is False

    def test_serving_application_without_runtime_fails_closed(self):
        from types import SimpleNamespace

        from gateway.runtime.application import GatewayApplication
        from gateway.runtime.handler_request import GatewayRequestMixin

        handler = GatewayRequestMixin.__new__(GatewayRequestMixin)
        handler.server = SimpleNamespace(
            application=GatewayApplication(runtime=None))
        handler.runtime = SimpleNamespace(generation=object())

        with pytest.raises(RuntimeError, match="no initialized runtime"):
            handler._new_request_coordinator()


class TestStartupParity:
    """Default (unconfigured) deployments build identical bindings."""

    def test_default_bindings_match_legacy_construction(self, monkeypatch):
        _pin_env(monkeypatch, FI_GW_CONFIG_RELOAD="")
        from fi_gateway import (
            GatewayConfig, build_controllers, resolve_environments)
        from gateway.runtime.composition import build_runtime

        config = GatewayConfig(
            upstream="http://127.0.0.1:9", log_enabled=False)
        runtime = build_runtime(config, source="test")
        generation = runtime.generation

        assert dict(generation.environments) == dict(
            resolve_environments(config))
        legacy = build_controllers(config)
        try:
            assert set(generation.controllers) == set(legacy)
            for name, controller in generation.controllers.items():
                assert (controller.route.upstream_root
                        == legacy[name].route.upstream_root)
        finally:
            for controller in legacy.values():
                controller.close()
        assert generation.model_router is None
        assert generation.credential_manager is None
        assert generation.provider_adapter is None
        assert generation.environment_adapters == {}
        assert generation.operational_views is None
        assert generation.health_service is None
        # C2-01: non-replay of uncertain execution is the default.
        assert generation.lifecycle_v2 is True
        assert runtime.manager is None


    def test_credential_recipient_uses_generation_manager(self, monkeypatch):
        from types import SimpleNamespace
        import os

        from gateway.runtime import cli

        generation_manager = object()
        stale_handler_manager = object()
        config = SimpleNamespace(
            port=18769, bind="127.0.0.1", upstream="https://provider.example",
            log_enabled=False, log_file="/var/log/locus-test.log",
            security_profile="compatibility",
            allow_unverified_credential_rotation=False,
        )
        handler = SimpleNamespace()
        captured = {}
        runtime = SimpleNamespace(generation=SimpleNamespace(
            config=config, credential_manager=generation_manager))

        def initialize(_config, bound_handler, _parser):
            bound_handler.runtime = SimpleNamespace(generation=SimpleNamespace())
            bound_handler.credential_manager = stale_handler_manager
            bound_handler.config = config
            bound_handler.config_manager = None
            return runtime

        class Recipient:
            def __init__(self, manager, socket_path, allowed_uids, **kwargs):
                captured.update(
                    manager=manager, socket_path=socket_path,
                    allowed_uids=allowed_uids, callbacks=kwargs)

        monkeypatch.setattr(cli.GatewayConfig, "from_env",
                            staticmethod(lambda: config))
        monkeypatch.setattr(cli, "initialize_gateway_runtime", initialize)
        monkeypatch.setattr(
            cli, "gateway_env", lambda name, default="": {
                "CREDENTIAL_SOCKET": "/run/locus-credential-test.sock",
                "CREDENTIAL_UIDS": str(os.geteuid()),
            }.get(name, default))
        monkeypatch.setattr(
            "gateway.credentials.recipient.CredentialRecipient", Recipient)
        monkeypatch.setattr(
            cli, "serve_gateway",
            lambda *_args, **kwargs: captured.update(serve_kwargs=kwargs))

        cli.run_gateway_cli(
            handler,
            reload_config=None,
            server_factory=lambda *_args, **_kwargs: None,
            log_file_factory=lambda _path: None,
            stop_receipt=None,
            log_path_factory=lambda: "/var/log/locus-test.log",
            argv=[],
        )

        assert captured["manager"] is generation_manager
        assert captured["manager"] is not stale_handler_manager
        assert captured["socket_path"] == "/run/locus-credential-test.sock"
        assert captured["allowed_uids"] == {os.geteuid()}
        assert captured["serve_kwargs"]["runtime"] is runtime

    def test_sighup_registration_uses_runtime_manager(self, monkeypatch):
        from types import SimpleNamespace

        from gateway.runtime import cli

        config = SimpleNamespace(
            port=18769, bind="127.0.0.1", upstream="https://provider.example",
            log_enabled=False, log_file="/var/log/locus-test.log",
        )
        handler = SimpleNamespace()
        registrations = []
        current_manager = object()

        def initialize(_config, bound_handler, _parser):
            bound_handler.config_manager = object()  # stale compatibility mirror
            return SimpleNamespace(manager=current_manager)

        monkeypatch.setattr(cli.GatewayConfig, "from_env",
                            staticmethod(lambda: config))
        monkeypatch.setattr(cli, "initialize_gateway_runtime", initialize)
        monkeypatch.setattr(cli.signal, "signal",
                            lambda signum, callback: registrations.append(
                                (signum, callback)))
        monkeypatch.setattr(cli, "serve_gateway", lambda *_args, **_kwargs: None)

        cli.run_gateway_cli(
            handler, reload_config=None, server_factory=lambda *_a, **_kw: None,
            log_file_factory=lambda _path: None, stop_receipt=None,
            log_path_factory=lambda: "/var/log/locus-test.log", argv=[],
        )
        assert len(registrations) == (1 if hasattr(cli.signal, "SIGHUP") else 0)

        registrations.clear()
        current_manager = None
        cli.run_gateway_cli(
            handler, reload_config=None, server_factory=lambda *_a, **_kw: None,
            log_file_factory=lambda _path: None, stop_receipt=None,
            log_path_factory=lambda: "/var/log/locus-test.log", argv=[],
        )
        # A stale handler mirror must not enable reload without the serving
        # runtime's manager.
        assert registrations == []

    def test_legacy_unknown_retry_opt_out_selects_legacy_policy(
            self, monkeypatch):
        # C2-01: the legacy UNKNOWN-retry contract survives ONLY behind
        # the explicit compatibility switch (documented risk).
        _pin_env(monkeypatch, FI_GW_LEGACY_UNKNOWN_RETRY="1")
        from gateway.runtime.composition import build_runtime

        runtime = build_runtime(_test_config(), source="test")
        assert runtime.generation.lifecycle_v2 is False

    def test_explicit_lifecycle_v2_false_selects_legacy_policy(
            self, monkeypatch):
        # An explicit FI_GW_LIFECYCLE_V2=false is a deliberate operator
        # choice for the legacy contract.
        _pin_env(monkeypatch, FI_GW_LIFECYCLE_V2="0")
        from gateway.runtime.composition import build_runtime

        runtime = build_runtime(_test_config(), source="test")
        assert runtime.generation.lifecycle_v2 is False

    def test_explicit_lifecycle_v2_true_keeps_v2(self, monkeypatch):
        _pin_env(monkeypatch, FI_GW_LIFECYCLE_V2="1")
        from gateway.runtime.composition import build_runtime

        runtime = build_runtime(_test_config(), source="test")
        assert runtime.generation.lifecycle_v2 is True


class TestReloadPublication:
    def test_expected_mismatch_rejects_and_keeps_generation(
            self, monkeypatch):
        _pin_env(monkeypatch)
        from gateway.config import GenerationConflict
        from gateway.runtime.composition import build_runtime

        runtime = build_runtime(_test_config(), source="test")
        before = runtime.generation
        candidate = _test_config()
        prepared = runtime.prepare_generation(candidate, source="test")
        with pytest.raises(GenerationConflict):
            runtime.install_generation(prepared, expected=before.generation + 1)
        assert runtime.generation is before
        assert runtime.manager.generation == before.generation

    def test_stale_base_rejects_after_concurrent_win(self, monkeypatch):
        _pin_env(monkeypatch)
        from gateway.config import GenerationConflict
        from gateway.runtime.composition import build_runtime

        runtime = build_runtime(_test_config(), source="test")
        first = runtime.prepare_generation(_test_config(), source="a")
        second = runtime.prepare_generation(_test_config(), source="b")
        runtime.install_generation(second, expected=1)
        assert runtime.generation.generation == 2
        with pytest.raises(GenerationConflict):
            runtime.install_generation(first, expected=1)
        assert runtime.generation.generation == 2
        # Winner's bindings are coherent: config and generation agree.
        assert (runtime.generation.config.generation
                == runtime.manager.snapshot.generation == 2)

    def test_concurrent_reload_exactly_one_winner(self, monkeypatch):
        _pin_env(monkeypatch)
        from gateway.config import GenerationConflict
        from gateway.runtime.composition import build_runtime

        runtime = build_runtime(_test_config(), source="test")
        base = runtime.generation.generation
        prepared = [runtime.prepare_generation(_test_config(), source="t")
                    for _ in range(6)]
        outcomes = []
        barrier = threading.Barrier(len(prepared))

        def _install(item):
            barrier.wait()
            try:
                runtime.install_generation(item, expected=base)
                outcomes.append(True)
            except GenerationConflict:
                outcomes.append(False)

        threads = [threading.Thread(target=_install, args=(item,))
                   for item in prepared]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert outcomes.count(True) == 1
        assert outcomes.count(False) == len(prepared) - 1
        assert runtime.generation.generation == base + 1


class TestLiveEntrypoint:
    """P0-01 proof: the real ``fi_gateway.py`` entrypoint serves."""

    def test_real_entrypoint_serves_liveness(self, tmp_path):
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()

        env = dict(os.environ)
        for key in list(env):
            if key.startswith("FI_GW_"):
                del env[key]
        env.update({
            "FI_GW_LOG_ENABLED": "0",
            # Liveness qualification must run in isolated source worktrees
            # without requiring the optional sibling runaway_guard checkout.
            "FI_GW_FUSE": "0",
            "FI_GW_CONFIG_RELOAD": "1",
            "FI_GW_STATUS_API_KEY": "entrypoint-key",
            # Isolate this subprocess from an active developer/service
            # gateway that may own the default operator control socket.
            "FI_GW_CONTROL_SOCKET": str(tmp_path / "control.sock"),
        })
        proc = subprocess.Popen(
            [sys.executable, os.path.join(REPO, "fi_gateway.py"),
             "--port", str(port), "--bind", "127.0.0.1"],
            cwd=REPO, env=env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            body = None
            for _ in range(100):
                try:
                    with urllib.request.urlopen(
                            f"http://127.0.0.1:{port}/"
                            "__fi_gateway_liveness",
                            timeout=2) as response:
                        if response.status == 200:
                            body = response.read()
                            break
                except Exception:
                    time.sleep(0.2)
            assert body == b"healthy", body
        finally:
            proc.terminate()
            proc.wait(timeout=15)


class TestReloadSourceProvenance:
    """C2-03: a reload rebuilds from the startup source, not always env."""

    def test_env_started_reload_uses_environment(self, monkeypatch):
        from gateway.runtime.composition import build_reload_candidate
        # The CANONICAL name: a legacy-only setting is silently outranked by
        # an ambient LOCUS_* value, which is exactly how this test came
        # to depend on the developer's shell environment.
        monkeypatch.setenv("LOCUS_UPSTREAM", "http://env-only:9")
        candidate = build_reload_candidate(
            "oldkey", {"kind": "env"})
        assert candidate.upstream == "http://env-only:9"

    def test_toml_started_reload_rereads_file_not_environment(
            self, monkeypatch, tmp_path):
        from gateway.runtime.composition import build_reload_candidate
        from gateway.config import ConfigValidationError, env_rebuild_candidate
        toml_path = tmp_path / "gateway.toml"
        toml_path.write_text(
            "[gateway]\n"
            "upstream = 'http://toml-only:9'\n"
            "log_enabled = false\n")
        monkeypatch.setenv("LOCUS_UPSTREAM", "http://env-wrong:9")
        # Old behavior drops TOML policy: the env rebuild disagrees with
        # the file (this documents the pre-fix defect, not a regression).
        assert (env_rebuild_candidate("oldkey").upstream
                == "http://env-wrong:9")
        candidate = build_reload_candidate(
            "oldkey",
            {"kind": "toml", "path": str(toml_path), "cli": {}})
        assert candidate.upstream == "http://toml-only:9"

    def test_toml_cli_flags_stay_on_top_on_reload(
            self, monkeypatch, tmp_path):
        from gateway.runtime.composition import build_reload_candidate
        toml_path = tmp_path / "gateway.toml"
        toml_path.write_text(
            "[gateway]\n"
            "port = 11111\n"
            "log_enabled = false\n")
        candidate = build_reload_candidate(
            "oldkey",
            {"kind": "toml", "path": str(toml_path),
             "cli": {"port": 22222}})
        assert candidate.port == 22222

    def test_missing_startup_toml_rejects_reload(self, monkeypatch):
        from gateway.runtime.composition import build_reload_candidate
        from gateway.config import ConfigValidationError
        with __import__("pytest").raises(ConfigValidationError):
            build_reload_candidate(
                "oldkey",
                {"kind": "toml", "path": "/nonexistent/gateway.toml",
                 "cli": {}})

    def test_launcher_delegate_reads_pinned_source(self, monkeypatch):
        # The thin fi_gateway delegate reads the pinned startup record
        # and forwards to the composition-owned builder.
        from fi_gateway import GatewayHandler, build_reload_candidate
        # The CANONICAL name: a legacy-only setting is silently outranked by
        # an ambient LOCUS_* value, which is exactly how this test came
        # to depend on the developer's shell environment.
        monkeypatch.setenv("LOCUS_UPSTREAM", "http://env-only:9")
        previous = getattr(GatewayHandler, "startup_config_source", None)
        previous_runtime = getattr(GatewayHandler, "runtime", None)
        GatewayHandler.startup_config_source = {"kind": "env"}
        GatewayHandler.runtime = None
        try:
            candidate = build_reload_candidate("oldkey")
        finally:
            GatewayHandler.runtime = previous_runtime
            if previous is None:
                try:
                    del GatewayHandler.startup_config_source
                except AttributeError:
                    pass
            else:
                GatewayHandler.startup_config_source = previous
        assert candidate.upstream == "http://env-only:9"

    def test_explicit_runtime_reload_uses_its_startup_source(self, monkeypatch):
        from types import SimpleNamespace

        from gateway.runtime.reload import reload_config

        source = {"kind": "toml", "path": "/active/gateway.toml",
                  "cli": {"port": 12345}}
        stale_source = {"kind": "env"}
        manager = SimpleNamespace(
            generation=3,
            snapshot=SimpleNamespace(
                config=SimpleNamespace(status_api_key="active-key")),
        )
        runtime = SimpleNamespace(
            manager=manager,
            startup_source=source,
            prepare_generation=lambda candidate, source: candidate,
            install_generation=lambda prepared, expected: SimpleNamespace(
                generation=4),
        )
        handler = SimpleNamespace(startup_config_source=stale_source)
        captured = {}

        def build_candidate(previous_key, startup_source):
            captured.update(previous_key=previous_key,
                            startup_source=startup_source)
            return object()

        monkeypatch.setattr(
            "gateway.runtime.reload.build_reload_candidate", build_candidate)
        monkeypatch.setattr(
            "gateway.runtime.composition.publish_runtime_to_handler",
            lambda *_args: None)
        monkeypatch.setattr(
            "gateway.runtime.batch_lifecycle.refresh_batch_supervisor",
            lambda *_args: None)

        assert reload_config(handler, runtime=runtime) == (3, 4)
        assert captured == {"previous_key": "active-key",
                            "startup_source": source}


class TestOperationalViewsResolution:
    """B2: LOCUS_OPERATIONAL_VIEWS is canonical; FI_GW_* stays an alias.

    Startup order is env pinned -> normalize_gateway_environment() ->
    resolve, mirroring the launcher path (env set before gateway import)
    and the installed CLI path (user env normalized at gateway import).
    """

    def _resolve(self, monkeypatch, **env):
        from gateway.environment import normalize_gateway_environment
        from gateway.runtime.generation_components import (
            _operational_views_requested,
        )

        for key in ("LOCUS_OPERATIONAL_VIEWS", "FI_GW_OPERATIONAL_VIEWS"):
            monkeypatch.delenv(key, raising=False)
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        normalize_gateway_environment()
        return _operational_views_requested()

    def test_canonical_setting_enables_views(self, monkeypatch):
        assert self._resolve(
            monkeypatch, LOCUS_OPERATIONAL_VIEWS="1") is True

    def test_legacy_alias_still_enables_views(self, monkeypatch):
        assert self._resolve(
            monkeypatch, FI_GW_OPERATIONAL_VIEWS="1") is True

    def test_absent_setting_disables_views(self, monkeypatch):
        assert self._resolve(monkeypatch) is False

    def test_truthy_canonical_with_falsy_legacy_is_an_error(
            self, monkeypatch):
        monkeypatch.setenv("LOCUS_OPERATIONAL_VIEWS", "1")
        monkeypatch.setenv("FI_GW_OPERATIONAL_VIEWS", "")
        from gateway.environment import normalize_gateway_environment
        from gateway.runtime.generation_components import (
            _operational_views_requested,
        )
        normalize_gateway_environment()
        with pytest.raises(RuntimeError, match="OPERATIONAL_VIEWS"):
            _operational_views_requested()

    def test_falsy_canonical_with_truthy_legacy_is_an_error(
            self, monkeypatch):
        monkeypatch.setenv("LOCUS_OPERATIONAL_VIEWS", "")
        monkeypatch.setenv("FI_GW_OPERATIONAL_VIEWS", "1")
        from gateway.environment import normalize_gateway_environment
        from gateway.runtime.generation_components import (
            _operational_views_requested,
        )
        normalize_gateway_environment()
        with pytest.raises(RuntimeError, match="OPERATIONAL_VIEWS"):
            _operational_views_requested()

    def test_same_meaning_values_do_not_conflict(self, monkeypatch):
        assert self._resolve(
            monkeypatch, LOCUS_OPERATIONAL_VIEWS="1",
            FI_GW_OPERATIONAL_VIEWS="true") is True


class TestDefaultRequestLogPath:
    def test_default_log_prefers_operator_state_over_stale_checkout_log(self, tmp_path):
        from gateway.runtime.entrypoint import default_request_log_path

        home = tmp_path / "home"
        repo = tmp_path / "repo"
        new_path = home / ".local" / "state" / "locus" / "gateway-requests.jsonl"
        assert default_request_log_path(str(home), str(repo)) == str(new_path)

        old_path = home / ".fi-gateway" / "gateway-requests.jsonl"
        old_path.parent.mkdir(parents=True)
        old_path.write_text("legacy\n", encoding="utf-8")
        assert default_request_log_path(str(home), str(repo)) == str(old_path)

        old_repo_log = repo / "fi-gateway-log.jsonl"
        old_repo_log.parent.mkdir(parents=True)
        old_repo_log.write_text("older legacy\n", encoding="utf-8")
        assert default_request_log_path(str(home), str(repo)) == str(old_path)

        old_path.unlink()
        assert default_request_log_path(str(home), str(repo)) == str(new_path)


def test_successful_request_log_clears_shared_sink_degradation(tmp_path):
    import threading
    from types import SimpleNamespace

    from gateway.observability.logentry import RequestLogEntry
    from gateway.observability.logging import WatchedLogFile
    from gateway.runtime.handler_logging import GatewayLoggingMixin

    sink = WatchedLogFile(str(tmp_path / "requests.jsonl"))
    sink.report_failure()
    handler = SimpleNamespace(
        config=SimpleNamespace(log_enabled=True), log_file_handle=sink,
        log_lock=threading.Lock(), log_degraded=True)

    GatewayLoggingMixin._log_request(handler, RequestLogEntry())

    assert sink.is_degraded() is False
    assert handler.log_degraded is False
    sink.close()


def test_request_logging_uses_runtime_sink_over_stale_handler_mirror():
    import io
    import threading
    from types import SimpleNamespace

    from gateway.observability.logentry import RequestLogEntry
    from gateway.runtime.handler_logging import GatewayLoggingMixin

    active_sink = io.StringIO()
    stale_sink = io.StringIO()
    handler = SimpleNamespace(
        config=SimpleNamespace(log_enabled=True),
        log_file_handle=stale_sink,
        log_lock=threading.Lock(), log_degraded=False,
        server=SimpleNamespace(application=SimpleNamespace(runtime=
            SimpleNamespace(
                request_log_sink=active_sink,
                generation=SimpleNamespace(config=SimpleNamespace(
                    log_enabled=True)),
            ))),
    )

    GatewayLoggingMixin._log_request(handler, RequestLogEntry())

    assert '"timestamp_started"' in active_sink.getvalue()
    assert stale_sink.getvalue() == ""


def test_request_logging_uses_the_request_pinned_generation_config():
    import io
    import threading
    from types import SimpleNamespace

    from gateway.observability.logentry import RequestLogEntry
    from gateway.runtime.handler_logging import GatewayLoggingMixin

    sink = io.StringIO()
    active_generation = SimpleNamespace(
        config=SimpleNamespace(log_enabled=True))
    request_generation = SimpleNamespace(
        config=SimpleNamespace(log_enabled=False))
    runtime = SimpleNamespace(
        request_log_sink=sink, generation=active_generation)
    handler = SimpleNamespace(
        config=SimpleNamespace(log_enabled=True),
        _request_generation=request_generation,
        log_file_handle=io.StringIO(),
        log_lock=threading.Lock(), log_degraded=False,
        server=SimpleNamespace(
            application=SimpleNamespace(runtime=runtime)),
    )

    GatewayLoggingMixin._log_request(handler, RequestLogEntry())

    assert sink.getvalue() == ""


def test_request_logging_keeps_no_runtime_application_fixture_fallback():
    import io
    import threading
    from types import SimpleNamespace

    from gateway.observability.logentry import RequestLogEntry
    from gateway.runtime.handler_logging import GatewayLoggingMixin

    sink = io.StringIO()
    handler = SimpleNamespace(
        config=SimpleNamespace(log_enabled=True), log_file_handle=sink,
        log_lock=threading.Lock(), log_degraded=False,
        server=SimpleNamespace(application=SimpleNamespace(runtime=None)),
    )

    GatewayLoggingMixin._log_request(handler, RequestLogEntry())

    assert '"timestamp_started"' in sink.getvalue()


def test_watched_request_log_sink_serializes_concurrent_appends(tmp_path):
    import threading

    from gateway.observability.logging import WatchedLogFile

    sink = WatchedLogFile(str(tmp_path / "concurrent-requests.jsonl"))
    workers = 8
    writes_per_worker = 30
    barrier = threading.Barrier(workers)
    failures = []

    def write_rows(worker):
        try:
            barrier.wait(timeout=2)
            for index in range(writes_per_worker):
                sink.write(f"{worker}:{index}\n")
        except Exception as exc:
            failures.append(exc)

    threads = [threading.Thread(target=write_rows, args=(worker,))
               for worker in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)
    sink.close()

    assert not failures
    rows = (tmp_path / "concurrent-requests.jsonl").read_text().splitlines()
    assert len(rows) == workers * writes_per_worker
    assert len(set(rows)) == workers * writes_per_worker
