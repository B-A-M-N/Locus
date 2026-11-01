"""Wave B proofs: the real entrypoint serves through the runtime root.

P0-01: ``main()`` delegates to ``build_runtime()`` and mirrors the active
generation onto the handler through ``publish_runtime_to_handler`` -- the
single dependency boundary. P0-03: both reload paths prepare/install
through ``Runtime`` so concurrent reloads cannot publish mixed
generations and failed candidates change nothing observable.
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

REPO = os.path.dirname(os.path.abspath(__file__))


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
    def test_mirror_attaches_identical_generation_objects(self, monkeypatch):
        _pin_env(monkeypatch)
        from gateway.runtime.composition import (
            build_runtime, publish_runtime_to_handler)

        runtime = build_runtime(_test_config(), source="test")
        generation = runtime.generation

        class _Handler:
            pass

        publish_runtime_to_handler(runtime, _Handler)
        assert _Handler.runtime is runtime
        assert _Handler.config is generation.config
        assert _Handler.config_manager is runtime.manager
        assert _Handler.operational_audit_log is runtime.audit_log
        assert _Handler.environments is generation.environments
        assert _Handler.admission_controllers is generation.controllers
        assert _Handler.admission_controller is generation.controllers.get(
            generation.config.provider_id)
        assert _Handler.principal_resolver is generation.principal_resolver
        assert _Handler.credential_manager is generation.credential_manager
        assert _Handler.model_router is generation.model_router
        assert _Handler.provider_adapter is generation.provider_adapter
        assert _Handler.environment_adapters is generation.environment_adapters
        assert _Handler.operational_views is generation.operational_views
        assert _Handler.health_service is generation.health_service
        assert _Handler.lifecycle_v2 == generation.lifecycle_v2
        assert _Handler.accounting_service is generation.accounting_service
        assert _Handler.uncertain_attempts is generation.uncertain_attempts

    def test_installed_config_is_frozen_and_stamped(self, monkeypatch):
        _pin_env(monkeypatch)
        from gateway.config import FrozenGatewayConfig
        from gateway.runtime.composition import build_runtime

        runtime = build_runtime(_test_config(), source="test")
        assert isinstance(runtime.generation.config, FrozenGatewayConfig)
        with pytest.raises(Exception):
            runtime.generation.config.port = 9999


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
        monkeypatch.setenv("FI_GW_UPSTREAM", "http://env-only:9")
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
        monkeypatch.setenv("FI_GW_UPSTREAM", "http://env-wrong:9")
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
        monkeypatch.setenv("FI_GW_UPSTREAM", "http://env-only:9")
        previous = getattr(GatewayHandler, "startup_config_source", None)
        GatewayHandler.startup_config_source = {"kind": "env"}
        try:
            candidate = build_reload_candidate("oldkey")
        finally:
            if previous is None:
                try:
                    del GatewayHandler.startup_config_source
                except AttributeError:
                    pass
            else:
                GatewayHandler.startup_config_source = previous
        assert candidate.upstream == "http://env-only:9"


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
