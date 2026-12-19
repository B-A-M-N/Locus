"""Track D: reload-during-in-flight + rejected-reload isolation.

A reload must never disturb work accepted under the previous generation,
and a rejected candidate must leave the active generation byte-for-byte
in place. These tests pin a generation reference exactly the way the
request path does (``RequestPlan.generation`` holds the object; see
``CoordinatorPreparationMixin.prepare_request``) and then drive
prepare/install past it.

Focused: python3 -m pytest -q -p no:cacheprovider test_reload_generation_fencing.py
"""

from __future__ import annotations

import os
import threading

import pytest

from gateway.config import GatewayConfig
from gateway.runtime.composition import (
    RuntimePublicationError,
    build_runtime,
)
from gateway.runtime.context import RuntimeGeneration
from gateway.runtime.publication import publish_runtime_to_handler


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


def _clean_env():
    return _with_env(
        FI_GW_REQUIRE_PRICING=None,
        FI_GW_BUDGET_MODE=None,
        FI_GW_PROVIDER_ADAPTER=None,
        FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH=None,
        LOCUS_ACCOUNTING_MODE=None,
        LOCUS_BUDGET_MODE=None,
    )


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
        os.unlink(handle.name)


def _unknown_provider_config():
    return _file_config("""
        [[providers]]
        name = "no-such-provider-xyz"
        url = "https://nope.example.org"
    """)


def test_reload_during_in_flight_stream_keeps_pinned_generation():
    """An in-flight stream pinned to generation N survives the swap to N+1.

    The pinned object keeps its controllers, adapters, config, and durable
    services; the runtime serves new work from the new generation; the old
    generation's resources are NOT closed underneath the live stream.
    """
    saved = _clean_env()
    try:
        runtime = build_runtime(_minimal_config(), source="test")
        base = runtime.generation.generation

        # What the request path holds for the whole logical request.
        pinned = runtime.generation
        pinned_controllers = dict(pinned.controllers)
        pinned_adapters = dict(pinned.environment_adapters)
        pinned_manager = pinned.credential_manager
        pinned_accounting = pinned.accounting_service

        stop_reading = threading.Event()
        read_errors = []

        def stream_reader():
            # An in-flight SSE stream keeps reading its pinned bindings
            # while the reload publishes underneath it.
            try:
                while not stop_reading.is_set():
                    assert runtime.generation is not None
                    controllers = pinned.controllers
                    assert set(controllers.keys()) == set(
                        pinned_controllers.keys())
                    assert pinned.config is pinned.config
                    _ = dict(pinned.environment_adapters)
            except Exception as exc:  # recorded, asserted below
                read_errors.append(exc)

        reader = threading.Thread(target=stream_reader, daemon=True)
        reader.start()
        try:
            candidate = runtime.prepare_generation(
                _minimal_config(), source="reload-during-stream")
            installed = runtime.install_generation(candidate, expected=base)
        finally:
            stop_reading.set()
            reader.join(timeout=10)

        assert not reader.is_alive()
        assert read_errors == []
        # The pinned stream still owns generation N, untouched.
        assert isinstance(pinned, RuntimeGeneration)
        assert pinned.generation == base
        assert pinned is not runtime.generation
        assert dict(pinned.controllers) == pinned_controllers
        assert dict(pinned.environment_adapters) == pinned_adapters
        assert pinned.credential_manager is pinned_manager
        assert pinned.accounting_service is pinned_accounting
        # New work observes the installed generation.
        assert installed.generation == base + 1
        assert runtime.generation is installed
        runtime.assert_dispatch_ready()
        assert runtime.publication_failure == ()
    finally:
        _restore_env(saved)


def test_new_requests_shadow_new_generation_after_reload():
    """Handler mirrors publish compatibility state, not pinned services."""
    import types

    saved = _clean_env()
    try:
        runtime = build_runtime(_minimal_config(), source="test")
        base = runtime.generation.generation
        old = runtime.generation
        candidate = runtime.prepare_generation(
            _minimal_config(), source="reload-mirror")
        runtime.install_generation(candidate, expected=base)

        handler = types.SimpleNamespace()
        publish_runtime_to_handler(runtime, handler)
        assert handler.runtime is runtime
        assert handler.config is runtime.generation.config
        assert handler.config_manager is runtime.manager
        assert dict(handler.admission_controllers) == dict(
            runtime.generation.controllers)
        assert handler.admission_controllers is not old.controllers
        assert not hasattr(handler, "credential_manager")
        # Routing consumers read the router from their pinned generation;
        # publishing it as a mutable handler service would bypass that pin.
        assert not hasattr(handler, "model_router")
    finally:
        _restore_env(saved)


def test_rejected_reload_leaves_active_generation_intact():
    """A candidate that fails preparation changes nothing observable.

    The active generation object, its bindings, its manager snapshot,
    and dispatch readiness are all exactly as before the attempt.
    """
    saved = _clean_env()
    try:
        runtime = build_runtime(_minimal_config(), source="test")
        before = runtime.generation
        before_controllers = dict(before.controllers)
        before_config = before.config
        manager_generation = (
            runtime.manager.generation if runtime.manager is not None else None)

        with pytest.raises(Exception):
            runtime.prepare_generation(
                _unknown_provider_config(), source="rejected-candidate")

        assert runtime.generation is before
        assert runtime.generation.config is before_config
        assert dict(runtime.generation.controllers) == before_controllers
        if runtime.manager is not None:
            assert runtime.manager.generation == manager_generation
        assert runtime.publication_failure == ()
        runtime.assert_dispatch_ready()
    finally:
        _restore_env(saved)


def test_rejected_reload_rolls_back_only_solely_owned_handles():
    """A rejected candidate leaks no fresh handle and touches no shared one.

    The candidate's own credential manager is closed; the active
    generation's credential manager and accounting service keep their
    identity (reused infrastructure is never closed).
    """
    from unittest.mock import Mock, patch

    saved = _clean_env()
    try:
        runtime = build_runtime(_minimal_config(), source="test")
        active_manager = runtime.generation.credential_manager
        active_accounting = runtime.generation.accounting_service
        fresh_manager = Mock()
        with patch(
                "gateway.credentials.runtime_store.credential_manager_from_env",
                return_value=fresh_manager):
            with pytest.raises(Exception):
                runtime.prepare_generation(
                    _unknown_provider_config(), source="rejected-handles")
        assert fresh_manager.close.call_count == 1
        assert runtime.generation.credential_manager is active_manager
        assert runtime.generation.accounting_service is active_accounting
        runtime.assert_dispatch_ready()
    finally:
        _restore_env(saved)


def test_stale_expected_reload_does_not_disturb_in_flight():
    """A concurrent-reload loser gets GenerationConflict; N stays live."""
    from gateway.config import GenerationConflict

    saved = _clean_env()
    try:
        runtime = build_runtime(_minimal_config(), source="test")
        base = runtime.generation.generation
        pinned = runtime.generation
        first = runtime.prepare_generation(_minimal_config(), source="winner")
        second = runtime.prepare_generation(_minimal_config(), source="loser")
        runtime.install_generation(first, expected=base)
        with pytest.raises(GenerationConflict):
            runtime.install_generation(second, expected=base)
        # The loser is disposed; the winner serves; the pin still resolves.
        assert runtime.generation.generation == base + 1
        assert pinned.generation == base
        assert runtime.publication_failure == ()
        runtime.assert_dispatch_ready()
    finally:
        _restore_env(saved)


def test_failed_publication_effect_degrades_explicitly():
    """A post-swap registry failure commits the generation but blocks dispatch.

    New requests fail closed with a typed 503 until the effect is
    recovered; the committed generation number is preserved across the
    recovery so in-flight pins stay coherent.
    """
    from gateway.credentials import route_state

    saved = _clean_env()
    try:
        runtime = build_runtime(_minimal_config(), source="test")
        base = runtime.generation.generation
        candidate = runtime.prepare_generation(
            _minimal_config(), source="broken-publication")
        original_sync = route_state.sync_known_environments

        def fail_sync(_routes):
            raise OSError("injected registry outage")

        route_state.sync_known_environments = fail_sync
        try:
            with pytest.raises(RuntimePublicationError):
                runtime.install_generation(candidate, expected=base)
        finally:
            route_state.sync_known_environments = original_sync

        committed = runtime.generation
        assert committed.generation == base + 1
        assert runtime.publication_failure == ("route_set_synchronization",)
        with pytest.raises(RuntimePublicationError):
            runtime.assert_dispatch_ready()

        # Recovery publishes cleanly on top; the committed number stands.
        recovery = runtime.prepare_generation(
            _minimal_config(), source="recovery")
        runtime.install_generation(recovery, expected=committed.generation)
        assert runtime.publication_failure == ()
        runtime.assert_dispatch_ready()
    finally:
        _restore_env(saved)
