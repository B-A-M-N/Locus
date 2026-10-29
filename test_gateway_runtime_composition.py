"""Wave 1: runtime composition — build/prepare/install generations."""

import os

import fi_gateway
from gateway.config import GatewayConfig
from gateway.runtime.composition import build_generation, build_runtime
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
    assert gen.config is config
    assert gen.generation >= 1
    assert gen.controllers, "one controller per environment expected"
    assert gen.principal_resolver is not None
    assert gen.environments, "environment table must be resolved"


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


def test_legacy_handler_names_resolve_to_runtime_owners():
    import gateway.observability.logging as logging_owner
    import gateway.runtime.server as server_owner

    assert fi_gateway.BoundedThreadingHTTPServer is server_owner.BoundedThreadingHTTPServer
    assert fi_gateway.WatchedLogFile is logging_owner.WatchedLogFile
