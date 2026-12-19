"""F-04 regression: distinct environment names must not share a namespace."""

from __future__ import annotations

import pytest

from gateway.config import ConfigValidationError, GatewayConfig, validate_gateway_config
from gateway.config_generation import ConfigManager
from gateway.config_routes import environment_namespace, parse_upstream_spec
from gateway.credentials.credential_environment import credential_identity_for


def _config(**upstreams):
    return GatewayConfig(
        upstream="http://127.0.0.1:9",
        upstreams={k: "http://127.0.0.1:%d" % (10 + i)
                   for i, k in enumerate(upstreams)})


def test_reproduced_collision_is_rejected_naming_both_routes():
    # Premise of the defect: both names parse and share one identity.
    assert len(parse_upstream_spec(
        "model-a=http://127.0.0.1:1,model_a=http://127.0.0.1:2")) == 2
    assert (credential_identity_for("model-a", "p")
            == credential_identity_for("model_a", "p"))
    with pytest.raises(ValueError) as caught:
        validate_gateway_config(_config(**{"model-a": 1, "model_a": 1}))
    assert "model-a" in str(caught.value) and "model_a" in str(caught.value)


@pytest.mark.parametrize("pair", [
    ("Model-A", "model_a"), ("model-a", "MODEL-A"), ("x-y-z", "x_y_z"),
    ("a-b_c", "a_b-c")])
def test_normalized_variants_rejected(pair):
    with pytest.raises(ValueError):
        validate_gateway_config(_config(**{pair[0]: 1, pair[1]: 1}))


def test_collision_with_primary_rejected():
    config = GatewayConfig(
        upstream="http://127.0.0.1:9", provider_id="free-inference",
        upstreams={"FREE_INFERENCE": "http://127.0.0.1:8"})
    with pytest.raises(ValueError):
        validate_gateway_config(config)


def test_unrelated_and_exact_names_still_valid():
    validate_gateway_config(_config(**{"model-a": 1, "model-b": 1, "dev": 1}))
    assert environment_namespace("model-a") == "MODEL_A"
    # '.' is not an environment-variable character and is not aliased.
    validate_gateway_config(_config(**{"model.a": 1, "model_a": 1}))


def test_hot_reload_rejects_before_publication():
    manager = ConfigManager(_config(**{"model-a": 1}))
    generation = manager.generation
    with pytest.raises(ConfigValidationError):
        manager.install(_config(**{"model-a": 1, "model_a": 1}))
    assert manager.generation == generation
    assert set(manager.config.upstreams) == {"model-a"}
