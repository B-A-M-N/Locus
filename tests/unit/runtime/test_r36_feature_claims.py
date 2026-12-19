"""LOC-R36: optional-feature claims must match execution (review finding 12).

Covers the unified feature-status projection for adaptive capacity
(disabled/shadow/enforce), the generation-bound vector worker check, and the
partial predictive-preservation claim. Real ``GatewayConfig`` and
``RuntimeGeneration`` objects throughout -- no fabricated flags.
"""
from __future__ import annotations

from types import SimpleNamespace

from gateway.config import GatewayConfig
from gateway.runtime.context import RuntimeGeneration
from gateway.runtime.feature_status import build_feature_status


def _generation(config: GatewayConfig, *, number: int = 1,
                controllers: dict | None = None) -> RuntimeGeneration:
    return RuntimeGeneration(
        generation=number,
        config=config,
        transport_backend="python",
        controllers=controllers if controllers is not None else {},
    )


# --- 1. Adaptive capacity: disabled / shadow / enforce ----------------------


def test_adaptive_disabled_is_not_operational():
    config = GatewayConfig(adaptive_capacity_mode="disabled")
    status = build_feature_status(
        active_config=config,
        active_generation=_generation(config),
        batch_policy={},
    )
    entry = status["adaptive_capacity"]
    assert entry["enabled"] is False
    assert entry["operational"] is False
    assert "adaptive_capacity_mode=disabled" in entry["detail"]
    # Shadow-only marker must not appear for a disabled mode.
    assert entry.get("observing") is False


def test_adaptive_shadow_reports_observing_not_operational():
    config = GatewayConfig(adaptive_capacity_mode="shadow")
    status = build_feature_status(
        active_config=config,
        active_generation=_generation(config),
        batch_policy={},
    )
    entry = status["adaptive_capacity"]
    assert entry["enabled"] is True
    assert entry["operational"] is False
    assert entry["observing"] is True
    assert "adaptive_capacity_mode=shadow" in entry["detail"]


def test_adaptive_enforce_without_controller_evidence_is_not_operational():
    # enforce mode with no controllers (or controllers not fenced to this
    # generation) is a configuration word, not an operational fact.
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    status = build_feature_status(
        active_config=config,
        active_generation=_generation(config, number=3),
        batch_policy={},
    )
    entry = status["adaptive_capacity"]
    assert entry["enabled"] is True
    assert entry["operational"] is False
    assert "adaptive_capacity_mode=enforce" in entry["detail"]


def test_adaptive_enforce_with_fenced_controller_evidence_is_operational():
    from gateway.admission_controller import AdmissionController

    config = GatewayConfig(adaptive_capacity_mode="enforce")
    controller = AdmissionController(config)
    generation = _generation(config, number=1, controllers={"p": controller})
    # Not yet fenced to this generation -> still no evidence.
    pre = build_feature_status(
        active_config=config, active_generation=generation, batch_policy={})
    assert pre["adaptive_capacity"]["operational"] is False

    # Publication fences the controller (publish_runtime_generation). With no
    # installed mutator and no applied adjustment there is still no evidence.
    controller.publish_runtime_generation(1)
    no_authority = build_feature_status(
        active_config=config, active_generation=generation, batch_policy={})
    assert no_authority["adaptive_capacity"]["operational"] is False

    # An installed capacity mutation authority (Go-authoritative serving,
    # installed by admission_publication) is the generation-bound evidence.
    class _Mutator:
        def apply_target_limit(self, controller, target_key, limit):
            return True

    controller.install_capacity_authority(_Mutator(), "go")
    status = build_feature_status(
        active_config=config, active_generation=generation, batch_policy={})
    entry = status["adaptive_capacity"]
    assert entry["operational"] is True
    assert "enforce_controller_generation=1" in entry["detail"]


def test_adaptive_enforce_stale_generation_controller_is_not_operational():
    from gateway.admission_controller import AdmissionController

    class _Mutator:
        def apply_target_limit(self, controller, target_key, limit):
            return True

    config = GatewayConfig(adaptive_capacity_mode="enforce")
    controller = AdmissionController(config)
    controller.publish_runtime_generation(1)
    controller.install_capacity_authority(_Mutator(), "go")
    # The generation advanced (reload): the old controller's fence no longer
    # matches, so its evidence must be invalidated.
    status = build_feature_status(
        active_config=config,
        active_generation=_generation(config, number=2,
                                      controllers={"p": controller}),
        batch_policy={},
    )
    assert status["adaptive_capacity"]["operational"] is False


def test_adaptive_enforce_applied_adjustment_is_operational_evidence():
    from gateway.admission_controller import AdmissionController

    # Python-authority enforce: a controller fenced to this generation whose
    # planner has actually applied an adjustment proves enforcement ran.
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    controller = AdmissionController(config)
    controller.publish_runtime_generation(1)
    controller._last_capacity_adjustment["m1"] = {
        "scope": "m1", "previous_limit": 2, "new_limit": 4, "applied": True,
    }
    status = build_feature_status(
        active_config=config,
        active_generation=_generation(config, number=1,
                                      controllers={"p": controller}),
        batch_policy={},
    )
    assert status["adaptive_capacity"]["operational"] is True


# --- 2. Vector worker: generation-bound check projection --------------------


def test_vector_worker_projection_shape_and_unavailable_reason():
    config = GatewayConfig(
        transport_backend="vector",
        vector_transport_socket="/tmp/fixture.sock",
        vector_transport_expected_uid=0,
    )
    generation = RuntimeGeneration(
        generation=5,
        config=config,
        transport_backend="vector",
        vector_transport_socket=config.vector_transport_socket,
        vector_transport_expected_uid=0,
    )
    status = build_feature_status(active_config=config,
                                  active_generation=generation)
    entry = status["vector_transport"]
    # Socket configured + backend active -> enabled/wired, but NO worker check
    # exists in the codebase, so the worker claim is explicitly unavailable
    # and the feature is not operational.
    assert entry["enabled"] is True
    assert entry["runtime_wired"] is True
    assert entry["operational"] is False
    assert "unavailable_no_worker_check" in entry["detail"]
    assert "generation=5" in entry["detail"]


def test_vector_worker_projection_binds_to_generation():
    config = GatewayConfig(
        transport_backend="vector",
        vector_transport_socket="/tmp/fixture.sock",
    )
    gen3 = RuntimeGeneration(
        generation=3, config=config, transport_backend="vector",
        vector_transport_socket=config.vector_transport_socket,
    )
    status3 = build_feature_status(active_config=config, active_generation=gen3)
    assert "generation=3" in status3["vector_transport"]["detail"]
    # After a generation change (restart / UID / socket change) the projection
    # reports the NEW generation, invalidating any stale check.
    gen4 = RuntimeGeneration(
        generation=4, config=config, transport_backend="vector",
        vector_transport_socket=config.vector_transport_socket,
    )
    status4 = build_feature_status(active_config=config, active_generation=gen4)
    assert "generation=4" in status4["vector_transport"]["detail"]
    assert "generation=3" not in status4["vector_transport"]["detail"]


def test_vector_worker_never_reads_a_manual_flag():
    # Even if a generation object carries a manually asserted
    # ``vector_worker_verified`` flag, the projection must ignore it: no
    # producer ever wrote that attribute.
    config = GatewayConfig(
        transport_backend="vector",
        vector_transport_socket="/tmp/fixture.sock",
    )
    generation = SimpleNamespace(
        generation=2,
        config=config,
        transport_backend="vector",
        vector_transport_socket=config.vector_transport_socket,
        vector_transport_expected_uid=0,
        vector_worker_verified=True,  # unsupported manual flag
    )
    status = build_feature_status(active_config=config,
                                  active_generation=generation)
    assert status["vector_transport"]["operational"] is False
    assert "unavailable_no_worker_check" in status["vector_transport"]["detail"]


def test_vector_worker_projection_on_python_backend():
    config = GatewayConfig()
    status = build_feature_status(
        active_config=config, active_generation=_generation(config))
    assert status["vector_transport"]["enabled"] is False
    assert status["vector_transport"]["operational"] is False


# --- 3. Predictive preservation: partial until an owner is wired ------------


def test_predictive_preservation_reports_partial_until_wired():
    from gateway.context.preservation import (
        CachePreservationController,
        CachePreservationPolicy,
    )

    # Even with an enabled config AND a live controller pinned to the
    # generation, no gateway caller schedules or runs preservation work
    # (verified: zero callers of schedule_if_eligible / run_due_once in
    # gateway/), so the claim stays partial and not operational.
    config = GatewayConfig(cache_preservation_enabled=True)
    controller = CachePreservationController(
        policy=CachePreservationPolicy(enabled=True))
    generation = RuntimeGeneration(
        generation=1,
        config=config,
        transport_backend="python",
        cache_preservation_enabled=True,
        preservation_controller=controller,
    )
    status = build_feature_status(active_config=config,
                                  active_generation=generation)
    entry = status["predictive_preservation"]
    assert entry["enabled"] is True
    assert entry["implemented"] is True
    assert entry["implementation"] == "partial"
    assert entry["runtime_wired"] is False
    assert entry["operational"] is False
    assert entry["partial"] is True
    assert entry["reason"] == "no_qualified_provider_path"


def test_predictive_preservation_partial_when_disabled_default():
    config = GatewayConfig()
    status = build_feature_status(
        active_config=config, active_generation=_generation(config))
    entry = status["predictive_preservation"]
    assert entry["enabled"] is False
    assert entry["operational"] is False
    assert entry["partial"] is True
    assert entry["reason"] == "no_qualified_provider_path"


# --- 4. Qualification receipts still dominate -------------------------------


def test_adaptive_and_preservation_qualification_states_default_pending():
    config = GatewayConfig()
    status = build_feature_status(
        active_config=config, active_generation=_generation(config))
    assert status["adaptive_capacity"]["synthetic_qualification"] == "pending"
    assert status["adaptive_capacity"]["live_qualification"] == "pending"
    assert (
        status["predictive_preservation"]["synthetic_qualification"] == "pending"
    )
