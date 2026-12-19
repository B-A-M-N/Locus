"""Tests for throughput-guided adaptive capacity planning, consolidated background caps,
and secondary cost routing preference.
"""

from __future__ import annotations

import collections
import time
from typing import Any, Dict, List, Optional

import pytest

from gateway.config import GatewayConfig, RouteContext
from gateway.admission_route_state import CapacityObservation
from gateway.admission_controller import AdmissionController
from gateway.admission_capacity_planner import CapacityPlanner, CapacityDecision
from gateway.admission_shared import SharedAdmissionBudget
from gateway.models.capabilities import ModelCapabilities
from gateway.models.registry import ModelRegistry, ModelSpec
from gateway.router.policy import RoutingPolicy
from gateway.router.resolver import Router
from gateway.accounting.pricing import ModelPrice, PriceTable


def _clock_factory(start: float = 1000.0):
    current = [start]

    def _clock() -> float:
        return current[0]

    def _advance(seconds: float) -> None:
        current[0] += max(0.0, seconds)

    return _clock, _advance


def test_shadow_mode_computes_recommendation_without_mutating_limits():
    """Shadow mode computes explainable recommendations without mutating active controller limits."""
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="test-prov",
        max_concurrent_global=16,
        max_concurrent_per_model=4,
        model_max_concurrent=8,
        adaptive_capacity_mode="shadow",
        latency_baseline_min_samples=4,
        latency_baseline_window=16,
        declared_models=("test-model",),
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner
    assert planner is not None
    assert planner.mode == "shadow"
    model = "test-model"

    # Initial limit is 4
    assert ctl._model_limit(model) == 4

    # Feed successful observations with reported tokens
    for i in range(10):
        advance(0.5)
        ctl.report_success(
            model=model,
            latency_seconds=0.2,
            output_tokens=100,
            time_to_first_token_seconds=0.05,
            concurrency_at_dispatch=2,
            queue_wait_ms=10.0,
            workload_class="interactive",
        )

    # In shadow mode, planner.apply_decision MUST ALWAYS return False
    target_key = ctl._model_key(model)
    dec = planner.get_last_decision(target_key)
    assert dec is not None
    assert dec.mode == "shadow"
    assert not planner.apply_decision(dec, ctl)

    # Status exposes shadow recommendation
    status = ctl.get_status()
    model_status = status["model_capacity"].get(model)
    assert model_status is not None
    assert model_status["capacity_mode"] == "shadow"
    # Decision was evaluated
    assert model_status["last_capacity_decision"] is not None
    decision = model_status["last_capacity_decision"]
    assert decision["mode"] == "shadow"
    assert decision["confidence"] > 0.5


def test_enforce_mode_is_only_mutator_and_requires_unique_target_ownership():
    """Planner enforcement does not mutate a model without unique target ownership."""
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="test-prov",
        max_concurrent_global=16,
        max_concurrent_per_model=2,
        model_max_concurrent=8,
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=1.0,
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner
    assert planner.mode == "enforce"
    model = "test-model"
    model_key = ctl._model_key(model)

    assert ctl._model_limit(model) == 2

    # Provide observations showing clean throughput at higher concurrency
    for i in range(8):
        advance(1.5)
        ctl.report_success(
            model=model,
            latency_seconds=0.2,
            output_tokens=200,
            time_to_first_token_seconds=0.04,
            concurrency_at_dispatch=2,
            queue_wait_ms=5.0,
            workload_class="standard",
        )

    # No unique executable target is registered for this bare model, so the
    # planner must fail closed instead of applying a model-level decision.
    assert ctl._model_limit(model) == 2
    status = ctl.get_status()
    assert status["capacity_mutation_authority"] == "phase2_planner"
    assert status["adaptive_capacity_planner_mode"] == "enforce"


def test_throughput_plateau_detection_contracts_concurrency():
    """Detects when higher concurrency yields no throughput gain while inflating queue/latency."""
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce", latency_contraction_hold_seconds=0.0),
        clock=clock,
    )
    target = "saturated-model"

    # Concurrency 2: 200 tokens in 0.2s = 1000 tokens/sec
    for _ in range(5):
        advance(0.1)
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome="success",
                admission_concurrency=2,
                dispatch_concurrency=2,
                queue_wait_ms=5.0,
                upstream_service_ms=200.0,
                output_tokens=200,
                observed_at=clock(),
            )
        )

    # Concurrency 4: 200 tokens in 0.5s = 400 tokens/sec (plateau / degradation!)
    for _ in range(5):
        advance(0.1)
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome="success",
                admission_concurrency=4,
                dispatch_concurrency=4,
                queue_wait_ms=50.0,
                upstream_service_ms=500.0,
                output_tokens=200,
                observed_at=clock(),
            )
        )

    decision = planner.evaluate(target, current_limit=4, model_ceiling=8)
    assert decision.action == "contract"
    assert decision.reason == "throughput_plateau_detected"
    assert decision.recommended_limit == 3


@pytest.mark.parametrize("candidate_tokens,candidate_duration,expected", [
    (200, 2.0, "rollback"),
    (200, 1.0, "promote"),
])
def test_capacity_experiment_uses_fresh_candidate_evidence(
        candidate_tokens, candidate_duration, expected):
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        max_concurrent_global=16,
        max_concurrent_per_model=8,
        model_max_concurrent=8,
    )
    planner = CapacityPlanner(config, clock=clock)
    ctl = AdmissionController(config, clock=clock)
    ctl._capacity_planner = planner
    target = "provider:account:staging:model:/v1/chat/completions"
    scope = ctl._model_key("model")
    ctl._model_limits[scope] = 8
    ctl.reconcile_scope_targets({scope: {target}})

    for _ in range(3):
        advance(0.1)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=8,
            dispatch_start_time=clock() - 1.0, dispatch_end_time=clock(),
            output_tokens=200, observed_at=clock(),
        ))
    contract = CapacityDecision(
        target_key=target, admission_scope=scope, current_limit=8,
        recommended_limit=4, action="contract", mode="enforce",
        confidence=0.9, expected_benefit="controlled candidate",
        reason="test_contraction", evaluated_at=clock(),
    )
    assert planner.apply_decision(contract, ctl)
    assert ctl._model_limit(scope) == 4

    # The post-change requests overlap in one measured experiment window,
    # matching the baseline's dispatch interval geometry. Eight attempts are
    # required before a candidate can be promoted.
    advance(candidate_duration * 2)
    for i in range(planner.MIN_EXPERIMENT_ATTEMPTS):
        dispatch_start = (
            planner.get_experiment_state(target)["started_at"]
            + (i // 4) * candidate_duration
        )
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=4,
            dispatch_start_time=dispatch_start,
            dispatch_end_time=dispatch_start + candidate_duration,
            output_tokens=candidate_tokens,
            observed_at=clock(),
        ))
    result = planner.evaluate(target, 4, 8, admission_scope=scope)
    if expected == "rollback":
        assert result.action == "rollback"
        assert result.recommended_limit == 8
        assert result.metrics["experiment"]["lifecycle"] == "ROLLED_BACK"
        assert planner.apply_decision(result, ctl)
        assert ctl._model_limit(scope) == 8
    else:
        assert result.action == "hold"
        assert result.recommended_limit == 4
        assert result.metrics["experiment"]["lifecycle"] == "PROMOTED"
        assert ctl._model_limit(scope) == 4


def test_pre_change_dispatches_cannot_promote_capacity_experiment():
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    planner = CapacityPlanner(config, clock=clock)
    ctl = AdmissionController(config, clock=clock)
    ctl._capacity_planner = planner
    target = "provider:account:staging:model:/v1/chat/completions"
    scope = ctl._model_key("model")
    ctl._model_limits[scope] = 8
    ctl.reconcile_scope_targets({scope: {target}})
    for _ in range(3):
        advance(0.1)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=8,
            dispatch_start_time=clock() - 1.0, dispatch_end_time=clock(),
            output_tokens=200, observed_at=clock(),
        ))
    probe = CapacityDecision(
        target_key=target, admission_scope=scope, current_limit=8,
        recommended_limit=4, action="contract", mode="enforce",
        confidence=0.9, expected_benefit="controlled candidate",
        reason="test_contraction", evaluated_at=clock(),
    )
    assert planner.apply_decision(probe, ctl)
    started_at = planner.get_experiment_state(target)["started_at"]

    # All provider work began before the adjustment; only the completion is
    # observed after it. It must not count as candidate evidence.
    for _ in range(3):
        advance(0.2)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=4,
            dispatch_start_time=started_at - 0.1,
            dispatch_end_time=clock(), output_tokens=500,
            observed_at=clock(),
        ))
    decision = planner.evaluate(target, 4, 8, admission_scope=scope)
    assert decision.action == "hold"
    assert decision.reason == "capacity_experiment_collecting_fresh_evidence"
    assert decision.metrics["experiment"]["fresh_sample_count"] == 0
    assert decision.metrics["experiment"]["fresh_success_with_tokens"] == 0
    assert planner.get_experiment_state(target)["state"] == "PROBING"


def test_reconstructed_candidate_intervals_cannot_promote_experiment():
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    planner = CapacityPlanner(config, clock=clock)
    ctl = AdmissionController(config, clock=clock)
    ctl._capacity_planner = planner
    target = "provider:account:staging:model:/v1/chat/completions"
    scope = ctl._model_key("model")
    ctl._model_limits[scope] = 8
    ctl.reconcile_scope_targets({scope: {target}})
    for _ in range(3):
        advance(0.1)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=8,
            dispatch_start_time=clock() - 1.0, dispatch_end_time=clock(),
            output_tokens=200, observed_at=clock(),
        ))
    assert planner.apply_decision(CapacityDecision(
        target_key=target, admission_scope=scope, current_limit=8,
        recommended_limit=4, action="contract", mode="enforce",
        confidence=0.9, expected_benefit="controlled candidate",
        reason="test_contraction", evaluated_at=clock(),
    ), ctl)
    for _ in range(planner.MIN_EXPERIMENT_ATTEMPTS):
        advance(0.2)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=4,
            upstream_service_ms=1000, output_tokens=200, observed_at=clock(),
        ))
    result = planner.evaluate(target, 4, 8, admission_scope=scope)
    assert result.action == "hold"
    assert result.metrics["experiment"]["fresh_sample_count"] == 0
    assert result.metrics["experiment"]["lifecycle"] == "EVALUATING"


def test_measured_provider_errors_are_target_attributed_and_roll_back_candidate():
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    planner = CapacityPlanner(config, clock=clock)
    ctl = AdmissionController(config, clock=clock)
    ctl._capacity_planner = planner
    target = "provider:account:staging:model:/v1/chat/completions"
    scope = ctl._model_key("model")
    ctl._model_limits[scope] = 8
    ctl.reconcile_scope_targets({scope: {target}})
    for _ in range(3):
        advance(0.1)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", endpoint="/v1/chat/completions",
            model="model", workload_class="standard", outcome="success",
            concurrency_at_dispatch=8, dispatch_start_time=clock() - 1.0,
            dispatch_end_time=clock(), output_tokens=200, observed_at=clock(),
        ))
    decision = CapacityDecision(
        target_key=target, admission_scope=scope, current_limit=8,
        recommended_limit=4, action="contract", mode="enforce",
        confidence=0.9, expected_benefit="controlled candidate",
        reason="test_contraction", evaluated_at=clock(),
    )
    assert planner.apply_decision(decision, ctl)
    started_at = planner.get_experiment_state(target)["started_at"]
    advance(0.5)
    for _ in range(3):
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", endpoint="/v1/chat/completions",
            model="model", workload_class="standard", outcome="success",
            concurrency_at_dispatch=4, dispatch_start_time=started_at + 0.1,
            dispatch_end_time=clock(), output_tokens=200, observed_at=clock(),
        ))
    for _ in range(10):
        ctl.report_429(
            model="model", scope="model", target_key=target,
            provider="provider", account="account", environment="staging",
            endpoint="/v1/chat/completions", workload_class="standard",
            dispatch_concurrency=2, dispatch_start_time=started_at + 0.2,
            dispatch_end_time=clock(),
        )
    observations = list(planner._observations[target])
    error = observations[-1]
    assert error.outcome == "429"
    assert error.target_key == target
    assert error.interval_provenance == "measured"
    assert error.concurrency_at_dispatch == 2

    result = planner.evaluate(target, 4, 8, admission_scope=scope)
    assert result.action == "rollback"
    assert result.metrics["experiment"]["candidate_error_rate"] == pytest.approx(0.7692)


def test_inconclusive_capacity_experiment_restores_previous_limit():
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        max_concurrent_global=16,
        max_concurrent_per_model=8,
        model_max_concurrent=8,
    )
    planner = CapacityPlanner(config, clock=clock)
    ctl = AdmissionController(config, clock=clock)
    ctl._capacity_planner = planner
    target = "provider:account:staging:model:/v1/chat/completions"
    scope = ctl._model_key("model")
    ctl._model_limits[scope] = 8
    ctl.reconcile_scope_targets({scope: {target}})
    for _ in range(3):
        advance(0.1)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=8,
            dispatch_start_time=clock() - 1.0, dispatch_end_time=clock(),
            output_tokens=200, observed_at=clock(),
        ))
    probe = CapacityDecision(
        target_key=target, admission_scope=scope, current_limit=8,
        recommended_limit=4, action="contract", mode="enforce",
        confidence=0.9, expected_benefit="controlled candidate",
        reason="test_contraction", evaluated_at=clock(),
    )
    assert planner.apply_decision(probe, ctl)
    active = [ctl.acquire("active-%d" % i, model="model", target_key=target)
              for i in range(4)]
    assert all(ticket is not None for ticket in active)
    queued = ctl.request_admission("queued", model="model", target_key=target,
                                   timeout=planner.MAX_EXPERIMENT_SECONDS + 60)
    assert not queued.is_set()
    advance(planner.MAX_EXPERIMENT_SECONDS + 1)
    ctl.set_target_capacity_override(target, "model", 4, 60,
                                     "operator qualification hold")
    decision = planner.evaluate(target, 4, 8, admission_scope=scope)
    assert decision.metrics["experiment"]["lifecycle"] == "INCONCLUSIVE"
    assert not planner.apply_decision(decision, ctl)
    assert planner.get_experiment_state(target)["state"] == "ROLLBACK_PENDING"
    with ctl._condition:
        ctl._try_admit_next()
    assert ctl._model_limit(scope) == 4
    assert planner.get_experiment_state(target)["state"] == "ROLLBACK_PENDING"
    ctl.clear_target_capacity_override(target, "test complete")
    with ctl._condition:
        ctl._try_admit_next()
    assert ctl._model_limit(scope) == 8
    assert queued.is_set()
    for i, ticket in enumerate(active):
        ctl.release("active-%d" % i, model="model", ticket=ticket)
    ctl.release("queued", model="model", ticket=queued)


def test_expired_experiment_rolls_back_before_immediate_admission():
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        max_concurrent_global=16,
        max_concurrent_per_model=8,
        model_max_concurrent=8,
    )
    planner = CapacityPlanner(config, clock=clock)
    ctl = AdmissionController(config, clock=clock)
    ctl._capacity_planner = planner
    target = "provider:account:staging:model:/v1/chat/completions"
    scope = ctl._model_key("model")
    ctl._model_limits[scope] = 8
    ctl.reconcile_scope_targets({scope: {target}})
    for _ in range(3):
        advance(0.1)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=8,
            dispatch_start_time=clock() - 1.0, dispatch_end_time=clock(),
            output_tokens=200, observed_at=clock(),
        ))
    contraction = CapacityDecision(
        target_key=target, admission_scope=scope, current_limit=8,
        recommended_limit=4, action="contract", mode="enforce",
        confidence=0.9, expected_benefit="controlled candidate",
        reason="test_contraction", evaluated_at=clock(),
    )
    assert planner.apply_decision(contraction, ctl)
    advance(planner.MAX_EXPERIMENT_SECONDS + 1)
    ticket = ctl.request_admission("serialized", model="model",
                                   target_key=target, timeout=1)
    assert ticket is not None and ticket.is_set()
    assert ctl._model_limit(scope) == 8
    assert planner.get_experiment_state(target) is None
    ctl.release("serialized", model="model", ticket=ticket)


def test_planner_holds_when_concurrency_cohorts_have_different_workload_mix():
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce"), clock=clock)
    for concurrency, workload in [(2, "standard")] * 4 + [(4, "interactive")] * 4:
        advance(0.1)
        planner.record_observation(CapacityObservation(
            target_key="mix-model", workload_class=workload, outcome="success",
            dispatch_concurrency=concurrency, upstream_service_ms=100,
            output_tokens=100, observed_at=clock(),
        ))
    result = planner.evaluate("mix-model", 4, 8)
    assert result.action == "hold"
    assert result.reason == "workload_composition_incomparable"


def test_interactive_sla_degradation_alone_does_not_contract():
    """TTFT is diagnostic; it does not prove a lower cap improves throughput."""
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce"),
        clock=clock,
    )
    target = "interactive-model"

    # Observations with severe TTFT degradation (> 2000ms)
    for _ in range(6):
        advance(0.1)
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="interactive",
                outcome="success",
                admission_concurrency=4,
                dispatch_concurrency=4,
                queue_wait_ms=100.0,
                first_semantic_ms=2500.0,  # 2.5s TTFT!
                upstream_service_ms=3000.0,
                output_tokens=50,
                observed_at=clock(),
            )
        )

    decision = planner.evaluate(target, current_limit=4, model_ceiling=8)
    assert decision.action == "hold"
    assert decision.metrics["interactive_sla_exceeded"] is True
    assert decision.recommended_limit == 4


def test_queue_collapse_at_floor_triggers_bounded_step_up_probe():
    clock, advance = _clock_factory(1000.0)
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce"), clock=clock)
    target = "provider:account:staging:model:/v1/chat/completions"
    for i in range(3):
        advance(1.0)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=1,
            dispatch_start_time=clock() - 1, dispatch_end_time=clock(),
            output_tokens=80, observed_at=clock(), queue_wait_ms=250.0,
        ))
    for _ in range(3):
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="queue_timeout", admission_concurrency=1,
            queue_wait_ms=25000.0, observed_at=clock(),
        ))
    # Historical concurrency 2 produced worse throughput. Floor pressure must
    # still be surfaced as a bounded re-evaluation rather than hidden by that
    # pooled comparison.
    for _ in range(3):
        advance(1.0)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=2,
            dispatch_start_time=clock() - 2, dispatch_end_time=clock(),
            output_tokens=40, observed_at=clock(), queue_wait_ms=20000.0,
        ))
    decision = planner.evaluate(
        target, current_limit=1, model_ceiling=8, queue_depth=4,
        queue_timeout_rate=0.25,
    )
    assert decision.action == "explore_up"
    assert decision.reason == "queue_collapse_re_evaluation"
    assert decision.recommended_limit == 2


def test_floor_probe_is_blocked_during_rate_limit_or_open_circuit():
    clock, advance = _clock_factory(1000.0)
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce"), clock=clock)
    target = "provider:account:staging:model:/v1/chat/completions"
    for i in range(3):
        advance(1.0)
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="success", concurrency_at_dispatch=1,
            dispatch_start_time=clock() - 1, dispatch_end_time=clock(),
            output_tokens=80, observed_at=clock(), queue_wait_ms=250.0,
        ))
    for _ in range(3):
        planner.record_observation(CapacityObservation(
            target_key=target, provider="provider", account="account",
            environment="staging", model="model", workload_class="standard",
            outcome="queue_timeout", admission_concurrency=1,
            queue_wait_ms=25000.0, observed_at=clock(),
        ))
    decision = planner.evaluate(
        target, current_limit=1, model_ceiling=8, queue_depth=4,
        queue_timeout_rate=0.25, probe_block_reason="model_rate_limit",
    )
    assert decision.action == "hold"
    assert decision.reason == "recovery_probe_blocked_model_rate_limit"
    assert decision.recommended_limit == 1


def test_background_concurrency_cap_and_foreground_protection():
    """max_concurrent_background caps background work while foreground work admits normally."""
    config = GatewayConfig(
        max_concurrent_global=8,
        max_concurrent_per_client=8,
        max_concurrent_per_model=8,
        model_max_concurrent=8,
        max_concurrent_background=2,
    )
    ctl = AdmissionController(config)

    # 1. Admit two background requests (priority 2)
    t1 = ctl.request_admission("bg-client-1", priority=2, timeout=0.1)
    assert ctl.wait_for_admission(t1, 0.1)
    t2 = ctl.request_admission("bg-client-2", priority=2, timeout=0.1)
    assert ctl.wait_for_admission(t2, 0.1)
    assert ctl._active_count == 2

    # 2. Third background request must be blocked by background capacity
    t3 = ctl.request_admission("bg-client-3", priority=2, timeout=0.05)
    assert not ctl.wait_for_admission(t3, 0.05)
    readiness = ctl.retry_readiness("bg-client-3", priority=2)
    assert readiness["rejection_reason"] == "background_capacity"

    # 3. Foreground request (priority 0) and interactive request (priority 1) MUST still be admitted
    fg = ctl.request_admission("fg-client", priority=0, timeout=0.1)
    assert ctl.wait_for_admission(fg, 0.1)
    assert ctl._active_count == 3

    interactive = ctl.request_admission("inter-client", priority=1, timeout=0.1)
    assert ctl.wait_for_admission(interactive, 0.1)
    assert ctl._active_count == 4

    # Release
    ctl.release("fg-client", priority=0, ticket=fg)
    ctl.release("inter-client", priority=1, ticket=interactive)
    ctl.release("bg-client-1", priority=2, ticket=t1)
    ctl.release("bg-client-2", priority=2, ticket=t2)
    assert ctl._active_count == 0


def test_shared_admission_budget_background_cap_hierarchy():
    """SharedAdmissionBudget enforces background capacity atomically across controllers."""
    config = GatewayConfig(
        max_concurrent_global=10,
        max_concurrent_per_client=10,
        max_concurrent_background=1,
    )
    budget = SharedAdmissionBudget(config)

    # Reserve 1 background slot
    dec1 = budget.decide("client-a", "prov-a", "model-a", is_background=True)
    assert dec1.reservation is not None
    assert budget._gateway_active == 1
    assert budget._background_active == 1

    # Second background reservation must fail with background_capacity
    dec2 = budget.decide("client-b", "prov-b", "model-b", is_background=True)
    assert dec2.reservation is None
    assert dec2.rejection_reason == "background_capacity"

    # Non-background request succeeds
    dec3 = budget.decide("client-c", "prov-a", "model-a", is_background=False)
    assert dec3.reservation is not None
    assert budget._gateway_active == 2

    # Release background
    budget.release(dec1.reservation)
    assert budget._gateway_active == 1
    assert budget._background_active == 0

    # Now background can be admitted again
    dec4 = budget.decide("client-b", "prov-b", "model-b", is_background=True)
    assert dec4.reservation is not None
    assert budget._background_active == 1

    budget.release(dec3.reservation)
    budget.release(dec4.reservation)
    assert budget._gateway_active == 0
    assert budget._background_active == 0


def test_secondary_cost_preference_orders_free_capacity_first():
    """When candidates offer comparable capabilities for an alias, free capacity is preferred first."""
    specs = [
        ModelSpec(
            model_id="paid-expensive",
            provider="paid_provider",
            account="prod",
            upstream_model_id="exp-model",
            aliases=("chat-fast",),
        ),
        ModelSpec(
            model_id="free-inference-model",
            provider="freeinference",
            account="prod",
            upstream_model_id="free-model",
            aliases=("chat-fast",),
        ),
        ModelSpec(
            model_id="paid-cheap",
            provider="paid_cheap_provider",
            account="prod",
            upstream_model_id="cheap-model",
            aliases=("chat-fast",),
        ),
    ]
    registry = ModelRegistry(specs)
    policy = RoutingPolicy()

    from decimal import Decimal
    rates = {
        "exp-model": ModelPrice(input_rate=Decimal("0.0001"), output_rate=Decimal("0.0002")),
        "cheap-model": ModelPrice(input_rate=Decimal("0.000001"), output_rate=Decimal("0.000002")),
    }
    price_table = PriceTable(provider="paid", version="1", rates=rates)

    router = Router(registry, policy, price_table=price_table)

    # Resolve alias "chat-fast"
    decision = router.resolve("chat-fast")

    # free-inference-model MUST be preferred first because it is free
    assert decision.target.registry_model == "free-inference-model"


def test_explicit_operator_preferred_targets_overrides_cost_preference():
    """Explicit operator preferred_targets configuration always overrides secondary cost sorting."""
    specs = [
        ModelSpec(
            model_id="paid-expensive",
            provider="paid_provider",
            account="prod",
            upstream_model_id="exp-model",
            aliases=("chat-fast",),
        ),
        ModelSpec(
            model_id="free-inference-model",
            provider="freeinference",
            account="prod",
            upstream_model_id="free-model",
            aliases=("chat-fast",),
        ),
    ]
    registry = ModelRegistry(specs)
    # Operator explicitly preferred the paid model
    policy = RoutingPolicy(preferred_targets=("paid-expensive",))

    router = Router(registry, policy)
    decision = router.resolve("chat-fast")

    assert decision.target.registry_model == "paid-expensive"


def test_error_rate_exceeding_threshold_holds_for_safety_gate():
    """When error rate >= 10%, planner holds: circuits own safety, target unchanged."""
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce"),
        clock=clock,
    )
    target = "flapping-model"

    # Ingest 8 successes and 2 rate limits / 5xx errors (20% error rate)
    for _ in range(8):
        advance(0.1)
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome="success",
                admission_concurrency=4,
                dispatch_concurrency=4,
                queue_wait_ms=10.0,
                upstream_service_ms=200.0,
                output_tokens=100,
                observed_at=clock(),
            )
        )
    for err in ("429", "5xx"):
        advance(0.1)
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome=err,
                admission_concurrency=4,
                observed_at=clock(),
            )
        )

    decision = planner.evaluate(target, current_limit=4, model_ceiling=8)
    assert decision.action == "hold"
    assert decision.reason == "error_rate_requires_safety_gate"
    assert decision.recommended_limit == 4


def test_capacity_planner_lru_memory_bounding():
    """CapacityPlanner bounds tracked model keys to MAX_TRACKED_MODELS to prevent leaks."""
    from gateway.admission_route_state import MAX_TRACKED_MODELS
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="shadow"),
        clock=clock,
    )

    # Ingest observations across MAX_TRACKED_MODELS + 10 distinct models
    total_models = MAX_TRACKED_MODELS + 10
    for i in range(total_models):
        m = f"m-{i:04d}"
        planner.record_observation(
            CapacityObservation(
                target_key=m,
                workload_class="standard",
                outcome="success",
                observed_at=clock(),
            )
        )

    assert len(planner._lru) == MAX_TRACKED_MODELS
    assert len(planner._observations) == MAX_TRACKED_MODELS
    # Oldest model "m-0000" was evicted
    assert "m-0000" not in planner._lru
    assert "m-0000" not in planner._observations
    # Newest model is present
    assert f"m-{total_models - 1:04d}" in planner._lru


def test_priority_aging_prevents_permanent_background_starvation():
    """Background requests (priority 2) age over PRIORITY_AGING_SECONDS to prevent starvation."""
    from gateway.admission_shared_index import PRIORITY_AGING_SECONDS
    clock, advance = _clock_factory()
    config = GatewayConfig(
        max_concurrent_global=1,
        max_concurrent_per_client=10,
        max_concurrent_per_model=10,
        max_queue_size=10,
    )
    ctl = AdmissionController(config, clock=clock)

    # Occupy the single global slot with a long-running request
    occ = ctl.request_admission("occ-client", priority=0, timeout=1.0)
    assert ctl.wait_for_admission(occ, 0.1)
    assert ctl._active_count == 1

    # Queue a background request (priority 2) at t = 1000
    bg = ctl.request_admission("bg-client", priority=2, timeout=100.0)

    # Advance time by PRIORITY_AGING_SECONDS * 2 + 1 to age priority from 2 to 0
    advance(PRIORITY_AGING_SECONDS * 2 + 1.0)

    # Queue an interactive request (priority 1) at t = 1031
    inter = ctl.request_admission("inter-client", priority=1, timeout=100.0)

    # Release the occupying slot
    ctl.release("occ-client", priority=0, ticket=occ)

    # Because bg-client has aged to effective priority 0, it was admitted
    assert bg.is_set()
    assert not inter.is_set()

    ctl.release("bg-client", priority=2, ticket=bg)
    assert inter.is_set()
    ctl.release("inter-client", priority=1, ticket=inter)


# ==============================================================================
# Non-negotiable Regression Tests (Phase 2.1 Correctness Closure)
# ==============================================================================

def test_regression_concurrency_4_doubles_aggregate_tps_does_not_contract_plateau():
    """Scenario 1: Concurrency 4 doubles aggregate TPS but halves per-request TPS.
    Required behavior: Do not contract for a fabricated plateau.
    """
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce", latency_contraction_hold_seconds=0.0),
        clock=clock,
    )
    target = "scaling-model"

    # Concurrency 1: 3 sequential requests over [1000.0, 1003.0]
    # Each request takes 1.0s, produces 40 tokens -> aggregate TPS = 40.0, per-req TPS = 40.0
    for i in range(3):
        t_start = 1000.0 + float(i)
        t_end = t_start + 1.0
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome="success",
                admission_concurrency=1,
                dispatch_concurrency=1,
                upstream_service_ms=1000.0,
                generation_ms=1000.0,
                output_tokens=40,
                dispatch_start_time=t_start,
                dispatch_end_time=t_end,
                observed_at=t_end,
            )
        )

    # Concurrency 4: 4 parallel requests running during [1010.0, 1011.0]
    # Active wall-clock interval = 1.0s, each produces 20 tokens -> total = 80 tokens in 1.0s
    # Aggregate TPS = 80.0 (doubled!), per-req TPS = 20.0 (halved!)
    for _ in range(4):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome="success",
                admission_concurrency=4,
                dispatch_concurrency=4,
                upstream_service_ms=1000.0,
                generation_ms=1000.0,
                output_tokens=20,
                dispatch_start_time=1010.0,
                dispatch_end_time=1011.0,
                observed_at=1011.0,
            )
        )

    decision = planner.evaluate(target, current_limit=4, model_ceiling=8)
    # Aggregate throughput doubled from 40 to 80 TPS: MUST NOT contract for a fabricated plateau
    assert decision.action != "contract"
    assert decision.reason != "throughput_plateau_detected"
    assert decision.metrics.get("plateau_comparison") is not None
    comp = decision.metrics["plateau_comparison"]
    assert comp["low_aggregate_tps"] == 40.0
    assert comp["high_aggregate_tps"] == 80.0
    assert comp["low_per_request_tps"] == 40.0
    assert comp["high_per_request_tps"] == 20.0


def test_regression_same_observation_window_evaluated_repeatedly_is_idempotent():
    """Scenario 2: Same observation window evaluated repeatedly.
    Required behavior: No artificial gradient or confidence progression.
    """
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce"),
        clock=clock,
    )
    target = "idempotent-model"

    # Ingest baseline samples
    for i in range(8):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome="success",
                admission_concurrency=2,
                dispatch_concurrency=2,
                upstream_service_ms=500.0,
                output_tokens=100,
                observed_at=1000.0 + i * 0.5,
            )
        )

    first_decision = planner.evaluate(target, current_limit=2, model_ceiling=8)
    initial_streak = planner._consecutive_positive_gradients[target]

    # Repeatedly evaluate unchanged observations 25 times
    for _ in range(25):
        subsequent = planner.evaluate(target, current_limit=2, model_ceiling=8)
        assert subsequent.action == first_decision.action
        assert subsequent.reason == first_decision.reason
        assert subsequent.confidence == first_decision.confidence
        assert subsequent.recommended_limit == first_decision.recommended_limit

    # Streak must NOT have progressed without new observations
    assert planner._consecutive_positive_gradients[target] == initial_streak


def test_regression_missing_output_token_or_concurrency_evidence_holds():
    """Scenario 3: Missing output-token or concurrency evidence.
    Required behavior: Hold / insufficient evidence.
    """
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce"),
        clock=clock,
    )
    target = "missing-evidence-model"

    # Case A: 8 samples with missing output tokens
    for i in range(8):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome="success",
                admission_concurrency=2,
                dispatch_concurrency=2,
                upstream_service_ms=200.0,
                output_tokens=None,  # Missing!
                observed_at=1000.0 + i,
            )
        )

    decision = planner.evaluate(target, current_limit=2, model_ceiling=8)
    assert decision.action == "hold"
    assert decision.reason == "missing_measurements"
    assert decision.confidence == 0.0

    # Case B: Samples with missing concurrency
    target_b = "missing-concurrency-model"
    for i in range(8):
        planner.record_observation(
            CapacityObservation(
                target_key=target_b,
                workload_class="standard",
                outcome="success",
                admission_concurrency=1,
                dispatch_concurrency=None,
                concurrency_at_dispatch=None,  # Missing!
                upstream_service_ms=200.0,
                output_tokens=100,
                observed_at=1000.0 + i,
            )
        )

    decision_b = planner.evaluate(target_b, current_limit=2, model_ceiling=8)
    assert decision_b.action == "hold"
    assert decision_b.reason == "missing_measurements"
    assert decision_b.confidence == 0.0


def test_regression_one_provider_two_accounts_or_models_no_contamination():
    """Scenario 4: One provider, two accounts or models.
    Required behavior: No cross-target performance contamination.
    """
    clock, advance = _clock_factory()
    planner = CapacityPlanner(
        GatewayConfig(adaptive_capacity_mode="enforce"),
        clock=clock,
    )

    # Provider "alpha", Account "prod", Model "fast" has clean fast completions
    target_fast = "alpha:prod:fast"
    for i in range(8):
        planner.record_observation(
            CapacityObservation(
                target_key=target_fast,
                provider="alpha",
                account="prod",
                model="fast",
                workload_class="standard",
                outcome="success",
                admission_concurrency=2,
                dispatch_concurrency=2,
                upstream_service_ms=200.0,
                output_tokens=100,
                observed_at=1000.0 + i,
            )
        )

    # Provider "alpha", Account "staging", Model "slow" has 429 rate limit storms
    target_slow = "alpha:staging:slow"
    for i in range(8):
        planner.record_observation(
            CapacityObservation(
                target_key=target_slow,
                provider="alpha",
                account="staging",
                model="slow",
                workload_class="standard",
                outcome="429",
                admission_concurrency=2,
                dispatch_concurrency=2,
                observed_at=1000.0 + i,
            )
        )

    # Evaluate target_fast: must NOT be contaminated by target_slow's 429 errors
    dec_fast = planner.evaluate(target_fast, current_limit=2, model_ceiling=8)
    assert dec_fast.action != "contract"
    assert dec_fast.metrics["error_rate"] == 0.0

    # Evaluate target_slow: errors remain visible but do not lower its learned cap.
    dec_slow = planner.evaluate(target_slow, current_limit=4, model_ceiling=8)
    assert dec_slow.action == "hold"
    assert dec_slow.reason == "missing_measurements"
    assert dec_slow.metrics["error_rate"] == 1.0
    assert dec_slow.recommended_limit == 4


def test_regression_paid_provider_carefree_paid_never_classified_as_free():
    """Scenario 5: Paid provider named carefree_paid.
    Required behavior: Never classified as free.
    """
    from decimal import Decimal
    from gateway.accounting.pricing import ModelPrice, PriceTable

    spec = ModelSpec(
        model_id="carefree-gpt",
        provider="carefree_paid",
        account="acc1",
        upstream_model_id="gpt-4o",
        capabilities=ModelCapabilities(),
    )
    registry = ModelRegistry([spec])

    # Case A: Priced provider named carefree_paid
    price_table = PriceTable(
        version="v1",
        provider="carefree_paid",
        rates={
            "gpt-4o": ModelPrice(
                input_rate=Decimal("0.005"),
                output_rate=Decimal("0.015"),
            )
        },
    )
    router_priced = Router(
        registry,
        RoutingPolicy(),
        price_table=price_table,
    )
    tier, cost = router_priced._candidate_cost_rank("carefree-gpt")
    assert tier == 1  # Tier 1 (known priced), NOT Tier 0!
    assert cost > 0.0

    # Case B: Unpriced provider named carefree_paid
    router_unpriced = Router(
        registry,
        RoutingPolicy(),
        price_table=None,
    )
    tier_unpriced, _ = router_unpriced._candidate_cost_rank("carefree-gpt")
    assert tier_unpriced == 2  # Tier 2 (unknown / unpriced), NEVER Tier 0!


def test_regression_global_4_background_4_foreground_reserve_1_cannot_occupy_all_slots():
    """Scenario 6: Global cap 4, background cap 4, foreground reserve 1.
    Required behavior: Background cannot occupy all four slots.
    """
    config = GatewayConfig(
        max_concurrent_global=4,
        max_concurrent_per_client=10,
        max_concurrent_per_model=10,
        max_concurrent_background=4,
        foreground_reserve=1,
    )
    budget = SharedAdmissionBudget(config)

    # 1st, 2nd, and 3rd background requests: admitted
    r1 = budget.reserve("c1", "p1", "m1", is_background=True)
    assert r1 is not None
    r2 = budget.reserve("c1", "p1", "m1", is_background=True)
    assert r2 is not None
    r3 = budget.reserve("c1", "p1", "m1", is_background=True)
    assert r3 is not None

    assert budget._gateway_active == 3
    assert budget._background_active == 3

    # 4th background request: MUST FAIL because 1 slot is reserved for foreground!
    r4 = budget.reserve("c1", "p1", "m1", is_background=True)
    assert r4 is None
    assert budget.last_rejection_reason == "gateway_capacity"

    # Foreground request (is_background=False): CAN consume the 4th reserved slot
    fg = budget.reserve("c1", "p1", "m1", is_background=False)
    assert fg is not None
    assert budget._gateway_active == 4

    # Release one background request
    budget.release(r1)
    assert budget._gateway_active == 3
    assert budget._background_active == 2

    budget.release(r2)
    budget.release(r3)
    budget.release(fg)
    assert budget._gateway_active == 0
    assert budget._background_active == 0
    assert budget.accounting_anomalies == 0


def test_provider_cap_below_global_foreground_reserve_does_not_block_background():
    """Foreground headroom is global; provider ceilings apply independently."""
    config = GatewayConfig(
        max_concurrent_global=8,
        max_concurrent_per_client=8,
        max_concurrent_per_model=8,
        provider_limits={"small": 2, "large": 6},
        max_concurrent_background=6,
        foreground_reserve=4,
    )
    budget = SharedAdmissionBudget(config)
    first = budget.reserve("client", "small", "model", is_background=True)
    second = budget.reserve("client", "small", "model", is_background=True)
    other = budget.reserve("client", "large", "model", is_background=True)
    assert first is not None and second is not None and other is not None
    # The configured provider ceiling still applies, without subtracting the
    # global foreground reserve from that smaller provider's own capacity.
    denied = budget.reserve("client", "small", "model", is_background=True)
    assert denied is None
    assert budget.last_rejection_reason == "provider_capacity"
    for reservation in (first, second, other):
        budget.release(reservation)


def test_regression_concurrent_cancellation_retry_and_release_no_leaks():
    """Scenario 7: Concurrent cancellation, retry, and release.
    Required behavior: No leaked or double-released reservations.
    """
    import threading

    config = GatewayConfig(
        max_concurrent_global=8,
        max_concurrent_per_client=8,
        max_concurrent_per_model=8,
        max_concurrent_background=4,
        foreground_reserve=1,
    )
    budget = SharedAdmissionBudget(config)
    errors = []

    def _worker(thread_id: int):
        try:
            for i in range(20):
                is_bg = (i % 2 == 0)
                res = budget.reserve(f"client-{thread_id}", "prov", "mod", is_background=is_bg)
                if res is not None:
                    # Occasional simulated double release
                    budget.release(res)
                    if i % 5 == 0:
                        budget.release(res)  # Should safely increment anomaly without crashing
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=_worker, args=(t,)) for t in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    assert budget._gateway_active == 0
    assert budget._background_active == 0


def test_regression_shadow_mode_under_every_decision_type_zero_mutations():
    """Scenario 8: Shadow mode under every decision type.
    Required behavior: No active-capacity mutation.
    """
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="test-prov",
        max_concurrent_global=16,
        max_concurrent_per_model=4,
        model_max_concurrent=8,
        adaptive_capacity_mode="shadow",
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner
    assert planner.mode == "shadow"
    model = "shadow-model"
    model_key = ctl._model_key(model)

    assert ctl._model_limit(model) == 4

    # Test all possible decision actions in shadow mode
    decisions = [
        CapacityDecision(
            target_key=model_key,
            current_limit=4,
            recommended_limit=4,
            action="hold",
            mode="shadow",
            confidence=0.8,
            expected_benefit="hold",
            reason="capacity_stable",
        ),
        CapacityDecision(
            target_key=model_key,
            current_limit=4,
            recommended_limit=2,
            action="contract",
            mode="shadow",
            confidence=0.9,
            expected_benefit="contract on error",
            reason="error_rate_exceeded",
        ),
        CapacityDecision(
            target_key=model_key,
            current_limit=4,
            recommended_limit=3,
            action="contract",
            mode="shadow",
            confidence=0.85,
            expected_benefit="contract on plateau",
            reason="throughput_plateau_detected",
        ),
        CapacityDecision(
            target_key=model_key,
            current_limit=4,
            recommended_limit=3,
            action="contract",
            mode="shadow",
            confidence=0.85,
            expected_benefit="contract on ttft",
            reason="interactive_sla_degradation",
        ),
        CapacityDecision(
            target_key=model_key,
            current_limit=4,
            recommended_limit=5,
            action="explore_up",
            mode="shadow",
            confidence=0.8,
            expected_benefit="probe higher",
            reason="exploratory_probe",
        ),
        CapacityDecision(
            target_key=model_key,
            current_limit=4,
            recommended_limit=5,
            action="explore_up",
            mode="shadow",
            confidence=0.9,
            expected_benefit="explore gradient",
            reason="throughput_gradient_positive",
        ),
    ]

    for dec in decisions:
        # Must return False and NEVER mutate active limits
        applied = planner.apply_decision(dec, ctl)
        assert not applied
        assert ctl._model_limit(model) == 4
        assert ctl._model_limits.get(model_key, 4) == 4


def test_decision_freshness_re_evaluates_when_current_limit_changes():
    """Finding C: Cache hit must verify current_limit and model_ceiling match."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    planner = CapacityPlanner(config, clock=clock)
    target = "freshness-model"

    for i in range(8):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="interactive",
                outcome="success",
                dispatch_concurrency=2,
                concurrency_at_dispatch=2,
                upstream_service_ms=100.0,
                output_tokens=50,
                dispatch_start_time=1000.0 + i,
                dispatch_end_time=1000.1 + i,
                observed_at=1000.1 + i,
            )
        )

    # Initial evaluation with current_limit=4
    dec1 = planner.evaluate(target, current_limit=4, model_ceiling=8)
    assert dec1.current_limit == 4

    # Subsequent evaluation with current_limit=1 (e.g., after contraction or operator set)
    # MUST NOT return the cached decision evaluated for limit 4
    dec2 = planner.evaluate(target, current_limit=1, model_ceiling=8)
    assert dec2.current_limit == 1
    assert dec2 is not dec1


def test_decision_freshness_rejects_stale_decisions_at_mutation_boundary():
    """Finding C: apply_decision rejects decisions that expired or drifted from active limit."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(
        provider_id="test-prov",
        adaptive_capacity_mode="enforce",
        max_concurrent_per_model=4,
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner
    target = ctl._model_key("drift-model")

    # Stale age test
    dec_old = CapacityDecision(
        target_key=target,
        current_limit=4,
        recommended_limit=5,
        action="explore_up",
        mode="enforce",
        confidence=0.85,
        expected_benefit="probe",
        reason="exploratory_probe",
        evaluated_at=1000.0,
    )
    # Advance clock past MAX_DECISION_AGE_SECONDS (30.0s)
    advance(35.0)
    assert not planner.apply_decision(dec_old, ctl)

    # Limit drift test: decision evaluated for limit 4, but active limit changed to 2
    ctl._model_limits[target] = 2
    dec_drift = CapacityDecision(
        target_key=target,
        current_limit=4,  # doesn't match active limit 2
        recommended_limit=5,
        action="explore_up",
        mode="enforce",
        confidence=0.85,
        expected_benefit="probe",
        reason="exploratory_probe",
        evaluated_at=clock(),
    )
    assert not planner.apply_decision(dec_drift, ctl)
    assert ctl._model_limit("drift-model") == 2


def test_concurrency_provenance_unmeasured_concurrency_cannot_qualify_gradient():
    """Finding B: Missing physical dispatch concurrency produces hold/missing_measurements."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    planner = CapacityPlanner(config, clock=clock)
    target = "unmeasured-conc-model"

    for i in range(10):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="interactive",
                outcome="success",
                admission_concurrency=4,  # populated admission grant
                dispatch_concurrency=None,  # but unmeasured dispatch
                concurrency_at_dispatch=None,
                upstream_service_ms=100.0,
                output_tokens=100,
                dispatch_start_time=1000.0 + i,
                dispatch_end_time=1000.1 + i,
                observed_at=1000.1 + i,
            )
        )

    dec = planner.evaluate(target, current_limit=4, model_ceiling=8)
    assert dec.action == "hold"
    assert dec.reason == "missing_measurements"
    assert dec.confidence == 0.0
    assert dec.metrics.get("concurrency_provenance") == "none" or dec.metrics.get("has_concurrency") is False


def test_interval_provenance_reconstructed_intervals_capped_confidence():
    """Finding A: Reconstructed intervals cap confidence and cannot trigger high-confidence exploration."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    planner = CapacityPlanner(config, clock=clock)
    target_reconstructed = "reconstructed-model"

    # 12 samples (meets HIGH_CONFIDENCE_SAMPLES), but all intervals are reconstructed
    for i in range(12):
        planner.record_observation(
            CapacityObservation(
                target_key=target_reconstructed,
                workload_class="interactive",
                outcome="success",
                dispatch_concurrency=2,
                concurrency_at_dispatch=2,
                upstream_service_ms=100.0,
                output_tokens=100,
                dispatch_start_time=None,  # Missing direct timestamps!
                dispatch_end_time=None,
                observed_at=1000.0 + (i * 0.2),
            )
        )

    dec_recon = planner.evaluate(target_reconstructed, current_limit=2, model_ceiling=8)
    assert dec_recon.metrics.get("interval_provenance_ratio") == 0.0
    # Confidence MUST be capped strictly below MIN_EXPLORE_CONFIDENCE (0.70)
    assert dec_recon.confidence < 0.70
    assert dec_recon.confidence <= 0.65
    assert dec_recon.action == "hold"  # Cannot explore_up with low confidence!

    # Now with measured intervals:
    target_measured = "measured-model"
    for i in range(12):
        planner.record_observation(
            CapacityObservation(
                target_key=target_measured,
                workload_class="interactive",
                outcome="success",
                dispatch_concurrency=2,
                concurrency_at_dispatch=2,
                upstream_service_ms=100.0,
                output_tokens=100,
                dispatch_start_time=1000.0 + (i * 0.2),
                dispatch_end_time=1000.1 + (i * 0.2),
                observed_at=1000.1 + (i * 0.2),
            )
        )

    dec_meas = planner.evaluate(target_measured, current_limit=2, model_ceiling=8)
    assert dec_meas.metrics.get("interval_provenance_ratio") == 1.0
    assert dec_meas.confidence >= 0.70


def test_offline_qualification_parallel_starts_and_staggered_overlaps():
    """Offline qualification: Parallel starts and staggered execution intervals."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="shadow")
    planner = CapacityPlanner(config, clock=clock)
    target = "parallel-model"

    # 3 concurrent requests running simultaneously from t=1000.0 to t=1001.0 (1.0 sec)
    # each generating 100 tokens -> total 300 tokens in 1.0 wall-clock sec = 300 tokens/sec
    for i in range(3):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="standard",
                outcome="success",
                dispatch_concurrency=3,
                concurrency_at_dispatch=3,
                output_tokens=100,
                dispatch_start_time=1000.0,
                dispatch_end_time=1001.0,
                observed_at=1001.0,
            )
        )
    # 3 staggered requests: t=1001.0 to 1002.0, t=1001.5 to 1002.5, t=1002.0 to 1003.0
    # Union of intervals: [1001.0, 1003.0] -> 2.0 sec. Total tokens = 300 -> 150 tokens/sec
    planner.record_observation(
        CapacityObservation(
            target_key=target, workload_class="standard", outcome="success",
            dispatch_concurrency=2, concurrency_at_dispatch=2, output_tokens=100,
            dispatch_start_time=1001.0, dispatch_end_time=1002.0, observed_at=1002.0,
        )
    )
    planner.record_observation(
        CapacityObservation(
            target_key=target, workload_class="standard", outcome="success",
            dispatch_concurrency=2, concurrency_at_dispatch=2, output_tokens=100,
            dispatch_start_time=1001.5, dispatch_end_time=1002.5, observed_at=1002.5,
        )
    )
    planner.record_observation(
        CapacityObservation(
            target_key=target, workload_class="standard", outcome="success",
            dispatch_concurrency=2, concurrency_at_dispatch=2, output_tokens=100,
            dispatch_start_time=1002.0, dispatch_end_time=1003.0, observed_at=1003.0,
        )
    )

    advance(5.0)
    dec = planner.evaluate(target, current_limit=3, model_ceiling=8)
    assert dec.action == "hold"
    metrics = dec.metrics
    # Active wall-clock seconds is union: [1000.0, 1001.0] (1.0s) + [1001.0, 1003.0] (2.0s) = 3.0s total
    assert metrics["active_wall_clock_seconds"] == 3.0
    assert metrics["total_output_tokens"] == 600
    assert metrics["aggregate_tokens_per_sec"] == 200.0


def test_offline_qualification_idle_gaps_do_not_inflate_active_duration():
    """Offline qualification: Idle gaps between request bursts are not counted in active duration."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="shadow")
    planner = CapacityPlanner(config, clock=clock)
    target = "burst-gap-model"

    # Burst 1: 3 requests from t=1000.0 to 1001.0 (1.0s active)
    for i in range(3):
        planner.record_observation(
            CapacityObservation(
                target_key=target, workload_class="interactive", outcome="success",
                dispatch_concurrency=3, concurrency_at_dispatch=3, output_tokens=50,
                dispatch_start_time=1000.0, dispatch_end_time=1001.0, observed_at=1001.0,
            )
        )

    # 60-second idle gap!
    # Burst 2: 3 requests from t=1060.0 to 1061.0 (1.0s active)
    for i in range(3):
        planner.record_observation(
            CapacityObservation(
                target_key=target, workload_class="interactive", outcome="success",
                dispatch_concurrency=3, concurrency_at_dispatch=3, output_tokens=50,
                dispatch_start_time=1060.0, dispatch_end_time=1061.0, observed_at=1061.0,
            )
        )

    advance(65.0)
    dec = planner.evaluate(target, current_limit=3, model_ceiling=8)
    metrics = dec.metrics
    # Active duration must be 2.0s (1.0s + 1.0s), NOT 61.0s!
    assert metrics["active_wall_clock_seconds"] == 2.0
    assert metrics["total_output_tokens"] == 300
    assert metrics["aggregate_tokens_per_sec"] == 150.0


def test_offline_qualification_provider_errors_do_not_mutate_learned_target():
    """Provider safety gates handle errors; capacity planner preserves its target."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="shadow")
    planner = CapacityPlanner(config, clock=clock)
    target = "error-storm-model"

    # 6 successful requests followed by 2 429 errors (error rate = 2/8 = 25% >= 10%)
    for i in range(6):
        planner.record_observation(
            CapacityObservation(
                target_key=target, workload_class="interactive", outcome="success",
                dispatch_concurrency=4, concurrency_at_dispatch=4, output_tokens=100,
                dispatch_start_time=1000.0 + i, dispatch_end_time=1000.5 + i, observed_at=1000.5 + i,
            )
        )
    for i in range(2):
        planner.record_observation(
            CapacityObservation(
                target_key=target, workload_class="interactive", outcome="429",
                dispatch_concurrency=4, concurrency_at_dispatch=4,
                observed_at=1006.0 + i,
            )
        )

    dec = planner.evaluate(target, current_limit=4, model_ceiling=8)
    assert dec.action == "hold"
    assert dec.reason == "error_rate_requires_safety_gate"
    assert dec.recommended_limit == 4


def test_offline_qualification_mixed_workload_ttft_is_diagnostic_only():
    """Interactive TTFT is exposed while the planner keeps its learned target."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="shadow")
    planner = CapacityPlanner(config, clock=clock)
    target = "mixed-class-model"

    # 4 background requests with fast duration and high token throughput
    for i in range(4):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="background",
                outcome="success",
                dispatch_concurrency=4,
                concurrency_at_dispatch=4,
                output_tokens=500,
                first_semantic_ms=100.0,
                dispatch_start_time=1000.0 + i,
                dispatch_end_time=1001.0 + i,
                observed_at=1001.0 + i,
            )
        )

    # 3 interactive requests with degraded TTFT (> 2000ms SLA)
    for i in range(3):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="interactive",
                outcome="success",
                dispatch_concurrency=4,
                concurrency_at_dispatch=4,
                output_tokens=50,
                first_semantic_ms=3500.0,  # severely degraded interactive SLA
                dispatch_start_time=1004.0 + i,
                dispatch_end_time=1008.0 + i,
                observed_at=1008.0 + i,
            )
        )

    dec = planner.evaluate(target, current_limit=4, model_ceiling=8)
    assert dec.action == "hold"
    assert dec.recommended_limit == 4
    assert dec.metrics["interactive_sla_exceeded"] is True


def test_regression_cache_expiration_without_new_samples_does_not_advance_gradient():
    """Finding 2: Decision-cache expiration (30s) must NEVER advance gradient streak on unchanged evidence."""
    clock, advance = _clock_factory(1000.0)
    config = GatewayConfig(adaptive_capacity_mode="enforce")
    planner = CapacityPlanner(config, clock=clock)
    target = "gradient-hysteresis-model"

    # Ingest 12 samples: 6 at c=1 (20 TPS) and 6 at c=2 (50 TPS) -> clean positive gradient
    for i in range(6):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="interactive",
                outcome="success",
                dispatch_concurrency=1,
                concurrency_at_dispatch=1,
                output_tokens=50,
                dispatch_start_time=1000.0 + i,
                dispatch_end_time=1002.0 + i,
                observed_at=1002.0 + i,
            )
        )
    for i in range(6):
        planner.record_observation(
            CapacityObservation(
                target_key=target,
                workload_class="interactive",
                outcome="success",
                dispatch_concurrency=2,
                concurrency_at_dispatch=2,
                output_tokens=50,
                dispatch_start_time=1006.0 + i,
                dispatch_end_time=1007.0 + i,
                observed_at=1007.0 + i,
            )
        )

    # Initial evaluation: streak advances 0 -> 1, needs streak >= 2 -> action is "hold" / "awaiting_exploration_hysteresis"
    dec1 = planner.evaluate(target, current_limit=2, model_ceiling=8)
    assert dec1.action == "hold"
    assert dec1.reason == "awaiting_exploration_hysteresis"
    assert planner._consecutive_positive_gradients[target] == 1

    # Advance clock past MAX_DECISION_AGE_SECONDS (30.0s) without adding ANY new samples!
    advance(31.0)

    # Second evaluation: cache expired so it re-evaluates, BUT must NOT increment streak!
    dec2 = planner.evaluate(target, current_limit=2, model_ceiling=8)
    assert planner._consecutive_positive_gradients[target] == 1  # Streak MUST REMAIN 1!
    assert dec2.action == "hold"  # MUST NOT become explore_up!
    assert dec2.reason == "awaiting_exploration_hysteresis"

    # Now add 1 new qualified sample (evidence advances)
    planner.record_observation(
        CapacityObservation(
            target_key=target,
            workload_class="interactive",
            outcome="success",
            dispatch_concurrency=2,
            concurrency_at_dispatch=2,
            output_tokens=50,
            dispatch_start_time=1038.0,
            dispatch_end_time=1039.0,
            observed_at=1039.0,
        )
    )

    # Third evaluation: genuinely new evidence advances streak 1 -> 2 -> explore_up!
    dec3 = planner.evaluate(target, current_limit=2, model_ceiling=8)
    assert planner._consecutive_positive_gradients[target] == 2
    assert dec3.action == "explore_up"
    assert dec3.reason == "throughput_gradient_positive"
    assert dec3.recommended_limit == 3


def test_regression_admitted_request_waiting_for_execution_slot():
    """Finding 1: Admitted requests waiting for an execution slot do NOT count as physical dispatch concurrency."""
    from gateway.runtime.coordinator_attempt_execution import (
        _track_physical_dispatch_start,
        _track_physical_dispatch_end,
        _PHYSICAL_DISPATCH_ACTIVE,
    )
    from gateway.observability.logentry import RequestLogEntry

    model_key = "waiting-slot-model"
    _PHYSICAL_DISPATCH_ACTIVE[model_key] = 0

    log_entry = RequestLogEntry(
        request_id="test-req-1",
        model=model_key,
    )

    # 4 requests have been admitted by the admission controller
    log_entry.admission_concurrency = 4

    # But only 1 physical dispatch is active at the provider
    disp_conc = _track_physical_dispatch_start(model_key)
    log_entry.dispatch_concurrency = disp_conc
    try:
        assert log_entry.admission_concurrency == 4
        # Physical dispatch concurrency must be 1, NOT 4!
        assert log_entry.dispatch_concurrency == 1
    finally:
        _track_physical_dispatch_end(model_key)

    assert _PHYSICAL_DISPATCH_ACTIVE.get(model_key, 0) == 0
    assert model_key not in _PHYSICAL_DISPATCH_ACTIVE


def test_regression_overlapping_physical_attempts():
    """Finding 1: Physical attempt counters accurately track overlapping executions and decrement in finally."""
    from gateway.runtime.coordinator_attempt_execution import (
        _track_physical_dispatch_start,
        _track_physical_dispatch_end,
        _PHYSICAL_DISPATCH_ACTIVE,
    )

    model_key = "overlap-test-model"
    _PHYSICAL_DISPATCH_ACTIVE.pop(model_key, None)

    # Attempt 1 starts execution
    c1 = _track_physical_dispatch_start(model_key)
    assert c1 == 1
    assert _PHYSICAL_DISPATCH_ACTIVE[model_key] == 1

    # Attempt 2 starts while Attempt 1 is still executing
    c2 = _track_physical_dispatch_start(model_key)
    assert c2 == 2
    assert _PHYSICAL_DISPATCH_ACTIVE[model_key] == 2

    # Attempt 1 completes
    _track_physical_dispatch_end(model_key)
    assert _PHYSICAL_DISPATCH_ACTIVE[model_key] == 1

    # Attempt 2 completes
    _track_physical_dispatch_end(model_key)
    assert _PHYSICAL_DISPATCH_ACTIVE.get(model_key, 0) == 0
    assert model_key not in _PHYSICAL_DISPATCH_ACTIVE


def test_regression_distinct_targets_sharing_model_name_isolated_concurrency():
    """Finding P1: Separate provider/account/environment targets sharing a model name are counted independently (1 and 1, NOT 1 and 2)."""
    from gateway.runtime.coordinator_attempt_execution import (
        make_target_dispatch_key,
        _track_physical_dispatch_start,
        _track_physical_dispatch_end,
        _PHYSICAL_DISPATCH_ACTIVE,
    )

    shared_model = "shared-gpt4-model"
    target_key_a = make_target_dispatch_key(
        provider="prov_a",
        account="acc_prod",
        environment="prod",
        model=shared_model,
        endpoint="/v1/chat/completions",
    )
    target_key_b = make_target_dispatch_key(
        provider="prov_b",
        account="acc_staging",
        environment="staging",
        model=shared_model,
        endpoint="/v1/chat/completions",
    )
    assert target_key_a != target_key_b

    # Target A starts physical dispatch
    conc_a = _track_physical_dispatch_start(target_key_a)
    assert conc_a == 1
    assert _PHYSICAL_DISPATCH_ACTIVE[target_key_a] == 1

    # Target B starts physical dispatch while Target A is STILL ACTIVE
    conc_b = _track_physical_dispatch_start(target_key_b)
    # Must be 1, NOT 2!
    assert conc_b == 1
    assert _PHYSICAL_DISPATCH_ACTIVE[target_key_b] == 1

    # Both are active at concurrency 1 independently
    assert _PHYSICAL_DISPATCH_ACTIVE[target_key_a] == 1
    assert _PHYSICAL_DISPATCH_ACTIVE[target_key_b] == 1

    # Cleanup both
    _track_physical_dispatch_end(target_key_a)
    assert target_key_a not in _PHYSICAL_DISPATCH_ACTIVE
    _track_physical_dispatch_end(target_key_b)
    assert target_key_b not in _PHYSICAL_DISPATCH_ACTIVE


def test_regression_exception_and_cancellation_cleans_up_counter():
    """Finding P1: Exceptions and cancellations during attempt execution cleanly release counter entries."""
    from gateway.runtime.coordinator_attempt_execution import (
        make_target_dispatch_key,
        _track_physical_dispatch_start,
        _track_physical_dispatch_end,
        _PHYSICAL_DISPATCH_ACTIVE,
    )

    target_key = make_target_dispatch_key(
        provider="prov_test",
        account="acc_test",
        environment="test",
        model="resilient-model",
        endpoint="/v1/chat/completions",
    )

    # Simulate attempt execution raising an exception (e.g. network error / cancellation)
    try:
        conc = _track_physical_dispatch_start(target_key)
        assert conc == 1
        assert _PHYSICAL_DISPATCH_ACTIVE[target_key] == 1
        # Upstream fails abruptly or request cancelled
        raise RuntimeError("simulated client disconnect or upstream reset")
    except RuntimeError:
        pass
    finally:
        _track_physical_dispatch_end(target_key)

    # Inactive counter entry MUST be removed, preventing unbounded key accumulation
    assert target_key not in _PHYSICAL_DISPATCH_ACTIVE
    assert _PHYSICAL_DISPATCH_ACTIVE.get(target_key, 0) == 0


def test_regression_actual_target_to_admission_limit_binding():
    """Finding P1: Planner target-specific contraction must mutate the canonical admission limit scope.
    Subsequent admission decisions must enforce the contracted limit.
    """
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="prov_a",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
        max_concurrent_per_model=4,
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        latency_baseline_min_samples=6,
        latency_baseline_window=20,
        declared_models=(
            {
                "id": "shared-model",
                "provider": "prov_a",
                "account": "acc_prod",
                "environment": "prod",
                "endpoint": "/v1/chat/completions",
            },
        ),
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner

    model_name = "shared-model"
    target_key = "prov_a:acc_prod:prod:shared-model:/v1/chat/completions"

    # Initial model limit is 4; unique ownership is established by the single declared target
    assert ctl._model_limit(model_name) == 4
    assert ctl._has_unique_scope_ownership("shared-model", target_key)

    # Provide 3 baseline samples at concurrency 2 (low concurrency, 40 TPS)
    for i in range(3):
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_key,
                workload_class="standard",
                outcome="success",
                admission_concurrency=2,
                dispatch_concurrency=2,
                upstream_service_ms=500.0,
                generation_ms=500.0,
                output_tokens=20,
                dispatch_start_time=1000.0 + i,
                dispatch_end_time=1000.5 + i,
                observed_at=1000.5 + i,
                provider="prov_a",
                account="acc_prod",
                model=model_name,
                environment="prod",
            )
        )

    # Provide 3 samples at concurrency 4 yielding plateau (aggregate 40 TPS, no gain)
    for i in range(3):
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_key,
                workload_class="standard",
                outcome="success",
                admission_concurrency=4,
                dispatch_concurrency=4,
                upstream_service_ms=1000.0,
                generation_ms=1000.0,
                output_tokens=20,
                dispatch_start_time=1010.0 + i,
                dispatch_end_time=1011.0 + i,
                observed_at=1011.0 + i,
                provider="prov_a",
                account="acc_prod",
                model=model_name,
                environment="prod",
            )
        )

    # Verify planner contracted
    dec = planner.get_last_decision(target_key)
    assert dec is not None
    assert dec.action == "contract"
    assert dec.reason == "throughput_plateau_detected"
    assert dec.recommended_limit == 3
    assert dec.applied is True
    assert dec.admission_scope == "shared-model"

    # Verify canonical admission limit in controller was actually contracted to 3
    assert ctl._model_limit(model_name) == 3
    assert ctl._model_limits["shared-model"] == 3
    assert ctl._last_capacity_adjustment["shared-model"]["applied"] is True
    assert ctl._last_capacity_adjustment["shared-model"]["new_limit"] == 3

    # Subsequent admission checks:
    # 3 active admissions succeed
    t1 = ctl.request_admission("c1", priority=1, model=model_name)
    assert t1 is not None and t1._admission_state == "admitted"
    t2 = ctl.request_admission("c2", priority=1, model=model_name)
    assert t2 is not None and t2._admission_state == "admitted"
    t3 = ctl.request_admission("c3", priority=1, model=model_name)
    assert t3 is not None and t3._admission_state == "admitted"

    # 4th request must be rejected / cannot be admitted because limit is 3
    assert ctl._active_by_model["shared-model"] == 3
    assert ctl._admission_failure_reason("c4", priority=1, model=model_name) == "model_capacity"
    assert not ctl._can_admit("c4", priority=1, model=model_name)


def test_regression_two_targets_sharing_model_cap_ambiguity_hold():
    """Ambiguity protection: When multiple executable targets share a single model limit scope,
    degradation on one target must hold and NOT contract the shared capacity scope.
    """
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="prov_a",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
        max_concurrent_per_model=4,
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        latency_baseline_min_samples=6,
        latency_baseline_window=20,
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner

    model_name = "shared-model"
    target_a = "prov_a:acc_prod:prod:shared-model:/v1/chat/completions"
    target_b = "prov_b:acc_alt:prod:shared-model:/v1/chat/completions"

    # Explicitly reconcile both targets under the shared model scope
    ctl.reconcile_scope_targets({"shared-model": {target_a, target_b}})

    # Both targets are tracked in _scope_targets
    assert len(ctl._registered_scope_targets("shared-model")) == 2
    assert target_a in ctl._registered_scope_targets("shared-model")
    assert target_b in ctl._registered_scope_targets("shared-model")

    # Provide 6 plateau samples on Target A that would otherwise trigger contraction
    for i in range(3):
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_a,
                workload_class="standard",
                outcome="success",
                admission_concurrency=2,
                dispatch_concurrency=2,
                upstream_service_ms=500.0,
                generation_ms=500.0,
                output_tokens=20,
                dispatch_start_time=1010.0 + i,
                dispatch_end_time=1010.5 + i,
                observed_at=1010.5 + i,
                provider="prov_a",
                account="acc_prod",
                model=model_name,
                environment="prod",
            )
        )
    for i in range(3):
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_a,
                workload_class="standard",
                outcome="success",
                admission_concurrency=4,
                dispatch_concurrency=4,
                upstream_service_ms=1000.0,
                generation_ms=1000.0,
                output_tokens=20,
                dispatch_start_time=1020.0 + i,
                dispatch_end_time=1021.0 + i,
                observed_at=1021.0 + i,
                provider="prov_a",
                account="acc_prod",
                model=model_name,
                environment="prod",
            )
        )

    dec_a = planner.get_last_decision(target_a)
    assert dec_a is not None
    # Must hold due to ambiguous shared scope
    assert dec_a.action == "hold"
    assert dec_a.reason == "ambiguous_shared_capacity_scope"
    assert dec_a.confidence == 0.0
    assert dec_a.applied is False

    # The shared model limit MUST NOT have been contracted
    assert ctl._model_limit(model_name) == 4
    assert ctl._model_limits.get("shared-model", 4) == 4


def test_regression_multi_target_configured_holds_before_second_target_first_observation():
    """Finding P1: When multiple targets are configured to share a model cap in the registry,
    Target A reaching contraction evidence BEFORE Target B has produced any requests/observations
    must hold (ambiguous_shared_capacity_scope) and NOT reduce the shared capacity limit.
    """
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="prov_a",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
        max_concurrent_per_model=4,
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        latency_baseline_min_samples=6,
        latency_baseline_window=20,
        declared_models=(
            {
                "id": "target_a",
                "model_id": "shared-model",
                "provider": "prov_a",
                "account": "acc_prod",
                "environment": "prod",
                "endpoint": "/v1/chat/completions",
            },
            {
                "id": "target_b",
                "model_id": "shared-model",
                "provider": "prov_b",
                "account": "acc_alt",
                "environment": "prod",
                "endpoint": "/v1/chat/completions",
            },
        ),
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner

    model_name = "shared-model"
    target_a = "prov_a:acc_prod:prod:shared-model:/v1/chat/completions"
    target_b = "prov_b:acc_alt:prod:shared-model:/v1/chat/completions"

    # Both targets are registered in _scope_targets at initialization BEFORE any requests
    assert len(ctl._registered_scope_targets("shared-model")) == 2
    assert target_a in ctl._registered_scope_targets("shared-model")
    assert target_b in ctl._registered_scope_targets("shared-model")

    # Target B has produced ZERO requests or observations.
    # Target A produces 6 plateau observations (would contract single target from 4 to 3).
    for i in range(3):
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_a,
                workload_class="standard",
                outcome="success",
                admission_concurrency=2,
                dispatch_concurrency=2,
                upstream_service_ms=500.0,
                generation_ms=500.0,
                output_tokens=20,
                dispatch_start_time=1010.0 + i,
                dispatch_end_time=1010.5 + i,
                observed_at=1010.5 + i,
                provider="prov_a",
                account="acc_prod",
                model=model_name,
                environment="prod",
            )
        )
    for i in range(3):
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_a,
                workload_class="standard",
                outcome="success",
                admission_concurrency=4,
                dispatch_concurrency=4,
                upstream_service_ms=1000.0,
                generation_ms=1000.0,
                output_tokens=20,
                dispatch_start_time=1020.0 + i,
                dispatch_end_time=1021.0 + i,
                observed_at=1021.0 + i,
                provider="prov_a",
                account="acc_prod",
                model=model_name,
                environment="prod",
            )
        )

    # Planner must hold due to ambiguous shared scope even though Target B has not made any requests
    dec_a = planner.get_last_decision(target_a)
    assert dec_a is not None
    assert dec_a.action == "hold"
    assert dec_a.reason == "ambiguous_shared_capacity_scope"
    assert dec_a.confidence == 0.0
    assert dec_a.applied is False

    # The shared model limit MUST remain unchanged at 4
    assert ctl._model_limit(model_name) == 4
    assert ctl._model_limits.get("shared-model", 4) == 4

    # Now Target B makes its first observation
    ctl._record_capacity_observation(
        CapacityObservation(
            target_key=target_b,
            workload_class="standard",
            outcome="success",
            admission_concurrency=2,
            dispatch_concurrency=2,
            upstream_service_ms=500.0,
            observed_at=1030.0,
            provider="prov_b",
            account="acc_alt",
            model=model_name,
            environment="prod",
        )
    )

    # Still holds, limit still 4
    dec_b = planner.get_last_decision(target_b)
    assert dec_b is not None
    assert dec_b.action == "hold"
    assert dec_b.reason == "ambiguous_shared_capacity_scope"
    assert ctl._model_limit(model_name) == 4


def test_scope_ownership_revalidation_at_mutation_boundary_rejects_on_config_change():
    """Finding P1: Revalidating scope ownership at the mutation boundary prevents configuration
    changes from invalidating an older decision and erroneously mutating a newly shared cap.
    """
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="prov_a",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
        max_concurrent_per_model=4,
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        declared_models=(
            {
                "id": "single-model",
                "provider": "prov_a",
                "account": "acc_prod",
                "environment": "prod",
                "endpoint": "/v1/chat/completions",
            },
        ),
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner
    target_a = "prov_a:acc_prod:prod:single-model:/v1/chat/completions"

    # Evaluated when Target A had unique ownership
    decision = CapacityDecision(
        target_key=target_a,
        admission_scope="single-model",
        current_limit=4,
        recommended_limit=3,
        action="contract",
        mode="enforce",
        confidence=0.8,
        expected_benefit="contract",
        reason="throughput_plateau_detected",
        evaluated_at=clock(),
    )

    # Configuration change occurs before decision is applied: Target B is added to single-model
    target_b = "prov_b:acc_alt:prod:single-model:/v1/chat/completions"
    ctl.reconcile_scope_targets({"single-model": {target_a, target_b}})

    # apply_decision revalidates scope ownership and MUST reject mutation
    applied = planner.apply_decision(decision, ctl)
    assert not applied
    assert decision.applied is False
    assert ctl._model_limit("single-model") == 4


def test_regression_no_registry_observations_cannot_authorize_contraction():
    """Finding P1: Observations cannot create their own authority when no registry membership exists.
    Requests on unconfigured scopes must fail closed with unique ownership = False and hold.
    """
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="test-prov",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
        max_concurrent_per_model=4,
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        latency_baseline_min_samples=6,
        latency_baseline_window=20,
    )
    # Controller with NO declared models / target registry
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner

    # Request observations have no shadow membership cache; only the
    # configured target registry can establish scope ownership.
    assert not hasattr(ctl, "_observed_scope_targets")

    model_name = "unregistered-model"
    target_key = "test-prov:::unregistered-model:/v1/chat/completions"

    assert ctl._model_limit(model_name) == 4
    # No registry membership exists
    assert not ctl._has_unique_scope_ownership(model_name, target_key)

    # Six synthetic 429 / plateau observations arrive
    for i in range(6):
        advance(0.1)
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_key,
                workload_class="standard",
                outcome="429",
                admission_concurrency=4,
                dispatch_concurrency=4,
                upstream_service_ms=500.0,
                observed_at=clock(),
                provider="test-prov",
                model=model_name,
            )
        )

    # Observations MUST NOT have inserted target into _scope_targets
    assert target_key not in ctl._registered_scope_targets(model_name)
    assert not ctl._has_unique_scope_ownership(model_name, target_key)

    # Planner must hold (ambiguous_shared_capacity_scope) and NOT contract
    dec = planner.get_last_decision(target_key)
    assert dec is not None
    assert dec.action == "hold"
    assert dec.reason == "ambiguous_shared_capacity_scope"
    assert dec.confidence == 0.0
    assert dec.applied is False
    assert ctl._model_limit(model_name) == 4


def test_regression_overflowed_two_target_scope_never_becomes_unique_after_first_observation():
    """Finding P1: A scope exceeding MAX_TRACKED_MODELS fails closed as ineligible.
    Observations on an overflowed scope must never recreate membership or establish unique ownership.
    """
    from gateway.admission_shared import MAX_TRACKED_MODELS

    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="test-prov",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
        max_concurrent_per_model=4,
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        latency_baseline_min_samples=6,
        latency_baseline_window=20,
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner

    # Construct MAX_TRACKED_MODELS + 1 scopes
    target_overflow_1 = "prov_a:::overflow-scope:/v1/chat/completions"
    target_overflow_2 = "prov_b:::overflow-scope:/v1/chat/completions"
    scopes_dict: Dict[str, Set[str]] = {}
    for i in range(MAX_TRACKED_MODELS):
        scopes_dict[f"retained-model-{i}"] = {f"prov:::retained-model-{i}:/v1"}
    # The 513th scope contains two distinct targets
    scopes_dict["overflow-scope"] = {target_overflow_1, target_overflow_2}

    ctl.reconcile_scope_targets(scopes_dict)

    # Verify overflow-scope was marked ineligible and not retained
    assert ctl._scope_is_ineligible("overflow-scope")
    assert not ctl._registered_scope_targets("overflow-scope")

    # Observations arrive for target_overflow_1
    for i in range(6):
        advance(0.1)
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_overflow_1,
                workload_class="standard",
                outcome="429",
                admission_concurrency=4,
                dispatch_concurrency=4,
                upstream_service_ms=500.0,
                observed_at=clock(),
                provider="prov_a",
                model="overflow-scope",
            )
        )

    # Must NOT have registered target_overflow_1 as uniquely owning the scope
    assert not ctl._has_unique_scope_ownership("overflow-scope", target_overflow_1)
    assert target_overflow_1 not in ctl._registered_scope_targets("overflow-scope")

    # Planner must hold and leave limit unmutated
    dec = planner.get_last_decision(target_overflow_1)
    assert dec is not None
    assert dec.action == "hold"
    assert dec.reason == "ambiguous_shared_capacity_scope"
    assert dec.confidence == 0.0
    assert dec.applied is False
    assert ctl._model_limit("overflow-scope") == 4


def test_regression_registry_reload_replaces_obsolete_membership():
    """Finding P1: Reconciling registry across reloads replaces obsolete target membership."""
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="test-prov",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
    )
    ctl = AdmissionController(config, clock=clock)

    target_a = "prov_a:::model-x:/v1"
    target_b = "prov_b:::model-x:/v1"

    # Generation 1: model-x is mapped exclusively to Target A
    ctl.reconcile_scope_targets({"model-x": {target_a}})
    assert ctl._has_unique_scope_ownership("model-x", target_a)
    assert not ctl._has_unique_scope_ownership("model-x", target_b)

    # Generation 2 reload: model-x is remapped exclusively to Target B
    ctl.reconcile_scope_targets({"model-x": {target_b}})
    # Target A is now obsolete and pruned
    assert not ctl._has_unique_scope_ownership("model-x", target_a)
    # Target B is authoritative
    assert ctl._has_unique_scope_ownership("model-x", target_b)


def test_regression_genuinely_unique_configured_target_contracts_model_limit():
    """Finding P1: A genuinely unique configured target in the authoritative registry
    can still contract its canonical model limit upon plateau evidence.
    """
    clock, advance = _clock_factory()
    config = GatewayConfig(
        provider_id="prov_a",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
        max_concurrent_per_model=4,
        adaptive_capacity_mode="enforce",
        latency_contraction_hold_seconds=0.0,
        latency_baseline_min_samples=6,
        latency_baseline_window=20,
        declared_models=(
            {
                "id": "unique-target",
                "model_id": "unique-model",
                "provider": "prov_a",
                "account": "acc_prod",
                "environment": "prod",
                "endpoint": "/v1/chat/completions",
            },
        ),
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner

    model_name = "unique-model"
    target_key = "prov_a:acc_prod:prod:unique-model:/v1/chat/completions"

    assert ctl._has_unique_scope_ownership(model_name, target_key)
    assert ctl._model_limit(model_name) == 4

    # Provide 3 samples at concurrency 2 (40 TPS) and 3 samples at concurrency 4 (40 TPS, plateau)
    for i in range(3):
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_key,
                workload_class="standard",
                outcome="success",
                admission_concurrency=2,
                dispatch_concurrency=2,
                upstream_service_ms=500.0,
                generation_ms=500.0,
                output_tokens=20,
                dispatch_start_time=1000.0 + i,
                dispatch_end_time=1000.5 + i,
                observed_at=1000.5 + i,
                provider="prov_a",
                account="acc_prod",
                model=model_name,
                environment="prod",
            )
        )
    for i in range(3):
        ctl._record_capacity_observation(
            CapacityObservation(
                target_key=target_key,
                workload_class="standard",
                outcome="success",
                admission_concurrency=4,
                dispatch_concurrency=4,
                upstream_service_ms=1000.0,
                generation_ms=1000.0,
                output_tokens=20,
                dispatch_start_time=1010.0 + i,
                dispatch_end_time=1011.0 + i,
                observed_at=1011.0 + i,
                provider="prov_a",
                account="acc_prod",
                model=model_name,
                environment="prod",
            )
        )

    dec = planner.get_last_decision(target_key)
    assert dec is not None
    assert dec.action == "contract"
    assert dec.recommended_limit == 3
    assert dec.applied is True
    assert ctl._model_limit(model_name) == 3


def test_regression_model_only_identity_without_verified_target_cannot_authorize_planner():
    """Finding P1: Ownership check strictly requires exact membership in registry targets.
    A model-only identity lacking a verified executable target cannot authorize planner adjustments.
    """
    clock, advance = _clock_factory()
    model_name = "one-model"
    target_key = "prov_a:acc_prod:prod:one-model:/v1/chat/completions"

    config = GatewayConfig(
        provider_id="prov_a",
        upstream="http://127.0.0.1:18000",
        max_concurrent_global=10,
        model_max_concurrent=4,
        max_concurrent_per_model=4,
        adaptive_capacity_mode="enforce",
        declared_models=(
            {
                "id": "target1",
                "model_id": model_name,
                "provider": "prov_a",
                "account": "acc_prod",
                "environment": "prod",
                "endpoint": "/v1/chat/completions",
            },
        ),
    )
    ctl = AdmissionController(config, clock=clock)
    planner = ctl._capacity_planner

    assert ctl._model_limit(model_name) == 4

    # 1. Model-only decision lacking verified executable target
    unverified_decision = CapacityDecision(
        target_key=model_name,
        admission_scope=model_name,
        current_limit=4,
        recommended_limit=3,
        action="contract",
        mode="enforce",
        confidence=0.9,
        expected_benefit="contract unverified",
        reason="throughput_plateau_detected",
        evaluated_at=clock(),
    )

    # Must be denied ownership
    assert not ctl._has_unique_scope_ownership(model_name, model_name)
    assert planner.apply_decision(unverified_decision, ctl) is False
    assert ctl._model_limit(model_name) == 4

    # 2. Decision with exact configured executable target identity
    verified_decision = CapacityDecision(
        target_key=target_key,
        admission_scope=model_name,
        current_limit=4,
        recommended_limit=3,
        action="contract",
        mode="enforce",
        confidence=0.9,
        expected_benefit="contract verified",
        reason="throughput_plateau_detected",
        evaluated_at=clock(),
    )

    assert ctl._has_unique_scope_ownership(model_name, target_key)
    assert planner.apply_decision(verified_decision, ctl) is True
    assert ctl._model_limit(model_name) == 3


def test_safety_failures_do_not_mutate_learned_capacity_target():
    """429/503/transport protections act independently of the learned cap."""
    clock, advance = _clock_factory()
    target_key = "prov_a:::single-model:/v1"

    # Case A: model-scoped 429 installs a scoped pause without rewriting cap.
    ctl = AdmissionController(GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4), clock=clock)
    ctl.reconcile_scope_targets({"single-model": {target_key}})
    assert ctl._model_limit("single-model") == 4
    ctl.report_429(model="single-model", scope="model", target_key=target_key)
    assert ctl._model_limit("single-model") == 4
    assert ctl._model_capacity_reduction_reason.get("single-model") is None

    # Case B: HTTP 503 is handled by the route circuit.
    ctl2 = AdmissionController(GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4), clock=clock)
    ctl2.reconcile_scope_targets({"single-model": {target_key}})
    assert ctl2._model_limit("single-model") == 4
    ctl2.report_5xx(status=503, model="single-model", target_key=target_key)
    assert ctl2._model_limit("single-model") == 4
    assert ctl2._model_capacity_reduction_reason.get("single-model") is None

    # Case C: Transport failure is likewise scoped to its route safety state.
    ctl3 = AdmissionController(GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4), clock=clock)
    ctl3.reconcile_scope_targets({"single-model": {target_key}})
    assert ctl3._model_limit("single-model") == 4
    ctl3.report_transport_error("connection reset", model="single-model", target_key=target_key)
    assert ctl3._model_limit("single-model") == 4
    assert ctl3._model_capacity_reduction_reason.get("single-model") is None


def test_regression_emergency_governor_shared_scope_prevents_silent_contraction_of_healthy_targets():
    """Finding P1: On a shared-cap scope with multiple targets, a single target's failure
    (model-scoped 429, HTTP 503, transport error) must NOT silently contract the shared limit
    shared with independently healthy targets.
    """
    clock, advance = _clock_factory()
    target_a = "prov_a:account_a:env:shared-model:/v1"
    target_b = "prov_b:account_b:env:shared-model:/v1"

    # 1. Model-scoped 429 on Target A
    ctl1 = AdmissionController(GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4), clock=clock)
    ctl1.reconcile_scope_targets({"shared-model": {target_a, target_b}})
    assert ctl1._model_limit("shared-model") == 4

    ctl1.report_429(model="shared-model", scope="model", target_key=target_a)
    # Planner holds and shared model limit is UNTOUCHED
    dec1 = ctl1._capacity_planner.get_last_decision(target_a)
    if dec1:
        assert dec1.action == "hold"
        assert dec1.reason == "ambiguous_shared_capacity_scope"
    assert ctl1._model_limit("shared-model") == 4
    assert ctl1._model_capacity_reduction_reason.get("shared-model") != "availability_failure"
    # Target A cooldown is isolated to Target A
    assert ctl1._target_pause_until(target_a) > 0.0
    assert not ctl1._can_admit("client-a", priority=1, model="shared-model", target_key=target_a)
    assert ctl1._admission_failure_reason("client-a", priority=1, model="shared-model", target_key=target_a) == "model_paused"
    # Target B is healthy and permitted admission
    assert ctl1._can_admit("client-b", priority=1, model="shared-model", target_key=target_b)
    ticket_b1 = ctl1.acquire("client-b", priority=1, model="shared-model", target_key=target_b)
    assert ticket_b1 is not None

    # 2. HTTP 503 on Target A
    ctl2 = AdmissionController(GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4, circuit_breaker_threshold=3), clock=clock)
    ctl2.reconcile_scope_targets({"shared-model": {target_a, target_b}})
    assert ctl2._model_limit("shared-model") == 4

    for _ in range(3):
        ctl2.report_5xx(status=503, model="shared-model", target_key=target_a)
    dec2 = ctl2._capacity_planner.get_last_decision(target_a)
    if dec2:
        assert dec2.action == "hold"
        assert dec2.reason == "ambiguous_shared_capacity_scope"
    assert ctl2._model_limit("shared-model") == 4
    assert ctl2._model_capacity_reduction_reason.get("shared-model") != "availability_failure"
    # Target A circuit is OPEN and blocks Target A
    assert not ctl2._can_admit("client-a", priority=1, model="shared-model", target_key=target_a)
    assert ctl2._admission_failure_reason("client-a", priority=1, model="shared-model", target_key=target_a) == "provider_circuit_open"
    # Target B circuit remains CLOSED and permits admission
    assert ctl2._can_admit("client-b", priority=1, model="shared-model", target_key=target_b)
    ticket_b2 = ctl2.acquire("client-b", priority=1, model="shared-model", target_key=target_b)
    assert ticket_b2 is not None

    # 3. Transport error on Target A
    ctl3 = AdmissionController(GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4, circuit_breaker_threshold=3), clock=clock)
    ctl3.reconcile_scope_targets({"shared-model": {target_a, target_b}})
    assert ctl3._model_limit("shared-model") == 4

    for _ in range(3):
        ctl3.report_transport_error("connection reset", model="shared-model", target_key=target_a)
    dec3 = ctl3._capacity_planner.get_last_decision(target_a)
    if dec3:
        assert dec3.action == "hold"
        assert dec3.reason == "ambiguous_shared_capacity_scope"
    assert ctl3._model_limit("shared-model") == 4
    assert ctl3._model_capacity_reduction_reason.get("shared-model") != "availability_failure"
    # Target A is blocked, Target B remains healthy
    assert not ctl3._can_admit("client-a", priority=1, model="shared-model", target_key=target_a)
    assert ctl3._can_admit("client-b", priority=1, model="shared-model", target_key=target_b)
    ticket_b3 = ctl3.acquire("client-b", priority=1, model="shared-model", target_key=target_b)
    assert ticket_b3 is not None


def test_shared_failures_leave_learned_target_unchanged_while_gates_isolate_routes():
    """Failures at every target still use per-route safety state, not cap mutation."""
    clock, advance = _clock_factory()
    target_a = "prov_a:::shared-model:/v1"
    target_b = "prov_b:::shared-model:/v1"

    ctl = AdmissionController(GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4), clock=clock)
    ctl.reconcile_scope_targets({"shared-model": {target_a, target_b}})
    assert ctl._model_limit("shared-model") == 4

    # Target A fails (503): target B is independently healthy -> limit remains 4
    ctl.report_5xx(status=503, model="shared-model", target_key=target_a)
    assert ctl._model_limit("shared-model") == 4

    # Target B also fails; safety remains route-scoped and the shared target stays fixed.
    ctl.report_5xx(status=503, model="shared-model", target_key=target_b)
    assert ctl._model_limit("shared-model") == 4
    assert ctl._model_capacity_reduction_reason.get("shared-model") is None


def test_regression_emergency_governor_shared_scope_registry_dynamic_transitions():
    """Finding P1: Dynamic transitions in the registry switch between shared protection
    and single-target safety contraction for actual admission limits.
    """
    clock, advance = _clock_factory()
    target_a = "prov_a:::shared-model:/v1"
    target_b = "prov_b:::shared-model:/v1"

    ctl = AdmissionController(GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4), clock=clock)

    # Generation 1: shared scope with two targets
    ctl.reconcile_scope_targets({"shared-model": {target_a, target_b}})
    assert ctl._model_limit("shared-model") == 4

    # Failure on Target A does not contract limit (protected shared cap)
    ctl.report_5xx(status=503, model="shared-model", target_key=target_a)
    assert ctl._model_limit("shared-model") == 4

    # Generation 2: Target B is removed, leaving Target A as the unique configured target
    ctl.reconcile_scope_targets({"shared-model": {target_a}})
    assert ctl._has_unique_scope_ownership("shared-model", target_a)

    # Failure on Target A is still guarded by its route circuit.
    ctl.report_5xx(status=503, model="shared-model", target_key=target_a)
    assert ctl._model_limit("shared-model") == 4

    # Generation 3: Target B is re-added, making the scope shared again
    ctl.reconcile_scope_targets({"shared-model": {target_a, target_b}})
    ctl._model_limits["shared-model"] = 4  # reset to baseline
    assert not ctl._has_unique_scope_ownership("shared-model", target_a)

    # Failure on Target A is again blocked from contracting the shared cap
    ctl.report_5xx(status=503, model="shared-model", target_key=target_a)
    assert ctl._model_limit("shared-model") == 4


def test_regression_identical_provider_account_distinct_endpoints_circuit_isolation():
    """Finding P1: Distinct endpoint targets sharing provider, account, and model
    must isolate circuits using the pinned executable endpoint rather than the controller default.
    Trip Target A's circuit, then prove Target B remains eligible.
    """
    clock, advance = _clock_factory()
    target_a = "prov_a:acc_prod:prod:shared-model:/v1/chat/completions"
    target_b = "prov_a:acc_prod:prod:shared-model:/v1/responses"

    ctl = AdmissionController(
        GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4, circuit_breaker_threshold=3),
        clock=clock,
    )
    # Controller default endpoint is https://freeinference.org/
    ctl._endpoint_id = "https://freeinference.org/"
    ctl.reconcile_scope_targets({"shared-model": {target_a, target_b}})

    # Trip Target A's circuit with 3x 503 failures
    for _ in range(3):
        ctl.report_5xx(status=503, model="shared-model", target_key=target_a)

    # 1. Target A's circuit is OPEN
    assert not ctl._can_admit("client-a", priority=1, model="shared-model", target_key=target_a)
    assert ctl._admission_failure_reason("client-a", priority=1, model="shared-model", target_key=target_a) == "provider_circuit_open"

    # 2. Target B's circuit remains CLOSED and eligible
    assert ctl._can_admit("client-b", priority=1, model="shared-model", target_key=target_b)
    assert ctl._admission_failure_reason("client-b", priority=1, model="shared-model", target_key=target_b) == ""

    # 3. Target B can acquire capacity
    ticket_b = ctl.acquire("client-b", priority=1, model="shared-model", target_key=target_b)
    assert ticket_b is not None
    assert ticket_b.is_set()

    # 4. Shared model capacity remains 4 (not contracted to 1)
    assert ctl._model_limit("shared-model") == 4

    # 5. Explicit endpoint/provider/account/model values cannot override a pinned target.
    assert not ctl._can_admit("client-a", priority=1, model="shared-model", target_key=target_a, endpoint="/v1/responses")
    assert ctl._admission_failure_reason("client-a", priority=1, model="shared-model", target_key=target_a, endpoint="/v1/responses") == "target_identity_mismatch"
    for supplied in ({"provider": "prov_b"}, {"account": "acc_other"},
                     {"model": "other-model"}):
        assert ctl._admission_failure_reason(
            "client-a", priority=1, model=supplied.pop("model", "shared-model"),
            target_key=target_a, **supplied) == "target_identity_mismatch"
    mismatch = {}
    assert ctl.request_admission(
        "client-mismatch", priority=1, timeout=2, model="shared-model",
        target_key=target_a, provider="prov_b", account="acc_other",
        result_diagnostic=mismatch) is None
    assert mismatch["rejection_reason"] == "target_identity_mismatch"

    # 6. If eff_endpoint is specified but no configured target matches it, provider fallback is blocked
    reason_unknown_ep = ctl._admission_failure_reason("client-c", priority=1, model="shared-model", provider="prov_a", endpoint="/v1/nonexistent")
    assert reason_unknown_ep != "provider_circuit_open"


def test_regression_queued_retry_and_reservation_resolve_same_target_circuit():
    """Finding P1: Verify that queued admission, retry admission, and final reservation
    all resolve the same target circuit.
    """
    clock, advance = _clock_factory()
    target_a = "prov_a:acc_prod:prod:shared-model:/v1/chat/completions"
    target_b = "prov_a:acc_prod:prod:shared-model:/v1/responses"

    ctl = AdmissionController(
        GatewayConfig(model_max_concurrent=2, max_concurrent_per_model=2, circuit_breaker_threshold=3),
        clock=clock,
    )
    ctl._endpoint_id = "https://freeinference.org/"
    ctl.reconcile_scope_targets({"shared-model": {target_a, target_b}})

    # Fill capacity (2 slots) with Target A
    t1 = ctl.acquire("client-1", priority=1, model="shared-model", target_key=target_a)
    t2 = ctl.acquire("client-2", priority=1, model="shared-model", target_key=target_a)
    assert t1 is not None and t2 is not None

    # Trip Target A's circuit
    for _ in range(3):
        ctl.report_5xx(status=503, model="shared-model", target_key=target_a)

    # Request admission for Target B (capacity full, will queue)
    queued_entry_b = ctl.request_admission("client-b", priority=1, timeout=10.0, model="shared-model", target_key=target_b)
    assert queued_entry_b is not None
    assert queued_entry_b._was_queued
    assert getattr(queued_entry_b, "_budget_target_key") == target_b
    assert getattr(queued_entry_b, "_budget_endpoint") == "/v1/responses"

    # Request admission for Target A (circuit is OPEN, should reject immediately)
    diag_a = {}
    queued_entry_a = ctl.request_admission("client-a", priority=1, timeout=10.0, model="shared-model", target_key=target_a, result_diagnostic=diag_a)
    assert queued_entry_a is None or getattr(queued_entry_a, "_admission_state") == "rejected"
    assert diag_a.get("rejection_reason") == "provider_circuit_open"

    # Release one slot from Target A -> Target B in queue should be admitted!
    ctl.release(client="client-1", priority=1, model="shared-model", ticket=t1)
    assert queued_entry_b.is_set()
    assert queued_entry_b._admission_state == "admitted"

    # Verify reservation route uses Target B's circuit
    route_b = ctl._route("shared-model", target_key=target_b)
    assert route_b.endpoint == "/v1/responses"
    assert route_b.state == "CLOSED"

    route_a = ctl._route("shared-model", target_key=target_a)
    assert route_a.endpoint == "/v1/chat/completions"
    assert route_a.state == "OPEN"

    # Verify coordinator holder carries target_key and endpoint across attach and readmit
    import threading
    from gateway.runtime.coordinator_admission import AdmissionHolder

    class DummyHandler:
        def __init__(self, ctl):
            self.ctl = ctl
            self.admit_calls = []

        def _ctl(self):
            return self.ctl

        def _admit_request(self, *args, **kwargs):
            self.admit_calls.append((args, kwargs))
            ev = threading.Event()
            ev.set()
            return ev

        def _effective_queue_wait_seconds(self, budget=None):
            return 10.0

    dummy_handler = DummyHandler(ctl)
    holder = AdmissionHolder(dummy_handler, client="client-test", route_model="shared-model", priority=1)
    holder.attach(queued_entry_b)
    assert holder.target_key == target_b
    assert holder.endpoint == "/v1/responses"

    # Reacquire should pass target_key and endpoint
    holder.reacquire(timeout_s=10.0, wait_for_cooldown=False, attempt=2)
    assert len(dummy_handler.admit_calls) == 1
    _, kwargs = dummy_handler.admit_calls[0]
    assert kwargs.get("target_key") == target_b
    assert kwargs.get("endpoint") == "/v1/responses"


def test_regression_registry_change_prunes_obsolete_target_cooldowns():
    """Finding P1: Recheck cleanup of target-specific cooldown entries when registry membership
    changes, so obsolete targets do not accumulate indefinitely.
    """
    clock, advance = _clock_factory()
    target_a = "prov_a:acc_prod:prod:shared-model:/v1/chat/completions"
    target_b = "prov_a:acc_prod:prod:shared-model:/v1/responses"

    ctl = AdmissionController(
        GatewayConfig(model_max_concurrent=4, max_concurrent_per_model=4),
        clock=clock,
    )
    ctl.reconcile_scope_targets({"shared-model": {target_a, target_b}})

    # Target A receives 429
    ctl.report_429(model="shared-model", scope="model", target_key=target_a)
    assert target_a in ctl._target_pause_snapshot()
    assert target_a in ctl._target_pause_reason_snapshot()

    # Registry updates: Target A is removed, only Target B remains
    ctl.reconcile_scope_targets({"shared-model": {target_b}})

    # Obsolete Target A is pruned from target cooldown tracking
    assert target_a not in ctl._target_pause_snapshot()
    assert target_a not in ctl._target_pause_reason_snapshot()
