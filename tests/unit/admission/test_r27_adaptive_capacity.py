"""LOC-R27 tests: adaptive operating envelopes, signal separation, mutator reconciliation, and calibration."""
from __future__ import annotations

import threading
from types import SimpleNamespace
import pytest

from gateway.admission_adaptive_profiles import (
    AdaptiveSignalSummary,
    AdaptiveTargetProfile,
    evaluate_profile_transition,
    reconcile_account_allocations,
)
from gateway.runtime.adaptive_capacity_mutator import GoCapacityPolicyMutator
from ops.capacity_qualification import run_model_capacity_calibration


def test_r27_signal_separation_and_aimd_transitions():
    reasoning_profile = AdaptiveTargetProfile(
        provider="openai",
        account="acct-1",
        model="o3-pro",
        minimum_concurrency=1,
        maximum_concurrency=8,
        increase_step=1,
        decrease_factor=0.5,
        minimum_samples=6,
        evaluation_window_seconds=60.0,
        recovery_cooldown_seconds=15.0,
        expected_ttft_ms=8000.0,  # Slow reasoning model baseline
    )

    # 1. Slow reasoning model within its expected TTFT (9s < 2.5 * 8s) with healthy TPS -> increase
    d_healthy = evaluate_profile_transition(
        reasoning_profile,
        AdaptiveSignalSummary(sample_count=10, ttft_p95_ms=9000.0, decode_tps_avg=25.0),
        current_limit=4,
        seconds_since_last_change=20.0,
    )
    assert d_healthy.action == "increase"
    assert d_healthy.proposed_limit == 5

    # 2. Local admission 429s + client cancellations do NOT trigger provider contraction
    d_local = evaluate_profile_transition(
        reasoning_profile,
        AdaptiveSignalSummary(
            sample_count=10,
            local_429_rate=0.40,
            client_cancellation_rate=0.25,
            provider_429_rate=0.0,
            decode_tps_avg=25.0,
        ),
        current_limit=4,
        seconds_since_last_change=20.0,
    )
    assert d_local.action == "increase"
    assert d_local.provider_pressure is False

    # 3. Transport failures hold concurrency steady without misclassifying as provider 429
    d_transport = evaluate_profile_transition(
        reasoning_profile,
        AdaptiveSignalSummary(sample_count=10, transport_failure_rate=0.25, decode_tps_avg=20.0),
        current_limit=4,
        seconds_since_last_change=20.0,
    )
    assert d_transport.action == "hold"
    assert d_transport.proposed_limit == 4

    # 4. Sustained provider 429 triggers multiplicative contraction
    d_pressure = evaluate_profile_transition(
        reasoning_profile,
        AdaptiveSignalSummary(sample_count=10, provider_429_rate=0.15, decode_tps_avg=20.0),
        current_limit=6,
        seconds_since_last_change=20.0,
    )
    assert d_pressure.action == "contract"
    assert d_pressure.proposed_limit == 3

    # 5. Cooldown prevents oscillation immediately after a change
    d_cooldown = evaluate_profile_transition(
        reasoning_profile,
        AdaptiveSignalSummary(sample_count=10, decode_tps_avg=25.0),
        current_limit=3,
        seconds_since_last_change=5.0,
    )
    assert d_cooldown.action == "hold"
    assert d_cooldown.proposed_limit == 3

    # 6. Operator override retains strict precedence
    d_override = evaluate_profile_transition(
        reasoning_profile,
        AdaptiveSignalSummary(sample_count=10, provider_429_rate=0.50),
        current_limit=4,
        seconds_since_last_change=30.0,
        operator_override_cap=2,
    )
    assert d_override.action == "override_pinned"
    assert d_override.proposed_limit == 2


def test_r27_account_wide_cap_reconciliation():
    # 4 models sharing an account with cap=8 cannot expand to 4*4=16
    reconciled = reconcile_account_allocations(
        {"m1": 4, "m2": 4, "m3": 4, "m4": 4},
        account_cap=8,
        minimum_by_target={"m1": 1, "m2": 1, "m3": 1, "m4": 1},
    )
    assert sum(reconciled.values()) <= 8
    assert all(v >= 1 for v in reconciled.values())


def test_r27_05_mutator_uncertain_reconciliation_requires_full_policy_identity(monkeypatch):
    import gateway.runtime.composition_go as comp_go

    def _boom(*args, **kwargs):
        raise TimeoutError("lost response after CAS")

    monkeypatch.setattr(comp_go, "publish_go_policy_for_generation", _boom)

    ctrl = object()

    class _FakeClient:
        def __init__(self, snap_detail, cap_view):
            self._snap_detail = snap_detail
            self._cap_view = cap_view

        def snapshot(self):
            return SimpleNamespace(detail=self._snap_detail)

        def capacity(self):
            return self._cap_view

    from gateway.config import GatewayConfig
    from gateway.runtime.composition_go import (
        build_intended_go_policy_snapshot,
        canonical_policy_snapshot_fingerprint,
    )

    cfg = GatewayConfig(max_concurrent_global=8)
    intended_fp = canonical_policy_snapshot_fingerprint(
        build_intended_go_policy_snapshot(
            cfg,
            target_overrides={"t_ov": 2},
            adaptive_target_caps={"t1": 3},
        )
    )
    mismatched_global_fp = canonical_policy_snapshot_fingerprint(
        build_intended_go_policy_snapshot(
            GatewayConfig(max_concurrent_global=16),
            target_overrides={"t_ov": 2},
            adaptive_target_caps={"t1": 3},
        )
    )
    assert intended_fp != mismatched_global_fp

    # Case A: Target cap matches, BUT another operator override is missing -> MUST REJECT!
    rt_bad = SimpleNamespace(
        _publication_lock=threading.Lock(),
        generation=SimpleNamespace(generation=5, config=cfg, controllers={"primary": ctrl}),
        go_capacity_client=_FakeClient(
            snap_detail={"authority_epoch": 2, "policy_revision": 11, "policy_fingerprint": intended_fp, "runtime_generation": 5},
            cap_view={"installed_target_caps": {"t1": 3}},  # missing override "t_ov"
        ),
        go_operator_client=object(),
        _go_target_overrides={"t_ov": 2},
        _go_adaptive_target_caps={},
        _go_policy_receipt={"authority_epoch": 2, "policy_revision": 10, "fingerprint": "fp-10"},
        _adaptive_policy_mutation_error="",
    )
    mut_bad = GoCapacityPolicyMutator(rt_bad)
    assert mut_bad.apply_target_limit(ctrl, "t1", 3) is False
    assert rt_bad._go_adaptive_target_caps == {}
    assert rt_bad._go_policy_receipt["policy_revision"] == 10

    # Case B: Generation mismatch -> MUST REJECT!
    rt_gen = SimpleNamespace(
        _publication_lock=threading.Lock(),
        generation=SimpleNamespace(generation=5, config=cfg, controllers={"primary": ctrl}),
        go_capacity_client=_FakeClient(
            snap_detail={"authority_epoch": 2, "policy_revision": 11, "policy_fingerprint": intended_fp, "runtime_generation": 4},
            cap_view={"installed_target_caps": {"t1": 3}},
        ),
        go_operator_client=object(),
        _go_target_overrides={},
        _go_adaptive_target_caps={},
        _go_policy_receipt={"authority_epoch": 2, "policy_revision": 10, "fingerprint": "fp-10"},
        _adaptive_policy_mutation_error="",
    )
    assert GoCapacityPolicyMutator(rt_gen).apply_target_limit(ctrl, "t1", 3) is False

    # Case C (LOC-R31-019): Target caps match, BUT global/account/client cap differs
    # (different canonical fingerprint) -> MUST REJECT!
    rt_fp_mismatch = SimpleNamespace(
        _publication_lock=threading.Lock(),
        generation=SimpleNamespace(generation=5, config=cfg, controllers={"primary": ctrl}),
        go_capacity_client=_FakeClient(
            snap_detail={"authority_epoch": 2, "policy_revision": 11, "policy_fingerprint": mismatched_global_fp, "runtime_generation": 5},
            cap_view={"installed_target_caps": {"t1": 3, "t_ov": 2}},
        ),
        go_operator_client=object(),
        _go_target_overrides={"t_ov": 2},
        _go_adaptive_target_caps={},
        _go_policy_receipt={"authority_epoch": 2, "policy_revision": 10, "fingerprint": "fp-10"},
        _adaptive_policy_mutation_error="",
    )
    assert GoCapacityPolicyMutator(rt_fp_mismatch).apply_target_limit(ctrl, "t1", 3) is False
    assert rt_fp_mismatch._go_adaptive_target_caps == {}

    # Case D: Complete policy identity including exact canonical fingerprint matches -> accepts!
    rt_ok = SimpleNamespace(
        _publication_lock=threading.Lock(),
        generation=SimpleNamespace(generation=5, config=cfg, controllers={"primary": ctrl}),
        go_capacity_client=_FakeClient(
            snap_detail={"authority_epoch": 2, "policy_revision": 11, "policy_fingerprint": intended_fp, "runtime_generation": 5},
            cap_view={"installed_target_caps": {"t1": 3, "t_ov": 2}},
        ),
        go_operator_client=object(),
        _go_target_overrides={"t_ov": 2},
        _go_adaptive_target_caps={},
        _go_policy_receipt={"authority_epoch": 2, "policy_revision": 10, "fingerprint": "fp-10"},
        _adaptive_policy_mutation_error="",
    )
    assert GoCapacityPolicyMutator(rt_ok).apply_target_limit(ctrl, "t1", 3) is True
    assert rt_ok._go_adaptive_target_caps == {"t1": 3}
    assert rt_ok._go_policy_receipt["policy_revision"] == 11
    assert rt_ok._go_policy_receipt["fingerprint"] == intended_fp
    assert rt_ok._go_policy_receipt["reconciled_after_uncertain_publish"] is True


def test_r27_06_model_capacity_calibration_runner():
    # Synthetic curve: useful TPS scales 1->2->3, then plateaus/errors at 4.
    curve = {
        1: {"completed": 10, "errors": 0, "settled": 10, "p95_ttft_ms": 400, "useful_tps": 50.0},
        2: {"completed": 10, "errors": 0, "settled": 10, "p95_ttft_ms": 450, "useful_tps": 95.0},
        3: {"completed": 10, "errors": 0, "settled": 10, "p95_ttft_ms": 600, "useful_tps": 130.0},
        4: {"completed": 8, "errors": 2, "settled": 8, "p95_ttft_ms": 1800, "useful_tps": 120.0},
    }
    report = run_model_capacity_calibration(
        provider="openai",
        account="acct-1",
        model="gpt-4o",
        approved_ceiling=4,
        stage_probe=lambda c: curve[c],
    )
    assert report["approved_ceiling"] == 4
    assert report["recommended_concurrency"] == 3
    assert report["best_useful_tps"] == 130.0
    assert report["stop_reason"] == "error_rate_exceeded"
    assert report["production_limits_modified"] is False
    assert len(report["stages"]) == 4
