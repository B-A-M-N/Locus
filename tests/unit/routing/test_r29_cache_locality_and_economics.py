"""LOC-R29 tests: comparative locality evidence, RouteWise semantics, cache economics, and WorkloadPressure."""
from __future__ import annotations

from decimal import Decimal
import pytest

from gateway.admission_adaptive_profiles import WorkloadPressure
from gateway.router.cache_economics import (
    CacheOptimizationPolicy,
    CachePricingRates,
    compute_expected_inference_cost,
    evaluate_candidate_optimization,
    evaluate_migration_decision,
    rank_eligible_candidates,
)
from gateway.router.cache_evidence import CacheDomain, CacheLocalityStore


def test_r29_routewise_evidence_semantics_and_a_miss_b_miss_a_hit():
    now = [100.0]
    store = CacheLocalityStore(max_entries=16, default_ttl_seconds=300.0, clock=lambda: now[0])

    dom_a = CacheDomain(principal_id="app-1", session_digest="sess-1", provider="prov-a", account="acct-1", model_id="m1")
    dom_b = CacheDomain(principal_id="app-1", session_digest="sess-1", provider="prov-b", account="acct-1", model_id="m1")

    # 1. Strong positive observation on A (95% cached)
    ev_a = store.observe(
        domain=dom_a, logical_request_id="r1", attempt_id="a1",
        observation_state="HIT", input_tokens=100_000, cache_read_tokens=95_000,
        checkpoint_digests=("h1", "h2"), checkpoint_tokens=(50_000, 100_000),
    )
    assert ev_a is not None
    assert ev_a.last_positive_at == 100.0
    assert ev_a.confidence > 0.8

    # 2. Duplicate settlement (same logical_request_id + attempt_id) is deduplicated!
    ev_dup = store.observe(
        domain=dom_a, logical_request_id="r1", attempt_id="a1",
        observation_state="HIT", input_tokens=100_000, cache_read_tokens=95_000,
    )
    assert ev_dup.positive_samples == 1
    assert store.deduplicated_observations == 1

    # 3. Unknown observation does NOT become a miss or alter positive evidence.
    now[0] = 120.0
    ev_unk = store.observe(
        domain=dom_a, logical_request_id="r2", attempt_id="a1",
        observation_state="UNKNOWN",
    )
    assert ev_unk.negative_samples == 0
    assert store.unknown_observations == 1

    # 4. Near-expiry miss on A reduces confidence and NEVER refreshes last_positive_at or expires_at!
    now[0] = 350.0
    ev_miss = store.observe(
        domain=dom_a, logical_request_id="r3", attempt_id="a1",
        observation_state="MISS", input_tokens=100_000, cache_read_tokens=0,
    )
    assert ev_miss is not None
    assert ev_miss.last_positive_at == 100.0  # Unchanged!
    assert ev_miss.expires_at == 400.0        # Unchanged!
    assert ev_miss.negative_samples == 1

    # 5. Moving to B preserves A's comparative evidence (A miss -> B miss -> A hit).
    store.observe(
        domain=dom_b, logical_request_id="r4", attempt_id="a1",
        observation_state="MISS", input_tokens=100_000, cache_read_tokens=0,
    )
    preds = store.predict_for_lineage(
        principal_id="app-1", session_digest="sess-1", model_id="m1",
        checkpoint_digests=("h1", "h2", "h3"), checkpoint_tokens=(50_000, 100_000, 105_000),
        estimated_input_tokens=105_000,
    )
    assert len(preds) == 1 and preds[0].domain.provider == "prov-a"

    # 6. Expired evidence is NEVER resurrected by a miss.
    now[0] = 500.0
    ev_exp_miss = store.observe(
        domain=dom_a, logical_request_id="r5", attempt_id="a1",
        observation_state="MISS", input_tokens=100_000, cache_read_tokens=0,
    )
    assert ev_exp_miss is None
    assert store.size() == 0


def test_r29_high_cardinality_churn_stays_bounded():
    store = CacheLocalityStore(max_entries=32)
    for i in range(200):
        dom = CacheDomain(
            principal_id="app-1", session_digest=f"sess-{i}", provider="prov-a", account="acct-1", model_id="m1"
        )
        store.observe(
            domain=dom, logical_request_id=f"r-{i}", attempt_id="a1",
            observation_state="HIT", input_tokens=10_000, cache_read_tokens=9_000,
        )
    assert store.size() <= 32


def test_r29_cache_economics_and_economic_stickiness():
    rates = CachePricingRates(
        input_per_token=Decimal("0.00000015"),
        cache_read_per_token=Decimal("0.000000003"),
        output_per_token=Decimal("0.00000060"),
    )
    # Warm destination with 3s queue vs cold destination with 0s queue on 100K input:
    # Warm: 3s queue + (14.5K / 4000) = 6.625s; Cold: 0s queue + (100K / 4000) = 25.0s!
    warm = evaluate_candidate_optimization(
        target_id="dest-warm",
        input_tokens=100_000,
        expected_output_tokens=300,
        expected_reusable_tokens=85_500.0,
        evidence_confidence=0.90,
        queue_seconds=3.0,
        prefill_tokens_per_second=4000.0,
        rates=rates,
    )
    cold = evaluate_candidate_optimization(
        target_id="dest-cold",
        input_tokens=100_000,
        expected_output_tokens=300,
        expected_reusable_tokens=0.0,
        evidence_confidence=0.0,
        queue_seconds=0.0,
        prefill_tokens_per_second=4000.0,
        rates=rates,
    )
    policy = CacheOptimizationPolicy(mode="active", objective="balanced", minimum_migration_benefit=0.10)
    ranked = rank_eligible_candidates([cold, warm], policy=policy)
    assert ranked[0].target_id == "dest-warm"

    dec_retain = evaluate_migration_decision(
        current=warm, proposed=cold, current_target_eligible=True, policy=policy
    )
    assert dec_retain.migrate is False

    # If warm destination becomes unavailable, migrate cleanly to eligible alternative.
    dec_failover = evaluate_migration_decision(
        current=warm, proposed=cold, current_target_eligible=False, policy=policy
    )
    assert dec_failover.migrate is True


def test_r29_workload_pressure_distinguishes_cold_vs_warm_prefill():
    warm_p = WorkloadPressure(active_requests=1, queued_requests=0, estimated_pending_cold_tokens=4_000)
    cold_p = WorkloadPressure(active_requests=1, queued_requests=0, estimated_pending_cold_tokens=200_000)
    assert warm_p.workload_class() == "warm_cache_heavy"
    assert cold_p.workload_class() == "cold_prefill_heavy"
    assert cold_p.estimated_prefill_backlog_seconds() == 50.0 * warm_p.estimated_prefill_backlog_seconds()


def test_r29_live_seams_planner_cli_and_resolver():
    # 1. CapacityPlanner owns AdaptiveTargetProfile, WorkloadPressure, and account reconciliation
    from gateway.admission_adaptive_profiles import AdaptiveSignalSummary, AdaptiveTargetProfile
    from gateway.admission_capacity_planner import CapacityPlanner
    from gateway.config import GatewayConfig

    planner = CapacityPlanner(GatewayConfig())
    prof = AdaptiveTargetProfile(
        provider="openai", account="acct-1", model="gpt-4o",
        minimum_concurrency=1, maximum_concurrency=6,
    )
    planner.register_target_profile("t1", prof)
    wp = WorkloadPressure(active_requests=2, queued_requests=0, estimated_pending_cold_tokens=80_000)
    planner.record_workload_pressure("t1", wp)
    assert planner.get_workload_pressure("t1").workload_class() == "cold_prefill_heavy"
    dec = planner.evaluate_profiled_target(
        "t1", AdaptiveSignalSummary(sample_count=10, decode_tps_avg=30.0), current_limit=3
    )
    assert dec.action == "increase" and dec.proposed_limit == 4
    rec = planner.reconcile_account_caps({"t1": 4, "t2": 4}, account_cap=5)
    assert sum(rec.values()) == 5

    # 2. operator_cli parses all 6 `locus cache` subcommands
    from gateway.runtime.operator_cli import _build_parser
    parser = _build_parser()
    for sub in ("status", "report", "locality", "migrations", "economics", "preservation"):
        ns = parser.parse_args(["cache", sub, "--json"])
        assert ns.command == "cache" and ns.cache_action == sub and ns.json is True
