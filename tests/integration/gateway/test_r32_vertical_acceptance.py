"""LOC-R32 vertical integration & acceptance tests (R32-001 through R32-022)."""
from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal
import json
import threading
from types import SimpleNamespace
from typing import Any

from gateway.accounting.pricing import ModelPrice
from gateway.accounting.service import SettlementOutcome
from gateway.models.aliases import AliasTable
from gateway.models.registry import ModelRegistry, ModelSpec
from gateway.providers.types import CacheTelemetry, ProviderCacheCapabilities, ProviderUsage
from gateway.router import affinity as affinity_mod
from gateway.router.affinity import (
    CacheAffinityCandidate,
    CacheAffinityStore,
    CacheAffinityTarget,
    session_key_digest,
)
from gateway.router.cache_evidence import CacheLocalityStore
from gateway.router.policy import RoutingPolicy
from gateway.router.resolver import Router
from gateway.runtime.coordinator_credentials import CoordinatorCredentialsMixin
from gateway.runtime.coordinator_terminal import settle_terminal_execution


class _R32Coord(CoordinatorCredentialsMixin):
    def __init__(self, config: Any) -> None:
        self.application = None
        self.handler = SimpleNamespace(
            config=config,
            path="/v1/chat/completions",
            _authorize_model=lambda *a, **kw: None,
        )

    def resolve_execution(
        self,
        *,
        router,
        requested_model,
        permissions,
        inbound_environment,
        routing_mode,
        required_features,
        context_tokens,
        affinity_hint=None,
        adapter_features_for=None,
        cache_scores=None,
    ):
        dec = router.resolve(
            requested_model,
            permissions=permissions,
            required_features=required_features,
            context_tokens=context_tokens,
            affinity_hint=affinity_hint,
            adapter_features_for=adapter_features_for,
            cache_scores=cache_scores,
        )
        return ("ok", dec)

    def bind_executable_target(self, plan, decision):
        return replace(
            plan,
            target_provider=decision.target.provider,
            target_model=decision.served_model,
            upstream_model_id=decision.target.model_id,
        )


@dataclass(frozen=True)
class _Plan:
    logical_request_id: str
    principal: Any
    route: Any
    generation: Any
    route_model: str = "chat-smart"
    target_provider: str = ""
    target_model: str = ""
    upstream_model_id: str = ""
    is_metadata: bool = False
    context_requirement: Any = None
    affinity_action: str = ""
    affinity_detail: str = ""
    session_id: str = ""
    affinity_candidate: Any = None
    prefix_characterization: Any = None
    cache_prediction: Any = None


def test_r32_001_credential_rotation_prevents_inheriting_prior_credential_locality(monkeypatch):
    """LOC-R32-001 (P0): rotating credential A -> B for same provider/account/model prevents inheriting A's warm locality."""
    aff_store = CacheAffinityStore()
    loc_store = CacheLocalityStore()
    monkeypatch.setenv("LOCUS_CACHE_AFFINITY_ENABLED", "1")
    monkeypatch.setattr(affinity_mod, "_default_store", aff_store)
    monkeypatch.setattr(affinity_mod, "_default_locality_store", loc_store)

    reg = ModelRegistry()
    reg.register(
        ModelSpec(
            model_id="dest-a",
            upstream_model_id="gpt-4o",
            provider="openai",
            account="acct-shared",
            environment="env-a",
        )
    )
    aliases = AliasTable((("chat-smart", ("dest-a",)),))
    price = ModelPrice(
        input_rate=Decimal("0.00001"),
        output_rate=Decimal("0.00002"),
        cached_input_rate=Decimal("0.000001"),
    )
    router = Router(registry=reg, aliases=aliases, policy=RoutingPolicy(), price_table={"dest-a": price})

    active_cred = {"id": "cred-A", "ver": 1}

    class _RotatingCredMgr:
        def select(self, provider: str, account: str, *, now=None, credential_id: str = ""):
            return SimpleNamespace(credential_id=active_cred["id"], version=active_cred["ver"])

    gen = SimpleNamespace(
        config=SimpleNamespace(
            direct_model_mode="strict",
            routing_mode="provider_routes",
            cache_optimization_mode="active",
            cache_optimization_objective="balanced",
            chars_per_token=3.5,
        ),
        model_router=router,
        accounting_service=None,
        credential_manager=_RotatingCredMgr(),
        cache_optimization_mode="active",
        cache_optimization_objective="balanced",
        controllers={},
        price_table={"dest-a": price},
    )
    coord = _R32Coord(gen.config)
    principal = SimpleNamespace(name="app-rot", authenticated=True, permissions=())
    body = json.dumps({
        "model": "chat-smart",
        "messages": [
            {"role": "system", "content": "System prompt " * 150},
            {"role": "user", "content": "Question 1"},
        ],
        "max_tokens": 128,
    }).encode("utf-8")

    # Request 1 under cred-A:v1 -> bind and settle warm HIT observation.
    p1 = _Plan(
        logical_request_id="req-r1",
        principal=principal,
        route=SimpleNamespace(environment="env-a", forwarded_path="/v1/chat/completions"),
        generation=gen,
        session_id="sess-rot-1",
    )
    r1 = coord.bind_executable_plan(p1, body, "chat-smart", "chat-smart", "POST", session_id="sess-rot-1")
    assert r1[0] == "ok"
    b1 = r1[1]
    settle_terminal_execution(
        plan=b1,
        state=SimpleNamespace(
            settlement_started=False,
            terminal_override=None,
            terminal_disposition="completed",
            may_have_executed=True,
            attempt_ids=["att-rot-1"],
            credential_id="cred-A",
            credential_version="1",
            latest_result=SimpleNamespace(
                usage=ProviderUsage(
                    input_tokens=1000,
                    output_tokens=50,
                    cache_telemetry=CacheTelemetry(read_tokens=850, eligible_input_tokens=1000, observation_state="HIT"),
                )
            ),
            recorded_entry=None,
            current_reservation=None,
        ),
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.COMPLETED,
        money_is_resolved=lambda *a: True,
    )

    # Request 2 still under cred-A:v1 -> sees warm prediction!
    r2 = coord.bind_executable_plan(p1, body, "chat-smart", "chat-smart", "POST", session_id="sess-rot-1")
    assert r2[0] == "ok"
    assert r2[1].cache_prediction is not None
    assert r2[1].cache_prediction.expected_reusable_tokens > 0

    # Rotate credential to cred-B:2 for the EXACT SAME provider/account/model!
    active_cred["id"] = "cred-B"
    active_cred["ver"] = 2

    # Request 3 under cred-B:2 -> MUST NOT inherit cred-A's locality (no model-only fallback)!
    r3 = coord.bind_executable_plan(p1, body, "chat-smart", "chat-smart", "POST", session_id="sess-rot-1")
    assert r3[0] == "ok"
    assert r3[1].cache_prediction is None


def test_r32_007_preservation_claim_resume_race_budget_race_and_uncertain_liability():
    """LOC-R32-007 (P0): resume after CLAIMED blocks dispatch; racing dispatches respect 1-slot budget; uncertain retains liability."""
    from gateway.context.preservation import (
        CachePreservationController,
        CachePreservationPolicy,
        PreservationExecutionOutcome,
        SessionPauseTracker,
    )

    now = [1000.0]
    wall = [1_700_000_000.0]
    policy = CachePreservationPolicy(
        enabled=True,
        max_requests_per_session=2,
        max_daily_requests=1,
        max_daily_cost_usd=Decimal("0.05"),
        minimum_expected_reusable_tokens=500,
        minimum_residency_confidence=0.5,
        max_pause_preservation_seconds=300.0,
    )
    caps = ProviderCacheCapabilities(native_cache_refresh=True)

    # 1. Synchronization barrier: claim due intent -> resume session BEFORE dispatch -> 0 dispatches!
    dispatched_1: list[str] = []
    tracker1 = SessionPauseTracker(clock=lambda: now[0])
    tracker1.record_turn_completed("sess-race")
    now[0] += 15.0
    tracker1.record_turn_completed("sess-race")
    now[0] += 15.0

    ctrl1_holder: dict[str, Any] = {}

    def _on_claimed(intent):
        # Simulate application session resuming AFTER intent was CLAIMED!
        ctrl1_holder["ctrl"].on_session_resumed(intent.session_digest)

    ctrl1 = CachePreservationController(
        policy=policy,
        pause_tracker=tracker1,
        dispatch_refresh=lambda s, m: (dispatched_1.append(s) or PreservationExecutionOutcome("settled")),
        on_intent_claimed=_on_claimed,
        clock=lambda: now[0],
        wall_clock=lambda: wall[0],
    )
    ctrl1_holder["ctrl"] = ctrl1
    dec = ctrl1.schedule_if_eligible(
        session_digest="sess-race",
        provider_caps=caps,
        client_opted_in=True,
        expected_reusable_tokens=2000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.10"),
        refresh_cost_usd=Decimal("0.01"),
        due_in_seconds=10.0,
    )
    assert dec.eligible is True
    now[0] += 15.0
    assert ctrl1.run_due_once() == 0
    assert dispatched_1 == []

    # 2. Race two due sessions against max_daily_requests=1 -> ONLY ONE dispatches!
    dispatched_2: list[str] = []
    tracker2 = SessionPauseTracker(clock=lambda: now[0])
    for s in ("sess-a", "sess-b"):
        tracker2.record_turn_completed(s)
        now[0] += 15.0
        tracker2.record_turn_completed(s)
        now[0] += 15.0
    ctrl2 = CachePreservationController(
        policy=policy,
        pause_tracker=tracker2,
        dispatch_refresh=lambda s, m: (dispatched_2.append(s) or PreservationExecutionOutcome("settled", Decimal("0.01"))),
        clock=lambda: now[0],
        wall_clock=lambda: wall[0],
    )
    for s in ("sess-a", "sess-b"):
        assert ctrl2.schedule_if_eligible(
            session_digest=s,
            provider_caps=caps,
            client_opted_in=True,
            expected_reusable_tokens=2000,
            residency_confidence=0.9,
            avoided_rebuild_cost_usd=Decimal("0.10"),
            refresh_cost_usd=Decimal("0.01"),
            due_in_seconds=5.0,
        ).eligible is True
    now[0] += 10.0
    results: list[int] = []
    t1 = threading.Thread(target=lambda: results.append(ctrl2.run_due_once()))
    t2 = threading.Thread(target=lambda: results.append(ctrl2.run_due_once()))
    t1.start()
    t2.start()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)
    assert sum(results) == 1
    assert len(dispatched_2) == 1

    # 3. Uncertain upstream result retains liability; daily rollover resets window.
    tracker3 = SessionPauseTracker(clock=lambda: now[0])
    tracker3.record_turn_completed("sess-unc")
    now[0] += 15.0
    tracker3.record_turn_completed("sess-unc")
    now[0] += 15.0
    ctrl3 = CachePreservationController(
        policy=policy,
        pause_tracker=tracker3,
        dispatch_refresh=lambda s, m: PreservationExecutionOutcome("uncertain", detail="timeout"),
        clock=lambda: now[0],
        wall_clock=lambda: wall[0],
    )
    assert ctrl3.schedule_if_eligible(
        session_digest="sess-unc",
        provider_caps=caps,
        client_opted_in=True,
        expected_reusable_tokens=2000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.10"),
        refresh_cost_usd=Decimal("0.02"),
        due_in_seconds=0.0,
    ).eligible is True
    assert ctrl3.run_due_once() == 0
    assert ctrl3.uncertain_count == 1
    assert ctrl3.retained_uncertain_cost_usd == Decimal("0.02")

    # Advance wall clock by 1 full day -> daily rollover clears daily window.
    wall[0] += 86401.0
    assert ctrl3.schedule_if_eligible(
        session_digest="sess-unc",
        provider_caps=caps,
        client_opted_in=True,
        expected_reusable_tokens=2000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.10"),
        refresh_cost_usd=Decimal("0.02"),
        due_in_seconds=0.0,
    ).eligible is True


def test_r32_008_009_010_qualification_fail_closed_target_identity_and_budget():
    """LOC-R32-008/009/010 (P0): incomplete serving target fails closed; 4-state identity; non-200 retains uncertain."""
    from ops.qualification.provider_budget import InvariantViolationError, QualificationBudgetGuard
    from ops.qualification.provider_cases import (
        CapacityObservation,
        IdentityCheckStatus,
        ProbeResponse,
        classify_identity_observation,
        run_capability_case,
    )
    from ops.qualification.provider_evidence import CapabilityQualification
    from ops.qualification.provider_runner import (
        ProviderQualificationSpec,
        ServingTargetVerification,
        verify_serving_target,
    )

    spec = ProviderQualificationSpec(
        release_id="rel-r32",
        runtime_generation=5,
        provider="openai",
        environment="openai",
        account="acct-1",
        model="gpt-4o",
        capabilities=("credential_isolation",),
        max_requests=5,
        max_input_tokens=500,
        max_output_tokens=500,
        max_budget_usd=Decimal("0.50"),
        deadline_seconds=30.0,
    )

    # Missing environments projection MUST fail closed (never fill observed from expected!).
    try:
        verify_serving_target(spec, {"release_id": "rel-r32", "runtime_generation": 5})
        assert False, "expected failure on missing environments"
    except InvariantViolationError as exc:
        assert "environments" in str(exc)

    # Missing account field MUST fail closed.
    try:
        verify_serving_target(
            spec,
            {
                "release_id": "rel-r32",
                "runtime_generation": 5,
                "environments": {"openai": {"provider_id": "openai", "models": ["gpt-4o"]}},
            },
        )
        assert False, "expected failure on missing account"
    except InvariantViolationError as exc:
        assert "account" in str(exc)

    # Complete affirmative evidence returns ServingTargetVerification with evidence_digest.
    ver = verify_serving_target(
        spec,
        {
            "release_id": "rel-r32",
            "runtime_generation": 5,
            "transport_backend": "python",
            "environments": {
                "openai": {"provider_id": "openai", "account": "acct-1", "models": ["gpt-4o"]}
            },
        },
    )
    assert isinstance(ver, ServingTargetVerification)
    assert ver.observed.model == "gpt-4o"
    assert len(ver.evidence_digest) == 64

    # R32-009: 4-state identity classification distinguishes NOT_OBSERVED from MISMATCH.
    resp_missing_model = ProbeResponse(
        status_code=200,
        headers={},
        body_bytes=b'{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":5,"completion_tokens":3}}',
        latency_ms=1.0,
        source_component="synthetic_provider",
        observed_provider="openai",
        observed_account="acct-1",
        observed_model=None,
    )
    checks = classify_identity_observation(resp_missing_model, "openai", "acct-1", "gpt-4o")
    assert checks["provider"] == IdentityCheckStatus.OBSERVED_MATCH
    assert checks["account"] == IdentityCheckStatus.OBSERVED_MATCH
    assert checks["model"] == IdentityCheckStatus.NOT_OBSERVED

    class _OneShotTransport:
        def __init__(self, r: ProbeResponse) -> None:
            self._r = r

        def query_capacity(self):
            return CapacityObservation(known=True, active_permits=0)

        def send_probe(self, **kwargs):
            return self._r

    guard = QualificationBudgetGuard(
        provider="openai",
        model="gpt-4o",
        max_requests=5,
        max_input_tokens=1000,
        max_output_tokens=1000,
        max_budget_usd=Decimal("0.50"),
        deadline_seconds=30.0,
        mode="live",
        fallback_max_cost_per_request_usd=Decimal("0.02"),
    )
    iso_res = run_capability_case(
        capability="credential_isolation",
        provider="openai",
        environment="openai",
        account="acct-1",
        model="gpt-4o",
        declared_capabilities=None,
        transport=_OneShotTransport(resp_missing_model),
        budget=guard,
    )
    assert iso_res.status == CapabilityQualification.BLOCKED
    assert iso_res.evidence["identity_checks"]["model"] == "NOT_OBSERVED"

    # R32-010: HTTP 500 without usage retains uncertain liability (NOT settled as 0!).
    resp_500 = ProbeResponse(
        status_code=500,
        headers={},
        body_bytes=b'{"error":{"message":"internal"}}',
        latency_ms=2.0,
        source_component="synthetic_provider",
        observed_provider="openai",
        observed_account="acct-1",
        observed_model="gpt-4o",
    )
    run_capability_case(
        capability="non_streaming_completion",
        provider="openai",
        environment="openai",
        account="acct-1",
        model="gpt-4o",
        declared_capabilities=None,
        transport=_OneShotTransport(resp_500),
        budget=guard,
    )
    assert guard.retained_uncertain_usd == Decimal("0.02")


def test_r32_015_batch_item_executor_never_publishes_affinity_on_go_permit_settlement_failure(monkeypatch):
    """LOC-R32-015 (P0): provider returns 200 OK, Go permit settle() raises -> UNCERTAIN and 0 affinity published."""
    from gateway.batch.item_executor import BatchItemContext, BatchItemExecutor, RequestOutcome
    from gateway.batch import go_admission as go_adm_mod

    aff_store = CacheAffinityStore()
    monkeypatch.setenv("LOCUS_CACHE_AFFINITY_ENABLED", "1")
    monkeypatch.setattr(affinity_mod, "_default_store", aff_store)

    class _FailingSettlePermit:
        def settle(self, *, outcome: str):
            raise RuntimeError("go sidecar settlement timeout")

    monkeypatch.setattr(
        go_adm_mod,
        "acquire_go_batch_permit",
        lambda *a, **kw: _FailingSettlePermit(),
    )

    def _ok_exec(**kwargs):
        return SimpleNamespace(
            status=200,
            error=None,
            terminal_incomplete=False,
            evidence=SimpleNamespace(value="executed"),
            usage=SimpleNamespace(input_tokens=10, output_tokens=5),
        )

    executor = BatchItemExecutor(
        now=lambda: 100.0,
        job_cancel_requested=lambda job_id: False,
        acquire_provider_slot=lambda p, m, timeout=0.0: None,
        release_provider_slot=lambda sem: None,
        gateway_worker_id=lambda: "worker-1",
    )
    ctx = BatchItemContext(
        controller=None,
        job_id="job-r32-15",
        index=0,
        item={"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}], "session_id": "batch-sess-fail"},
        builder=lambda idx, item: SimpleNamespace(model="gpt-4o", payload=item),
        execute=_ok_exec,
        adapter=object(),
        target=SimpleNamespace(provider="openai", account="acct-1", base_url="https://api.openai.com"),
        credential=SimpleNamespace(credential_id="cred-1"),
        queue_wait=5.0,
        model_for_admission="gpt-4o",
        priority=2,
        client="app-batch-r32",
        provider="openai",
        max_background_inflight=0,
        go_authority=object(),
        capacity_mode="go",
        environment="openai",
        runtime_generation=1,
        policy_generation=1,
        capacity_scope={
            "model": "gpt-4o",
            "target_id": "openai:acct-1:openai:gpt-4o",
            "credential_scope": "cred-1",
        },
    )
    res = executor.run(ctx)
    assert res.outcome == RequestOutcome.UNCERTAIN
    assert aff_store.recall_for_route(
        principal_name="app-batch-r32",
        provider="",
        account="",
        model_key="gpt-4o",
        client_session_id="batch-sess-fail",
    ) is None


def test_r32_002_measured_performance_inputs_drive_routing_decision(monkeypatch):
    """LOC-R32-002: measured TargetPerformanceEstimate (cold/warm prefill TPS, decode TPS) drives active routing."""
    from gateway.router.cache_economics import TargetPerformanceEstimate

    aff_store = CacheAffinityStore()
    loc_store = CacheLocalityStore()
    monkeypatch.setenv("LOCUS_CACHE_AFFINITY_ENABLED", "1")
    monkeypatch.setattr(affinity_mod, "_default_store", aff_store)
    monkeypatch.setattr(affinity_mod, "_default_locality_store", loc_store)

    reg = ModelRegistry()
    reg.register(ModelSpec(model_id="slow-a", upstream_model_id="m-a", provider="openai", account="a1", environment="env-a"))
    reg.register(ModelSpec(model_id="fast-b", upstream_model_id="m-b", provider="anthropic", account="a2", environment="env-b"))
    aliases = AliasTable((("chat-perf", ("slow-a", "fast-b")),))
    price = ModelPrice(input_rate=Decimal("0.00001"), output_rate=Decimal("0.00002"))
    router = Router(registry=reg, aliases=aliases, policy=RoutingPolicy(), price_table={"slow-a": price, "fast-b": price})

    class _PerfCtl:
        def __init__(self, est: TargetPerformanceEstimate) -> None:
            self._est = est

        def performance_estimate(self, model_id: str) -> TargetPerformanceEstimate:
            return self._est

    gen = SimpleNamespace(
        config=SimpleNamespace(
            direct_model_mode="strict",
            routing_mode="provider_routes",
            cache_optimization_mode="active",
            cache_optimization_objective="latency",
            chars_per_token=3.5,
        ),
        model_router=router,
        accounting_service=None,
        credential_manager=None,
        cache_optimization_mode="active",
        cache_optimization_objective="latency",
        controllers={
            "env-a": _PerfCtl(TargetPerformanceEstimate(cold_prefill_tokens_per_second=500.0, decode_tokens_per_second=20.0, sample_count=20, confidence=0.9)),
            "env-b": _PerfCtl(TargetPerformanceEstimate(cold_prefill_tokens_per_second=8000.0, decode_tokens_per_second=120.0, sample_count=20, confidence=0.9)),
        },
        price_table={"slow-a": price, "fast-b": price},
    )
    coord = _R32Coord(gen.config)
    body = json.dumps({
        "model": "chat-perf",
        "messages": [{"role": "user", "content": "Long prompt " * 200}],
        "max_tokens": 128,
    }).encode("utf-8")
    p = _Plan(
        logical_request_id="req-perf-1",
        principal=SimpleNamespace(name="app-perf", authenticated=True, permissions=()),
        route=SimpleNamespace(environment="env-a", forwarded_path="/v1/chat/completions"),
        generation=gen,
        session_id="sess-perf-1",
    )
    res = coord.bind_executable_plan(p, body, "chat-perf", "chat-perf", "POST", session_id="sess-perf-1")
    assert res[0] == "ok"
    assert res[1].target_model == "fast-b"


def test_r32_003_eligible_candidate_filtering_and_migration_history():
    """LOC-R32-003: Router.eligible_candidate_ids excludes unauthorized candidates; SessionMigrationHistory enforces cooldown."""
    from gateway.router.cache_economics import SessionMigrationHistory
    from gateway.security.authorization import PermissionSet

    reg = ModelRegistry()
    reg.register(ModelSpec(model_id="m-denied", upstream_model_id="m-d", provider="openai", account="acct-d", environment="env-d"))
    reg.register(ModelSpec(model_id="m-allowed", upstream_model_id="m-a", provider="anthropic", account="acct-a", environment="env-a"))
    aliases = AliasTable((("chat-elig", ("m-denied", "m-allowed")),))
    router = Router(registry=reg, aliases=aliases, policy=RoutingPolicy())

    perms = PermissionSet(frozenset({"traffic:use", "provider:anthropic", "account:acct-a", "model:m-allowed"}))
    elig = router.eligible_candidate_ids("chat-elig", permissions=perms)
    assert elig == ["m-allowed"]

    hist = SessionMigrationHistory(cooldown_seconds=30.0)
    assert hist.in_cooldown("sess-1", 100.0) is False
    hist.record_migration("sess-1", "m-allowed", 100.0)
    assert hist.in_cooldown("sess-1", 110.0) is True
    assert hist.in_cooldown("sess-1", 135.0) is False
    assert hist.recent_count("sess-1") == 1


def test_r32_004_005_post_serialization_prefix_and_physical_attempt_candidate_override(monkeypatch):
    """LOC-R32-004/005: Anthropic cache_control produces distinct serialized prefix; retry teaches ONLY completed attempt B."""
    from gateway.context.characterization import characterize_serialized_provider_request
    from gateway.providers.base import ProviderRequest
    from gateway.router.affinity import PhysicalAttemptCacheCandidate

    req_anthropic = ProviderRequest(
        method="POST",
        url="https://api.anthropic.com/v1/messages",
        headers={},
        body=json.dumps({
            "model": "claude-sonnet",
            "system": [{"type": "text", "text": "System prompt", "cache_control": {"type": "ephemeral"}}],
            "messages": [{"role": "user", "content": "Hello"}],
        }).encode("utf-8"),
    )
    req_openai = ProviderRequest(
        method="POST",
        url="https://api.openai.com/v1/chat/completions",
        headers={},
        body=json.dumps({
            "model": "claude-sonnet",
            "messages": [
                {"role": "system", "content": "System prompt"},
                {"role": "user", "content": "Hello"},
            ],
        }).encode("utf-8"),
    )
    c_anth = characterize_serialized_provider_request(
        req_anthropic, adapter_name="anthropic", upstream_model="claude-sonnet", principal_id="app-1", session_id="s1"
    )
    c_oai = characterize_serialized_provider_request(
        req_openai, adapter_name="openai", upstream_model="claude-sonnet", principal_id="app-1", session_id="s1"
    )
    assert c_anth is not None and c_oai is not None
    assert c_anth.serialization_version != c_oai.serialization_version

    # LOC-R32-005: Plan proposed A, but completed physical attempt targeted B -> terminal teaches ONLY B!
    aff_store = CacheAffinityStore()
    loc_store = CacheLocalityStore()
    monkeypatch.setenv("LOCUS_CACHE_AFFINITY_ENABLED", "1")
    monkeypatch.setattr(affinity_mod, "_default_store", aff_store)
    monkeypatch.setattr(affinity_mod, "_default_locality_store", loc_store)

    plan_a = SimpleNamespace(
        logical_request_id="req-retry-ab",
        principal=SimpleNamespace(name="app-ab", authenticated=True),
        generation=None,
        affinity_candidate=CacheAffinityCandidate(
            principal_name="app-ab",
            model_key="chat-smart",
            client_session_id="sess-ab",
            target=CacheAffinityTarget(provider="openai", account="acct-a", model_id="gpt-4o", registry_model="dest-a"),
        ),
        prefix_characterization=c_oai,
        cache_prediction=None,
    )
    phys_b = PhysicalAttemptCacheCandidate(
        logical_request_id="req-retry-ab",
        attempt_id="att-b-2",
        principal_name="app-ab",
        model_key="chat-smart",
        client_session_id="sess-ab",
        target=CacheAffinityTarget(provider="anthropic", account="acct-b", model_id="claude-sonnet", registry_model="dest-b"),
        credential_cache_scope="cred-b:3",
        serialized_prefix=c_anth,
        predicted_reusable_tokens=0.0,
    )
    st_b = SimpleNamespace(
        settlement_started=False,
        terminal_override=None,
        terminal_disposition="completed",
        may_have_executed=True,
        attempt_ids=["att-a-1", "att-b-2"],
        physical_cache_candidate=phys_b,
        latest_result=SimpleNamespace(
            usage=ProviderUsage(
                cache_telemetry=CacheTelemetry(read_tokens=500, eligible_input_tokens=600, observation_state="HIT")
            )
        ),
        recorded_entry=None,
        current_reservation=None,
    )
    settle_terminal_execution(
        plan=plan_a,
        state=st_b,
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.COMPLETED,
        money_is_resolved=lambda *a: True,
    )
    recalled = aff_store.recall_for_route(
        principal_name="app-ab", provider="", account="", model_key="chat-smart", client_session_id="sess-ab"
    )
    assert recalled is not None
    assert recalled.provider == "anthropic"
    assert recalled.account == "acct-b"
    assert loc_store.predict_for_lineage(
        principal_id="app-ab",
        session_digest=session_key_digest("sess-ab"),
        model_id="dest-a",
        provider="openai",
        account="acct-a",
    ) == []


def test_r32_006_013_021_generation_preservation_and_adaptive_workload_observations():
    """LOC-R32-006/013/021: typed adaptive_target_profiles on GatewayConfig, auto-derived WorkloadPressure, and preservation lifecycle."""
    from gateway.admission_adaptive_profiles import AdaptiveTargetProfile
    from gateway.admission_capacity_planner import CapacityObservation, CapacityPlanner
    from gateway.config import GatewayConfig
    from gateway.context.preservation import CachePreservationController, CachePreservationPolicy

    prof = AdaptiveTargetProfile(
        provider="openai",
        account="acct-1",
        model="gpt-4o",
        minimum_concurrency=1,
        maximum_concurrency=6,
    )
    cfg = GatewayConfig(
        adaptive_capacity_mode="shadow",
        adaptive_target_profiles={"openai:acct-1:prod:gpt-4o": prof},
        cache_preservation_enabled=False,
    )
    planner = CapacityPlanner(cfg)
    assert "openai:acct-1:prod:gpt-4o" in planner._target_profiles

    # Real CapacityObservation ingestion auto-derives WorkloadPressure (no manual injection!).
    for i in range(6):
        planner.record_observation(
            CapacityObservation(
                target_key="openai:acct-1:prod:gpt-4o",
                workload_class="interactive",
                outcome="completed",
                admission_concurrency=2,
                dispatch_concurrency=2,
                queue_wait_ms=25.0,
                first_semantic_ms=80.0,
                generation_ms=250.0,
                upstream_service_ms=330.0,
                output_tokens=100,
                observed_at=100.0 + i,
                provider="openai",
                account="acct-1",
                model="gpt-4o",
            )
        )
    wp = planner._workload_pressure.get("openai:acct-1:prod:gpt-4o")
    assert wp is not None
    assert wp.active_requests == 2
    assert wp.queued_requests == 6
    assert wp.observed_decode_tokens_per_second is not None and wp.observed_decode_tokens_per_second > 0

    # Preservation controller generation retirement cancels pending intents.
    pctrl = CachePreservationController(policy=CachePreservationPolicy(enabled=True))
    assert pctrl.on_generation_retired() == 0


def test_r32_017_batch_managed_runner_propagates_vector_transport(tmp_path):
    """LOC-R32-017: ManagedBatchRunner._default_runner propagates vector transport and fails closed when worker is down."""
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import os
    from gateway.batch.managed_runner import ManagedBatchRunner
    from gateway.providers.base import ProviderRequest
    from gateway.providers.transport_policy import TransportPolicy
    from gateway.providers.transport_send import ProviderSendMixin
    from gateway.providers.vector_ipc_worker import ManagedVectorIPCWorker

    hits: list[int] = []

    class _Up(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0") or 0)
            _ = self.rfile.read(length)
            hits.append(1)
            raw = b'{"choices":[{"message":{"content":"batch-vec"},"finish_reason":"stop"}]}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = HTTPServer(("127.0.0.1", 0), _Up)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()

    sock_path = str(tmp_path / "batch-vec.sock")
    worker = ManagedVectorIPCWorker(socket_path=sock_path)
    worker.start()

    class _BatchVecAdapter(ProviderSendMixin):
        name = "batch-vec-adapter"

        def __init__(self, url: str) -> None:
            self._url = url
            self._transport_policy = TransportPolicy(
                allow_http=True, follow_redirects=False, use_environment_proxies=False
            )

        def transport_policy(self):
            return self._transport_policy

        def capabilities(self):
            return SimpleNamespace(has_feature=lambda f: True)

        def build_request(self, request, target, credential):
            return ProviderRequest(
                method="POST",
                url=self._url,
                headers={"Content-Type": "application/json"},
                body=b'{"model":"m1","messages":[{"role":"user","content":"batch"}]}',
            )

        def parse_usage(self, *a, **kw):
            return None

        def classify_error(self, *a, **kw):
            return None

    adapter = _BatchVecAdapter(f"http://127.0.0.1:{port}/v1/chat/completions")
    target = SimpleNamespace(provider="openai", account="acct-1", model_id="m1")
    req = SimpleNamespace(model="m1", stream=False)
    cred = SimpleNamespace(provider="openai", account="acct-1", version="v1", credential_id="c1")

    try:
        res_ok = ManagedBatchRunner._default_runner(
            adapter=adapter,
            target=target,
            request=req,
            credential=cred,
            transport_backend="vector",
            vector_socket=sock_path,
            vector_expected_uid=os.getuid(),
            runtime_generation=2,
            logical_request_id="batch-vec-1",
            attempt_id="att-bv-1",
        )
        assert res_ok.error is None
        assert res_ok.status == 200
        assert len(hits) == 1
    finally:
        worker.stop()
        srv.shutdown()
        srv.server_close()

    # Worker down -> fails closed, ZERO fallback to Python!
    res_down = ManagedBatchRunner._default_runner(
        adapter=adapter,
        target=target,
        request=req,
        credential=cred,
        transport_backend="vector",
        vector_socket=str(tmp_path / "missing.sock"),
        vector_expected_uid=os.getuid(),
        runtime_generation=2,
        logical_request_id="batch-vec-2",
        attempt_id="att-bv-2",
    )
    assert res_down.error is not None
    assert len(hits) == 1


def test_r32_020_022_truthful_feature_status_and_toolchain_reproducibility(monkeypatch):
    """LOC-R32-020/022: vector socket path alone is NOT operational; distinct cache/adaptive status; Go toolchain resolves without PATH."""
    from gateway.runtime.feature_status import build_feature_status
    from ops.capacity_qualification import resolve_qualification_toolchain

    cfg = SimpleNamespace(
        transport_backend="vector",
        vector_transport_socket="/tmp/unverified.sock",
        cache_optimization_mode="observe",
        cache_preservation_enabled=False,
        adaptive_capacity_mode="shadow",
        adaptive_target_profiles={},
        microbatch_enabled=False,
        client_identity_mode="cooperative",
        client_key_mode="hybrid",
    )
    gen = SimpleNamespace(
        transport_backend="vector",
        vector_transport_socket="/tmp/unverified.sock",
        vector_worker_verified=False,
        cache_optimization_mode="observe",
        cache_preservation_enabled=False,
        preservation_controller=None,
    )
    st = build_feature_status(active_config=cfg, active_generation=gen)
    assert st["vector_transport"]["enabled"] is True
    assert st["vector_transport"]["operational"] is False
    assert st["economic_cache_routing"]["enabled"] is False
    assert st["predictive_preservation"]["operational"] is False
    assert st["cache_aware_adaptive_profiles"]["enabled"] is False
    assert st["passive_prefix_characterization"]["operational"] is True

    # LOC-R32-022: Even with minimal PATH excluding go/bin, resolver finds Go cleanly!
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    tc = resolve_qualification_toolchain()
    assert tc["python_version"]
    assert tc["go_available"] is True
    assert tc["go_executable"].endswith("/go")
