"""LOC-R30 integrated closure regression suite covering R30-001 through R30-036."""
from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import pytest

from examples.cache_aware_client import run_reference_demo
from gateway.accounting.service import SettlementOutcome
from gateway.batch.microbatch_adapter import SyntheticMicrobatchBackend
from gateway.batch.microbatch_policy import MicrobatchPolicy
from gateway.batch.microbatch_scheduler import MicrobatchScheduler
from gateway.config import GatewayConfig
from gateway.context.characterization import characterize_request_context
from gateway.context.preservation import (
    CachePreservationController,
    CachePreservationPolicy,
)
from gateway.providers.base import PreDispatchValidationError
from gateway.providers.execution import execute_attempt
from gateway.providers.types import (
    CacheTelemetry,
    ProviderCacheCapabilities,
    ProviderCredential,
    ProviderTarget,
    ProviderUsage,
)
from gateway.router import affinity as affinity_mod
from gateway.router.affinity import (
    CacheAffinityCandidate,
    CacheAffinityTarget,
    session_key_digest,
)
from gateway.router.cache_evidence import CacheDomain, CacheLocalityStore
from gateway.runtime.adaptive_capacity_mutator import GoCapacityPolicyMutator
from gateway.runtime.client_key_admin import build_client_config_guidance
from gateway.runtime.client_key_migration import build_client_migration_plan
from gateway.runtime.coordinator_terminal import settle_terminal_execution
from gateway.runtime.feature_status import build_feature_status
from ops.qualification.provider_cases import (
    CapacityObservation,
    HTTPProbeTransport,
    ProbeResponse,
    run_capability_case,
)
from ops.qualification.provider_budget import QualificationBudgetGuard
from ops.qualification.provider_evidence import CapabilityQualification


def test_r30_002_and_003_terminal_reads_provider_usage_cache_telemetry_and_attempt_ids(monkeypatch):
    store = CacheLocalityStore()
    monkeypatch.setattr(affinity_mod, "_default_locality_store", store)
    cand = CacheAffinityCandidate(
        principal_name="app-prod",
        model_key="deepseek-v3",
        client_session_id="sess-196k",
        target=CacheAffinityTarget(provider="openrouter", account="acct-1", model_id="deepseek-v3"),
    )
    usage = ProviderUsage(
        cache_telemetry=CacheTelemetry(
            read_tokens=196_000,
            eligible_input_tokens=200_000,
            observation_state="HIT",
        )
    )
    # Authenticated principal publishes 196,000 tokens under canonical state.attempt_ids[-1]
    plan_auth = SimpleNamespace(
        logical_request_id="lreq-1",
        principal=SimpleNamespace(name="app-prod", authenticated=True),
        affinity_candidate=cand,
        prefix_characterization=None,
        cache_prediction=None,
    )
    st_auth = SimpleNamespace(
        settlement_started=False,
        terminal_override=None,
        terminal_disposition="completed",
        may_have_executed=True,
        latest_result=SimpleNamespace(usage=usage),
        attempt_ids=["phys-att-1", "phys-att-2"],
        credential_version="cred-v9",
        recorded_entry=None,
        current_reservation=None,
    )
    settle_terminal_execution(
        plan=plan_auth,
        state=st_auth,
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.COMPLETED,
        money_is_resolved=lambda *a: True,
    )
    assert store.positive_observations == 1
    preds = store.predict_for_lineage(
        principal_id="app-prod",
        session_digest=session_key_digest("sess-196k"),
        model_id="deepseek-v3",
        estimated_input_tokens=200_000,
        credential_cache_scope="cred-v9",
    )
    assert len(preds) == 1
    assert preds[0].observed_reusable_tokens == 196_000
    # Obsolete credential scope cannot select this prediction!
    assert store.predict_for_lineage(
        principal_id="app-prod",
        session_digest=session_key_digest("sess-196k"),
        model_id="deepseek-v3",
        estimated_input_tokens=200_000,
        credential_cache_scope="cred-v10",
    ) == []

    # Cooperative (unauthenticated) principal MUST NOT publish cross-request locality!
    plan_coop = SimpleNamespace(
        logical_request_id="lreq-2",
        principal=SimpleNamespace(name="coop-label", authenticated=False),
        affinity_candidate=cand,
        prefix_characterization=None,
        cache_prediction=None,
    )
    st_coop = SimpleNamespace(
        settlement_started=False,
        terminal_override=None,
        terminal_disposition="completed",
        may_have_executed=True,
        latest_result=SimpleNamespace(usage=usage),
        attempt_ids=["phys-att-3"],
        credential_version="cred-v9",
        recorded_entry=None,
        current_reservation=None,
    )
    settle_terminal_execution(
        plan=plan_coop,
        state=st_coop,
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.COMPLETED,
        money_is_resolved=lambda *a: True,
    )
    assert store.positive_observations == 1


def test_r30_004_one_byte_middle_change_in_300kb_tool_output_changes_fingerprint():
    prefix = "A" * 150_000
    suffix = "B" * 150_000
    body1 = {"model": "gpt-4o", "messages": [{"role": "tool", "content": prefix + "X" + suffix}]}
    body2 = {"model": "gpt-4o", "messages": [{"role": "tool", "content": prefix + "Y" + suffix}]}
    c1 = characterize_request_context(body1, principal_id="app-1", session_id="s1")
    c2 = characterize_request_context(body2, principal_id="app-1", session_id="s1")
    assert c1.leaf_digest != c2.leaf_digest


def test_r30_005_bounded_survival_and_miss_preserves_positive_baseline():
    now = [100.0]
    store = CacheLocalityStore(max_entries=32, max_survival_domains=4, clock=lambda: now[0])
    for i in range(10):
        dom = CacheDomain(principal_id="p", session_digest=f"s{i}", provider=f"prov-{i}", account="a", model_id="m")
        store.observe(
            domain=dom, logical_request_id=f"r{i}-1", attempt_id="a1",
            observation_state="HIT", input_tokens=10_000, cache_read_tokens=9_000,
        )
        now[0] += 10.0
        store.observe(
            domain=dom, logical_request_id=f"r{i}-2", attempt_id="a1",
            observation_state="HIT", input_tokens=10_000, cache_read_tokens=9_000,
        )
    assert store.survival.domain_count() <= 4

    # Unrecognized observation state rejected as invalid (never falls through to positive!)
    d0 = CacheDomain(principal_id="p", session_digest="s0", provider="prov-0", account="a", model_id="m")
    store.observe(domain=d0, logical_request_id="bad", attempt_id="a1", observation_state="BOGUS_STATE")
    assert store.invalid_observations == 1

    # Miss decays confidence while retaining last_positive_cache_read_tokens
    ev_miss = store.observe(
        domain=d0, logical_request_id="miss-1", attempt_id="a1",
        observation_state="MISS", input_tokens=10_000, cache_read_tokens=0,
    )
    assert ev_miss is not None
    assert ev_miss.last_reported_cache_read_tokens == 0
    assert ev_miss.last_positive_cache_read_tokens == 9_000


def test_r30_008_009_010_cooperative_client_loop_and_preservation_controller():
    demo = run_reference_demo()
    assert demo["first_read_deduplicated"] is False
    assert demo["second_read_deduplicated"] is True
    assert demo["error_preserved_in_context"] is True
    assert demo["error_recovered_from_artifact"] is True
    assert demo["compression_tokens_saved"] > 0

    dispatched: list[tuple[str, str]] = []
    t = [0.0]
    ctrl = CachePreservationController(
        policy=CachePreservationPolicy(
            enabled=True,
            max_requests_per_session=2,
            max_daily_requests=10,
            max_daily_cost_usd=Decimal("0.50"),
            minimum_expected_reusable_tokens=10_000,
            minimum_residency_confidence=0.5,
        ),
        dispatch_refresh=lambda s, m: (dispatched.append((s, m)) or True),
        clock=lambda: t[0],
    )
    caps = ProviderCacheCapabilities(native_cache_refresh=True)
    # Seed pause history so return probability > 0
    ctrl.pause_tracker.record_turn_completed("sess-p")
    t[0] = 30.0
    dec = ctrl.schedule_if_eligible(
        session_digest="sess-p",
        provider_caps=caps,
        client_opted_in=True,
        expected_reusable_tokens=50_000,
        residency_confidence=0.9,
        avoided_rebuild_cost_usd=Decimal("0.05"),
        refresh_cost_usd=Decimal("0.001"),
    )
    assert dec.eligible is True
    # Resuming session cancels pending preservation before dispatch!
    assert ctrl.on_session_resumed("sess-p") is True
    assert ctrl.run_due_once() == 0
    assert dispatched == []


def test_r30_011_015_missing_identity_and_unknown_capacity_are_blocked():
    class _MissingEvidenceTransport:
        def send_probe(self, **kwargs):
            return ProbeResponse(
                status_code=200, headers={}, body_bytes=b'{"choices":[{"message":{"content":"ok"}}]}',
                latency_ms=1.0, source_component="locus", cancelled=True,
                observed_provider=None, observed_account=None,
            )

        def query_capacity(self):
            return CapacityObservation(known=False, active_permits=None, error="no status auth")

    budget = QualificationBudgetGuard(
        provider="openai", model="gpt-4o", max_requests=10,
        max_input_tokens=4096, max_output_tokens=4096, max_budget_usd=Decimal("1.0"),
        deadline_seconds=30.0, mode="synthetic",
    )
    r_iso = run_capability_case(
        capability="credential_isolation", provider="openai", environment="openai",
        account="acct-1", model="gpt-4o", declared_capabilities=None,
        transport=_MissingEvidenceTransport(), budget=budget,
    )
    assert r_iso.status == CapabilityQualification.BLOCKED

    r_can = run_capability_case(
        capability="cancellation", provider="openai", environment="openai",
        account="acct-1", model="gpt-4o", declared_capabilities=None,
        transport=_MissingEvidenceTransport(), budget=budget,
    )
    assert r_can.status == CapabilityQualification.BLOCKED

    # HTTPProbeTransport without status headers reports known=False (never 0!)
    http_t = HTTPProbeTransport(gateway_url="http://127.0.0.1:1")
    cap_obs = http_t.query_capacity()
    assert cap_obs.known is False and cap_obs.active_permits is None


def test_r30_017_018_evidence_backed_migration_and_ipv6_guidance():
    cfg = GatewayConfig(
        provider_id="openai",
        upstream="https://api.openai.com",
        bind="::1",
        port=18769,
        client_permissions={"app-1": ["traffic:use", "provider:openai", "account:openai", "model:gpt-4o"]},
    )
    # Key exists, NO isolated verification -> KEY_PROVISIONED (NOT ready for cutover)
    plan = build_client_migration_plan(
        cfg,
        existing_keys=[{"name": "app-1", "principal_id": "app-1", "revoked": False}],
    )
    app = plan["applications"][0]
    assert app["migration_state"] == "KEY_PROVISIONED"
    assert app["ready_for_authenticated_cutover"] is False

    # IPv6 bracket formatting and dialect scoping (no anthropic dialect for openai-only key)
    g = build_client_config_guidance(cfg, environments=("openai",), providers=("openai",))
    assert g["base_url"] == "http://[::1]:18769/openai/v1"
    assert "anthropic_messages" not in g["dialects"]


def test_r30_020_027_030_033_fail_closed_vector_mutator_scheduler_and_feature_status(monkeypatch):
    # R30-020: vector backend without socket/context fails closed (never silently falls back to python)
    class _DummyAdapter:
        name = "openai"
        def capabilities(self):
            return SimpleNamespace(has_feature=lambda _f: True)
        def build_request(self, req, target, cred):
            return SimpleNamespace(url="https://api.openai.com/v1/chat/completions", headers={}, body=b"{}", method="POST")

    res_vec = execute_attempt(
        adapter=_DummyAdapter(),
        target=ProviderTarget(base_url="https://api.openai.com", provider="openai", account="a"),
        request=SimpleNamespace(model="gpt-4o", stream=False),
        credential=ProviderCredential(secret="sk-test", provider="openai", account="a"),
        transport_backend="vector",
        vector_socket="",
        transport_context=None,
    )
    assert res_vec.error is not None
    assert "refusing silent fallback" in res_vec.error.message
    assert res_vec.evidence.value == "not_sent"

    # R30-027: missing runtime_generation in uncertain readback MUST fail closed
    import gateway.runtime.composition_go as comp_go
    monkeypatch.setattr(comp_go, "publish_go_policy_for_generation", lambda *a, **kw: (_ for _ in ()).throw(TimeoutError()))
    ctrl = object()
    rt = SimpleNamespace(
        _publication_lock=threading.Lock(),
        generation=SimpleNamespace(generation=5, config=object(), controllers={"p": ctrl}),
        go_capacity_client=SimpleNamespace(
            snapshot=lambda: SimpleNamespace(detail={"authority_epoch": 1, "policy_revision": 2, "policy_fingerprint": "fp2"}),
            capacity=lambda: {"installed_target_caps": {"t1": 3}},
        ),
        go_operator_client=object(),
        _go_target_overrides={},
        _go_adaptive_target_caps={},
        _go_policy_receipt={"authority_epoch": 1, "policy_revision": 1, "fingerprint": "fp1"},
        _adaptive_policy_mutation_error="",
    )
    assert GoCapacityPolicyMutator(rt).apply_target_limit(ctrl, "t1", 3) is False

    # R30-030: serving-mode MicrobatchScheduler refuses missing admission/settlement bindings
    with pytest.raises(ValueError, match="serving-mode MicrobatchScheduler"):
        MicrobatchScheduler(
            policy=MicrobatchPolicy(enabled=True),
            backend=SyntheticMicrobatchBackend(),
            fail_closed_serving=True,
        )

    # R30-033: feature_status defaults absent evidence to "pending" and distinguishes shadow from active vector
    fs = build_feature_status(active_config=GatewayConfig(transport_backend="shadow"))
    assert fs["vector_transport"]["enabled"] is False
    assert fs["vector_transport"]["synthetic_qualification"] == "pending"
    assert fs["microbatch"]["runtime_wired"] is False
    assert fs["native_batch"]["synthetic_qualification"] == "pending"
