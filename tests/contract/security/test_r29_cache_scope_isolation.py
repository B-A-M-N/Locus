"""LOC-R29 contract tests: cross-principal/account cache isolation, artifact auth, and terminal safety."""
from __future__ import annotations

from types import SimpleNamespace
import pytest

from gateway.accounting.service import SettlementOutcome
from gateway.context.client_contract import ArtifactAccessDeniedError, ClientArtifactStore
from gateway.providers.types import CacheTelemetry
from gateway.router import affinity as affinity_mod
from gateway.router.affinity import (
    CacheAffinityCandidate,
    CacheAffinityTarget,
    observe_cache_outcome,
)
from gateway.router.cache_evidence import CacheLocalityStore
from gateway.runtime.coordinator_terminal import settle_terminal_execution


def test_r29_cross_principal_and_cross_account_locality_isolation():
    store = CacheLocalityStore()
    cand_a = CacheAffinityCandidate(
        principal_name="app-alpha",
        model_key="gpt-4o",
        client_session_id="shared-session-id",
        target=CacheAffinityTarget(provider="openai", account="acct-alpha", model_id="gpt-4o", credential_lineage="v1"),
    )
    observe_cache_outcome(
        candidate=cand_a,
        logical_request_id="req-1",
        attempt_id="att-1",
        cache_telemetry=CacheTelemetry(read_tokens=50_000, eligible_input_tokens=60_000, observation_state="HIT"),
        locality_store=store,
    )

    # Different principal with the EXACT same raw session_id sees ZERO evidence from app-alpha!
    sess_digest = affinity_mod.session_key_digest("shared-session-id")
    preds_beta = store.predict_for_lineage(
        principal_id="app-beta",
        session_digest=sess_digest,
        model_id="gpt-4o",
        estimated_input_tokens=60_000,
    )
    assert preds_beta == []

    # Same principal sees its own evidence ONLY with matching credential_cache_scope;
    # unscoped or rotated queries see ZERO incompatible evidence (LOC-R32-001).
    assert store.predict_for_lineage(
        principal_id="app-alpha",
        session_digest=sess_digest,
        model_id="gpt-4o",
        estimated_input_tokens=60_000,
    ) == []
    preds_alpha = store.predict_for_lineage(
        principal_id="app-alpha",
        session_digest=sess_digest,
        model_id="gpt-4o",
        credential_cache_scope="v1",
        estimated_input_tokens=60_000,
    )
    assert len(preds_alpha) == 1
    assert store.invalidate_credential_scope(provider="openai", account="acct-alpha", credential_cache_scope="v1") == 1
    assert store.size() == 0


def test_r29_artifact_store_enforces_principal_and_workspace_isolation():
    store = ClientArtifactStore()
    ref, _ = store.store(content="SECRET_SOURCE_CODE", principal_id="app-alpha", workspace_id="ws-1")
    assert store.recover_original_tool_result(ref, principal_id="app-alpha", workspace_id="ws-1") == "SECRET_SOURCE_CODE"
    with pytest.raises(ArtifactAccessDeniedError):
        store.recover_original_tool_result(ref, principal_id="app-beta", workspace_id="ws-1")
    with pytest.raises(ArtifactAccessDeniedError):
        store.recover_original_tool_result(ref, principal_id="app-alpha", workspace_id="ws-2")


def test_r29_terminal_feedback_never_learns_from_incomplete_or_uncertain_execution(monkeypatch):
    store = CacheLocalityStore()
    monkeypatch.setattr(affinity_mod, "_default_locality_store", store)
    cand = CacheAffinityCandidate(
        principal_name="app-alpha",
        model_key="gpt-4o",
        client_session_id="sess-term",
        target=CacheAffinityTarget(provider="openai", account="acct-1", model_id="gpt-4o"),
    )
    plan = SimpleNamespace(
        logical_request_id="req-term-1",
        principal=SimpleNamespace(name="app-alpha", authenticated=True),
        affinity_candidate=cand,
        prefix_characterization=None,
        cache_prediction=None,
    )
    telemetry = CacheTelemetry(read_tokens=40_000, eligible_input_tokens=50_000, observation_state="HIT")

    # 1. Incomplete / uncertain terminal outcome -> ZERO positive learning!
    st_inc = SimpleNamespace(
        settlement_started=False,
        terminal_override=None,
        terminal_disposition="uncertain",
        may_have_executed=True,
        latest_result=SimpleNamespace(cache_telemetry=telemetry, attempt_id="att-1"),
        recorded_entry=None,
        current_reservation=None,
    )
    settle_terminal_execution(
        plan=plan,
        state=st_inc,
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.UNCERTAIN_EXECUTION,
        money_is_resolved=lambda *a: False,
    )
    assert store.size() == 0

    # 2. Validated COMPLETED outcome -> learns positive locality once!
    st_ok = SimpleNamespace(
        settlement_started=False,
        terminal_override=None,
        terminal_disposition="completed",
        may_have_executed=True,
        latest_result=SimpleNamespace(cache_telemetry=telemetry, attempt_id="att-2"),
        recorded_entry=None,
        current_reservation=None,
    )
    settle_terminal_execution(
        plan=plan,
        state=st_ok,
        budget_ownership=None,
        settle_budget=lambda *a: None,
        settlement_for=lambda *a: SettlementOutcome.COMPLETED,
        money_is_resolved=lambda *a: True,
    )
    assert store.size() == 1
    assert store.positive_observations == 1
