#!/usr/bin/env python3
"""Hybrid batch foundational contracts: allowlist, money, durable intent.

Covers Increments 1-3 regressions without live traffic or native dispatch:
capability-vs-enablement resolution, cost_micros round-trip/rounding and
provenance-preserving migration, CAS single-winner claim, crash-window
reconciliation, split cancellation, and bounded owner-only staging.
"""
from __future__ import annotations

import threading
import sqlite3
from decimal import Decimal

import pytest

from gateway.batch import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, BatchSubmission,
    BatchSubmissionService, JobUsageSummary, PayloadStagingTooLarge,
    UsageFigure, UsageProvenance, micros_to_usd, reserve_micros_from_usd,
    usd_to_micros,
)
from gateway.batch.store import BatchJobStore
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, AuthScheme, ProviderCapabilities, TranslationMode,
)
from gateway.security.auth import PrincipalResolver


def _caps(provider="mock-native", *, native=True):
    feats = frozenset({FEATURE_NATIVE_BATCH}) if native else frozenset()
    return ProviderCapabilities(
        provider=provider, protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER, features=feats)


def _principal():
    resolver = PrincipalResolver(
        permissions_by_client={"client-a": ("traffic:use",)},
        default_permissions=("traffic:use",))
    return resolver.resolve_authenticated("client-a", "fp-0000000000000000")


@pytest.fixture
def store(tmp_path):
    return BatchJobStore(database_path=str(tmp_path / "jobs.sqlite3"))


def _submit(store, job_id="job-1", *, mode=BatchExecutionMode.GATEWAY_MANAGED,
            key="k1", requests=None, client="client-a", **svc_kw):
    service = BatchSubmissionService(store, **svc_kw)
    sub = BatchSubmission(
        client=client, environment="prod", provider="mock", account="prod",
        idempotency_key=key, mode=mode,
        requests=requests or [{"model": "m", "messages": [{"role": "user", "content": "hi"}]}],
        job_id=job_id)
    record, created = service.submit_job(submission=sub, principal=_principal())
    return service, record, created


# -- Increment 1: capability vs operator enablement -------------------------

def test_provider_default_requires_declaration_and_allowlist():
    caps = _caps()
    # Declared but NOT allowlisted -> gateway-managed (never auto-native).
    assert BatchSubmissionService.resolve_execution_mode(
        "provider_default", caps, provider="mock-native", native_providers=()) \
        == BatchExecutionMode.GATEWAY_MANAGED
    assert BatchSubmissionService.resolve_execution_mode(
        "provider_default", caps, provider="mock-native",
        native_providers=("other",)) == BatchExecutionMode.GATEWAY_MANAGED
    # Declared AND allowlisted -> native.
    assert BatchSubmissionService.resolve_execution_mode(
        "provider_default", caps, provider="mock-native",
        native_providers=("mock-native",)) == BatchExecutionMode.NATIVE
    # Not declared, even allowlisted -> gateway-managed.
    assert BatchSubmissionService.resolve_execution_mode(
        "provider_default", _caps(native=False), provider="mock-native",
        native_providers=("mock-native",)) == BatchExecutionMode.GATEWAY_MANAGED


def test_explicit_native_fails_closed_without_declaration_or_allowlist():
    from gateway.batch.service import BatchNotNativeCapable
    with pytest.raises(BatchNotNativeCapable):
        BatchSubmissionService.resolve_execution_mode(
            "native", _caps(native=False), provider="mock-native",
            native_providers=("mock-native",))
    with pytest.raises(BatchNotNativeCapable):
        BatchSubmissionService.resolve_execution_mode(
            "native", _caps(), provider="mock-native", native_providers=())
    assert BatchSubmissionService.resolve_execution_mode(
        "native", _caps(), provider="mock-native",
        native_providers=("mock-native",)) == BatchExecutionMode.NATIVE
    # Explicit gateway-managed is unaffected by allowlist.
    assert BatchSubmissionService.resolve_execution_mode(
        "gateway_managed", _caps(), provider="mock-native") \
        == BatchExecutionMode.GATEWAY_MANAGED


def test_native_allowlist_config_defaults_empty_and_validates():
    from gateway.config import GatewayConfig
    from gateway.config_validation import validate_gateway_config
    cfg = GatewayConfig(upstream="http://127.0.0.1:1", batch_enabled=True)
    assert tuple(cfg.batch_native_providers) == ()
    validate_gateway_config(cfg)  # must not raise
    validate_gateway_config(GatewayConfig(
        upstream="http://127.0.0.1:1", batch_enabled=True,
        batch_native_providers=("openrouter",)))
    with pytest.raises(ValueError):
        validate_gateway_config(GatewayConfig(
            upstream="http://127.0.0.1:1", batch_enabled=True,
            batch_native_providers=("a", "A")))
    with pytest.raises(ValueError):
        validate_gateway_config(GatewayConfig(
            upstream="http://127.0.0.1:1", batch_enabled=True,
            batch_max_total_payload_bytes=0))


# -- Increment 2: precise money ---------------------------------------------

def test_money_round_trip_and_conservative_reservation():
    assert usd_to_micros(Decimal("0.012345")) == 12345
    assert micros_to_usd(12345) == Decimal("0.012345")
    assert usd_to_micros(Decimal("1")) == 1_000_000
    # Reservation rounds UP: any sub-micro remainder reserves a full micro.
    assert reserve_micros_from_usd(Decimal("0.0000001")) == 1
    assert reserve_micros_from_usd(Decimal("0.000001")) == 1
    assert reserve_micros_from_usd(Decimal("0.0000011")) == 2
    assert reserve_micros_from_usd(Decimal("0")) == 0
    # Exact conversion (HALF_EVEN) does not inflate.
    assert usd_to_micros(Decimal("0.0000001")) == 0
    with pytest.raises(ValueError):
        usd_to_micros(Decimal("-1"))
    with pytest.raises(ValueError):
        reserve_micros_from_usd(True)


def test_money_summary_round_trip_through_store_dict(store):
    summary = JobUsageSummary(
        input_tokens=UsageFigure(10, UsageProvenance.KNOWN),
        output_tokens=UsageFigure(20, UsageProvenance.KNOWN),
        cost_usd=UsageFigure.unknown(),
        cost_micros=UsageFigure(12345, UsageProvenance.KNOWN))
    back = JobUsageSummary.from_dict(summary.to_dict())
    assert back.cost_micros.value == 12345
    assert back.cost_micros.provenance == UsageProvenance.KNOWN
    assert back.input_tokens.value == 10


def test_historical_unknown_is_never_relabelled_estimated():
    # Historical record: only cost_usd, provenance unknown, with a stray int.
    historical = {"cost_usd": {"value": 3, "provenance": "unknown"},
                  "input_tokens": {"value": 5, "provenance": "unknown"}}
    summary = JobUsageSummary.from_dict(historical)
    assert summary.cost_micros.provenance == UsageProvenance.UNKNOWN
    assert summary.cost_micros.value is None
    assert summary.cost_micros.provenance != UsageProvenance.ESTIMATED
    # Historical KNOWN whole dollars convert, preserving provenance.
    known = {"cost_usd": {"value": 2, "provenance": "known"}}
    migrated = JobUsageSummary.from_dict(known)
    assert migrated.cost_micros.value == 2_000_000
    assert migrated.cost_micros.provenance == UsageProvenance.KNOWN
    est = JobUsageSummary.from_dict({"cost_usd": {"value": 1, "provenance": "estimated"}})
    assert est.cost_micros.value == 1_000_000
    assert est.cost_micros.provenance == UsageProvenance.ESTIMATED
    # Fractional money is never truncated into a figure.
    frac = JobUsageSummary.from_dict(
        {"cost_micros": {"value": 1.5, "provenance": "known"}})
    assert frac.cost_micros.value is None


def test_aggregate_cost_micros_requires_uniform_provenance():
    from gateway.batch import BatchRequestResult, RequestOutcome
    def _res(idx, micros, prov):
        return BatchRequestResult(
            index=idx, outcome=RequestOutcome.COMPLETED,
            usage=JobUsageSummary(
                cost_micros=UsageFigure(micros, prov)))
    agg = BatchSubmissionService._aggregate_usage([_res(0, 100, UsageProvenance.KNOWN),
                                                   _res(1, 250, UsageProvenance.KNOWN)])
    assert agg.cost_micros.value == 350 and agg.cost_micros.provenance == UsageProvenance.KNOWN
    mixed = BatchSubmissionService._aggregate_usage([_res(0, 100, UsageProvenance.KNOWN),
                                                     _res(1, 250, UsageProvenance.ESTIMATED)])
    assert mixed.cost_micros.value is None and mixed.cost_micros.provenance == UsageProvenance.UNKNOWN


# -- Increment 3: durable intent, CAS claim, reconciliation -----------------

def test_concurrent_claim_has_single_winner(store):
    _submit(store, job_id="job-claim")
    results = []
    lock = threading.Lock()
    def _claim():
        got = store.claim_submission("job-claim")
        with lock:
            results.append(got is not None)
    threads = [threading.Thread(target=_claim) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sum(results) == 1
    assert store.get_job("job-claim").state == BatchJobState.SUBMITTING


def test_crash_window_submitting_without_remote_id_becomes_uncertain(store):
    _submit(store, job_id="job-crash")
    assert store.claim_submission("job-crash") is not None
    summary = store.reconcile_interrupted()
    assert "job-crash" in summary["uncertain"]
    assert store.get_job("job-crash").state == BatchJobState.UNCERTAIN


def test_store_schema_owner_migrates_legacy_job_table_idempotently(tmp_path):
    database = tmp_path / "legacy-batch.sqlite3"
    conn = sqlite3.connect(database)
    try:
        conn.execute(
            "CREATE TABLE batch_jobs ("
            "job_id TEXT PRIMARY KEY, client TEXT NOT NULL, "
            "environment TEXT NOT NULL, provider TEXT NOT NULL, "
            "account TEXT NOT NULL, mode TEXT NOT NULL, state TEXT NOT NULL, "
            "idempotency_key TEXT NOT NULL, upstream_batch_id TEXT NOT NULL "
            "DEFAULT '', request_count INTEGER NOT NULL, requests_json TEXT "
            "NOT NULL, usage_json TEXT NOT NULL, created_at REAL NOT NULL, "
            "updated_at REAL NOT NULL)"
        )
        conn.execute(
            "INSERT INTO batch_jobs (job_id, client, environment, provider, "
            "account, mode, state, idempotency_key, upstream_batch_id, "
            "request_count, requests_json, usage_json, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("legacy-job", "client-a", "prod", "mock", "prod",
             "gateway_managed", "pending", "legacy-key", "", 0,
             "[]", "{}", 1.0, 1.0),
        )
        conn.commit()
    finally:
        conn.close()

    store = BatchJobStore(database_path=str(database))
    assert store.count_jobs() == 1
    legacy = store.get_job("legacy-job")
    assert legacy is not None
    assert legacy.submit_attempts == 0
    assert legacy.cancel_requested is False
    assert legacy.model == ""
    assert legacy.models == []
    conn = store._connect()
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(batch_jobs)")}
        assert {
            "submit_attempts", "cancel_requested", "capacity_model",
            "capacity_models_json", "capacity_target_id",
            "capacity_endpoint", "capacity_credential_scope",
            "capacity_runtime_generation",
        } <= columns
        version = conn.execute(
            "SELECT value FROM batch_meta WHERE key='schema_version'"
        ).fetchone()[0]
        assert version == "5"
    finally:
        conn.close()
    # A fresh connection repeats the schema check without reapplying DDL.
    assert store.count_jobs() == 1


def test_submitting_with_remote_id_and_queued_native_poll(store):
    _submit(store, job_id="job-q1", mode=BatchExecutionMode.NATIVE)
    store.claim_submission("job-q1")
    store.update_state("job-q1", BatchJobState.SUBMITTING, upstream_batch_id="up-1")
    summary = store.reconcile_interrupted()
    assert "job-q1" in summary["queued"]
    assert store.get_job("job-q1").state == BatchJobState.QUEUED
    # QUEUED native with remote id stays QUEUED on a second reconcile.
    summary2 = store.reconcile_interrupted()
    assert "job-q1" in summary2["queued"]


def test_pending_with_payload_resumes_and_without_payload_fails_locally(store):
    _submit(store, job_id="job-resume")  # staged payload present
    summary = store.reconcile_interrupted()
    assert "job-resume" in summary["resumable"]
    assert store.get_job("job-resume").state == BatchJobState.PENDING
    # A job persisted by the raw store (no staged payload) is a local
    # failure, explicitly NOT uncertain.
    raw = BatchJobRecord(
        job_id="job-nopayload", client="client-a", environment="prod",
        provider="mock", account="prod", mode=BatchExecutionMode.GATEWAY_MANAGED,
        state=BatchJobState.PENDING, requests=[{"index": 0}], request_count=1)
    store.submit(raw)
    summary2 = store.reconcile_interrupted()
    assert "job-nopayload" in summary2["failed"]
    rec = store.get_job("job-nopayload")
    assert rec.state == BatchJobState.FAILED
    assert rec.state != BatchJobState.UNCERTAIN


def test_uncertain_job_is_never_dispatched_again(store):
    service, _, _ = _submit(store, job_id="job-unc")
    store.update_state("job-unc", BatchJobState.UNCERTAIN)
    from gateway.batch.service import BatchJobNotRunnable
    with pytest.raises(BatchJobNotRunnable):
        service.run_gateway_managed("job-unc", requests=[{"model": "m"}],
                                    runner=lambda **kw: (_ for _ in ()).throw(AssertionError("dispatched")))


# -- Split cancellation ------------------------------------------------------

@pytest.mark.parametrize("state,mode,expected_action,expected_state", [
    (BatchJobState.PENDING, BatchExecutionMode.GATEWAY_MANAGED, "cancelled", BatchJobState.CANCELLED),
    (BatchJobState.PENDING, BatchExecutionMode.NATIVE, "cancelled", BatchJobState.CANCELLED),
    (BatchJobState.QUEUED, BatchExecutionMode.GATEWAY_MANAGED, "cancelled", BatchJobState.CANCELLED),
    (BatchJobState.QUEUED, BatchExecutionMode.NATIVE, "cancellation_requested", BatchJobState.QUEUED),
    (BatchJobState.SUBMITTING, BatchExecutionMode.NATIVE, "cancellation_requested", BatchJobState.SUBMITTING),
    (BatchJobState.RUNNING, BatchExecutionMode.GATEWAY_MANAGED, "cancellation_requested", BatchJobState.RUNNING),
    (BatchJobState.UNCERTAIN, BatchExecutionMode.NATIVE, "cancellation_requested", BatchJobState.UNCERTAIN),
])
def test_cancel_semantics_per_state_and_mode(store, state, mode, expected_action, expected_state):
    service, _, _ = _submit(store, job_id="job-cancel", mode=mode)
    store.update_state("job-cancel", state)
    record, action = service.cancel_job("job-cancel")
    assert action == expected_action
    assert record.state == expected_state
    if expected_action == "cancellation_requested":
        assert record.cancel_requested is True
    else:
        assert record.state == BatchJobState.CANCELLED


# -- Bounded protected staging ------------------------------------------------

def test_staging_total_cap_not_only_per_request(store):
    service, _, _ = _submit(store, job_id="job-cap")
    assert store.staged_payload_size("job-cap") is not None
    with pytest.raises(PayloadStagingTooLarge):
        store.stage_payload("job-cap", "client-a",
                            [{"model": "m", "blob": "x" * 5000}],
                            max_total_bytes=1024)
    # Service-level: a total over the configured cap is rejected before write.
    small = BatchSubmissionService(store, max_staged_payload_bytes=64)
    sub = BatchSubmission(
        client="client-a", environment="prod", provider="mock", account="prod",
        idempotency_key="big", mode=BatchExecutionMode.GATEWAY_MANAGED,
        requests=[{"model": "m", "blob": "y" * 500}], job_id="job-big")
    with pytest.raises(PayloadStagingTooLarge):
        small.submit_job(submission=sub, principal=_principal())
    assert store.get_job("job-big") is None


def test_staging_owner_only_expiration_and_terminal_cleanup(store):
    service, _, _ = _submit(store, job_id="job-own")
    payload = service.get_staged_payload("job-own", client="client-a")
    assert payload and payload[0]["model"] == "m"
    assert service.get_staged_payload("job-own", client="client-b") is None
    assert store.get_staged_payload("job-own", client="client-b") is None
    # Expiration: an expired entry is deleted and returns None.
    # (Restaging while PENDING requires the exact submitted manifest.)
    store.stage_payload("job-own", "client-a",
                        [{"model": "m", "messages": [{"role": "user", "content": "hi"}]}],
                        ttl_seconds=10, now=1000.0)
    assert store.get_staged_payload("job-own", client="client-a", now=2000.0) is None
    assert store.staged_payload_size("job-own") is None
    # Terminal transition cleans staging in the same write.
    _submit(store, job_id="job-term", key="k-term")
    assert store.staged_payload_size("job-term") is not None
    store.update_state("job-term", BatchJobState.COMPLETED)
    assert store.staged_payload_size("job-term") is None
    # Staging a terminal job is refused (only PENDING may be staged).
    from gateway.batch.store import BatchStagingError
    with pytest.raises(BatchStagingError):
        store.stage_payload("job-term", "client-a",
                            [{"model": "m", "messages": [{"role": "user", "content": "hi"}]}],
                            ttl_seconds=99999)
    # Retention prune removes terminal jobs and any orphan staging.
    removed = store.prune_terminal(10 ** 12)
    assert removed >= 1
    assert store.get_job("job-term") is None


def test_exact_replay_returns_existing_without_restaging(store):
    service, record, created = _submit(store, job_id="job-replay")
    assert created is True
    original = service.get_staged_payload("job-replay", client="client-a")
    sub = BatchSubmission(
        client="client-a", environment="prod", provider="mock", account="prod",
        idempotency_key="k1", mode=BatchExecutionMode.GATEWAY_MANAGED,
        requests=[{"model": "m", "messages": [{"role": "user", "content": "hi"}]}],
        job_id="job-replay-2")
    replayed, created2 = service.submit_job(submission=sub, principal=_principal())
    assert created2 is False
    assert replayed.job_id == "job-replay"
    assert service.get_staged_payload("job-replay", client="client-a") == original


def test_conflicting_replay_raises_idempotency_conflict(store):
    from gateway.batch import IdempotencyConflict
    service, record, created = _submit(store, job_id="job-conflict")
    assert created is True
    original = service.get_staged_payload("job-conflict", client="client-a")
    # Same client+key, different request manifest -> conflict, not a replay.
    sub = BatchSubmission(
        client="client-a", environment="prod", provider="mock", account="prod",
        idempotency_key="k1", mode=BatchExecutionMode.GATEWAY_MANAGED,
        requests=[{"model": "different"}], job_id="job-conflict-2")
    with pytest.raises(IdempotencyConflict):
        service.submit_job(submission=sub, principal=_principal())
    # Different provider/account/mode are conflicts too.
    for kw in ({"provider": "other"}, {"account": "other"},
               {"mode": BatchExecutionMode.NATIVE}):
        sub2 = BatchSubmission(
            client="client-a", environment="prod",
            provider=kw.get("provider", "mock"), account=kw.get("account", "prod"),
            idempotency_key="k1", mode=kw.get("mode", BatchExecutionMode.GATEWAY_MANAGED),
            requests=[{"model": "m", "messages": [{"role": "user", "content": "hi"}]}],
            job_id="job-conflict-3")
        with pytest.raises(IdempotencyConflict):
            service.submit_job(submission=sub2, principal=_principal())
    # Original payload untouched.
    assert service.get_staged_payload("job-conflict", client="client-a") == original


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
