#!/usr/bin/env python3
"""OpenRouter native batch executor: synthetic loopback + fault injection.

No live provider traffic. The executor is default-off: it is only
exercised when explicitly constructed with FEATURE_NATIVE_BATCH +
operator allowlist + a managed-credential resolver + a
RuntimeGeneration-derived authority.
"""
from __future__ import annotations

import json

import pytest

from gateway.batch import (
    BatchExecutionMode, BatchJobState, BatchSubmission, BatchSubmissionService,
)
from gateway.batch.openrouter_executor import (
    BatchBudgetNotConfigured, BatchCredentialUnavailable, BatchHeadroomNotConfigured,
    BatchNativeValidationError, BatchPrivacyMismatch, BatchProviderRetryableError,
    BatchUpstreamNotFound, OpenRouterNativeBatchExecutor,
)
from gateway.batch.store import (
    BatchExecutorAuthority, BatchJobStore, BatchPayloadCleanupError,
    BatchRecordCorruptionError,
)
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, AuthScheme, ProviderCapabilities, TranslationMode,
)
from gateway.security.auth import PrincipalResolver

REQUESTS = [
    {"model": "m1", "messages": [{"role": "user", "content": "hello"}]},
    {"model": "m1", "messages": [{"role": "user", "content": "world"}]},
]


def _caps(provider="openrouter"):
    return ProviderCapabilities(
        provider=provider, protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))


def _principal():
    resolver = PrincipalResolver(
        permissions_by_client={"client-a": ("traffic:use",)},
        default_permissions=("traffic:use",))
    return resolver.resolve_authenticated("client-a", "fp-0000000000000000")


@pytest.fixture
def store(tmp_path):
    return BatchJobStore(database_path=str(tmp_path / "jobs.sqlite3"))


def _submit(store, job_id="job-1", *, mode=BatchExecutionMode.NATIVE, requests=None):
    service = BatchSubmissionService(store)
    sub = BatchSubmission(
        client="client-a", environment="prod", provider="openrouter", account="prod",
        idempotency_key=f"k-{job_id}", mode=mode,
        requests=requests or REQUESTS, job_id=job_id)
    record, created = service.submit_job(submission=sub, principal=_principal())
    assert created
    return service, record


def _gen():
    from gateway.batch.store import BatchExecutorAuthority
    from gateway.runtime.context import RuntimeGeneration
    return RuntimeGeneration(
        generation=7, config=None,
        controllers={"admission": object()},
        batch_executor_authority=BatchExecutorAuthority(
            executor_id="openrouter-native-batch", generation=7))


def _executor(store, transport, **kw):
    authority = OpenRouterNativeBatchExecutor.authority_from_runtime(
        _gen(), executor_id="openrouter-native-batch")
    opts = dict(store=store, provider_caps=_caps(), native_providers=("openrouter",),
                principal=_principal(), transport=transport,
                credential_resolver=lambda p, a, e: "test-secret",
                authority=authority)
    opts.update(kw)
    return OpenRouterNativeBatchExecutor(**opts)


class _Transport:
    """Synthetic loopback OpenRouter batch transport."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def __call__(self, method, url, headers, body):
        self.calls.append((method, url, headers, body))
        assert headers.get("Authorization") == "Bearer test-secret"
        assert "Authorization" not in str(headers.get("X-Client", ""))
        status, payload = self.script.pop(0)
        return status, {}, json.dumps(payload).encode()


def _completed_payload():
    return {
        "id": "batch_123", "object": "batch", "status": "completed",
        "request_counts": {"total": 2, "completed": 1, "failed": 1},
        "results": [
            {"id": "r1", "custom_id": "req-0",
             "response": {"status_code": 200, "request_id": "x1",
                          "body": {"model": "m1", "usage": {"prompt_tokens": 3, "completion_tokens": 4}}},
             "error": None},
            {"id": "r2", "custom_id": "req-1",
             "response": {"status_code": 400, "request_id": "x2", "body": {}}, "error": None},
        ],
    }


# -- Foundation A1: hydration fails closed -----------------------------------

def test_hydration_fails_closed_on_unknown_mode_and_state(store):
    _submit(store, job_id="job-corrupt")
    import sqlite3
    conn = sqlite3.connect(store.database_path)
    conn.execute("UPDATE batch_jobs SET mode='bogus' WHERE job_id='job-corrupt'")
    conn.commit(); conn.close()
    with pytest.raises(BatchRecordCorruptionError):
        store.get_job("job-corrupt")
    conn = sqlite3.connect(store.database_path)
    conn.execute("UPDATE batch_jobs SET mode='native', state='bogus' WHERE job_id='job-corrupt'")
    conn.commit(); conn.close()
    with pytest.raises(BatchRecordCorruptionError):
        store.get_job("job-corrupt")


def test_record_codec_round_trips_capacity_scope_and_legacy_columns(store):
    from gateway.batch.job import (
        BatchExecutionMode, BatchJobRecord, BatchJobState,
    )
    from gateway.batch.record_codec import hydrate

    submitted = BatchJobRecord(
        job_id="codec-scope", client="client-a", environment="prod",
        provider="openrouter", account="account-a",
        mode=BatchExecutionMode.NATIVE, state=BatchJobState.PENDING,
        requests=[{"index": 0, "model": "model-a", "fingerprint": "f"}],
        model="model-a", models=["model-a"], target_id="target-a",
        endpoint="https://provider.example", credential_scope="scope-a",
        runtime_generation=9,
    )
    persisted, created = store.submit(submitted)

    assert created
    assert persisted.model == "model-a"
    assert persisted.models == ["model-a"]
    assert persisted.target_id == "target-a"
    assert persisted.endpoint == "https://provider.example"
    assert persisted.credential_scope == "scope-a"
    assert persisted.runtime_generation == 9

    row = store._query(
        "SELECT * FROM batch_jobs WHERE job_id=?", (submitted.job_id,))[0]
    for optional in (
            "submit_attempts", "capacity_model", "capacity_models_json",
            "capacity_target_id", "capacity_endpoint",
            "capacity_credential_scope", "capacity_runtime_generation"):
        row.pop(optional)
    legacy = hydrate(row, [])
    assert legacy.submit_attempts == 0
    assert legacy.model == ""
    assert legacy.models == []
    assert legacy.target_id == ""
    assert legacy.endpoint == ""
    assert legacy.credential_scope == ""
    assert legacy.runtime_generation == 0
def test_job_from_dict_fails_closed():
    from gateway.batch import BatchJobRecord
    with pytest.raises(BatchRecordCorruptionError):
        BatchJobRecord.from_dict({"job_id": "x", "mode": "native", "state": "weird"})
    with pytest.raises(BatchRecordCorruptionError):
        BatchJobRecord.from_dict({"job_id": "x", "mode": "weird", "state": "pending"})


# -- Foundation A2: bool/str coercion rejected --------------------------------

def test_staging_ttl_and_cap_reject_bool_and_str(store):
    _, record = _submit(store, job_id="job-num")
    with pytest.raises(ValueError):
        store.stage_payload("job-num", "client-a", REQUESTS, ttl_seconds=True)
    with pytest.raises(ValueError):
        store.stage_payload("job-num", "client-a", REQUESTS, ttl_seconds="3600")
    with pytest.raises(ValueError):
        store.stage_payload("job-num", "client-a", REQUESTS, max_total_bytes=True)
    with pytest.raises(ValueError):
        store.stage_payload("job-num", "client-a", REQUESTS, max_total_bytes="1024")
    with pytest.raises(ValueError):
        BatchSubmissionService(store, staging_ttl_seconds="3600")
    with pytest.raises(ValueError):
        BatchSubmissionService(store, max_staged_payload_bytes=True)


def test_result_artifact_repository_preserves_owner_expiry_and_pruning(store):
    from gateway.batch.store import BatchStagingError

    service, _ = _submit(store, job_id="job-artifact-retention")
    with pytest.raises(BatchStagingError, match="client mismatch"):
        store.save_result_artifact(
            "job-artifact-retention", "client-b", {"safe": True}, now=10)
    size = store.save_result_artifact(
        "job-artifact-retention", "client-a", {"safe": True},
        ttl_seconds=5, now=10)
    assert size > 0
    assert store.get_result_artifact(
        "job-artifact-retention", client="client-a", now=14) == {"safe": True}
    assert store.get_result_artifact(
        "job-artifact-retention", client="client-b", now=14) is None
    # Expiry uses <= for reads, while explicit pruning preserves its existing
    # strict less-than boundary.
    assert store.get_result_artifact(
        "job-artifact-retention", client="client-a", now=15) is None
    assert store.prune_result_artifacts(now=15) == 0

    store.save_result_artifact(
        "job-artifact-retention", "client-a", {"safe": True},
        ttl_seconds=5, now=10)
    assert store.prune_result_artifacts(now=16) == 1
    assert store.get_result_artifact(
        "job-artifact-retention", client="client-a", now=14) is None


def test_service_get_staged_payload_none_client_raises(store):
    service, _ = _submit(store, job_id="job-none")
    with pytest.raises(ValueError):
        service.get_staged_payload("job-none", client=None)
    with pytest.raises(ValueError):
        service.get_result_artifact("job-none", client=None)


# -- Foundation A3: cancel/reconcile cleanup typed ----------------------------

def _add_trigger(store, name, action, message):
    import sqlite3
    conn = sqlite3.connect(store.database_path)
    conn.execute(
        f"CREATE TRIGGER {name} BEFORE {action} ON batch_job_payloads "
        f"BEGIN SELECT RAISE(ABORT, '{message}'); END")
    conn.commit(); conn.close()


def test_cancel_pending_cleanup_failure_is_typed(store):
    _submit(store, job_id="job-cancel-cleanup")
    _add_trigger(store, "fail_payload_delete", "DELETE", "injected delete failure")
    with pytest.raises(BatchPayloadCleanupError):
        store.cancel_pending("job-cancel-cleanup")
    assert store.get_job("job-cancel-cleanup").state == BatchJobState.PENDING


def test_cancel_pending_late_budget_failure_rolls_back_all_rows(store):
    _submit(store, job_id="job-cancel-late-failure")
    store.save_result_artifact(
        "job-cancel-late-failure", client="client-a", artifact={"kept": True})
    store.record_budget_reservation(
        job_id="job-cancel-late-failure", reservation_id="reserve-cancel-late",
        client="client-a", provider="mock", account="prod", model="m",
        estimate_micros=10, amount_usd="0.01")
    import sqlite3
    conn = sqlite3.connect(store.database_path)
    conn.execute(
        "CREATE TRIGGER fail_cancel_budget_update "
        "BEFORE UPDATE OF status ON batch_budget_reservations "
        "BEGIN SELECT RAISE(ABORT, 'injected budget update failure'); END")
    conn.commit()
    conn.close()

    with pytest.raises(BatchPayloadCleanupError):
        store.cancel_pending("job-cancel-late-failure")

    assert store.get_job("job-cancel-late-failure").state == BatchJobState.PENDING
    assert store.staged_payload_size("job-cancel-late-failure") is not None
    assert store.get_result_artifact(
        "job-cancel-late-failure", client="client-a") == {"kept": True}
    reservation = store.get_budget_reservation("job-cancel-late-failure")
    assert reservation["status"] == "reserved"
    assert reservation["outcome"] == ""


def test_reconcile_cleanup_failure_is_typed(store):
    _submit(store, job_id="job-recon-cleanup-2")
    import sqlite3
    conn = sqlite3.connect(store.database_path)
    conn.execute("UPDATE batch_job_payloads SET expires_at=1 WHERE job_id='job-recon-cleanup-2'")
    conn.commit(); conn.close()
    _add_trigger(store, "fail_payload_delete2", "DELETE", "injected delete failure")
    with pytest.raises(BatchPayloadCleanupError):
        store.reconcile_interrupted()


# -- Foundation A4: executor authority ----------------------------------------

def test_executor_authority_must_come_from_runtime(store):
    _submit(store, job_id="job-auth")
    store.claim_submission("job-auth")
    assert store.get_staged_payload_for_executor("job-auth") is None
    assert store.get_staged_payload_for_executor(
        "job-auth", executor="x", allowed_executors=("x",)) is None
    with pytest.raises(BatchNativeValidationError):
        OpenRouterNativeBatchExecutor.authority_from_runtime(object())

    class _Fake:  # duck-typed lookalike: NOT a RuntimeGeneration
        generation = 7
        controllers = {"batch_executor": BatchExecutorAuthority(
            executor_id="openrouter-native-batch", generation=7)}
    with pytest.raises(BatchNativeValidationError):
        OpenRouterNativeBatchExecutor.authority_from_runtime(_Fake())
    authority = OpenRouterNativeBatchExecutor.authority_from_runtime(_gen())
    assert authority.executor_id == "openrouter-native-batch"
    assert authority.generation == 7
    assert store.get_staged_payload_for_executor("job-auth", authority=authority) == REQUESTS


# -- Executor B: enablement + validation ---------------------------------------

def test_enablement_requires_feature_and_allowlist(store):
    _submit(store, job_id="job-en")
    transport = _Transport([])
    # Not allowlisted -> fail closed.
    ex = _executor(store, transport, native_providers=())
    with pytest.raises(Exception):
        ex.validate_enablement(store.get_job("job-en"))
    # Allowlisted + declared -> ok.
    ex2 = _executor(store, transport)
    ex2.validate_enablement(store.get_job("job-en"))


def test_validation_rejects_zdr_stream_and_model_mismatch(store):
    _, record = _submit(store, job_id="job-val")
    ex = _executor(store, _Transport([]))
    with pytest.raises(BatchPrivacyMismatch):
        ex.validate_requests([{"model": "m1", "provider": {"zdr": True}}],
                             model="m1", endpoint="chat")
    with pytest.raises(BatchPrivacyMismatch):
        ex.validate_requests(REQUESTS, model="m1", endpoint="chat") if False else None
        ex2 = _executor(store, _Transport([]), require_zdr=True)
        ex2.validate_requests(REQUESTS, model="m1", endpoint="chat")
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests([{"model": "m1", "stream": True}], model="m1", endpoint="chat")
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests([{"model": "other"}], model="m1", endpoint="chat")
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests([{"model": "m1", "prompt_cache_key": "k"}], model="m1", endpoint="chat")
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests(REQUESTS, model="m1", endpoint="session")
    # Happy path preserves bodies verbatim.
    bodies = ex.validate_requests(REQUESTS, model="m1", endpoint="chat")
    assert bodies[0]["messages"][0]["content"] == "hello"


def test_submit_payload_field_order_and_custom_ids(store):
    ex = _executor(store, _Transport([]))
    payload = ex.build_submit_payload(REQUESTS, model="m1", endpoint="chat")
    assert list(payload.keys()) == ["endpoint", "model", "requests"]
    assert payload["endpoint"] == "/v1/chat/completions"
    assert [r["custom_id"] for r in payload["requests"]] == ["req-0", "req-1"]


# -- Executor B: full lifecycle -------------------------------------------------

def test_submit_poll_completed_with_partial_failure_and_artifact(store):
    _submit(store, job_id="job-full")
    transport = _Transport([
        (202, {"id": "batch_123", "status": "validating"}),
        (200, {"id": "batch_123", "status": "in_progress", "results": None}),
        (200, _completed_payload()),
    ])
    ex = _executor(store, transport)
    record = ex.submit("job-full", model="m1", endpoint="chat")
    assert record.state == BatchJobState.QUEUED
    assert record.upstream_batch_id == "batch_123"
    # Duplicate submit is idempotent: no second POST.
    again = ex.submit("job-full", model="m1", endpoint="chat")
    assert again.upstream_batch_id == "batch_123"
    assert len(transport.calls) == 1
    final = ex.poll_until_terminal("job-full")
    assert final.state == BatchJobState.COMPLETED
    assert [r.outcome for r in final.results][0].value == "completed"
    assert [r.outcome for r in final.results][1].value == "failed"
    assert final.results[0].usage.input_tokens.value == 3
    # Owner-only artifact.
    service = BatchSubmissionService(store)
    artifact = service.get_result_artifact("job-full", client="client-a")
    assert artifact["upstream_batch_id"] == "batch_123"
    assert service.get_result_artifact("job-full", client="client-b") is None
    # Staged payload deleted on terminal transition.
    assert store.staged_payload_size("job-full") is None
    # Auth header carried the managed secret; no client headers forwarded.
    submit_headers = transport.calls[0][2]
    assert submit_headers["Authorization"] == "Bearer test-secret"


def test_truncated_results_become_uncertain_not_partial_complete(store):
    _submit(store, job_id="job-trunc")
    bad = _completed_payload()
    bad["results"] = bad["results"][:1]
    transport = _Transport([
        (202, {"id": "batch_9", "status": "validating"}),
        (200, bad),
    ])
    ex = _executor(store, transport)
    ex.submit("job-trunc", model="m1", endpoint="chat")
    final = ex.poll_once("job-trunc")
    assert final.state == BatchJobState.UNCERTAIN


def test_submit_429_retryable_and_crash_window_uncertain(store):
    _submit(store, job_id="job-429")
    ex = _executor(store, _Transport([(429, {"error": {"code": 429}})]))
    with pytest.raises(BatchProviderRetryableError):
        ex.submit("job-429", model="m1", endpoint="chat")
    # 429 is an explicit retryable answer: nothing was dispatched, so
    # the job stays SUBMITTING and claimable (NOT permanently UNCERTAIN).
    assert store.get_job("job-429").state == BatchJobState.SUBMITTING
    assert store.get_job("job-429").submit_attempts == 1
    assert store.get_job("job-429").upstream_batch_id == ""
    # A fresh executor retries within budget and succeeds.
    ex2 = _executor(store, _Transport([(202, {"id": "batch_retry"})]))
    record = ex2.submit("job-429", model="m1", endpoint="chat")
    assert record.state == BatchJobState.QUEUED
    assert record.upstream_batch_id == "batch_retry"


def test_submit_429_retry_budget_exhausted_becomes_uncertain(store):
    _submit(store, job_id="job-429x")
    ex = _executor(store, _Transport([
        (429, {"error": {"code": 429}}), (429, {"error": {"code": 429}}),
        (429, {"error": {"code": 429}})]), max_submit_retries=3)
    for _ in range(3):
        with pytest.raises(BatchProviderRetryableError):
            ex.submit("job-429x", model="m1", endpoint="chat")
    assert store.get_job("job-429x").state == BatchJobState.UNCERTAIN
    assert store.get_job("job-429x").submit_attempts == 3


def test_recursive_rejected_keys_and_artifact_failure(store):
    ex = _executor(store, _Transport([]))
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests(
            [{"model": "m1", "params": {"stream": True}}],
            model="m1", endpoint="chat")
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests(
            [{"model": "m1", "options": [{"callback_url": "https://x"}]}],
            model="m1", endpoint="chat")
    # Artifact save failure: typed error, job UNCERTAIN (never COMPLETED).
    _submit(store, job_id="job-artifact")
    transport = _Transport([
        (202, {"id": "batch_a", "status": "validating"}),
        (200, _completed_payload()),
    ])
    ex2 = _executor(store, transport)
    ex2.submit("job-artifact", model="m1", endpoint="chat")
    import sqlite3
    from gateway.batch.openrouter_executor import BatchResultArtifactError
    conn = sqlite3.connect(store.database_path)
    conn.execute(
        "CREATE TRIGGER fail_artifact_insert BEFORE INSERT "
        "ON batch_job_results_artifact BEGIN SELECT RAISE(ABORT, "
        "'injected artifact failure'); END")
    conn.commit(); conn.close()
    with pytest.raises(BatchResultArtifactError):
        ex2.poll_once("job-artifact")
    assert store.get_job("job-artifact").state == BatchJobState.UNCERTAIN


def test_poll_404_ownership_uncertain(store):
    _submit(store, job_id="job-404")
    transport = _Transport([
        (202, {"id": "batch_404", "status": "validating"}),
        (404, {"error": {"message": "not found"}}),
    ])
    ex = _executor(store, transport)
    ex.submit("job-404", model="m1", endpoint="chat")
    with pytest.raises(BatchUpstreamNotFound):
        ex.poll_once("job-404")
    assert store.get_job("job-404").state == BatchJobState.UNCERTAIN


def test_no_cancel_openrouter(store):
    _submit(store, job_id="job-nocancel")
    transport = _Transport([
        (202, {"id": "batch_nc", "status": "validating"}),
        (200, {"id": "batch_nc", "status": "in_progress", "results": None}),
        (200, {"id": "batch_nc", "status": "cancelled", "results": None}),
    ])
    ex = _executor(store, transport)
    ex.submit("job-nocancel", model="m1", endpoint="chat")
    record, outcome = ex.request_cancel("job-nocancel")
    assert outcome == "cancellation_requested"
    assert record.state == BatchJobState.QUEUED
    assert record.cancel_requested is True
    ex.poll_once("job-nocancel")
    assert store.get_job("job-nocancel").state == BatchJobState.RUNNING
    final = ex.poll_once("job-nocancel")
    assert final.state == BatchJobState.CANCELLED


def test_restart_reconcile_polls_existing(store):
    _submit(store, job_id="job-restart")
    transport = _Transport([
        (202, {"id": "batch_r", "status": "validating"}),
        (200, _completed_payload()),
    ])
    ex = _executor(store, transport)
    ex.submit("job-restart", model="m1", endpoint="chat")
    summary = store.reconcile_interrupted()
    assert "job-restart" in summary["queued"]
    final = ex.poll_until_terminal("job-restart")
    assert final.state == BatchJobState.COMPLETED


def test_budget_and_headroom_fail_closed(store):
    _submit(store, job_id="job-budget")
    ex = _executor(store, _Transport([]), budget_usd=10.0)
    with pytest.raises(BatchBudgetNotConfigured):
        ex.submit("job-budget", model="m1", endpoint="chat")
    _submit(store, job_id="job-headroom")
    ex2 = _executor(store, _Transport([]), require_foreground_headroom=True)
    with pytest.raises(BatchHeadroomNotConfigured):
        ex2.submit("job-headroom", model="m1", endpoint="chat")


def test_missing_credential_fails_closed(store):
    _submit(store, job_id="job-cred")
    ex = _executor(store, _Transport([]),
                   credential_resolver=lambda p, a, e: "")
    with pytest.raises(BatchCredentialUnavailable):
        ex.submit("job-cred", model="m1", endpoint="chat")


def test_embeddings_endpoint_welcome(store):
    ex = _executor(store, _Transport([]))
    payload = ex.build_submit_payload(
        [{"model": "m1", "input": "x"}], model="m1", endpoint="embeddings")
    assert payload["endpoint"] == "/v1/embeddings"
