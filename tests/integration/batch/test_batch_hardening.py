#!/usr/bin/env python3
"""B foundation hardening: atomic submit+stage, enforcement, cleanup, legacy.

Failing-first regressions for the P0 defect where submit_job committed
the job first, staged in a separate transaction, swallowed every staging
error, and returned success anyway. No live traffic.
"""
from __future__ import annotations

import multiprocessing
import sqlite3
import time

import pytest

from gateway.batch import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, BatchRequestResult,
    BatchSubmission,
    BatchSubmissionService, IdempotencyConflict, JobUsageSummary,
    PayloadStagingTooLarge, RequestOutcome, UsageFigure, UsageProvenance,
)
from gateway.batch.recovery_policy import classify_interrupted_job
from gateway.batch.cancellation_dispatch import dispatch_native_provider_cancel
from gateway.batch.native_common import (
    BatchProviderRetryableError, BatchUpstreamNotFound,
)
from gateway.batch.store import (
    BatchJobStore, BatchPayloadCleanupError, BatchStagingError,
)
from gateway.security.auth import PrincipalResolver

REQUESTS = [{"model": "m", "messages": [{"role": "user", "content": "hi"}]}]


def _principal():
    resolver = PrincipalResolver(
        permissions_by_client={"client-a": ("traffic:use",)},
        default_permissions=("traffic:use",))
    return resolver.resolve_authenticated("client-a", "fp-0000000000000000")


@pytest.fixture
def store(tmp_path):
    return BatchJobStore(database_path=str(tmp_path / "jobs.sqlite3"))


def _service(store, **kw):
    return BatchSubmissionService(store, **kw)


def _submission(job_id="job-1", key="k1", **kw):
    return BatchSubmission(
        client=kw.get("client", "client-a"), environment="prod",
        provider=kw.get("provider", "mock"), account=kw.get("account", "prod"),
        idempotency_key=key,
        mode=kw.get("mode", BatchExecutionMode.GATEWAY_MANAGED),
        requests=kw.get("requests", [dict(r) for r in REQUESTS]),
        job_id=job_id)


def _submit(store, job_id="job-1", key="k1", **kw):
    service = _service(store)
    record, created = service.submit_job(submission=_submission(job_id, key, **kw),
                                         principal=_principal())
    return service, record, created


def _add_trigger(store, name, timing_event, message):
    store.count_jobs()  # ensure schema exists
    conn = sqlite3.connect(store.database_path)
    try:
        conn.execute(
            f"CREATE TRIGGER {name} BEFORE {timing_event} ON batch_job_payloads "
            f"BEGIN SELECT RAISE(ABORT, '{message}'); END")
        conn.commit()
    finally:
        conn.close()


def _drop_trigger(store, name):
    conn = sqlite3.connect(store.database_path)
    try:
        conn.execute(f"DROP TRIGGER IF EXISTS {name}")
        conn.commit()
    finally:
        conn.close()


def test_retention_staging_failure_is_explicit_and_terminal_sweep_still_runs():
    class Store:
        terminal_calls = []

        def prune_staged_payloads(self):
            raise RuntimeError("private staging path")

        def prune_terminal(self, cutoff):
            self.terminal_calls.append(cutoff)
            return 2

    store = Store()
    result = BatchSubmissionService(store, now=lambda: 100).prune_expired(10)

    assert store.terminal_calls == [90]
    assert result.staged_payloads.completed is False
    assert result.staged_payloads.failure_code == "staged_payload_prune_failed"
    assert result.terminal_jobs.completed is True
    assert result.terminal_jobs.removed_count == 2
    assert result.removed_count == 2
    assert result.completed is False
    assert result.failure_code == "staged_payload_prune_failed"
    assert "private staging path" not in repr(result.status_projection())


def test_retention_terminal_failure_differs_from_successful_noop():
    class Store:
        def prune_staged_payloads(self):
            return 0

        def prune_terminal(self, _cutoff):
            raise RuntimeError("private database detail")

    result = BatchSubmissionService(
        Store(), now=lambda: 100).prune_expired(10)
    assert result.removed_count == 0
    assert result.completed is False
    assert result.terminal_jobs.failure_code == "terminal_job_prune_failed"
    assert result.failure_code == "terminal_job_prune_failed"
    assert "private database detail" not in repr(result.status_projection())

    class EmptyStore:
        def prune_staged_payloads(self):
            return 0

        def prune_terminal(self, _cutoff):
            return 0

    no_op = BatchSubmissionService(
        EmptyStore(), now=lambda: 100).prune_expired(10)
    assert no_op.removed_count == 0
    assert no_op.completed is True
    assert no_op.failure_code is None


@pytest.mark.parametrize(("state", "mode", "remote", "attempts", "payload",
                          "bucket", "target"), [
    ("submitting", "native", True, 0, False, "queued", BatchJobState.QUEUED),
    ("submitting", "native", False, 1, False, "resumable", None),
    ("submitting", "native", False, 0, False,
     "uncertain", BatchJobState.UNCERTAIN),
    ("running", "native", True, 1, False, "queued", None),
    ("running", "native", False, 1, False,
     "uncertain", BatchJobState.UNCERTAIN),
    ("queued", "native", True, 1, False, "queued", None),
    ("queued", "native", False, 1, False,
     "uncertain", BatchJobState.UNCERTAIN),
    ("pending", "gateway_managed", False, 0, True, "resumable", None),
    ("queued", "gateway_managed", False, 0, True,
     "resumable", BatchJobState.PENDING),
    ("pending", "gateway_managed", False, 0, False,
     "failed", BatchJobState.FAILED),
])
def test_restart_policy_keeps_remote_uncertainty_and_payload_rules(
        state, mode, remote, attempts, payload, bucket, target):
    disposition = classify_interrupted_job(
        state=state, mode=mode, has_remote_id=remote,
        submit_attempts=attempts, has_payload=payload)

    assert disposition.summary_bucket == bucket
    assert disposition.target_state is target
    assert disposition.row_unchanged is (target is None)


# -- (1) Atomic submit+stage -------------------------------------------------

def test_atomic_submit_and_stage_commit_together(store):
    service, record, created = _submit(store, job_id="job-atomic")
    assert created is True
    assert record.state == BatchJobState.PENDING
    assert store.staged_payload_size("job-atomic") is not None
    assert service.get_staged_payload("job-atomic", client="client-a") == REQUESTS
    # Manifest identity is durable in requests_json descriptors.
    assert record.requests[0]["fingerprint"]


def test_sqlite_failure_injection_rolls_back_entire_submission(store):
    _add_trigger(store, "fail_payload_insert", "INSERT", "injected payload failure")
    service = _service(store)
    with pytest.raises(BatchStagingError):
        service.submit_job(submission=_submission("job-rollback"),
                           principal=_principal())
    _drop_trigger(store, "fail_payload_insert")
    # No orphan job row, no payload row.
    assert store.get_job("job-rollback") is None
    assert store.count_jobs() == 0
    assert store.staged_payload_size("job-rollback") is None


def test_store_submit_with_staged_payload_rolls_back_on_staging_failure(store):
    _add_trigger(store, "fail_payload_insert2", "INSERT", "injected")
    record = BatchJobRecord(
        job_id="job-direct", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
        idempotency_key="direct-k",
        requests=[BatchSubmissionService._request_descriptor(0, REQUESTS[0])],
        request_count=1)
    with pytest.raises(BatchStagingError):
        store.submit_with_staged_payload(record, REQUESTS)
    _drop_trigger(store, "fail_payload_insert2")
    assert store.get_job("job-direct") is None
    assert store.count_jobs() == 0


def test_service_does_not_swallow_staging_failure(store):
    # Oversized payload via the atomic path: typed error, no job returned.
    service = _service(store, max_staged_payload_bytes=32)
    with pytest.raises(PayloadStagingTooLarge):
        service.submit_job(submission=_submission("job-big2"),
                           principal=_principal())
    assert store.get_job("job-big2") is None


def test_exact_replay_returns_existing_without_restaging(store):
    service, record, created = _submit(store, job_id="job-exact")
    original = service.get_staged_payload("job-exact", client="client-a")
    replayed, created2 = service.submit_job(
        submission=_submission("job-exact-other"), principal=_principal())
    assert created2 is False
    assert replayed.job_id == "job-exact"
    assert service.get_staged_payload("job-exact", client="client-a") == original


def test_atomic_replay_rejects_stored_payload_mismatch(store):
    _submit(store, job_id="job-replay-payload")
    with store._write_lock:
        conn = store._connect()
        conn.execute(
            "UPDATE batch_job_payloads SET payload_json=? WHERE job_id=?",
            (store._serialize([{"model": "corrupt"}]), "job-replay-payload"))
        conn.commit()
        conn.close()

    service = _service(store)
    with pytest.raises(IdempotencyConflict):
        service.submit_job(
            submission=_submission("job-replay-payload-retry"),
            principal=_principal())


def test_conflicting_replay_at_store_level_raises(store):
    _submit(store, job_id="job-c1")
    other = BatchJobRecord(
        job_id="job-c2", client="client-a", environment="prod", provider="other",
        account="prod", mode=BatchExecutionMode.GATEWAY_MANAGED,
        state=BatchJobState.PENDING, idempotency_key="k1",
        requests=[], request_count=0)
    with pytest.raises(IdempotencyConflict):
        store.submit(other)


@pytest.mark.parametrize("staged", [False, True], ids=["plain", "staged"])
def test_integrity_race_recovers_exact_replay_after_rollback(
        store, monkeypatch, staged):
    descriptor = BatchSubmissionService._request_descriptor(0, REQUESTS[0])
    losing = BatchJobRecord(
        job_id="loser", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
        idempotency_key="race-key", requests=[descriptor], request_count=1)
    winner = BatchJobRecord(
        job_id="winner", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
        idempotency_key="race-key", requests=[descriptor], request_count=1)
    concurrent_store = BatchJobStore(database_path=store.database_path)

    def race_after_rollback(conn, job):
        # Model the competing transaction committing after this transaction
        # loses the uniqueness race and rolls back.
        conn.rollback()
        if staged:
            concurrent_store.submit_with_staged_payload(winner, REQUESTS)
        else:
            concurrent_store.submit(winner)
        raise sqlite3.IntegrityError("injected idempotency uniqueness race")

    monkeypatch.setattr(store, "_insert_job_row", race_after_rollback)
    if staged:
        replay, created = store.submit_with_staged_payload(losing, REQUESTS)
    else:
        replay, created = store.submit(losing)

    assert created is False
    assert replay.job_id == "winner"
    assert store.count_jobs() == 1
    if staged:
        assert store.get_staged_payload("winner", client="client-a") == REQUESTS


def test_staged_integrity_race_rejects_payload_mismatch(store, monkeypatch):
    descriptor = BatchSubmissionService._request_descriptor(0, REQUESTS[0])
    losing = BatchJobRecord(
        job_id="loser-mismatch", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
        idempotency_key="race-mismatch", requests=[descriptor], request_count=1)
    winner = BatchJobRecord(
        job_id="winner-mismatch", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
        idempotency_key="race-mismatch", requests=[descriptor], request_count=1)
    concurrent_store = BatchJobStore(database_path=store.database_path)
    different_payload = [{"model": "m", "messages": [
        {"role": "user", "content": "different"}]}]

    def race_after_rollback(conn, job):
        conn.rollback()
        concurrent_store.submit_with_staged_payload(
            winner, different_payload)
        raise sqlite3.IntegrityError("injected idempotency uniqueness race")

    monkeypatch.setattr(store, "_insert_job_row", race_after_rollback)
    with pytest.raises(IdempotencyConflict):
        store.submit_with_staged_payload(losing, REQUESTS)
    assert store.count_jobs() == 1


@pytest.mark.parametrize(("state", "mode", "expected"), [
    (BatchJobState.PENDING, BatchExecutionMode.GATEWAY_MANAGED, False),
    (BatchJobState.QUEUED, BatchExecutionMode.NATIVE, True),
    (BatchJobState.QUEUED, BatchExecutionMode.GATEWAY_MANAGED, False),
    (BatchJobState.SUBMITTING, BatchExecutionMode.NATIVE, True),
    (BatchJobState.RUNNING, BatchExecutionMode.GATEWAY_MANAGED, True),
    (BatchJobState.UNCERTAIN, BatchExecutionMode.NATIVE, True),
    (BatchJobState.COMPLETED, BatchExecutionMode.NATIVE, False),
])
def test_cancel_request_is_gated_by_state_and_execution_mode(
        store, state, mode, expected):
    job_id = "cancel-gate-" + state.value + "-" + mode.value
    record = BatchJobRecord(
        job_id=job_id, client="client-a", environment="prod", provider="mock",
        account="prod", mode=mode, state=state, requests=[], request_count=0)
    store.submit(record)
    before = store.get_job(job_id)

    updated = store.set_cancel_requested(job_id, True)

    assert updated is not None
    assert updated.cancel_requested is expected
    if not expected:
        assert updated.updated_at == before.updated_at


def test_stale_cancel_after_terminal_transition_does_not_set_flag(
        store, monkeypatch):
    record = BatchJobRecord(
        job_id="cancel-stale", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED,
        state=BatchJobState.RUNNING, requests=[], request_count=0)
    store.submit(record)
    stale_running = store.get_job(record.job_id)
    store.update_state(record.job_id, BatchJobState.COMPLETED)
    current_get_job = store.get_job
    first_read = True

    def stale_once(job_id):
        nonlocal first_read
        if first_read:
            first_read = False
            return stale_running
        return current_get_job(job_id)

    monkeypatch.setattr(store, "get_job", stale_once)
    updated, action = BatchSubmissionService(store).cancel_job(record.job_id)

    assert updated is not None
    assert updated.state == BatchJobState.COMPLETED
    assert updated.cancel_requested is False
    assert action == "terminal"


def test_native_cancel_dispatch_uses_executor_and_pinned_inputs(store):
    record = BatchJobRecord(
        job_id="dispatch-cancel", client="client-a", environment="prod",
        provider="openai", account="prod", mode=BatchExecutionMode.NATIVE,
        state=BatchJobState.QUEUED, upstream_batch_id="remote-1",
        requests=[], request_count=0, cancel_requested=True)
    observed = {}

    class Executor:
        def request_cancel(self, job_id):
            observed["job_id"] = job_id
            return record, "cancellation_requested"

    def factory(**kwargs):
        observed.update(kwargs)
        return Executor()

    outcome = dispatch_native_provider_cancel(
        record, principal=object(), generation=object(), policy={"native": True},
        executor_factory=factory, get_job=store.get_job)

    assert outcome.error is None
    assert outcome.record is record
    assert observed["job_id"] == record.job_id
    assert observed["provider"] == "openai"
    assert observed["environment"] == "prod"
    assert observed["principal"] is not None
    assert observed["generation"] is not None


@pytest.mark.parametrize("provider", ["openrouter", "anthropic"])
def test_native_cancel_dispatch_skips_unsupported_remote_path(store, provider):
    record = BatchJobRecord(
        job_id="dispatch-skip-" + provider, client="client-a",
        environment="prod", provider=provider, account="prod",
        mode=(BatchExecutionMode.NATIVE if provider == "openrouter"
              else BatchExecutionMode.GATEWAY_MANAGED),
        state=BatchJobState.QUEUED, requests=[], request_count=0)

    def unexpected_factory(**kwargs):
        raise AssertionError("unsupported cancellation must not build an executor")

    outcome = dispatch_native_provider_cancel(
        record, principal=None, generation=None, policy={},
        executor_factory=unexpected_factory, get_job=store.get_job)

    assert outcome.error is None
    assert outcome.record is record


def test_native_cancel_dispatch_keeps_intent_on_retryable_provider_failure(store):
    record = BatchJobRecord(
        job_id="dispatch-cancel-retry", client="client-a", environment="prod",
        provider="anthropic", account="prod", mode=BatchExecutionMode.NATIVE,
        state=BatchJobState.QUEUED, upstream_batch_id="remote-2",
        requests=[], request_count=0, cancel_requested=True)

    class Executor:
        def request_cancel(self, job_id):
            raise BatchProviderRetryableError("provider details are private", status=503)

    outcome = dispatch_native_provider_cancel(
        record, principal=object(), generation=object(), policy={},
        executor_factory=lambda **kwargs: Executor(), get_job=lambda job_id: record)

    assert outcome.error is not None
    assert outcome.error.status == 503
    assert outcome.error.code == "batch_provider_cancel_unavailable"
    assert "private" not in outcome.error.message
    assert outcome.record.cancel_requested is True


def test_native_cancel_dispatch_classifies_missing_remote_target(store):
    record = BatchJobRecord(
        job_id="dispatch-cancel-missing", client="client-a", environment="prod",
        provider="openai", account="prod", mode=BatchExecutionMode.NATIVE,
        state=BatchJobState.UNCERTAIN, upstream_batch_id="remote-missing",
        requests=[], request_count=0, cancel_requested=True)

    class Executor:
        def request_cancel(self, job_id):
            raise BatchUpstreamNotFound("private remote identifier")

    outcome = dispatch_native_provider_cancel(
        record, principal=object(), generation=object(), policy={},
        executor_factory=lambda **kwargs: Executor(), get_job=lambda job_id: record)

    assert outcome.error is not None
    assert outcome.error.status == 409
    assert outcome.error.code == "batch_provider_cancel_target_unknown"
    assert "private" not in outcome.error.message


def test_native_cancel_dispatch_reports_terminal_after_successful_provider_race(store):
    record = BatchJobRecord(
        job_id="dispatch-cancel-terminal", client="client-a",
        environment="prod", provider="openai", account="prod",
        mode=BatchExecutionMode.NATIVE, state=BatchJobState.COMPLETED,
        upstream_batch_id="remote-terminal", requests=[], request_count=0,
        cancel_requested=False)

    class Executor:
        def request_cancel(self, job_id):
            return record, "cancellation_requested"

    outcome = dispatch_native_provider_cancel(
        record, principal=object(), generation=object(), policy={},
        executor_factory=lambda **kwargs: Executor(), get_job=store.get_job)

    assert outcome.record is record
    assert outcome.action == "terminal"
    assert outcome.error is None


def test_replace_results_replaces_complete_result_set(store):
    record = BatchJobRecord(
        job_id="result-replace", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.RUNNING,
        requests=[], request_count=0)
    store.submit(record)
    store.record_result(
        record.job_id,
        BatchRequestResult(index=0, outcome=RequestOutcome.FAILED, status=500))
    store.record_result(
        record.job_id,
        BatchRequestResult(index=1, outcome=RequestOutcome.FAILED, status=500))

    store.replace_results(record.job_id, [
        BatchRequestResult(index=1, outcome=RequestOutcome.COMPLETED, status=200),
    ])

    results = store.get_job(record.job_id).results
    assert [(result.index, result.outcome) for result in results] == [
        (1, RequestOutcome.COMPLETED)]


def test_replace_results_rolls_back_delete_when_insert_fails(store):
    record = BatchJobRecord(
        job_id="result-replace-rollback", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.RUNNING,
        requests=[], request_count=0)
    store.submit(record)
    original = BatchRequestResult(
        index=0, outcome=RequestOutcome.COMPLETED, status=200)
    store.record_result(record.job_id, original)
    conn = store._connect()
    try:
        conn.execute(
            "CREATE TRIGGER fail_result_replacement BEFORE INSERT "
            "ON batch_job_results BEGIN "
            "SELECT RAISE(ABORT, 'injected result insert failure'); END")
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(sqlite3.IntegrityError, match="injected result insert failure"):
        store.replace_results(record.job_id, [
            BatchRequestResult(index=1, outcome=RequestOutcome.FAILED, status=500),
        ])

    assert store.get_job(record.job_id).results == [original]


# -- (2) Store-layer enforcement ----------------------------------------------

def test_stage_payload_enforces_existence_owner_state_and_manifest(store):
    _submit(store, job_id="job-enforce")
    # Missing job.
    with pytest.raises(BatchStagingError):
        store.stage_payload("no-such-job", "client-a", REQUESTS)
    # Wrong owner.
    with pytest.raises(BatchStagingError):
        store.stage_payload("job-enforce", "client-b", REQUESTS)
    # Manifest mismatch (different content).
    with pytest.raises(BatchStagingError):
        store.stage_payload("job-enforce", "client-a", [{"model": "other"}])
    # Wrong state: once claimed (SUBMITTING) staging is refused.
    assert store.claim_submission("job-enforce") is not None
    with pytest.raises(BatchStagingError):
        store.stage_payload("job-enforce", "client-a", REQUESTS)


@pytest.mark.parametrize("bad_ttl", [0, -1, -0.5, float("inf"), float("nan")])
def test_stage_payload_rejects_bad_ttl(store, bad_ttl):
    _submit(store, job_id="job-ttl")
    with pytest.raises(ValueError):
        store.stage_payload("job-ttl", "client-a", REQUESTS, ttl_seconds=bad_ttl)


def test_stage_payload_insert_failure_rolls_back_replacement(store, monkeypatch):
    _submit(store, job_id="job-stage-rollback")
    store.stage_payload("job-stage-rollback", "client-a", REQUESTS,
                        now=10.0, ttl_seconds=100.0)
    before = store._query(
        "SELECT payload_json, expires_at FROM batch_job_payloads WHERE job_id=?",
        ("job-stage-rollback",))
    original_insert = store._payloads.insert_staged_payload

    def insert_then_fail(conn, *args, **kwargs):
        original_insert(conn, *args, **kwargs)
        raise RuntimeError("injected staged-payload insert failure")

    monkeypatch.setattr(store._payloads, "insert_staged_payload", insert_then_fail)
    with pytest.raises(BatchStagingError, match="injected staged-payload insert failure"):
        store.stage_payload("job-stage-rollback", "client-a", REQUESTS,
                            now=20.0, ttl_seconds=200.0)

    after = store._query(
        "SELECT payload_json, expires_at FROM batch_job_payloads WHERE job_id=?",
        ("job-stage-rollback",))
    assert after == before


def test_terminal_retention_preserves_newer_and_nonterminal_jobs(store):
    _submit(store, job_id="job-retention-old", key="ret-old")
    _submit(store, job_id="job-retention-boundary", key="ret-boundary")
    _submit(store, job_id="job-retention-pending", key="ret-pending")
    _submit(store, job_id="job-retention-expired-only", key="ret-expired")
    with store._write_lock:
        conn = store._connect()
        conn.execute(
            "UPDATE batch_jobs SET state='completed', updated_at=1 WHERE job_id=?",
            ("job-retention-old",))
        conn.execute(
            "UPDATE batch_jobs SET state='completed', updated_at=100 WHERE job_id=?",
            ("job-retention-boundary",))
        conn.execute(
            "UPDATE batch_job_payloads SET expires_at=1 WHERE job_id=?",
            ("job-retention-expired-only",))
        conn.commit()
        conn.close()
    now = time.time()
    for job_id in ("job-retention-old", "job-retention-boundary"):
        store.save_result_artifact(
            job_id, "client-a", {"state": job_id},
            ttl_seconds=10 ** 9, now=now)
    store.save_result_artifact(
        "job-retention-expired-only", "client-a", {"expired": True},
        ttl_seconds=1, now=1)

    assert store.prune_terminal(100) == 1
    assert store.get_job("job-retention-old") is None
    assert store.get_job("job-retention-boundary") is not None
    assert store.get_job("job-retention-pending") is not None
    assert store.get_job("job-retention-expired-only") is not None
    assert store.staged_payload_size("job-retention-expired-only") is None
    assert store.get_result_artifact(
        "job-retention-boundary", client="client-a", now=now) is not None
    assert store._query(
        "SELECT 1 FROM batch_job_results_artifact WHERE job_id=?",
        ("job-retention-expired-only",)) == []


def test_terminal_retention_failure_rolls_back_related_deletes(store, monkeypatch):
    _submit(store, job_id="job-retention-rollback", key="ret-rollback")
    with store._write_lock:
        conn = store._connect()
        conn.execute(
            "UPDATE batch_jobs SET state='completed', updated_at=1 WHERE job_id=?",
            ("job-retention-rollback",))
        conn.commit()
        conn.close()
    store.save_result_artifact(
        "job-retention-rollback", "client-a", {"retain": True},
        ttl_seconds=10 ** 9)
    original_delete = store._result_artifacts.delete_terminal_before

    def delete_then_fail(conn, states, cutoff):
        original_delete(conn, states, cutoff)
        raise RuntimeError("injected retention cleanup failure")

    monkeypatch.setattr(store._result_artifacts, "delete_terminal_before", delete_then_fail)
    with pytest.raises(RuntimeError, match="injected retention cleanup failure"):
        store.prune_terminal(100)

    assert store.get_job("job-retention-rollback") is not None
    assert store.staged_payload_size("job-retention-rollback") is not None
    assert store.get_result_artifact(
        "job-retention-rollback", client="client-a") == {"retain": True}


def test_submit_with_staged_payload_rejects_bad_ttl_before_write(store):
    record = BatchJobRecord(
        job_id="job-ttl2", client="client-a", environment="prod", provider="mock",
        account="prod", mode=BatchExecutionMode.GATEWAY_MANAGED,
        state=BatchJobState.PENDING, idempotency_key="ttl-k",
        requests=[BatchSubmissionService._request_descriptor(0, REQUESTS[0])],
        request_count=1)
    with pytest.raises(ValueError):
        store.submit_with_staged_payload(record, REQUESTS, ttl=0)
    assert store.get_job("job-ttl2") is None


def test_get_staged_payload_requires_client(store):
    _submit(store, job_id="job-read")
    with pytest.raises(ValueError):
        store.get_staged_payload("job-read", client=None)
    with pytest.raises(ValueError):
        store.get_staged_payload("job-read", client="")
    with pytest.raises(ValueError):
        store.get_staged_payload("job-read", client="   ")
    assert store.get_staged_payload("job-read", client="client-b") is None
    assert store.get_staged_payload("job-read", client="client-a") == REQUESTS


def test_executor_read_requires_submitting_state_and_allowlist(store):
    from gateway.batch.store import BatchExecutorAuthority
    authority = BatchExecutorAuthority(executor_id="worker-1", generation=1)
    service, _, _ = _submit(store, job_id="job-exec")
    # PENDING: executor read fails closed even with trusted authority.
    assert store.get_staged_payload_for_executor(
        "job-exec", authority=authority) is None
    assert store.claim_submission("job-exec") is not None  # -> SUBMITTING
    assert store.get_staged_payload_for_executor(
        "job-exec", authority=authority) == REQUESTS
    # Caller-supplied allowlist / bare executor string is NOT authority.
    assert store.get_staged_payload_for_executor(
        "job-exec", executor="worker-1", allowed_executors=("worker-1",)) is None
    assert store.get_staged_payload_for_executor(
        "job-exec", executor="worker-9", allowed_executors=("worker-1",)) is None
    assert store.get_staged_payload_for_executor("job-exec") is None
    # Real RuntimeGeneration carrying the authority is honoured...
    from gateway.runtime.context import RuntimeGeneration
    gen = RuntimeGeneration(
        generation=1, config=None,
        controllers={"batch_executor": authority})
    assert store.get_staged_payload_for_executor(
        "job-exec", authority=gen) == REQUESTS
    # ...but a duck-typed lookalike with the same shape is NOT authority.
    class _FakeGen:
        controllers = {"batch_executor": authority}
    assert store.get_staged_payload_for_executor(
        "job-exec", authority=_FakeGen()) is None


def test_owner_payload_read_uses_single_transaction_for_checks_and_expiry(
        store, monkeypatch):
    _submit(store, job_id="job-owner-snapshot")
    original_read = store._payloads.read_owner_row
    observed = {}

    def read_in_snapshot(conn, job_id):
        observed["in_transaction"] = conn.in_transaction
        return original_read(conn, job_id)

    monkeypatch.setattr(store._payloads, "read_owner_row", read_in_snapshot)
    assert store.get_staged_payload(
        "job-owner-snapshot", client="client-a") == REQUESTS
    assert observed["in_transaction"] is True

    with store._write_lock:
        conn = store._connect()
        conn.execute(
            "UPDATE batch_job_payloads SET expires_at=? WHERE job_id=?",
            (100.0, "job-owner-snapshot"))
        conn.commit()
        conn.close()
    assert store.get_staged_payload(
        "job-owner-snapshot", client="client-a", now=100.0) is None
    assert store._query(
        "SELECT 1 FROM batch_job_payloads WHERE job_id=?",
        ("job-owner-snapshot",)) == []


def test_executor_payload_state_check_and_expiry_share_store_transaction(
        store, monkeypatch):
    from gateway.batch.store import BatchExecutorAuthority

    _submit(store, job_id="job-executor-snapshot")
    store.claim_submission("job-executor-snapshot")
    authority = BatchExecutorAuthority(executor_id="worker-1", generation=1)

    original_read = store._payloads.read_executor_row
    observed = {}

    def read_in_snapshot(conn, job_id):
        observed["in_transaction"] = conn.in_transaction
        return original_read(conn, job_id)

    monkeypatch.setattr(store._payloads, "read_executor_row", read_in_snapshot)
    assert store.get_staged_payload_for_executor(
        "job-executor-snapshot", authority=authority) == REQUESTS
    assert observed["in_transaction"] is True

    with store._write_lock:
        conn = store._connect()
        conn.execute(
            "UPDATE batch_job_payloads SET expires_at=? WHERE job_id=?",
            (100.0, "job-executor-snapshot"))
        conn.commit()
        conn.close()
    assert store.get_staged_payload_for_executor(
        "job-executor-snapshot", authority=authority, now=100.0) is None
    assert store._query(
        "SELECT 1 FROM batch_job_payloads WHERE job_id=?",
        ("job-executor-snapshot",)) == []


def test_executor_expiry_delete_failure_rolls_back_transaction(store, monkeypatch):
    from gateway.batch.store import BatchExecutorAuthority

    _submit(store, job_id="job-executor-expiry-rollback")
    store.claim_submission("job-executor-expiry-rollback")
    with store._write_lock:
        conn = store._connect()
        conn.execute(
            "UPDATE batch_job_payloads SET expires_at=? WHERE job_id=?",
            (100.0, "job-executor-expiry-rollback"))
        conn.commit()
        conn.close()

    original_delete = store._payloads.delete_by_job

    def fail_delete(conn, job_id):
        original_delete(conn, job_id)
        raise RuntimeError("injected staged-payload delete failure")

    monkeypatch.setattr(store._payloads, "delete_by_job", fail_delete)
    authority = BatchExecutorAuthority(executor_id="worker-1", generation=1)
    with pytest.raises(RuntimeError, match="injected staged-payload delete failure"):
        store.get_staged_payload_for_executor(
            "job-executor-expiry-rollback", authority=authority, now=100.0)

    # The failed expiry cleanup leaves the row intact; rollback releases the
    # transaction so a later authorized read can clean it up successfully.
    assert len(store._query(
        "SELECT 1 FROM batch_job_payloads WHERE job_id=?",
        ("job-executor-expiry-rollback",))) == 1
    monkeypatch.setattr(store._payloads, "delete_by_job", original_delete)
    assert store.get_staged_payload_for_executor(
        "job-executor-expiry-rollback", authority=authority, now=100.0) is None
    assert store._query(
        "SELECT 1 FROM batch_job_payloads WHERE job_id=?",
        ("job-executor-expiry-rollback",)) == []


# -- (3) Terminal cleanup error surfacing --------------------------------------

def test_cleanup_failure_is_surfaced_and_transition_rolls_back(store):
    _submit(store, job_id="job-cleanup")
    _add_trigger(store, "fail_payload_delete", "DELETE", "injected delete failure")
    with pytest.raises(BatchPayloadCleanupError):
        store.update_state("job-cleanup", BatchJobState.COMPLETED)
    # Job left in pre-transition state; payload retained.
    assert store.get_job("job-cleanup").state == BatchJobState.PENDING
    assert store.staged_payload_size("job-cleanup") is not None
    with pytest.raises(BatchPayloadCleanupError):
        store.transition_if("job-cleanup", (BatchJobState.PENDING,),
                            BatchJobState.FAILED)
    assert store.get_job("job-cleanup").state == BatchJobState.PENDING
    _drop_trigger(store, "fail_payload_delete")
    # After the fault clears, the transition succeeds and cleans up.
    store.update_state("job-cleanup", BatchJobState.COMPLETED)
    assert store.get_job("job-cleanup").state == BatchJobState.COMPLETED
    assert store.staged_payload_size("job-cleanup") is None
    assert store.cleanup_required_count() == 0


def test_cleanup_required_count_reports_terminal_payload(store):
    _submit(store, job_id="job-orphan")
    # Simulate a previously-failed cleanup: terminal job, payload present.
    conn = sqlite3.connect(store.database_path)
    try:
        conn.execute("UPDATE batch_jobs SET state='completed' WHERE job_id='job-orphan'")
        conn.commit()
    finally:
        conn.close()
    assert store.cleanup_required_count() == 1
    assert store.count_cleanup_required() == 1
    store.delete_staged_payload("job-orphan")
    assert store.cleanup_required_count() == 0


# -- Restart recovery / expiry (regression, via atomic path) -------------------

def test_restart_recovery_pending_with_payload_resumes_without_fails(store):
    _submit(store, job_id="job-resume2")
    raw = BatchJobRecord(
        job_id="job-nopayload2", client="client-a", environment="prod",
        provider="mock", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
        requests=[], request_count=0)
    store.submit(raw)
    summary = store.reconcile_interrupted()
    assert "job-resume2" in summary["resumable"]
    assert store.get_job("job-resume2").state == BatchJobState.PENDING
    assert "job-nopayload2" in summary["failed"]
    rec = store.get_job("job-nopayload2")
    assert rec.state == BatchJobState.FAILED
    assert rec.state != BatchJobState.UNCERTAIN


def test_expired_ttl_payload_is_deleted(store):
    _submit(store, job_id="job-expire")
    assert store.prune_staged_payloads(now=10 ** 12) >= 1
    assert store.staged_payload_size("job-expire") is None


# -- (4) Legacy / mode / aggregation hardening ---------------------------------

@pytest.mark.parametrize("bad_mode", ["nativ", "gateway-managed", "foo", ""])
def test_unknown_mode_spelling_rejected(bad_mode):
    with pytest.raises(ValueError):
        BatchSubmissionService.resolve_execution_mode(bad_mode, None)


def test_empty_aggregation_is_all_unknown():
    agg = BatchSubmissionService._aggregate_usage([])
    for fig in (agg.input_tokens, agg.output_tokens, agg.cost_usd, agg.cost_micros):
        assert fig.provenance == UsageProvenance.UNKNOWN
        assert fig.value is None


@pytest.mark.parametrize("value", [1.5, "1.5", "12", None, True, -3, "abc"])
def test_legacy_corrupt_figures_degrade_to_unknown(value):
    summary = JobUsageSummary.from_dict(
        {"cost_usd": {"value": value, "provenance": "known"},
         "cost_micros": {"value": value, "provenance": "known"},
         "input_tokens": {"value": value, "provenance": "known"}})
    assert summary.cost_usd.provenance == UsageProvenance.UNKNOWN
    assert summary.cost_usd.value is None
    assert summary.cost_micros.provenance == UsageProvenance.UNKNOWN
    assert summary.cost_micros.value is None
    assert summary.input_tokens.provenance == UsageProvenance.UNKNOWN
    assert summary.input_tokens.value is None


def test_legacy_valid_integer_figures_stay_known():
    summary = JobUsageSummary.from_dict(
        {"cost_micros": {"value": 500, "provenance": "known"},
         "input_tokens": {"value": 7, "provenance": "estimated"}})
    assert summary.cost_micros == UsageFigure(500, UsageProvenance.KNOWN)
    assert summary.input_tokens == UsageFigure(7, UsageProvenance.ESTIMATED)


# -- Multiprocessing single-winner claim ---------------------------------------

def _claim_worker(db_path, job_id, queue):
    worker_store = BatchJobStore(database_path=db_path)
    queue.put(worker_store.claim_submission(job_id) is not None)


def test_multiprocessing_claim_has_single_winner(store, tmp_path):
    _submit(store, job_id="job-mp")
    ctx = multiprocessing.get_context("fork")
    queue = ctx.Queue()
    procs = [ctx.Process(target=_claim_worker,
                         args=(store.database_path, "job-mp", queue))
             for _ in range(6)]
    for proc in procs:
        proc.start()
    results = [queue.get(timeout=30) for _ in procs]
    for proc in procs:
        proc.join(timeout=30)
    assert sum(1 for won in results if won) == 1
    assert store.get_job("job-mp").state == BatchJobState.SUBMITTING


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
