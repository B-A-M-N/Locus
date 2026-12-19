#!/usr/bin/env python3
"""F01 regression: the staging policy travels WITH the submission.

The handler used to write each request generation's staging caps and
TTL onto the process-wide BatchSubmissionService
(``_apply_batch_policy_to_service``), and ``submit_job`` read those
shared mutable attributes when committing the staged payload. Two
submissions pinned to DIFFERENT runtime generations therefore raced:
whichever generation applied policy last decided the byte cap and
retention the other's store row received.

The policy is now an immutable snapshot built from the submission's
pinned generation and passed into ``submit_job``. These tests pin the
store contract: the store ALWAYS receives the policy associated with
the submission, irrespective of scheduling or reloads.

Failing-first regressions -- no live traffic, no provider contact.
"""
from __future__ import annotations

import json

import pytest

from gateway.batch import (
    BatchExecutionMode, BatchSubmission, BatchSubmissionPolicy,
    BatchSubmissionService, PayloadStagingTooLarge,
)
from gateway.batch.store import BatchJobStore
from gateway.security.auth import PrincipalResolver

REQUESTS = [{"model": "m", "messages": [{"role": "user", "content": "hi"}]}]


def _principal():
    resolver = PrincipalResolver(
        permissions_by_client={"client-a": ("traffic:use",)},
        default_permissions=("traffic:use",))
    return resolver.resolve_authenticated("client-a", "fp-0000000000000000")


def _submission(job_id, key, **kw):
    return BatchSubmission(
        client=kw.get("client", "client-a"), environment="prod",
        provider=kw.get("provider", "mock"), account=kw.get("account", "prod"),
        idempotency_key=key,
        mode=kw.get("mode", BatchExecutionMode.GATEWAY_MANAGED),
        requests=kw.get("requests", [dict(r) for r in REQUESTS]),
        job_id=job_id)


def _payload_bytes(requests) -> int:
    """The size the store computes for a staged payload."""
    return len(json.dumps(
        [dict(r) for r in requests],
        separators=(",", ":"), sort_keys=True).encode("utf-8"))


def _policy_dict(**kw):
    policy = {
        "enabled": True,
        "max_total_payload_bytes": 16 * 1024 * 1024,
        "staging_retention_seconds": 86400.0,
        "max_active_jobs": 0,
    }
    policy.update(kw)
    return policy


@pytest.fixture
def store(tmp_path):
    return BatchJobStore(database_path=str(tmp_path / "jobs.sqlite3"))


def _payload_row(store, job_id):
    import sqlite3
    conn = sqlite3.connect(store.database_path)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(
            "SELECT size_bytes, created_at, expires_at FROM "
            "batch_job_payloads WHERE job_id=?", (job_id,)).fetchone()
    finally:
        conn.close()


def test_the_store_receives_each_submissions_own_policy(store):
    """A cap belongs to the submission, not to whichever reload ran last.

    Generation A caps staged payloads BELOW this request's size;
    generation B allows it. The same service serves both. Submission A
    must be refused under A's cap even after B's policy exists, and B
    must be accepted under B's cap.
    """
    service = BatchSubmissionService(store)
    requests = _submission("j", "k").requests
    size = _payload_bytes(requests)
    strict = BatchSubmissionPolicy.from_generation_policy(
        _policy_dict(max_total_payload_bytes=size - 1))
    loose = BatchSubmissionPolicy.from_generation_policy(
        _policy_dict(max_total_payload_bytes=size + 1024))

    with pytest.raises(PayloadStagingTooLarge):
        service.submit_job(submission=_submission("job-a", "ka"),
                           principal=_principal(), policy=strict)
    # The refused submission left no durable row behind.
    assert store.get_job("job-a") is None

    record, created = service.submit_job(
        submission=_submission("job-b", "kb"), principal=_principal(),
        policy=loose)
    assert created is True
    assert record.job_id == "job-b"


def test_the_ttl_travels_with_the_submission(store):
    """Retention is the pinned generation's, not the last reload's."""
    service = BatchSubmissionService(store)
    short = BatchSubmissionPolicy.from_generation_policy(
        _policy_dict(staging_retention_seconds=10.0))
    long = BatchSubmissionPolicy.from_generation_policy(
        _policy_dict(staging_retention_seconds=99.0))
    service.submit_job(submission=_submission("job-a", "ka"),
                       principal=_principal(), policy=short)
    service.submit_job(submission=_submission("job-b", "kb"),
                       principal=_principal(), policy=long)
    row_a = _payload_row(store, "job-a")
    row_b = _payload_row(store, "job-b")
    assert row_a is not None and row_b is not None
    assert row_a["expires_at"] - row_a["created_at"] == pytest.approx(10.0)
    assert row_b["expires_at"] - row_b["created_at"] == pytest.approx(99.0)


def test_a_reload_cannot_restage_an_in_flight_submission(store):
    """The interleaving from the audit: A snapshots, B reloads, A commits.

    The service is shared across generations. Generation A builds its
    policy snapshot; a reload builds generation B's snapshot; THEN A's
    submission is committed. The store must see A's caps and retention.
    Under the old model the last policy WRITTEN to the shared service
    won -- A's submission staged under B's values.
    """
    service = BatchSubmissionService(store, max_staged_payload_bytes=64,
                                     staging_ttl_seconds=1.0)
    policy_a = BatchSubmissionPolicy.from_generation_policy(
        _policy_dict(max_total_payload_bytes=2048,
                     staging_retention_seconds=10.0))
    # Generation B's reload snapshot: stricter cap, longer retention.
    policy_b = BatchSubmissionPolicy.from_generation_policy(
        _policy_dict(max_total_payload_bytes=1,
                     staging_retention_seconds=900.0))
    # Interleave: A's snapshot is held across B's policy application.
    held = policy_a
    policy_b  # B's snapshot exists; nothing was written to the service.
    record, created = service.submit_job(
        submission=_submission("job-a", "ka"), principal=_principal(),
        policy=held)
    assert created is True
    row = _payload_row(store, "job-a")
    assert row["expires_at"] - row["created_at"] == pytest.approx(10.0)
    # And the service's construction defaults were never touched.
    assert service.max_staged_payload_bytes == 64
    assert service.staging_ttl_seconds == 1.0


def test_the_handler_no_longer_writes_policy_onto_the_shared_service():
    """The mutation that caused the drift is GONE from the handler.

    ``_apply_batch_policy_to_service`` made the shared service carry
    whichever generation's policy was applied last. The handler now
    builds an immutable snapshot instead.
    """
    from gateway.batch.submission_flow import submission_policy_from_generation
    from gateway.runtime.handler_batch import GatewayBatchMixin
    assert not hasattr(GatewayBatchMixin, "_apply_batch_policy_to_service")
    assert not hasattr(GatewayBatchMixin, "_submission_policy")

    policy = _policy_dict(max_total_payload_bytes=4096,
                          staging_retention_seconds=60.0)
    snapshot = submission_policy_from_generation(
        policy, provider_max_active_jobs=7)
    assert isinstance(snapshot, BatchSubmissionPolicy)
    assert snapshot.max_staged_payload_bytes == 4096
    assert snapshot.staging_ttl_seconds == 60.0
    assert snapshot.max_provider_active_jobs == 7
    # Immutable: a later generation cannot rewrite a held snapshot.
    with pytest.raises(Exception):
        snapshot.max_staged_payload_bytes = 1


def test_a_corrupt_policy_fails_closed_before_any_durable_write(store):
    from gateway.batch.store import BatchStagingError
    service = BatchSubmissionService(store)
    for corrupt in ({"max_total_payload_bytes": True},
                    {"staging_retention_seconds": "soon"},
                    {"max_total_payload_bytes": -1}):
        with pytest.raises(BatchStagingError):
            service.submit_job(
                submission=_submission("job-bad", "kb"),
                principal=_principal(),
                policy=BatchSubmissionPolicy.from_generation_policy(
                    _policy_dict(**corrupt)))
        assert store.get_job("job-bad") is None
