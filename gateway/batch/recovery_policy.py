"""Pure restart classification for persisted batch jobs.

The policy consumes the durable facts already read by ``BatchJobStore`` and
returns a summary bucket plus an optional state transition. It performs no SQL,
budget reconciliation, payload cleanup, or transaction management.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from gateway.batch.job import BatchExecutionMode, BatchJobState


@dataclass(frozen=True)
class BatchRecoveryDisposition:
    """Classification to apply while retaining the store's transaction."""

    summary_bucket: Optional[str] = None
    target_state: Optional[BatchJobState] = None

    @property
    def row_unchanged(self) -> bool:
        return self.target_state is None


def classify_interrupted_job(*, state: str, mode: str,
                             has_remote_id: bool, submit_attempts: int,
                             has_payload: bool) -> BatchRecoveryDisposition:
    """Classify one persisted job using the existing restart safety rules."""
    submitting = BatchJobState.SUBMITTING.value
    running = BatchJobState.RUNNING.value
    queued = BatchJobState.QUEUED.value
    pending = BatchJobState.PENDING.value
    native = BatchExecutionMode.NATIVE.value

    if state == submitting:
        if has_remote_id:
            return BatchRecoveryDisposition("queued", BatchJobState.QUEUED)
        if int(submit_attempts or 0) > 0:
            # A retryable provider reply proves no remote job was created;
            # keep the row claimable without replaying an ambiguous submit.
            return BatchRecoveryDisposition("resumable")
        return BatchRecoveryDisposition("uncertain", BatchJobState.UNCERTAIN)

    if state == running:
        if mode == native and has_remote_id:
            return BatchRecoveryDisposition("queued")
        return BatchRecoveryDisposition("uncertain", BatchJobState.UNCERTAIN)

    if state == queued and mode == native:
        if has_remote_id:
            return BatchRecoveryDisposition("queued")
        return BatchRecoveryDisposition("uncertain", BatchJobState.UNCERTAIN)

    if state in (pending, queued):
        if has_payload:
            target = BatchJobState.PENDING if state == queued else None
            return BatchRecoveryDisposition("resumable", target)
        return BatchRecoveryDisposition("failed", BatchJobState.FAILED)

    return BatchRecoveryDisposition()
