"""State-gated persistence for batch cancellation requests."""
from __future__ import annotations

from typing import Any

from gateway.batch.job import BatchExecutionMode, BatchJobState

_REQUESTABLE_STATES = (
    BatchJobState.QUEUED,
    BatchJobState.SUBMITTING,
    BatchJobState.RUNNING,
    BatchJobState.UNCERTAIN,
)


def set_cancel_requested_in_transaction(
        conn: Any, *, job_id: str, flag: bool, now: float) -> bool:
    """Set the flag only while work still requires reconciliation.

    A terminal transition that wins the store lock prevents a stale cancel
    caller from changing the terminal record or its update timestamp.
    """
    placeholders = ",".join("?" for _ in _REQUESTABLE_STATES)
    cursor = conn.execute(
        "UPDATE batch_jobs SET cancel_requested=?, updated_at=? "
        f"WHERE job_id=? AND state IN ({placeholders}) "
        "AND (state != ? OR mode = ?)",
        (1 if flag else 0, now, job_id,
         *(state.value for state in _REQUESTABLE_STATES),
         BatchJobState.QUEUED.value, BatchExecutionMode.NATIVE.value),
    )
    return cursor.rowcount == 1
