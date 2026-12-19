"""Atomic local cancellation for batch jobs with no upstream work."""
from __future__ import annotations

import sqlite3
import threading
import time
from typing import Any, Callable, Optional

from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState,
)


class BatchPendingCancellation:
    """Coordinate a local cancel across the canonical store's repositories.

    The injected connection factory and lock remain owned by ``BatchJobStore``.
    This service revalidates state/mode inside its transaction, then atomically
    updates the job, staged payload, result artifact, and budget reservation.
    """

    def __init__(self, *, connect: Callable[[], sqlite3.Connection],
                 write_lock: threading.Lock, get_job: Callable[[str], Any],
                 payloads: Any, result_artifacts: Any,
                 budget_reservations: Any,
                 cleanup_error: type[Exception]) -> None:
        self._connect = connect
        self._write_lock = write_lock
        self._get_job = get_job
        self._payloads = payloads
        self._result_artifacts = result_artifacts
        self._budget_reservations = budget_reservations
        self._cleanup_error = cleanup_error

    def cancel_pending(self, job_id: str) -> Optional[BatchJobRecord]:
        """Cancel only PENDING jobs or QUEUED gateway-managed jobs locally."""
        last_exc: Optional[Exception] = None
        for _attempt in range(2):
            with self._write_lock:
                conn = self._connect()
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    row = conn.execute(
                        "SELECT state, mode FROM batch_jobs WHERE job_id=?",
                        (job_id,)).fetchone()
                    if row is None:
                        conn.commit()
                        return None
                    state, mode = str(row["state"]), str(row["mode"])
                    local_ok = (
                        state == BatchJobState.PENDING.value
                        or (state == BatchJobState.QUEUED.value
                            and mode == BatchExecutionMode.GATEWAY_MANAGED.value))
                    if not local_ok:
                        conn.commit()
                        return self._get_job(job_id)
                    conn.execute(
                        "UPDATE batch_jobs SET state=?, cancel_requested=0, "
                        "updated_at=? WHERE job_id=?",
                        (BatchJobState.CANCELLED.value, time.time(), job_id))
                    self._payloads.delete_by_job(conn, job_id)
                    self._result_artifacts.delete_in_transaction(conn, job_id)
                    self._budget_reservations.update_status_by_job(
                        conn, job_id, status="released_unspent",
                        outcome="cancelled_pending", now=time.time(),
                        only_if_reserved=True,
                    )
                    conn.commit()
                    return self._get_job(job_id)
                except Exception as exc:
                    last_exc = exc
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                finally:
                    conn.close()
        raise self._cleanup_error(
            f"failed to clean staged payload for job {job_id!r} while "
            f"cancelling: {last_exc}") from last_exc
