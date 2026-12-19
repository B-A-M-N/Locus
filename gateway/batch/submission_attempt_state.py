"""Durable SQL transitions for claiming a job's upstream submission attempt."""

from __future__ import annotations

import sqlite3

from gateway.batch.job import BatchJobState


class BatchSubmissionAttemptState:
    """Stateless conditional state/count SQL on a store-owned transaction."""

    @staticmethod
    def claim(conn: sqlite3.Connection, job_id: str, now: float) -> bool:
        cursor = conn.execute(
            "UPDATE batch_jobs SET state=?, updated_at=? "
            "WHERE job_id=? AND state=?",
            (BatchJobState.SUBMITTING.value, now, job_id,
             BatchJobState.PENDING.value),
        )
        return cursor.rowcount == 1

    @staticmethod
    def record_retryable(conn: sqlite3.Connection, job_id: str, now: float) -> int:
        conn.execute(
            "UPDATE batch_jobs SET submit_attempts=submit_attempts+1, "
            "updated_at=? WHERE job_id=?",
            (now, job_id),
        )
        row = conn.execute(
            "SELECT submit_attempts FROM batch_jobs WHERE job_id=?",
            (job_id,),
        ).fetchone()
        return int(row["submit_attempts"]) if row else 0
