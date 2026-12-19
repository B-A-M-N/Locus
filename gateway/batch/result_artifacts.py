"""Persistence for bounded, owner-only native batch result artifacts.

The repository owns only the artifact table operations. The canonical
``BatchJobStore`` supplies its connection factory, serialized query helper,
and write lock, so this slice creates no second database or transaction owner.
"""
from __future__ import annotations

import sqlite3
import threading
from typing import Any, Callable, Dict, List, Optional, Sequence


class BatchResultArtifactRepository:
    def __init__(self, *, connect: Callable[[], sqlite3.Connection],
                 query: Callable[[str, Sequence[Any]], List[Dict[str, Any]]],
                 write_lock: threading.Lock,
                 staging_error: type[Exception]) -> None:
        self._connect = connect
        self._query = query
        self._write_lock = write_lock
        self._staging_error = staging_error

    def save(self, job_id: str, client: str, payload: str, size: int,
             now: float, ttl: float) -> None:
        """Atomically enforce job ownership and replace the artifact."""
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT client FROM batch_jobs WHERE job_id=?", (job_id,)
                ).fetchone()
                if row is None:
                    conn.rollback()
                    raise self._staging_error(f"no such job {job_id!r}")
                if str(row["client"]) != str(client):
                    conn.rollback()
                    raise self._staging_error(
                        f"result artifact for job {job_id!r}: client mismatch")
                conn.execute(
                    "INSERT OR REPLACE INTO batch_job_results_artifact"
                    "(job_id, client, artifact_json, size_bytes, created_at, expires_at) "
                    "VALUES (?,?,?,?,?,?)",
                    (job_id, str(client), payload, size, now, now + ttl))
                conn.commit()
            finally:
                conn.close()

    def get_payload(self, job_id: str, client: str, now: float) -> Optional[str]:
        """Return an unexpired owner artifact payload, deleting expired rows."""
        job_rows = self._query(
            "SELECT client FROM batch_jobs WHERE job_id=?", (job_id,))
        if job_rows and str(job_rows[0]["client"]) != str(client):
            return None
        rows = self._query(
            "SELECT client, artifact_json, expires_at "
            "FROM batch_job_results_artifact WHERE job_id=?", (job_id,))
        if not rows:
            return None
        if float(rows[0]["expires_at"]) <= now:
            self.delete(job_id)
            return None
        if str(rows[0]["client"]) != str(client):
            return None
        return str(rows[0]["artifact_json"])

    def delete(self, job_id: str) -> None:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "DELETE FROM batch_job_results_artifact WHERE job_id=?",
                    (job_id,))
                conn.commit()
            finally:
                conn.close()

    @staticmethod
    def delete_in_transaction(conn: Any, job_id: str) -> None:
        """Delete an artifact in a transaction owned by a compound operation."""
        conn.execute(
            "DELETE FROM batch_job_results_artifact WHERE job_id=?",
            (job_id,))

    def prune(self, now: float) -> int:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    "DELETE FROM batch_job_results_artifact WHERE expires_at<?",
                    (now,))
                removed = cur.rowcount
                conn.commit()
            finally:
                conn.close()
        return max(0, removed)

    @staticmethod
    def delete_expired(conn: Any, now: float) -> int:
        """Delete expired artifacts on a caller-owned transaction."""
        cursor = conn.execute(
            "DELETE FROM batch_job_results_artifact WHERE expires_at<?",
            (now,))
        return cursor.rowcount

    @staticmethod
    def delete_terminal_before(conn: Any, terminal_states: Sequence[str],
                               cutoff: float) -> int:
        """Delete artifacts for terminal jobs older than ``cutoff``."""
        cursor = conn.execute(
            "DELETE FROM batch_job_results_artifact WHERE job_id IN "
            "(SELECT job_id FROM batch_jobs WHERE state IN (?,?,?) "
            "AND updated_at<?)",
            (*terminal_states, cutoff))
        return cursor.rowcount
