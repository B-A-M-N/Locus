"""SQL access for serialized batch request results."""

from __future__ import annotations

import sqlite3
from typing import Any, Iterable, Tuple


class BatchResultRepository:
    """Stateless SQL access to ``batch_job_results`` rows.

    Callers own the connection, serialization, row mapping, and transaction
    boundaries.
    """

    @staticmethod
    def read_ordered_results(conn: sqlite3.Connection, job_id: str) -> list[Any]:
        return conn.execute(
            "SELECT result_json FROM batch_job_results "
            "WHERE job_id=? ORDER BY result_index",
            (job_id,),
        ).fetchall()

    @staticmethod
    def insert_result(
        conn: sqlite3.Connection,
        job_id: str,
        result_index: int,
        result_json: str,
        recorded_at: float,
    ) -> sqlite3.Cursor:
        return conn.execute(
            "INSERT OR REPLACE INTO batch_job_results"
            "(job_id, result_index, result_json, recorded_at) VALUES (?,?,?,?)",
            (job_id, result_index, result_json, recorded_at),
        )

    @staticmethod
    def delete_by_job(conn: sqlite3.Connection, job_id: str) -> sqlite3.Cursor:
        return conn.execute(
            "DELETE FROM batch_job_results WHERE job_id=?",
            (job_id,),
        )

    @classmethod
    def replace_all_results(
            cls, conn: sqlite3.Connection, job_id: str,
            rows: Iterable[Tuple[int, str, float]]) -> None:
        """Replace the complete result set on the caller's transaction."""
        cls.delete_by_job(conn, job_id)
        for result_index, result_json, recorded_at in rows:
            cls.insert_result(
                conn, job_id, result_index, result_json, recorded_at)
