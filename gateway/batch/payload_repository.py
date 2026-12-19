"""SQL access for staged batch request payloads.

The caller owns the SQLite connection and its transaction. This repository
does not open connections or establish transaction boundaries.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Sequence


class BatchPayloadRepository:
    """Stateless access to rows in ``batch_job_payloads``."""

    @staticmethod
    def read_fingerprint_body(conn: sqlite3.Connection, job_id: str) -> Any:
        """Return the stored JSON body used to compare replay fingerprints."""
        return conn.execute(
            "SELECT payload_json FROM batch_job_payloads WHERE job_id=?",
            (job_id,),
        ).fetchone()

    @staticmethod
    def read_staging_job(conn: sqlite3.Connection, job_id: str) -> Any:
        """Read the persisted owner, state, and request manifest for staging."""
        return conn.execute(
            "SELECT client, state, requests_json FROM batch_jobs WHERE job_id=?",
            (job_id,),
        ).fetchone()

    @staticmethod
    def insert_staged_payload(
        conn: sqlite3.Connection,
        job_id: str,
        client: str,
        payload_json: str,
        size_bytes: int,
        created_at: float,
        expires_at: float,
        *,
        replace: bool = False,
    ) -> sqlite3.Cursor:
        """Insert a staged payload, optionally replacing an existing row."""
        statement = (
            "INSERT OR REPLACE INTO batch_job_payloads "
            if replace
            else "INSERT INTO batch_job_payloads "
        )
        return conn.execute(
            statement
            + "(job_id, client, payload_json, size_bytes, created_at, expires_at) "
            + "VALUES (?,?,?,?,?,?)",
            (job_id, client, payload_json, size_bytes, created_at, expires_at),
        )

    @staticmethod
    def read_owner_row(conn: sqlite3.Connection, job_id: str) -> Any:
        """Return both job/payload owners and payload data in one snapshot."""
        return conn.execute(
            "SELECT j.client AS job_client, p.client AS payload_client, "
            "p.payload_json AS payload_json, p.expires_at AS expires_at "
            "FROM batch_jobs j JOIN batch_job_payloads p "
            "ON p.job_id=j.job_id WHERE j.job_id=?",
            (job_id,),
        ).fetchone()

    @staticmethod
    def read_executor_row(conn: sqlite3.Connection, job_id: str) -> Any:
        """Return job state and payload/expiry from one consistent SQL row."""
        return conn.execute(
            "SELECT j.state AS state, p.payload_json AS payload_json, "
            "p.expires_at AS expires_at "
            "FROM batch_jobs j JOIN batch_job_payloads p "
            "ON p.job_id=j.job_id WHERE j.job_id=?",
            (job_id,),
        ).fetchone()

    @staticmethod
    def exists(conn: sqlite3.Connection, job_id: str) -> bool:
        return conn.execute(
            "SELECT 1 FROM batch_job_payloads WHERE job_id=?",
            (job_id,),
        ).fetchone() is not None

    @staticmethod
    def delete_by_job(conn: sqlite3.Connection, job_id: str) -> sqlite3.Cursor:
        return conn.execute(
            "DELETE FROM batch_job_payloads WHERE job_id=?",
            (job_id,),
        )

    @staticmethod
    def delete_expired(conn: sqlite3.Connection, now: float) -> int:
        """Delete rows whose expiry is strictly earlier than ``now``."""
        cursor = conn.execute(
            "DELETE FROM batch_job_payloads WHERE expires_at<?",
            (now,),
        )
        return cursor.rowcount

    delete_expired_rows = delete_expired

    @staticmethod
    def count_cleanup_required(
        conn: sqlite3.Connection, terminal_states: Sequence[str]
    ) -> int:
        row = conn.execute(
            "SELECT COUNT(*) AS n FROM batch_job_payloads p "
            "JOIN batch_jobs j ON j.job_id = p.job_id "
            "WHERE j.state IN (?,?,?)",
            tuple(terminal_states),
        ).fetchone()
        return int(row["n"]) if row else 0

    @staticmethod
    def read_size(conn: sqlite3.Connection, job_id: str) -> Any:
        return conn.execute(
            "SELECT size_bytes FROM batch_job_payloads WHERE job_id=?",
            (job_id,),
        ).fetchone()

    @staticmethod
    def delete_terminal_before(
        conn: sqlite3.Connection,
        terminal_states: Sequence[str],
        cutoff: float,
    ) -> sqlite3.Cursor:
        return conn.execute(
            "DELETE FROM batch_job_payloads WHERE job_id IN "
            "(SELECT job_id FROM batch_jobs WHERE state IN (?,?,?) AND updated_at<?)",
            (*terminal_states, cutoff),
        )
