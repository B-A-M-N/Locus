"""Durable SQLite job store for asynchronous batch inference.

Follows the same durable-store idiom as ``gateway/dashboard_index.py``: a
WAL-mode SQLite database at ``0o600`` under a ``0o700`` parent directory,
indexed by stable primary keys, upgraded in place via a schema-version meta
row, and accessed through a short-lived connection that the owning service
serializes with a write lock.

This store is the SINGLE authority for job lifecycle and idempotency. An
interrupted submission that has already reached the store survives a restart
without loss; a duplicate submission with the same ``(client,
idempotency_key)`` is recognized here and never re-inserted, so the caller
never creates a second upstream batch or double-counts spend.

Prompt and response CONTENTS never enter this store: each request is stored
as a bounded descriptor (index, model, and a payload fingerprint), and each
result stores only typed outcomes, bounded timings, counts, and approved
provider identifiers with explicit usage provenance.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from gateway.environment import gateway_env
from gateway.batch.job import (
    BatchJobRecord, BatchJobState, BatchRequestResult, JobUsageSummary,
)

SCHEMA_VERSION = 2
MAX_LIST_LIMIT = 1000


def default_job_store_path(home: Optional[str] = None) -> str:
    home = os.path.expanduser("~") if home is None else home
    explicit = (gateway_env("BATCH_JOB_STORE_PATH", "") or "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    state = os.environ.get("XDG_STATE_HOME") or os.path.join(home, ".local", "state")
    return os.path.join(state, "locus", "batch-jobs.sqlite3")


_CREATE_JOBS = """CREATE TABLE IF NOT EXISTS batch_jobs (
 job_id TEXT PRIMARY KEY,
 client TEXT NOT NULL,
 environment TEXT NOT NULL,
 provider TEXT NOT NULL,
 account TEXT NOT NULL,
 mode TEXT NOT NULL,
 state TEXT NOT NULL,
 idempotency_key TEXT NOT NULL,
 upstream_batch_id TEXT NOT NULL DEFAULT '',
 cancel_requested INTEGER NOT NULL DEFAULT 0,
 request_count INTEGER NOT NULL,
 requests_json TEXT NOT NULL,
 usage_json TEXT NOT NULL,
 created_at REAL NOT NULL,
 updated_at REAL NOT NULL
)"""

_CREATE_RESULTS = """CREATE TABLE IF NOT EXISTS batch_job_results (
 job_id TEXT NOT NULL,
 result_index INTEGER NOT NULL,
 result_json TEXT NOT NULL,
 recorded_at REAL NOT NULL,
 PRIMARY KEY (job_id, result_index),
 FOREIGN KEY (job_id) REFERENCES batch_jobs(job_id) ON DELETE CASCADE
)"""


class BatchJobStore:
    """Persistent store for batch job records and per-request results.

    Thread-safe: all mutations take ``self._write_lock``; reads open their
    own short-lived connection. The default constructor never touches an
    external store unless a path is supplied or ``BATCH_JOB_STORE_PATH`` is
    set, so unit tests always pass an explicit temp path.
    """

    def __init__(self, database_path: Optional[str] = None) -> None:
        self.database_path = os.path.abspath(database_path or default_job_store_path())
        self._write_lock = threading.Lock()
        self._schema_ready = False

    # -- connection ---------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        parent = os.path.dirname(self.database_path)
        if parent:
            os.makedirs(parent, mode=0o700, exist_ok=True)
            try:
                os.chmod(parent, 0o700)
            except OSError:
                pass
        conn = sqlite3.connect(self.database_path, timeout=3.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=2000")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        if not self._schema_ready:
            conn.executescript(
                _CREATE_JOBS + ";" + _CREATE_RESULTS + ";"
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_batch_jobs_idempotency "
                "ON batch_jobs(client, idempotency_key) WHERE idempotency_key <> '';"
                "CREATE INDEX IF NOT EXISTS idx_batch_jobs_client "
                "ON batch_jobs(client, created_at DESC);"
                "CREATE INDEX IF NOT EXISTS idx_batch_jobs_upstream "
                "ON batch_jobs(upstream_batch_id, provider);"
                "CREATE TABLE IF NOT EXISTS batch_meta "
                "(key TEXT PRIMARY KEY, value TEXT NOT NULL);"
            )
            conn.execute(
                "INSERT OR REPLACE INTO batch_meta(key, value) VALUES('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            conn.commit()
            self._schema_ready = True
        self._migrate(conn)
        try:
            os.chmod(self.database_path, 0o600)
        except OSError:
            pass
        return conn

    def _migrate(self, conn: sqlite3.Connection) -> None:
        """Apply in-place schema upgrades for databases created before v2.

        Increment 2 added :column:`batch_jobs.cancel_requested`. An existing
        schema-1 database (a record created by Increment 1) gains the column
        via ALTER TABLE; the schema-version meta row is bumped so fresh
        connections never re-run the migration. The upgrade is idempotent:
        a v2 database already carries the column and is left untouched.
        """
        cols = {row[1] for row in conn.execute("PRAGMA table_info(batch_jobs)")}
        if "cancel_requested" not in cols:
            conn.execute(
                "ALTER TABLE batch_jobs ADD COLUMN cancel_requested "
                "INTEGER NOT NULL DEFAULT 0")
            conn.commit()

    def _query(self, sql: str, params: Sequence[Any] = ()) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            return [dict(row) for row in conn.execute(sql, tuple(params)).fetchall()]
        finally:
            conn.close()

    @staticmethod
    def _serialize(item: Any) -> str:
        return json.dumps(item, separators=(",", ":"), sort_keys=True)

    @staticmethod
    def _deserialize(value: Optional[str]) -> Any:
        if not value:
            return None
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError, ValueError):
            return None

    def _hydrate(self, row: Dict[str, Any]) -> BatchJobRecord:
        record = BatchJobRecord(
            job_id=str(row["job_id"]),
            client=str(row["client"]),
            environment=str(row["environment"]),
            provider=str(row["provider"]),
            account=str(row["account"]),
            mode=self._mode(row["mode"]),
            state=self._state(row["state"]),
            idempotency_key=str(row["idempotency_key"]),
            upstream_batch_id=str(row["upstream_batch_id"]),
            cancel_requested=bool(row["cancel_requested"]),
            requests=self._deserialize(row["requests_json"]) or [],
            usage=JobUsageSummary.from_dict(self._deserialize(row["usage_json"])),
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
            request_count=int(row["request_count"] or 0),
        )
        results_rows = self._query(
            "SELECT result_json FROM batch_job_results "
            "WHERE job_id=? ORDER BY result_index", (record.job_id,))
        record.results = [
            BatchRequestResult.from_dict(item)
            for item in (self._deserialize(r["result_json"]) for r in results_rows)
            if isinstance(item, dict)]
        return record

    @staticmethod
    def _mode(value: Any) -> Any:
        from gateway.batch.job import BatchExecutionMode
        for mode in BatchExecutionMode:
            if mode.value == value:
                return mode
        return BatchExecutionMode.GATEWAY_MANAGED

    @staticmethod
    def _state(value: Any) -> BatchJobState:
        for state in BatchJobState:
            if state.value == value:
                return state
        return BatchJobState.PENDING

    # -- idempotent submission ---------------------------------------------

    def submit(
        self, job: BatchJobRecord
    ) -> Tuple[BatchJobRecord, bool]:
        """Persist a submission exactly once. Returns ``(record, created)``.

        When ``created`` is True the caller is authorized to take exactly one
        upstream action (create a native batch, or begin gateway-managed
        execution). When False the job already exists under this
        ``(client, idempotency_key)``: the caller MUST NOT touch upstream
        again -- the stored record is authoritative and the existing
        ``upstream_batch_id`` (if any) is the single upstream batch.
        """
        if not job.job_id or not job.client:
            raise ValueError("a batch submission requires a job_id and owning client")
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT job_id FROM batch_jobs WHERE client=? AND idempotency_key=? "
                    "AND idempotency_key <> ''",
                    (job.client, job.idempotency_key)).fetchone()
                if existing is not None and job.idempotency_key:
                    now = time.time()
                    conn.execute(
                        "UPDATE batch_jobs SET updated_at=? WHERE job_id=?",
                        (now, existing["job_id"]))
                    conn.commit()
                    record = self.get_job(str(existing["job_id"]))
                    if record is None:  # pragma: no cover - defensive
                        raise RuntimeError("submission record vanished after idempotency check")
                    return record, False
                conn.execute(
                    "INSERT INTO batch_jobs(job_id, client, environment, provider, account, "
                    "mode, state, idempotency_key, upstream_batch_id, request_count, "
                    "requests_json, usage_json, created_at, updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        job.job_id, job.client, job.environment, job.provider,
                        job.account, job.mode.value, job.state.value,
                        job.idempotency_key, job.upstream_batch_id,
                        job.request_count or len(job.requests),
                        self._serialize(job.requests),
                        self._serialize(job.usage.to_dict()),
                        job.created_at, job.updated_at,
                    ))
                conn.commit()
                record = self.get_job(job.job_id)
                if record is None:  # pragma: no cover - defensive
                    raise RuntimeError("submission insert did not produce a durable record")
                return record, True
            except sqlite3.IntegrityError:
                conn.rollback()
                # A concurrent duplicate raced the unique (client, idempotency_key)
                # index. Re-read the surviving row; it wins, we do not retry.
                found = self._query(
                    "SELECT job_id FROM batch_jobs WHERE client=? AND idempotency_key=? "
                    "AND idempotency_key <> ''",
                    (job.client, job.idempotency_key))
                if found:
                    record = self.get_job(str(found[0]["job_id"]))
                    if record is None:  # pragma: no cover - defensive
                        raise RuntimeError("submission record vanished after integrity error")
                    return record, False
                raise
            finally:
                conn.close()

    # -- reads --------------------------------------------------------------

    def get_job(self, job_id: str) -> Optional[BatchJobRecord]:
        rows = self._query("SELECT * FROM batch_jobs WHERE job_id=?", (job_id,))
        if not rows:
            return None
        return self._hydrate(rows[0])

    def find_by_idempotency(self, client: str, idempotency_key: str) -> Optional[BatchJobRecord]:
        if not idempotency_key:
            return None
        rows = self._query(
            "SELECT * FROM batch_jobs WHERE client=? AND idempotency_key=?",
            (client, idempotency_key))
        if not rows:
            return None
        return self._hydrate(rows[0])

    def list_jobs(self, *, client: Optional[str] = None,
                  environment: Optional[str] = None, provider: Optional[str] = None,
                  limit: int = MAX_LIST_LIMIT,
                  before: Optional[float] = None) -> List[BatchJobRecord]:
        limit = max(1, min(int(limit or 0) or MAX_LIST_LIMIT, MAX_LIST_LIMIT))
        clauses = ["1=1"]
        params: List[Any] = []
        if client:
            clauses.append("client=?")
            params.append(client)
        if environment:
            clauses.append("environment=?")
            params.append(environment)
        if provider:
            clauses.append("provider=?")
            params.append(provider)
        if before is not None:
            clauses.append("created_at<?")
            params.append(float(before))
        params.append(limit)
        rows = self._query(
            "SELECT * FROM batch_jobs WHERE " + " AND ".join(clauses) +
            " ORDER BY created_at DESC LIMIT ?", params)
        return [self._hydrate(row) for row in rows]

    # -- mutations -----------------------------------------------------------

    def update_state(self, job_id: str, state: BatchJobState,
                     upstream_batch_id: Optional[str] = None) -> Optional[BatchJobRecord]:
        new_upstream = None
        with self._write_lock:
            conn = self._connect()
            try:
                now = time.time()
                conn.execute("BEGIN IMMEDIATE")
                if upstream_batch_id is not None:
                    new_upstream = upstream_batch_id
                    conn.execute(
                        "UPDATE batch_jobs SET state=?, upstream_batch_id=?, updated_at=? "
                        "WHERE job_id=?", (state.value, upstream_batch_id, now, job_id))
                else:
                    conn.execute(
                        "UPDATE batch_jobs SET state=?, updated_at=? WHERE job_id=?",
                        (state.value, now, job_id))
                conn.commit()
            finally:
                conn.close()
        return self.get_job(job_id)

    def set_cancel_requested(self, job_id: str, flag: bool = True) -> Optional[BatchJobRecord]:
        """Set the durable cancellation-requested flag for an in-flight job.

        Used only for RUNNING/UNCERTAIN jobs; the flag does NOT change the
        job's reported state, because an upstream batch may have produced
        visible output and must be reconciled, never silently dropped. The
        owning executor converts the job to CANCELLED only when it can prove
        nothing visible was delivered.
        """
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE batch_jobs SET cancel_requested=?, updated_at=? "
                    "WHERE job_id=?", (1 if flag else 0, time.time(), job_id))
                conn.commit()
            finally:
                conn.close()
        return self.get_job(job_id)

    def cancel_pending(self, job_id: str) -> Optional[BatchJobRecord]:
        """Cancel a job that has NOT yet run and never will (no visible output).

        Only PENDING and QUEUED jobs are cancelled here; a job that left the
        queue is handled through :meth:`set_cancel_requested` so upstream
        work is reconciled instead of being silently abandoned.
        """
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT state FROM batch_jobs WHERE job_id=?", (job_id,)).fetchone()
                if row is None:
                    conn.commit()
                    return None
                if row["state"] not in (BatchJobState.PENDING.value,
                                        BatchJobState.QUEUED.value):
                    conn.commit()
                    return self.get_job(job_id)
                conn.execute(
                    "UPDATE batch_jobs SET state=?, cancel_requested=0, "
                    "updated_at=? WHERE job_id=?",
                    (BatchJobState.CANCELLED.value, time.time(), job_id))
                conn.commit()
            finally:
                conn.close()
        return self.get_job(job_id)

    def count_jobs_in_states(self, states: Sequence[BatchJobState]) -> int:
        """Number of jobs currently in any of ``states`` (for capacity gates)."""
        if not states:
            return 0
        placeholders = ",".join("?" for _ in states)
        rows = self._query(
            "SELECT COUNT(*) AS n FROM batch_jobs WHERE state IN (%s)"
            % placeholders,
            tuple(state.value for state in states))
        return int(rows[0]["n"])

    def record_result(self, job_id: str, result: BatchRequestResult) -> None:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "INSERT OR REPLACE INTO batch_job_results"
                    "(job_id, result_index, result_json, recorded_at) VALUES (?,?,?,?)",
                    (job_id, result.index, self._serialize(result.to_dict()), time.time()))
                conn.commit()
            finally:
                conn.close()

    def replace_results(self, job_id: str, results: Sequence[BatchRequestResult]) -> None:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("DELETE FROM batch_job_results WHERE job_id=?", (job_id,))
                for result in results:
                    conn.execute(
                        "INSERT OR REPLACE INTO batch_job_results"
                        "(job_id, result_index, result_json, recorded_at) VALUES (?,?,?,?)",
                        (job_id, result.index, self._serialize(result.to_dict()), time.time()))
                conn.commit()
            finally:
                conn.close()

    def set_usage(self, job_id: str, usage: JobUsageSummary) -> None:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE batch_jobs SET usage_json=?, updated_at=? WHERE job_id=?",
                    (self._serialize(usage.to_dict()), time.time(), job_id))
                conn.commit()
            finally:
                conn.close()

    def count_jobs(self) -> int:
        rows = self._query("SELECT COUNT(*) AS n FROM batch_jobs")
        return int(rows[0]["n"])

    def prune_terminal(self, older_than: float) -> int:
        """Delete terminal jobs not updated since ``older_than``.

        Retention is a local operator guarantee: a completed/cancelled/failed
        job that has passed its retention window is removed (results cascade
        via the foreign key). Non-terminal jobs are never touched.
        """
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                cursor = conn.execute(
                    "DELETE FROM batch_jobs WHERE state IN (?,?,?) AND updated_at<?",
                    (BatchJobState.COMPLETED.value,
                     BatchJobState.FAILED.value,
                     BatchJobState.CANCELLED.value, float(older_than)))
                removed = cursor.rowcount
                conn.commit()
            finally:
                conn.close()
        return max(0, removed)

    def close(self) -> None:  # compatibility no-op for tests using a fixed path
        return None


__all__ = ["BatchJobStore", "SCHEMA_VERSION", "default_job_store_path"]