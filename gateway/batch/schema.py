"""Schema creation and in-place migrations for the durable batch store."""

from __future__ import annotations

import sqlite3


SCHEMA_VERSION = 5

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
 submit_attempts INTEGER NOT NULL DEFAULT 0,
 cancel_requested INTEGER NOT NULL DEFAULT 0,
 request_count INTEGER NOT NULL,
 requests_json TEXT NOT NULL,
 usage_json TEXT NOT NULL,
 created_at REAL NOT NULL,
 updated_at REAL NOT NULL,
 capacity_model TEXT NOT NULL DEFAULT '',
 capacity_models_json TEXT NOT NULL DEFAULT '[]',
 capacity_target_id TEXT NOT NULL DEFAULT '',
 capacity_endpoint TEXT NOT NULL DEFAULT '',
 capacity_credential_scope TEXT NOT NULL DEFAULT '',
 capacity_runtime_generation INTEGER NOT NULL DEFAULT 0
)"""

_CREATE_RESULTS = """CREATE TABLE IF NOT EXISTS batch_job_results (
 job_id TEXT NOT NULL,
 result_index INTEGER NOT NULL,
 result_json TEXT NOT NULL,
 recorded_at REAL NOT NULL,
 PRIMARY KEY (job_id, result_index),
 FOREIGN KEY (job_id) REFERENCES batch_jobs(job_id) ON DELETE CASCADE
)"""

_CREATE_PAYLOADS = """CREATE TABLE IF NOT EXISTS batch_job_payloads (
 job_id TEXT PRIMARY KEY,
 client TEXT NOT NULL,
 payload_json TEXT NOT NULL,
 size_bytes INTEGER NOT NULL,
 created_at REAL NOT NULL,
 expires_at REAL NOT NULL,
 FOREIGN KEY (job_id) REFERENCES batch_jobs(job_id) ON DELETE CASCADE
)"""

_CREATE_ARTIFACTS = """CREATE TABLE IF NOT EXISTS batch_job_results_artifact (
 job_id TEXT PRIMARY KEY,
 client TEXT NOT NULL,
 artifact_json TEXT NOT NULL,
 size_bytes INTEGER NOT NULL,
 created_at REAL NOT NULL,
 expires_at REAL NOT NULL,
 FOREIGN KEY (job_id) REFERENCES batch_jobs(job_id) ON DELETE CASCADE
)"""

_CREATE_BUDGET_RESERVATIONS = """CREATE TABLE IF NOT EXISTS batch_budget_reservations (
 job_id TEXT PRIMARY KEY,
 reservation_id TEXT NOT NULL,
 client TEXT NOT NULL,
 provider TEXT NOT NULL,
 account TEXT NOT NULL,
 model TEXT NOT NULL,
 estimate_micros INTEGER NOT NULL,
 amount_usd TEXT NOT NULL,
 status TEXT NOT NULL,
 outcome TEXT NOT NULL DEFAULT '',
 created_at REAL NOT NULL,
 updated_at REAL NOT NULL,
 FOREIGN KEY (job_id) REFERENCES batch_jobs(job_id) ON DELETE CASCADE
)"""


class BatchSchema:
    """Own DDL, version metadata, and forward-only SQLite migrations."""

    def __init__(self) -> None:
        self._ready = False

    def ensure(self, conn: sqlite3.Connection) -> None:
        if not self._ready:
            conn.executescript(
                _CREATE_JOBS + ";" + _CREATE_RESULTS + ";" + _CREATE_PAYLOADS
                + ";" + _CREATE_ARTIFACTS + ";" + _CREATE_BUDGET_RESERVATIONS + ";"
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_batch_jobs_idempotency "
                "ON batch_jobs(client, idempotency_key) WHERE idempotency_key <> '';"
                "CREATE INDEX IF NOT EXISTS idx_batch_jobs_client "
                "ON batch_jobs(client, created_at DESC);"
                "CREATE INDEX IF NOT EXISTS idx_batch_jobs_upstream "
                "ON batch_jobs(upstream_batch_id, provider);"
                "CREATE INDEX IF NOT EXISTS idx_batch_budget_reservations_status "
                "ON batch_budget_reservations(status);"
                "CREATE TABLE IF NOT EXISTS batch_meta "
                "(key TEXT PRIMARY KEY, value TEXT NOT NULL);"
            )
            conn.execute(
                "INSERT OR REPLACE INTO batch_meta(key, value) "
                "VALUES('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            conn.commit()
            self._ready = True
        self._migrate(conn)

    @staticmethod
    def _migrate(conn: sqlite3.Connection) -> None:
        """Bring pre-v2 and pre-v3 job tables forward in place."""
        cols = {row[1] for row in conn.execute("PRAGMA table_info(batch_jobs)")}
        if "cancel_requested" not in cols:
            conn.execute(
                "ALTER TABLE batch_jobs ADD COLUMN cancel_requested "
                "INTEGER NOT NULL DEFAULT 0")
            conn.commit()
        if "submit_attempts" not in cols:
            conn.execute(
                "ALTER TABLE batch_jobs ADD COLUMN submit_attempts "
                "INTEGER NOT NULL DEFAULT 0")
            conn.commit()
        for col, ddl in (
            ("capacity_model",
             "ALTER TABLE batch_jobs ADD COLUMN capacity_model "
             "TEXT NOT NULL DEFAULT ''"),
            ("capacity_models_json",
             "ALTER TABLE batch_jobs ADD COLUMN capacity_models_json "
             "TEXT NOT NULL DEFAULT '[]'"),
            ("capacity_target_id",
             "ALTER TABLE batch_jobs ADD COLUMN capacity_target_id "
             "TEXT NOT NULL DEFAULT ''"),
            ("capacity_endpoint",
             "ALTER TABLE batch_jobs ADD COLUMN capacity_endpoint "
             "TEXT NOT NULL DEFAULT ''"),
            ("capacity_credential_scope",
             "ALTER TABLE batch_jobs ADD COLUMN capacity_credential_scope "
             "TEXT NOT NULL DEFAULT ''"),
            ("capacity_runtime_generation",
             "ALTER TABLE batch_jobs ADD COLUMN capacity_runtime_generation "
             "INTEGER NOT NULL DEFAULT 0"),
        ):
            if col not in cols:
                conn.execute(ddl)
                conn.commit()
