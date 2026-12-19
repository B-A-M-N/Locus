"""Bounded, incremental SQLite index for sanitized gateway request records.

This index belongs to the local dashboard process. It is deliberately kept
off the inference request path and stores only a small allowlisted projection
of the existing sanitized JSONL log.
"""
from __future__ import annotations

import glob
import json
import os
import sqlite3
import stat
import threading
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from gateway.environment import gateway_env
from gateway.runtime.entrypoint_policies import default_request_log_path
from gateway.state_paths import locus_state_paths
from gateway.dashboard_record_projection import (
    _number,
    _outcome_category,
    safe_request_record,
)

SCHEMA_VERSION = 1
# Version of the record-shape understanding used to classify telemetry
# lines. Bump it whenever the classifier changes what it accepts, so an
# existing index re-reads the source under the new rules and its
# malformed/event counters describe the current classifier instead of a
# retired one.
RECORD_CLASSIFIER_VERSION = 2
MAX_RECORD_BYTES = 2 * 1024 * 1024
DEFAULT_BATCH_RECORDS = 256
DEFAULT_BATCH_BYTES = 8 * 1024 * 1024
MAX_INGESTION_ISSUES = 500

# Operational telemetry events are finalized operational facts, not finalized
# logical requests. They must never pass through safe_request_record().
_OPERATIONAL_EVENT_TYPES = frozenset({"admission_queued", "retry_admission_queued"})

# Compat: the record schema the index was built against. When the writer
# starts emitting a record shape the projection does not understand, the
# index must recognize that shape as an operational event rather than
# counting it as a malformed request. Older gateway builds wrote
# admission_queued events without the ``event_type`` key this release
# added, so those legacy lines were counted as invalid_schema and the
# malformed counter grew without bound even though nothing was corrupt.
#
# Every event shape this index has ever seen carries a stable identifier
# and a timestamp, but no completed-request outcome. A record with those
# markers and no request outcome is an operational event under either
# schema, so it is classified by shape instead of by a key that only
# newer writers set.
_EVENT_ONLY_KEYS = frozenset({"event_type", "queue_depth", "queue_wait_budget_seconds"})


def is_operational_event(record: Dict[str, Any]) -> bool:
    """Return True when a parsed telemetry record is an operational event.

    A record is an operational event when it declares ``event_type`` or
    when it carries the legacy admission-queue shape: a stable request
    identifier, a timestamp, and queue bookkeeping, but no completed
    request outcome. Request records always carry an outcome, so the
    two shapes stay disjoint.
    """
    if not isinstance(record, dict):
        return False
    if record.get("event_type") in _OPERATIONAL_EVENT_TYPES:
        return True
    if record.get("event_type"):
        # An event type this release does not know by name is still an
        # event: it is not a finalized request.
        return True
    if record.get("final_gateway_outcome"):
        return False
    has_identifier = bool(
        record.get("logical_request_id") or record.get("request_id"))
    has_timestamp = bool(
        record.get("timestamp") or record.get("timestamp_started") or
        record.get("timestamp_completed"))
    has_event_markers = bool(
        _EVENT_ONLY_KEYS.intersection(record))
    return has_identifier and has_timestamp and has_event_markers

_REQUEST_COLUMNS = (
    "logical_id", "request_id", "started", "completed", "environment",
    "provider", "account", "route", "model", "resolved_model",
    "credential_ref", "outcome", "outcome_category", "client_key_id",
    "failure_category", "gateway_error_code",
    "provider_error_code", "http_status", "upstream_status",
    "downstream_status", "duration_ms", "admission_wait_ms",
    "entered_queue", "queue_wait_ms", "admission_denied",
    "queue_rejection_reason",
    "upstream_service_ms", "downstream_outcome", "attempt_count",
    "retry_count", "retry_decision", "stream_requested", "body_finished",
    "terminal_event_present", "cache_read_tokens", "cache_write_tokens",
    "raw_cache_read_tokens", "raw_cache_write_tokens",
    "cache_read_provenance", "cache_write_provenance",
    "cache_observation_state", "cache_eligible_input_tokens",
    "cache_eligible_input_provenance", "cache_accounting_basis",
    "cache_anomaly", "payload",
)

_ATTEMPT_COLUMNS = (
    "attempt_id", "logical_id", "attempt_number", "environment", "provider",
    "account", "route", "model", "credential_ref", "upstream_status",
    "downstream_status", "failure_category", "gateway_error_code",
    "upstream_service_ms", "header_latency_ms", "first_event_latency_ms",
    "downstream_bytes", "upstream_bytes", "body_finished",
    "terminal_event_present", "retry_decision", "cache_read_tokens",
    "cache_write_tokens", "raw_cache_read_tokens", "raw_cache_write_tokens",
    "cache_read_provenance",
    "cache_write_provenance", "cache_observation_state",
    "cache_eligible_input_tokens", "cache_eligible_input_provenance",
    "cache_accounting_basis", "cache_anomaly", "payload",
)

_CREATE_REQUESTS = """CREATE TABLE IF NOT EXISTS requests (
 logical_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, started REAL,
 completed REAL NOT NULL, environment TEXT NOT NULL, provider TEXT NOT NULL,
 account TEXT NOT NULL, route TEXT NOT NULL, model TEXT NOT NULL,
 resolved_model TEXT NOT NULL, credential_ref TEXT NOT NULL,
 outcome TEXT NOT NULL, outcome_category TEXT NOT NULL DEFAULT 'unknown',
 client_key_id TEXT NOT NULL DEFAULT '',
 failure_category TEXT NOT NULL,
 gateway_error_code TEXT NOT NULL, provider_error_code TEXT NOT NULL,
 http_status INTEGER, upstream_status INTEGER, downstream_status INTEGER,
 duration_ms REAL, admission_wait_ms REAL, upstream_service_ms REAL,
 entered_queue INTEGER, queue_wait_ms REAL, admission_denied INTEGER,
 queue_rejection_reason TEXT NOT NULL DEFAULT '',
 downstream_outcome TEXT NOT NULL, attempt_count INTEGER NOT NULL,
 retry_count INTEGER NOT NULL, retry_decision TEXT NOT NULL,
 stream_requested INTEGER NOT NULL, body_finished INTEGER,
 terminal_event_present INTEGER, cache_read_tokens INTEGER,
 cache_write_tokens INTEGER, raw_cache_read_tokens INTEGER,
 raw_cache_write_tokens INTEGER, cache_read_provenance TEXT NOT NULL,
 cache_write_provenance TEXT NOT NULL, cache_observation_state TEXT NOT NULL,
 cache_eligible_input_tokens INTEGER,
 cache_eligible_input_provenance TEXT NOT NULL,
 cache_accounting_basis TEXT NOT NULL, cache_anomaly TEXT NOT NULL,
 payload TEXT NOT NULL
)"""

_CREATE_ATTEMPTS = """CREATE TABLE IF NOT EXISTS attempts (
 attempt_id TEXT PRIMARY KEY, logical_id TEXT NOT NULL, attempt_number INTEGER NOT NULL,
 environment TEXT NOT NULL, provider TEXT NOT NULL, account TEXT NOT NULL,
 route TEXT NOT NULL, model TEXT NOT NULL, credential_ref TEXT NOT NULL,
 upstream_status INTEGER, downstream_status INTEGER,
 failure_category TEXT NOT NULL, gateway_error_code TEXT NOT NULL,
 upstream_service_ms REAL, header_latency_ms REAL, first_event_latency_ms REAL,
 downstream_bytes INTEGER, upstream_bytes INTEGER, body_finished INTEGER,
 terminal_event_present INTEGER, retry_decision TEXT NOT NULL,
 cache_read_tokens INTEGER, cache_write_tokens INTEGER,
 raw_cache_read_tokens INTEGER, raw_cache_write_tokens INTEGER,
 cache_read_provenance TEXT NOT NULL, cache_write_provenance TEXT NOT NULL,
 cache_observation_state TEXT NOT NULL, cache_eligible_input_tokens INTEGER,
 cache_eligible_input_provenance TEXT NOT NULL,
 cache_accounting_basis TEXT NOT NULL, cache_anomaly TEXT NOT NULL,
 payload TEXT NOT NULL,
 FOREIGN KEY(logical_id) REFERENCES requests(logical_id) ON DELETE CASCADE
)"""


def default_index_path(home: Optional[str] = None) -> str:
    explicit = (gateway_env("DASHBOARD_INDEX_PATH", "") or "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    return str(locus_state_paths(
        home=home, use_xdg_state=True).state_dir / "dashboard-telemetry.sqlite3")


def default_log_path(home: Optional[str] = None,
                     repo_root: Optional[str] = None) -> str:
    explicit = (gateway_env("LOG_FILE", "") or "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    return default_request_log_path(home=home, repo_root=repo_root)


class SQLiteTelemetryIndex:
    """Persistent incremental index with bounded JSONL ingestion batches."""

    def __init__(self, log_path: Optional[str] = None,
                 database_path: Optional[str] = None, *,
                 max_records: int = DEFAULT_BATCH_RECORDS,
                 max_bytes: int = DEFAULT_BATCH_BYTES) -> None:
        self.log_path = os.path.abspath(log_path or default_log_path())
        self.database_path = os.path.abspath(database_path or default_index_path())
        self.max_records = max(1, int(max_records))
        self.max_bytes = max(MAX_RECORD_BYTES, int(max_bytes))
        self.max_line_bytes = MAX_RECORD_BYTES
        self._write_lock = threading.Lock()
        self._schema_ready = False
        self._last_poll: Dict[str, Any] = {}
        self.gateway_source_match: Optional[bool] = None

    def _connect(self) -> sqlite3.Connection:
        parent = os.path.dirname(self.database_path)
        os.makedirs(parent, mode=0o700, exist_ok=True)
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
        conn = sqlite3.connect(self.database_path, timeout=2.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=2000")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        if not self._schema_ready:
            conn.executescript(
                _CREATE_REQUESTS + ";" + _CREATE_ATTEMPTS + ";"
                "CREATE INDEX IF NOT EXISTS idx_requests_completed ON requests(completed DESC, logical_id DESC);"
                "CREATE INDEX IF NOT EXISTS idx_requests_identity ON requests(environment, provider, account, model, completed DESC);"
                "CREATE INDEX IF NOT EXISTS idx_requests_outcome ON requests(outcome, completed DESC);"
                "CREATE INDEX IF NOT EXISTS idx_attempts_logical ON attempts(logical_id, attempt_number);"
                "CREATE TABLE IF NOT EXISTS index_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);"
                "CREATE TABLE IF NOT EXISTS source_files (device INTEGER NOT NULL, inode INTEGER NOT NULL, path TEXT NOT NULL, offset INTEGER NOT NULL DEFAULT 0, last_size INTEGER NOT NULL DEFAULT 0, last_ingested REAL, malformed INTEGER NOT NULL DEFAULT 0, dropped INTEGER NOT NULL DEFAULT 0, invalid_json INTEGER NOT NULL DEFAULT 0, invalid_schema INTEGER NOT NULL DEFAULT 0, oversized INTEGER NOT NULL DEFAULT 0, events INTEGER NOT NULL DEFAULT 0, last_seen REAL NOT NULL DEFAULT 0, missing INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(device,inode));"
                "CREATE TABLE IF NOT EXISTS ingestion_issues (issue_id INTEGER PRIMARY KEY, device INTEGER NOT NULL, inode INTEGER NOT NULL, byte_offset INTEGER NOT NULL, reason TEXT NOT NULL, observed_at REAL NOT NULL, record_timestamp REAL);"
                "CREATE INDEX IF NOT EXISTS idx_ingestion_issues_observed ON ingestion_issues(observed_at DESC,issue_id DESC);"
            )
            # Existing per-user telemetry databases are upgraded in place.
            # SQLite cannot add multiple columns to an existing table in the
            # CREATE statement above, so ensure the queue evidence columns
            # before the request projection is used.
            request_columns = {
                row["name"] for row in conn.execute(
                    "PRAGMA table_info(requests)").fetchall()
            }
            source_columns = {row["name"] for row in conn.execute(
                "PRAGMA table_info(source_files)").fetchall()}
            for name in ("invalid_json", "invalid_schema", "oversized", "events"):
                if name not in source_columns:
                    conn.execute(
                        f"ALTER TABLE source_files ADD COLUMN {name} INTEGER NOT NULL DEFAULT 0")
            migrate_outcomes = "outcome_category" not in request_columns
            migrate_client_key_ids = "client_key_id" not in request_columns
            for name, declaration in (
                ("outcome_category", "TEXT NOT NULL DEFAULT 'unknown'"),
                ("client_key_id", "TEXT NOT NULL DEFAULT ''"),
                ("entered_queue", "INTEGER"),
                ("queue_wait_ms", "REAL"),
                ("admission_denied", "INTEGER"),
                ("queue_rejection_reason", "TEXT NOT NULL DEFAULT ''"),
            ):
                if name not in request_columns:
                    conn.execute(
                        f"ALTER TABLE requests ADD COLUMN {name} {declaration}")
            if migrate_client_key_ids:
                cursor = conn.execute("SELECT logical_id,payload FROM requests")
                while True:
                    batch = cursor.fetchmany(512)
                    if not batch:
                        break
                    values = []
                    for row in batch:
                        try:
                            payload = json.loads(row["payload"])
                        except (TypeError, ValueError):
                            payload = {}
                        key_id = (payload.get("client_key_id", "")
                                  if isinstance(payload, dict) else "")
                        if not isinstance(key_id, str):
                            key_id = ""
                        values.append((key_id, row["logical_id"]))
                    conn.executemany(
                        "UPDATE requests SET client_key_id=? WHERE logical_id=?",
                        values)
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_requests_client_key_success "
                "ON requests(client_key_id, outcome_category, completed DESC)")
            if migrate_outcomes:
                cursor = conn.execute(
                    "SELECT logical_id,payload FROM requests")
                while True:
                    batch = cursor.fetchmany(512)
                    if not batch:
                        break
                    conn.executemany(
                        "UPDATE requests SET outcome_category=? WHERE logical_id=?",
                        [(_outcome_category(json.loads(row["payload"])),
                          row["logical_id"]) for row in batch],
                    )
            conn.execute("INSERT OR REPLACE INTO index_meta(key,value) VALUES('schema_version',?)", (str(SCHEMA_VERSION),))
            coverage_row = conn.execute(
                "SELECT value FROM index_meta WHERE key='history_coverage_invalid'"
            ).fetchone()
            if coverage_row is None:
                prior_history = conn.execute(
                    "SELECT EXISTS(SELECT 1 FROM requests LIMIT 1) "
                    "OR EXISTS(SELECT 1 FROM source_files LIMIT 1)"
                ).fetchone()[0]
                # A pre-marker index may already have observed an undetected
                # copytruncate, so its historical completeness is unknown.
                # A genuinely new index starts with a known empty history.
                conn.execute(
                    "INSERT OR IGNORE INTO index_meta(key,value) "
                    "VALUES('history_coverage_invalid',?)",
                    ("1" if prior_history else "0",))
            # Compat: when the record classifier changes, the per-source
            # counters describe how the retired classifier read those
            # bytes. Reset the ingestion cursors and the counters so the
            # next pass re-reads each source under the current rules and
            # the reported malformed/event counts match this classifier.
            # The request and attempt projections are keyed by primary
            # key and re-inserted with INSERT OR IGNORE, so re-reading a
            # source updates counters without duplicating or deleting
            # any historical request row.
            classifier_row = conn.execute(
                "SELECT value FROM index_meta WHERE key='record_classifier_version'"
            ).fetchone()
            stored_classifier = (classifier_row["value"] if classifier_row else None)
            if stored_classifier != str(RECORD_CLASSIFIER_VERSION):
                conn.execute(
                    "UPDATE source_files SET offset=0, last_size=0, "
                    "malformed=0, dropped=0, invalid_json=0, invalid_schema=0, "
                    "oversized=0, events=0, missing=0, last_ingested=NULL")
                conn.execute("DELETE FROM ingestion_issues")
                conn.execute(
                    "INSERT OR REPLACE INTO index_meta(key,value) "
                    "VALUES('record_classifier_version',?)",
                    (str(RECORD_CLASSIFIER_VERSION),))
            conn.commit()
            self._schema_ready = True
        try:
            os.chmod(self.database_path, 0o600)
        except OSError:
            pass
        return conn

    @staticmethod
    def _candidate_logs(path: str) -> Tuple[List[str], bool]:
        candidates: List[str] = []
        compressed = False
        for candidate in glob.glob(path + ".*"):
            if candidate.endswith((".gz", ".zst", ".xz")):
                compressed = True
                continue
            try:
                if stat.S_ISREG(os.stat(candidate).st_mode):
                    candidates.append(candidate)
            except OSError:
                continue
        try:
            if stat.S_ISREG(os.stat(path).st_mode):
                candidates.append(path)
        except OSError:
            pass
        candidates.sort(key=lambda name: (os.stat(name).st_mtime_ns, name))
        return candidates, compressed

    def _insert_record(self, conn: sqlite3.Connection, source: Dict[str, Any]) -> bool:
        request, attempts = safe_request_record(source)
        values = [request.get(name) for name in _REQUEST_COLUMNS]
        placeholders = ",".join("?" for _ in _REQUEST_COLUMNS)
        cursor = conn.execute(
            "INSERT OR IGNORE INTO requests (" + ",".join(_REQUEST_COLUMNS) +
            ") VALUES (" + placeholders + ")", values)
        if cursor.rowcount == 0:
            return False
        for attempt in attempts:
            vals = [attempt.get(name) for name in _ATTEMPT_COLUMNS]
            marks = ",".join("?" for _ in _ATTEMPT_COLUMNS)
            conn.execute(
                "INSERT OR IGNORE INTO attempts (" + ",".join(_ATTEMPT_COLUMNS) +
                ") VALUES (" + marks + ")", vals)
        return True

    @staticmethod
    def _record_ingestion_issue(conn: sqlite3.Connection, device: int,
                                inode: int, byte_offset: int, reason: str,
                                observed_at: float,
                                record_timestamp: Optional[float] = None) -> None:
        conn.execute(
            "INSERT INTO ingestion_issues(device,inode,byte_offset,reason,observed_at,record_timestamp) VALUES(?,?,?,?,?,?)",
            (device, inode, byte_offset, reason, observed_at, record_timestamp),
        )

    def ingest_once(self) -> Dict[str, Any]:
        """Index at most one byte/record-bounded batch; safe to call concurrently."""
        with self._write_lock:
            now = time.time()
            candidates, compressed = self._candidate_logs(self.log_path)
            conn = self._connect()
            records = bytes_read = new_requests = new_attempts = malformed = dropped = new_events = 0
            partial_line = False
            backlog = False
            seen: set = set()
            try:
                conn.execute("BEGIN IMMEDIATE")
                for candidate_number, path in enumerate(candidates):
                    info = os.stat(path)
                    dev, ino = int(info.st_dev), int(info.st_ino)
                    seen.add((dev, ino))
                    row = conn.execute(
                        "SELECT offset,last_size,malformed,dropped FROM source_files WHERE device=? AND inode=?",
                        (dev, ino),
                    ).fetchone()
                    offset = int(row["offset"]) if row else 0
                    old_malformed = int(row["malformed"]) if row else 0
                    old_dropped = int(row["dropped"]) if row else 0
                    if info.st_size < offset:
                        offset = 0  # copytruncate; stable IDs deduplicate replayed lines.
                        # Previously indexed rows remain, but newer records
                        # in the truncated tail may have been lost. Persist
                        # that complete history can no longer be proven.
                        conn.execute(
                            "INSERT OR REPLACE INTO index_meta(key,value) "
                            "VALUES('history_coverage_invalid','1')")
                    local_malformed = local_dropped = local_events = 0
                    local_invalid_json = local_invalid_schema = local_oversized = 0
                    last_ingested = None
                    with open(path, "rb") as stream:
                        stream.seek(offset)
                        while records < self.max_records and bytes_read < self.max_bytes:
                            line_start = stream.tell()
                            line = stream.readline(self.max_line_bytes + 1)
                            if not line:
                                break
                            bytes_read += len(line)
                            if not line.endswith(b"\n"):
                                if len(line) <= self.max_line_bytes:
                                    partial_line = True
                                    stream.seek(line_start)
                                    break
                                # Oversized record: drain only within this batch's
                                # byte budget. If unfinished, leave the checkpoint
                                # before it and report partial history.
                                while bytes_read < self.max_bytes and not line.endswith(b"\n"):
                                    rest = stream.readline(min(65536, self.max_bytes - bytes_read))
                                    if not rest:
                                        break
                                    line = rest
                                    bytes_read += len(rest)
                                if not line.endswith(b"\n"):
                                    partial_line = True
                                    stream.seek(line_start)
                                    break
                                local_dropped += 1
                                dropped += 1
                                local_oversized += 1
                                records += 1
                                self._record_ingestion_issue(
                                    conn, dev, ino, line_start, "oversized_record", now)
                                continue
                            if len(line) > self.max_line_bytes:
                                local_dropped += 1
                                dropped += 1
                                local_oversized += 1
                                records += 1
                                self._record_ingestion_issue(
                                    conn, dev, ino, line_start, "oversized_record", now)
                                continue
                            parsed = None
                            reason = ""
                            try:
                                parsed = json.loads(line)
                                if not isinstance(parsed, dict):
                                    reason = "invalid_schema"
                                else:
                                    if is_operational_event(parsed):
                                        # Operational event, not a finalized request:
                                        # count it without touching the request
                                        # projection or the malformed counters.
                                        local_events += 1
                                        new_events += 1
                                    else:
                                        _completed = _number(
                                            parsed.get("timestamp_completed") or
                                            parsed.get("timestamp_started"))
                                        if self._insert_record(conn, parsed):
                                            new_requests += 1
                                            attempts = parsed.get("physical_attempts")
                                            new_attempts += len(attempts) if isinstance(attempts, list) else 0
                                            last_ingested = _completed
                            except json.JSONDecodeError:
                                reason = "invalid_json"
                            except (ValueError, TypeError, OverflowError):
                                reason = "invalid_schema"
                            if reason:
                                local_malformed += 1
                                malformed += 1
                                if reason == "invalid_json":
                                    local_invalid_json += 1
                                else:
                                    local_invalid_schema += 1
                                timestamp = (_number(
                                    parsed.get("timestamp_completed") or
                                    parsed.get("timestamp_started"))
                                    if isinstance(parsed, dict) else None)
                                self._record_ingestion_issue(
                                    conn, dev, ino, line_start, reason, now, timestamp)
                            records += 1
                        new_offset = stream.tell()
                    current_size = os.stat(path).st_size
                    if new_offset < current_size:
                        backlog = True
                    conn.execute(
                        "INSERT INTO source_files(device,inode,path,offset,last_size,last_ingested,malformed,dropped,invalid_json,invalid_schema,oversized,events,last_seen,missing) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?, ?,0) ON CONFLICT(device,inode) DO UPDATE SET "
                        "path=excluded.path,offset=excluded.offset,last_size=excluded.last_size,"
                        "last_ingested=COALESCE(excluded.last_ingested,source_files.last_ingested),"
                        "malformed=source_files.malformed+excluded.malformed,"
                        "dropped=source_files.dropped+excluded.dropped,"
                        "invalid_json=source_files.invalid_json+excluded.invalid_json,"
                        "invalid_schema=source_files.invalid_schema+excluded.invalid_schema,"
                        "oversized=source_files.oversized+excluded.oversized,"
                        "events=source_files.events+excluded.events,"
                        "last_seen=excluded.last_seen,missing=0",
                        (dev, ino, path, new_offset, current_size, last_ingested,
                         local_malformed, local_dropped, local_invalid_json,
                         local_invalid_schema, local_oversized, local_events, now),
                    )
                    if records >= self.max_records or bytes_read >= self.max_bytes:
                        if candidate_number < len(candidates) - 1:
                            backlog = True
                        break
                conn.execute("UPDATE source_files SET missing=1 WHERE last_seen < ?", (now,))
                conn.execute(
                    "DELETE FROM ingestion_issues WHERE issue_id NOT IN "
                    "(SELECT issue_id FROM ingestion_issues ORDER BY issue_id DESC LIMIT ?)",
                    (MAX_INGESTION_ISSUES,),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
            self._last_poll = {
                "records_read": records, "bytes_read": bytes_read,
                "new_requests": new_requests, "new_attempts": new_attempts,
                "new_events": new_events,
                "malformed_records": malformed, "dropped_records": dropped,
                "partial_line": partial_line, "backlog": backlog,
                "compressed_rotation_present": compressed,
                "checked_at": now,
            }
            return dict(self._last_poll)

    def completeness(self) -> Dict[str, Any]:
        """Return index freshness and known history gaps without exposing paths."""
        conn = self._connect()
        try:
            stats = conn.execute(
                "SELECT COUNT(*) AS n, MIN(completed) AS first_ts, MAX(completed) AS last_ts FROM requests"
            ).fetchone()
            coverage_row = conn.execute(
                "SELECT value FROM index_meta WHERE key='history_coverage_invalid'"
            ).fetchone()
            # Only the exact, persisted known-good value proves coverage;
            # missing or malformed metadata fails closed.
            history_coverage_invalid = not (
                coverage_row and coverage_row["value"] == "0")
            source = conn.execute(
                "SELECT COUNT(*) AS n, SUM(malformed) AS malformed, SUM(dropped) AS dropped, "
                "SUM(invalid_json) AS invalid_json, SUM(invalid_schema) AS invalid_schema, SUM(oversized) AS oversized, "
                "SUM(events) AS events, "
                "SUM(CASE WHEN missing=1 AND offset<last_size THEN 1 ELSE 0 END) AS lost, "
                "SUM(CASE WHEN missing=0 AND offset<last_size THEN 1 ELSE 0 END) AS backlog, "
                "MAX(last_ingested) AS last_ingested FROM source_files"
            ).fetchone()
            try:
                source_rows = conn.execute(
                    "SELECT device,inode,path,offset,last_size,last_ingested,missing FROM source_files ORDER BY last_seen DESC"
                ).fetchall()
            except Exception:
                source_rows = []
        finally:
            conn.close()
        # Live backlog: compare each tracked source's indexed offset against
        # the file's CURRENT size. The stored last_size is from the last
        # ingest batch, so a log that grew after that batch (or an indexer
        # that has not run for a while) would otherwise read as caught up.
        last_poll = dict(self._last_poll)
        live_backlog = bool(source["backlog"] or last_poll.get("backlog"))
        bytes_behind = 0
        live_sources: List[Dict[str, Any]] = []
        # Explicit verification: a stat/inode failure must read as
        # unverified, never as caught-up. Only basename identities leave
        # this boundary (no sensitive filesystem paths).
        verification_failures: List[Dict[str, Any]] = []
        # Fully consumed historical sources that have since rotated away
        # are retained as informational warnings only: they carry no
        # unindexed bytes, so they must not invalidate a verified,
        # caught-up current source. Missing sources with unindexed
        # bytes (lost) and unread/unverifiable sources remain failures.
        consumed_missing_sources: List[Dict[str, Any]] = []
        verified_sources = 0
        for row in source_rows:
            identity = os.path.basename(str(row["path"]))
            if row["missing"]:
                try:
                    fully_consumed = (int(row["offset"])
                                      >= int(row["last_size"]))
                except (TypeError, ValueError):
                    fully_consumed = False
                if fully_consumed:
                    consumed_missing_sources.append({
                        "source_identity": identity,
                        "reason": "fully_consumed_missing"})
                    continue
                verification_failures.append({
                    "source_identity": identity, "reason": "source_missing"})
                continue
            path = row["path"]
            try:
                info = os.stat(path)
            except (OSError, TypeError, ValueError):
                verification_failures.append({
                    "source_identity": identity, "reason": "stat_failed"})
                continue
            if (int(row["device"]) != int(info.st_dev)
                    or int(row["inode"]) != int(info.st_ino)):
                # Replaced by a different file (rotation); offset no
                # longer applies. Leave the historical record alone.
                verification_failures.append({
                    "source_identity": identity,
                    "reason": "identity_changed"})
                continue
            verified_sources += 1
            try:
                behind = max(0, int(info.st_size) - int(row["offset"]))
            except (TypeError, ValueError):
                verification_failures.append({
                    "source_identity": identity,
                    "reason": "offset_unreadable"})
                continue
            if behind:
                live_backlog = True
                bytes_behind += behind
            live_sources.append({
                "source_identity": identity,
                "offset": int(row["offset"]),
                "current_size": int(info.st_size),
                "bytes_behind": behind,
                "last_ingested_at": row["last_ingested"],
            })
        issue_count_values = {
            "invalid_json": int(source["invalid_json"] or 0),
            "invalid_schema": int(source["invalid_schema"] or 0),
            "oversized_record": int(source["oversized"] or 0),
        }
        issue_count_values = {
            reason: count for reason, count in issue_count_values.items() if count
        }
        recent_issue_rows = self.query(
            "SELECT reason,observed_at,record_timestamp FROM ingestion_issues ORDER BY observed_at DESC,issue_id DESC LIMIT 50")
        configured = bool(self.log_path)
        exists = os.path.isfile(self.log_path)
        malformed = int(source["malformed"] or 0)
        dropped = int(source["dropped"] or 0)
        classified_issue_count = sum(issue_count_values.values())
        lost = int(source["lost"] or 0)
        backlog = live_backlog
        compressed = bool(last_poll.get("compressed_rotation_present"))
        partial_line = bool(last_poll.get("partial_line"))
        partial = (not configured or not exists or malformed > 0 or dropped > 0 or
                   lost > 0 or backlog or compressed or partial_line or
                   history_coverage_invalid)
        now = time.time()
        last_ingested = source["last_ingested"]
        recent_issues = [{
            "reason": item["reason"],
            "encountered_at": item["observed_at"],
            "record_timestamp": item["record_timestamp"],
            "time_range_known": item["record_timestamp"] is not None,
        } for item in recent_issue_rows]
        if partial_line:
            recent_issues.insert(0, {
                "reason": "incomplete_line",
                "encountered_at": last_poll.get("checked_at"),
                "record_timestamp": None,
                "time_range_known": False,
                "current": True,
            })
        return {
            "configured": configured,
            "available": exists,
            "indexed_requests": int(stats["n"] or 0),
            "indexed_from": stats["first_ts"],
            "last_ingested_at": last_ingested,
            "last_checked_at": last_poll.get("checked_at"),
            "age_seconds": max(0.0, now - last_ingested) if last_ingested else None,
            "lag_seconds": max(0.0, now - last_ingested) if backlog and last_ingested else (0.0 if not backlog else None),
            "source_identity": os.path.basename(self.log_path),
            "live_sources": live_sources,
            "bytes_behind": bytes_behind,
            # Caught-up (backlog/partial above) is distinct from verified:
            # every tracked source that is not a fully consumed missing
            # historical source must have passed stat+inode.
            "verification_state": ("verified" if verified_sources > 0
                                   and not verification_failures else "unverified"),
            "verification_failures": verification_failures,
            "consumed_missing_sources": consumed_missing_sources,
            "verified_sources": verified_sources,
            "partial": partial,
            "history_coverage_invalid": history_coverage_invalid,
            "partial_line": partial_line,
            "backlog": backlog,
            "lost_rotated_sources": lost,
            "malformed_records": malformed,
            "dropped_records": dropped,
            "operational_events": int(source["events"] or 0),
            "historical_integrity_issues": malformed + dropped,
            "ingestion_issue_counts": issue_count_values,
            "unclassified_legacy_issues": max(0, malformed + dropped - classified_issue_count),
            "recent_ingestion_issues": recent_issues[:50],
            "compressed_rotation_present": compressed,
            "gateway_source_match": self.gateway_source_match,
            "batch": last_poll,
            "message": (
                "Request log is not configured or available." if not exists else
                f"Indexer is caught up; {malformed + dropped} historical record(s) have integrity issues and current-window completeness is unknown." if (malformed + dropped and not backlog and not partial_line) else
                "History has gaps, malformed records, or unindexed content." if partial else
                "All currently available newline-terminated records are indexed."
            ),
        }

    def query(self, sql: str, params: Sequence[Any] = ()) -> List[Dict[str, Any]]:
        """Execute a module-owned, parameterized read query."""
        conn = self._connect()
        try:
            return [dict(row) for row in conn.execute(sql, tuple(params)).fetchall()]
        finally:
            conn.close()

    def get_request(self, logical_id: str) -> Optional[Dict[str, Any]]:
        rows = self.query("SELECT payload FROM requests WHERE logical_id=?", (logical_id,))
        if not rows:
            return None
        payload = json.loads(rows[0]["payload"])
        payload["attempts"] = [
            json.loads(row["payload"]) for row in self.query(
                "SELECT payload FROM attempts WHERE logical_id=? ORDER BY attempt_number",
                (logical_id,),
            )
        ]
        return payload

    def count_rows(self) -> int:
        rows = self.query("SELECT COUNT(*) AS n FROM requests")
        return int(rows[0]["n"])


__all__ = [
    "SCHEMA_VERSION", "SQLiteTelemetryIndex", "default_index_path",
    "default_log_path", "safe_request_record",
]
