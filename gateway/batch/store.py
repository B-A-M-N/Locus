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

Core job lifecycle and accounting metadata (in ``batch_jobs`` and
``batch_job_results``) strictly exclude prompt and response text: each
request is tracked by a bounded descriptor (index, model, payload fingerprint)
and each result records only typed outcomes, bounded timings, counts, and
approved provider identifiers with explicit usage provenance.

Transient execution payloads and terminal output artifacts (in
``batch_job_payloads`` and ``batch_job_results_artifact``) reside unencrypted
within the private database file (mode ``0o600`` under a ``0o700`` directory):
- ``batch_job_payloads`` retains raw client request payloads to support
  asynchronous provider dispatch and recovery across restarts. Staged payloads
  are strictly bounded by total size caps (``DEFAULT_MAX_STAGED_PAYLOAD_BYTES``)
  and pruned upon TTL expiration (``DEFAULT_STAGING_TTL_SECONDS``).
- ``batch_job_results_artifact`` provides a generic storage capability to
  persist arbitrary JSON result artifacts. Currently implemented native batch
  executors (Anthropic, OpenAI, OpenRouter) construct and store content-free
  result projections (status codes, error classifications, request identifiers,
  and token usage metadata) rather than raw completion texts.
Plaintext disk storage of staged request bodies is an accepted design risk
relying entirely on host filesystem access controls and bounded retention.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

from gateway.environment import gateway_env
from gateway.state_paths import locus_state_paths
from gateway.batch.budget_reservations import BatchBudgetReservationRepository
from gateway.batch.payload_repository import BatchPayloadRepository
from gateway.batch.result_artifacts import BatchResultArtifactRepository
from gateway.batch.pending_cancellation import BatchPendingCancellation
from gateway.batch.cancellation_request import (
    set_cancel_requested_in_transaction,
)
from gateway.batch.payload_access import (
    BatchExecutorAuthority,
    executor_id_from_authority as _executor_id_from_authority,
    read_executor_payload,
    read_owner_payload,
)
from gateway.batch.payload_staging import (
    BatchStagingError,
    PayloadStagingTooLarge,
    descriptor_fingerprints as _descriptor_fingerprints,
    fingerprint_of as _fingerprint_of,
    manifest_fingerprint as _manifest_fingerprint,
    prepare_payload,
    request_fingerprints as _request_fingerprints,
    stage_payload_in_transaction,
    validate_cap as _validate_cap,
    validate_now as _validate_now,
    validate_ttl as _validate_ttl,
)
from gateway.batch.submission_replay import (
    IdempotencyConflict,
    check_replay_conflict,
)
from gateway.batch.submission_race import resolve_integrity_race
from gateway.batch.terminal_retention import prune_terminal_in_transaction
from gateway.batch.results_repository import BatchResultRepository
from gateway.batch.submission_attempt_state import BatchSubmissionAttemptState
from gateway.batch.job_queries import BatchJobQueries
from gateway.batch.job_transitions import (
    transition_if_in_transaction,
    update_state_in_transaction,
)
from gateway.batch import record_codec
from gateway.batch.recovery import reconcile_interrupted_jobs
from gateway.batch.schema import BatchSchema, SCHEMA_VERSION
from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState,
    BatchRecordCorruptionError,
    BatchRequestResult, JobUsageSummary,
)

MAX_LIST_LIMIT = 1000
#: Defaults for protected payload staging. Total (not per-request) cap and
#: finite expiration are mandatory: staging is a bounded, owner-only
#: resume aid, not a content store of indefinite retention.
DEFAULT_MAX_STAGED_PAYLOAD_BYTES = 16 * 1024 * 1024
DEFAULT_STAGING_TTL_SECONDS = 24 * 60 * 60


class BatchPayloadCleanupError(RuntimeError):
    """Deleting a staged payload during a terminal transition failed.

    The transition was rolled back (the job keeps its pre-transition
    state) after one retry; the caller must surface this, not treat
    the job as terminally cleaned up.
    """


class BatchCapacityExceeded(RuntimeError):
    """Active batch job count reached the configured concurrency cap."""


def default_job_store_path(home: Optional[str] = None) -> str:
    explicit = (gateway_env("BATCH_JOB_STORE_PATH", "") or "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    return str(locus_state_paths(
        home=home, use_xdg_state=True).state_dir / "batch-jobs.sqlite3")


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
        self._schema = BatchSchema()
        self._budget_reservations = BatchBudgetReservationRepository()
        self._payloads = BatchPayloadRepository()
        self._results = BatchResultRepository()
        self._submission_attempt_state = BatchSubmissionAttemptState()
        self._job_queries = BatchJobQueries(
            query=self._query, hydrate=self._hydrate,
            max_list_limit=MAX_LIST_LIMIT)
        self._result_artifacts = BatchResultArtifactRepository(
            connect=self._connect, query=self._query,
            write_lock=self._write_lock, staging_error=BatchStagingError)
        self._pending_cancellation = BatchPendingCancellation(
            connect=self._connect, write_lock=self._write_lock,
            get_job=self.get_job, payloads=self._payloads,
            result_artifacts=self._result_artifacts,
            budget_reservations=self._budget_reservations,
            cleanup_error=BatchPayloadCleanupError)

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
        self._schema.ensure(conn)
        try:
            os.chmod(self.database_path, 0o600)
        except OSError:
            pass
        return conn

    def _query(self, sql: str, params: Sequence[Any] = ()) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            return [dict(row) for row in conn.execute(sql, tuple(params)).fetchall()]
        finally:
            conn.close()

    @staticmethod
    def _serialize(item: Any) -> str:
        return record_codec.serialize(item)

    @staticmethod
    def _deserialize(value: Optional[str]) -> Any:
        return record_codec.deserialize(value)

    def _hydrate(self, row: Dict[str, Any]) -> BatchJobRecord:
        conn = self._connect()
        try:
            results_rows = self._results.read_ordered_results(
                conn, str(row["job_id"]))
        finally:
            conn.close()
        return record_codec.hydrate(row, results_rows)

    @staticmethod
    def _mode(value: Any) -> Any:
        return record_codec.execution_mode(value)

    @staticmethod
    def _state(value: Any) -> BatchJobState:
        return record_codec.job_state(value)

    # -- shared submission helpers ------------------------------------------

    def _check_replay_conflict(self, conn: sqlite3.Connection,
                                 job: BatchJobRecord,
                                 staged_requests: Optional[Sequence[Any]] = None,
                                 staged_payload_json: Optional[str] = None) -> Optional[str]:
        """Delegate replay/conflict policy; Store owns transaction and lookup."""
        return check_replay_conflict(
            conn, job, payloads=self._payloads,
            deserialize=self._deserialize,
            descriptor_fingerprints=_descriptor_fingerprints,
            request_fingerprints=_request_fingerprints,
            staged_requests=staged_requests,
            staged_payload_json=staged_payload_json)

    def _insert_job_row(self, conn: sqlite3.Connection, job: BatchJobRecord) -> None:
        conn.execute(
            "INSERT INTO batch_jobs(job_id, client, environment, provider, account, "
            "mode, state, idempotency_key, upstream_batch_id, submit_attempts, request_count, "
            "requests_json, usage_json, created_at, updated_at, "
            "capacity_model, capacity_models_json, capacity_target_id, "
            "capacity_endpoint, capacity_credential_scope, "
            "capacity_runtime_generation) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                job.job_id, job.client, job.environment, job.provider,
                job.account, job.mode.value, job.state.value,
                job.idempotency_key, job.upstream_batch_id,
                int(job.submit_attempts or 0),
                job.request_count or len(job.requests),
                self._serialize(job.requests),
                self._serialize(job.usage.to_dict()),
                job.created_at, job.updated_at,
                job.model,
                self._serialize(list(job.models or [])),
                job.target_id,
                job.endpoint,
                job.credential_scope,
                int(job.runtime_generation or 0),
            ))

    # -- idempotent submission ---------------------------------------------

    def submit(
        self, job: BatchJobRecord,
        *,
        max_active_jobs: int = 0,
        max_provider_active_jobs: int = 0,
    ) -> Tuple[BatchJobRecord, bool]:
        """Persist a submission exactly once. Returns ``(record, created)``.

        Exact replays return the existing record with ``created`` False.
        Conflicting replays (same ``(client, idempotency_key)`` but a
        different provider/account/mode/request manifest) raise
        :class:`IdempotencyConflict` instead of silently returning the
        existing record.
        """
        if not job.job_id or not job.client:
            raise ValueError("a batch submission requires a job_id and owning client")
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                existing_id = self._check_replay_conflict(conn, job)
                if existing_id is not None:
                    conn.execute(
                        "UPDATE batch_jobs SET updated_at=? WHERE job_id=?",
                        (time.time(), existing_id))
                    conn.commit()
                    record = self.get_job(existing_id)
                    if record is None:
                        raise RuntimeError("submission record vanished after idempotency check")
                    return record, False
                if max_active_jobs > 0:
                    active = self._job_queries.count_active_jobs(conn)
                    if active >= max_active_jobs:
                        raise BatchCapacityExceeded(
                            f"Too many active batch jobs ({active}/{max_active_jobs}).")
                if max_provider_active_jobs > 0:
                    prov_active = self._job_queries.count_active_jobs(
                        conn, provider=job.provider)
                    if prov_active >= max_provider_active_jobs:
                        raise BatchCapacityExceeded(
                            f"Too many active batch jobs for provider '{job.provider}' ({prov_active}/{max_provider_active_jobs}).")
                self._insert_job_row(conn, job)
                conn.commit()
                record = self.get_job(job.job_id)
                if record is None:
                    raise RuntimeError("submission insert did not produce a durable record")
                return record, True
            except IdempotencyConflict:
                conn.rollback()
                raise
            except sqlite3.IntegrityError:
                conn.rollback()
                def validate_replay() -> Optional[str]:
                    conn2 = self._connect()
                    try:
                        return self._check_replay_conflict(conn2, job)
                    finally:
                        conn2.close()

                replay = resolve_integrity_race(validate_replay, self.get_job)
                if replay is not None:
                    return replay, False
                raise
            finally:
                conn.close()

    def submit_with_staged_payload(
        self,
        job: BatchJobRecord,
        staged_requests: Sequence[Any],
        max_total_bytes: int = DEFAULT_MAX_STAGED_PAYLOAD_BYTES,
        ttl_seconds: Optional[float] = None,
        ttl: Optional[float] = None,
        now: Optional[float] = None,
        max_active_jobs: int = 0,
        max_provider_active_jobs: int = 0,
    ) -> Tuple[BatchJobRecord, bool]:
        """Atomically persist a job AND its staged payload in ONE transaction.

        Inserts the ``batch_jobs`` row (submission intent + manifest
        identity in ``requests_json``) and the ``batch_job_payloads``
        row together. If staging fails for any reason (cap exceeded,
        payload insert error, ...) the whole transaction rolls back --
        no orphan job row survives -- and a typed
        :class:`BatchStagingError` (or its ``PayloadStagingTooLarge``
        subclass) propagates. Exact replays return ``(existing, False)``
        WITHOUT restaging; conflicting replays raise
        :class:`IdempotencyConflict`.
        """
        if not job.job_id or not job.client:
            raise ValueError("a batch submission requires a job_id and owning client")
        # Validate TTL/cap BEFORE any write.
        resolved_ttl = ttl_seconds if ttl_seconds is not None else ttl
        if resolved_ttl is None:
            resolved_ttl = DEFAULT_STAGING_TTL_SECONDS
        ttl_val = _validate_ttl(resolved_ttl)
        now_ts = _validate_now(now)
        cap = _validate_cap(max_total_bytes)
        staged_list = list(staged_requests)
        payload = self._serialize(staged_list)
        size = len(payload.encode("utf-8"))
        if size > cap:
            raise PayloadStagingTooLarge(
                f"staged payload is {size} bytes; total cap is {cap}")
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                existing_id = self._check_replay_conflict(
                    conn, job, staged_requests=staged_list,
                    staged_payload_json=payload)
                if existing_id is not None:
                    conn.execute(
                        "UPDATE batch_jobs SET updated_at=? WHERE job_id=?",
                        (now_ts, existing_id))
                    conn.commit()
                    record = self.get_job(existing_id)
                    if record is None:
                        raise RuntimeError("submission record vanished after idempotency check")
                    return record, False
                if max_active_jobs > 0:
                    active = self._job_queries.count_active_jobs(conn)
                    if active >= max_active_jobs:
                        raise BatchCapacityExceeded(
                            f"Too many active batch jobs ({active}/{max_active_jobs}).")
                if max_provider_active_jobs > 0:
                    prov_active = self._job_queries.count_active_jobs(
                        conn, provider=job.provider)
                    if prov_active >= max_provider_active_jobs:
                        raise BatchCapacityExceeded(
                            f"Too many active batch jobs for provider '{job.provider}' ({prov_active}/{max_provider_active_jobs}).")
                self._insert_job_row(conn, job)
                try:
                    self._payloads.insert_staged_payload(
                        conn, job.job_id, job.client, payload, size, now_ts,
                        now_ts + ttl_val)
                except Exception as exc:
                    conn.rollback()
                    raise BatchStagingError(
                        f"failed to stage payload for job {job.job_id!r}: {exc}") from exc
                conn.commit()
                record = self.get_job(job.job_id)
                if record is None:
                    raise RuntimeError("submission insert did not produce a durable record")
                return record, True
            except (IdempotencyConflict, BatchStagingError, PayloadStagingTooLarge):
                # Already rolled back where needed / no partial commit.
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            except sqlite3.IntegrityError:
                conn.rollback()
                def validate_replay() -> Optional[str]:
                    conn2 = self._connect()
                    try:
                        return self._check_replay_conflict(
                            conn2, job, staged_requests=staged_list,
                            staged_payload_json=payload)
                    finally:
                        conn2.close()

                replay = resolve_integrity_race(validate_replay, self.get_job)
                if replay is not None:
                    return replay, False
                raise BatchStagingError(
                    "atomic submit+stage failed due to an integrity error") from None
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise BatchStagingError(
                    f"atomic submit+stage failed for job {job.job_id!r}: {exc}") from exc
            finally:
                conn.close()

    # -- reads --------------------------------------------------------------

    def get_job(self, job_id: str) -> Optional[BatchJobRecord]:
        return self._job_queries.get_job(job_id)

    def find_by_idempotency(self, client: str, idempotency_key: str) -> Optional[BatchJobRecord]:
        return self._job_queries.find_by_idempotency(client, idempotency_key)

    def list_jobs(self, *, client: Optional[str] = None,
                  environment: Optional[str] = None, provider: Optional[str] = None,
                  state: Optional[Any] = None,
                  limit: int = MAX_LIST_LIMIT,
                  before: Optional[float] = None,
                  offset: int = 0) -> List[BatchJobRecord]:
        return self._job_queries.list_jobs(
            client=client, environment=environment, provider=provider,
            state=state, limit=limit, before=before, offset=offset)

    def list_resumable_native_jobs(self) -> List[BatchJobRecord]:
        """Return all pollable native jobs without pagination drift."""
        return self._job_queries.list_resumable_native_jobs()

    # -- mutations -----------------------------------------------------------

    _TERMINAL = (BatchJobState.COMPLETED, BatchJobState.FAILED, BatchJobState.CANCELLED)

    def update_state(self, job_id: str, state: BatchJobState,
                     upstream_batch_id: Optional[str] = None) -> Optional[BatchJobRecord]:
        """Transition a job, deleting staged payload on terminal states.

        A payload DELETE failure is NOT swallowed: the whole transaction
        (including the state UPDATE) is rolled back, retried once, and
        if it still fails :class:`BatchPayloadCleanupError` propagates
        with the job left in its pre-transition state.
        """
        last_exc: Optional[Exception] = None
        for attempt in range(2):
            with self._write_lock:
                conn = self._connect()
                try:
                    now = time.time()
                    conn.execute("BEGIN IMMEDIATE")
                    update_state_in_transaction(
                        conn, job_id=job_id, state=state,
                        upstream_batch_id=upstream_batch_id, now=now,
                        terminal_states=self._TERMINAL,
                        delete_staged_payload=self._payloads.delete_by_job,
                    )
                    conn.commit()
                    return self.get_job(job_id)
                except Exception as exc:
                    last_exc = exc
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                finally:
                    conn.close()
            # retry once (loop continues); second failure raises below
        raise BatchPayloadCleanupError(
            f"failed to clean staged payload for job {job_id!r} while "
            f"transitioning to {state.value}: {last_exc}") from last_exc

    def claim_submission(self, job_id: str) -> Optional[BatchJobRecord]:
        """CAS-claim a PENDING job for exactly one worker: PENDING->SUBMITTING.

        Returns the claimed record to the single winner, ``None`` to every
        loser (already claimed, queued, running, terminal, or missing).
        The conditional UPDATE is the atomic compare-and-swap; the Python
        write lock is not the correctness mechanism across processes for
        the SQLite file, the ``state='pending'`` predicate is.
        """
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                won = self._submission_attempt_state.claim(
                    conn, job_id, time.time())
                conn.commit()
            finally:
                conn.close()
        return self.get_job(job_id) if won else None

    def record_submit_retryable(self, job_id: str) -> int:
        """Record one provider-explicit retryable submit response (429/5xx).

        Atomically increments ``submit_attempts`` and returns the new
        count. The job stays SUBMITTING (no upstream id was issued, so
        nothing was dispatched) and remains claimable for retry within
        the executor's retry budget; exhausting the budget is the
        executor's decision to mark UNCERTAIN, not this method's.
        Returns the current count when the job does not exist.
        """
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                attempts = self._submission_attempt_state.record_retryable(
                    conn, job_id, time.time())
                conn.commit()
                return attempts
            finally:
                conn.close()

    def transition_if(self, job_id: str, from_states: Sequence[BatchJobState],
                      to_state: BatchJobState,
                      upstream_batch_id: Optional[str] = None) -> bool:
        """CAS transition from any of ``from_states`` to ``to_state``.

        Like :meth:`update_state`, a terminal payload DELETE failure
        rolls back the transition, is retried once, and then raises
        :class:`BatchPayloadCleanupError` with the pre-transition state
        preserved.
        """
        if not from_states:
            return False
        last_exc: Optional[Exception] = None
        for attempt in range(2):
            with self._write_lock:
                conn = self._connect()
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    won = transition_if_in_transaction(
                        conn, job_id=job_id, from_states=from_states,
                        to_state=to_state,
                        upstream_batch_id=upstream_batch_id, now=time.time(),
                        terminal_states=self._TERMINAL,
                        delete_staged_payload=self._payloads.delete_by_job,
                    )
                    conn.commit()
                    return won
                except Exception as exc:
                    last_exc = exc
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                finally:
                    conn.close()
        raise BatchPayloadCleanupError(
            f"failed to clean staged payload for job {job_id!r} while "
            f"transitioning to {to_state.value}: {last_exc}") from last_exc

    def reconcile_interrupted(self, *, now: Optional[float] = None,
                              budget_guard: Any = None,
                              accounting_service: Any = None) -> Dict[str, List[str]]:
        """Restart reconciliation. Returns {action: [job_ids]}.

        - SUBMITTING without remote id -> UNCERTAIN (never resubmit blindly)
        - SUBMITTING with remote id -> QUEUED (poll it)
        - RUNNING -> UNCERTAIN
        - QUEUED native with remote id -> stays QUEUED (poll); without -> UNCERTAIN
        - PENDING / QUEUED gateway-managed with complete staged payload -> resumable
        - PENDING / QUEUED gateway-managed without payload -> FAILED (local
          failure, no dispatch ever happened in this process; NOT uncertain)

        Also reconciles persisted budget reservations: active reservations for
        UNCERTAIN jobs retain conservative liability on the guard; FAILED
        reservations release unspent.

        Like :meth:`update_state`, a staged-payload DELETE failure rolls
        back the whole reconciliation transaction, is retried once, and
        then raises :class:`BatchPayloadCleanupError`.
        """
        last_exc: Optional[Exception] = None
        for _attempt in range(2):
            try:
                return self._reconcile_once(
                    now=now, budget_guard=budget_guard,
                    accounting_service=accounting_service)
            except BatchPayloadCleanupError:
                raise
            except Exception as exc:
                last_exc = exc
        raise BatchPayloadCleanupError(
            f"failed to clean staged payloads during reconciliation: {last_exc}") from last_exc

    def _reconcile_once(self, *, now: Optional[float] = None,
                        budget_guard: Any = None,
                        accounting_service: Any = None) -> Dict[str, List[str]]:

        now_ts = time.time() if now is None else float(now)
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                summary = reconcile_interrupted_jobs(
                    conn=conn, payloads=self._payloads,
                    reservations=self._budget_reservations,
                    terminal_states=self._TERMINAL, now=now_ts,
                    budget_guard=budget_guard,
                    accounting_service=accounting_service,
                )
                conn.commit()
            finally:
                conn.close()
        return summary

    # -- protected payload staging -------------------------------------------

    def stage_payload(self, job_id: str, client: str, requests: Sequence[Any], *,
                      max_total_bytes: int = DEFAULT_MAX_STAGED_PAYLOAD_BYTES,
                      ttl_seconds: float = DEFAULT_STAGING_TTL_SECONDS,
                      ttl: Optional[float] = None,
                      now: Optional[float] = None) -> int:
        """Stage the full submission payload, bounded by a TOTAL cap.

        Staging-policy enforcement (persisted checks run in the store's
        staging transaction):
        the job must exist, ``client`` must match the job's owning
        client, the job state must be ``PENDING`` (first staging only,
        strictly), the staged requests' fingerprints must match the
        job's request descriptors, and the TTL must be finite and > 0
        (otherwise :class:`ValueError`, never a silent default).
        Returns size in bytes. Raises :class:`PayloadStagingTooLarge`
        when the serialized total exceeds ``max_total_bytes`` and
        :class:`BatchStagingError` for ownership/state/manifest
        violations.
        """
        prepared = prepare_payload(
            job_id=job_id, client=client, requests=requests,
            max_total_bytes=max_total_bytes, ttl_seconds=ttl_seconds,
            ttl=ttl, now=now, serialize=self._serialize)
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                stage_payload_in_transaction(
                    conn=conn, payloads=self._payloads, job_id=job_id,
                    client=client, prepared=prepared,
                    deserialize=self._deserialize)
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return prepared.size_bytes

    def get_staged_payload(self, job_id: str, *, client: str,
                           now: Optional[float] = None) -> Optional[List[Any]]:
        """Owner-only retrieval. Requires a non-empty ``client``.

        There is no ``client=None`` bypass: a missing/empty client raises
        :class:`ValueError`. Wrong owner or expired -> None (expired is
        deleted). Internal executor access must use
        :meth:`get_staged_payload_for_executor`.
        """
        if client is None or not str(client).strip():
            raise ValueError("get_staged_payload requires a non-empty client")
        now_ts = _validate_now(now)
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                data = read_owner_payload(
                    conn=conn, payloads=self._payloads, job_id=job_id,
                    client=client, now=now_ts, deserialize=self._deserialize)
                conn.commit()
                return data
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def get_staged_payload_for_executor(
        self, job_id: str, *, authority: Any = None,
        executor: Any = None,
        allowed_executors: Any = None,
        now: Optional[float] = None) -> Optional[List[Any]]:
        """Internal executor read, distinct from owner retrieval.

        Authority is derived from trusted runtime context only: a
        :class:`BatchExecutorAuthority` (constructed from a pinned
        ``RuntimeGeneration`` by the executor owner), or a real
        ``RuntimeGeneration`` (``isinstance``-checked) whose
        ``controllers`` map carries one under ``batch_executor``. A
        caller-supplied allowlist (``allowed_executors``), a bare
        ``executor`` string, or a duck-typed lookalike object is NOT
        authority and fails closed with ``None``. The job must also be
        ``SUBMITTING`` (CAS-claimed by a single worker). Expired
        payloads are deleted and return ``None``.
        """
        # Caller-supplied allowlist/string alone is never authority.
        if authority is None:
            return None
        if not _executor_id_from_authority(authority):
            return None
        now_ts = _validate_now(now)
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                data = read_executor_payload(
                    conn=conn, payloads=self._payloads, job_id=job_id,
                    now=now_ts, deserialize=self._deserialize)
                conn.commit()
                return data
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def cleanup_required_count(self) -> int:
        """Count terminal jobs that still have a staged payload to clean up.

        Normally zero (terminal transitions delete staging atomically).
        A non-zero count means a cleanup previously failed and the
        payload bytes are still retained.
        """
        conn = self._connect()
        try:
            return self._payloads.count_cleanup_required(
                conn, tuple(state.value for state in self._TERMINAL))
        finally:
            conn.close()

    # Alias matching the spec phrasing ("cleanup_required count method").
    count_cleanup_required = cleanup_required_count

    def delete_staged_payload(self, job_id: str) -> None:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                self._payloads.delete_by_job(conn, job_id)
                conn.commit()
            finally:
                conn.close()

    # -- bounded result artifact (owner-only) --------------------------------

    def save_result_artifact(self, job_id: str, client: str, artifact: Any, *,
                             ttl_seconds: Optional[float] = None,
                             max_bytes: int = DEFAULT_MAX_STAGED_PAYLOAD_BYTES,
                             now: Optional[float] = None) -> int:
        """Persist a bounded result artifact for owner retrieval.

        Owner-match and job-existence are enforced; the artifact is
        size-capped and expires after ``ttl_seconds`` (validated like
        staging TTL: bool/str rejected). Returns size in bytes.
        """
        if not job_id or client is None or not str(client).strip():
            raise ValueError("result artifact requires a job_id and owning client")
        ttl_val = _validate_ttl(
            DEFAULT_STAGING_TTL_SECONDS if ttl_seconds is None else ttl_seconds)
        cap = _validate_cap(max_bytes)
        now_ts = _validate_now(now)
        payload = self._serialize(artifact)
        size = len(payload.encode("utf-8"))
        if size > cap:
            raise PayloadStagingTooLarge(
                f"result artifact is {size} bytes; cap is {cap}")
        self._result_artifacts.save(
            job_id, str(client), payload, size, now_ts, ttl_val)
        return size

    def get_result_artifact(self, job_id: str, *, client: str,
                            now: Optional[float] = None) -> Any:
        """Owner-only artifact read. None/empty client raises ValueError."""
        if client is None or not str(client).strip():
            raise ValueError("get_result_artifact requires a non-empty client")
        now_ts = _validate_now(now)
        payload = self._result_artifacts.get_payload(job_id, str(client), now_ts)
        return self._deserialize(payload) if payload is not None else None

    def delete_result_artifact(self, job_id: str) -> None:
        self._result_artifacts.delete(job_id)

    def prune_result_artifacts(self, *, now: Optional[float] = None) -> int:
        now_ts = time.time() if now is None else float(now)
        return self._result_artifacts.prune(now_ts)

    def prune_staged_payloads(self, *, now: Optional[float] = None) -> int:
        now_ts = time.time() if now is None else float(now)
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                removed = self._payloads.delete_expired(conn, now_ts)
                conn.commit()
            finally:
                conn.close()
        return max(0, removed)

    def staged_payload_size(self, job_id: str) -> Optional[int]:
        conn = self._connect()
        try:
            row = self._payloads.read_size(conn, job_id)
            return int(row["size_bytes"]) if row else None
        finally:
            conn.close()

    def set_cancel_requested(self, job_id: str, flag: bool = True) -> Optional[BatchJobRecord]:
        """Set the durable cancellation-requested flag for an in-flight job.

        Applies only to QUEUED native or SUBMITTING/RUNNING/UNCERTAIN jobs;
        terminal and not-yet-dispatched jobs remain unchanged. The flag does
        NOT change reported state, because upstream work may have produced
        visible output and must be reconciled, never silently dropped.
        """
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                set_cancel_requested_in_transaction(
                    conn, job_id=job_id, flag=flag, now=time.time())
                conn.commit()
            finally:
                conn.close()
        return self.get_job(job_id)

    def cancel_pending(self, job_id: str) -> Optional[BatchJobRecord]:
        """Locally cancel only jobs that provably have no upstream work.

        - PENDING (any mode): no dispatch yet -> local CANCELLED.
        - QUEUED + GATEWAY_MANAGED: local admission queue only -> CANCELLED.
        - QUEUED + NATIVE: upstream accepted it -> NOT local-cancelled;
          caller must use :meth:`set_cancel_requested` (poll/reconcile).
        - SUBMITTING/RUNNING/UNCERTAIN/terminal: untouched here.
        Returns the record unchanged when local cancel is not permitted,
        so the caller can inspect state/mode and choose cancel_requested.

        Like :meth:`update_state`, a staged-payload DELETE failure rolls
        back the whole transaction, is retried once, and then raises
        :class:`BatchPayloadCleanupError` with the pre-transition state
        preserved.
        """
        return self._pending_cancellation.cancel_pending(job_id)

    # -- durable budget reservations -----------------------------------------

    def record_budget_reservation(
        self,
        *,
        job_id: str,
        reservation_id: str,
        client: str,
        provider: str,
        account: str,
        model: str = "",
        estimate_micros: int,
        amount_usd: str,
        status: str = "reserved",
        now: Optional[float] = None,
    ) -> None:
        """Durable budget reservation record for crash-safe reconciliation."""
        now_ts = time.time() if now is None else float(now)
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                self._budget_reservations.record(
                    conn, job_id=job_id, reservation_id=reservation_id,
                    client=client, provider=provider, account=account,
                    model=model, estimate_micros=estimate_micros,
                    amount_usd=amount_usd, status=status, now=now_ts,
                )
                conn.commit()
            finally:
                conn.close()

    def get_budget_reservation(self, job_id: str) -> Optional[Dict[str, Any]]:
        conn = self._connect()
        try:
            return self._budget_reservations.get(conn, job_id)
        finally:
            conn.close()

    def update_budget_reservation(
        self, job_id: str, *, status: str, outcome: str = "",
        amount_usd: Optional[float] = None,
        now: Optional[float] = None
    ) -> bool:
        now_ts = time.time() if now is None else float(now)
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                updated = self._budget_reservations.update(
                    conn, job_id, status=status, outcome=outcome,
                    amount_usd=amount_usd, now=now_ts,
                )
                conn.commit()
                return updated
            finally:
                conn.close()

    def list_active_budget_reservations(self) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            return self._budget_reservations.list_active(conn)
        finally:
            conn.close()

    def count_jobs_in_states(self, states: Sequence[BatchJobState]) -> int:
        """Number of jobs currently in any of ``states`` (for capacity gates)."""
        return self._job_queries.count_jobs_in_states(states)

    def record_result(self, job_id: str, result: BatchRequestResult) -> None:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                self._results.insert_result(
                    conn, job_id, result.index,
                    self._serialize(result.to_dict()), time.time())
                conn.commit()
            finally:
                conn.close()

    def replace_results(self, job_id: str, results: Sequence[BatchRequestResult]) -> None:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                rows = (
                    (result.index, self._serialize(result.to_dict()), time.time())
                    for result in results)
                self._results.replace_all_results(conn, job_id, rows)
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
        return self._job_queries.count_jobs()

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
                removed = prune_terminal_in_transaction(
                    conn=conn, payloads=self._payloads,
                    artifacts=self._result_artifacts,
                    terminal_states=tuple(state.value for state in self._TERMINAL),
                    cutoff=float(older_than), now=time.time)
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return removed

    def close(self) -> None:  # compatibility no-op for tests using a fixed path
        return None


__all__ = [
    "DEFAULT_MAX_STAGED_PAYLOAD_BYTES", "DEFAULT_STAGING_TTL_SECONDS",
    "BatchExecutorAuthority", "BatchJobStore", "BatchPayloadCleanupError", "BatchRecordCorruptionError", "BatchStagingError",
    "IdempotencyConflict", "PayloadStagingTooLarge", "SCHEMA_VERSION",
    "default_job_store_path", "_validate_cap", "_validate_ttl",
]
