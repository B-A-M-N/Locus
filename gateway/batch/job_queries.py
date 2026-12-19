"""Read-only job queries over the canonical batch store connection."""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Sequence

from gateway.batch.job import BatchJobRecord, BatchJobState


class BatchJobQueries:
    """Own batch-job selection and filtering while the store owns SQL access.

    ``query`` opens and closes the store's canonical read connection, and
    ``hydrate`` applies the store's canonical record codec. This repository
    owns no connection, lock, transaction, or persisted state.
    """

    def __init__(
        self,
        *,
        query: Callable[[str, Sequence[Any]], List[Dict[str, Any]]],
        hydrate: Callable[[Dict[str, Any]], BatchJobRecord],
        max_list_limit: int,
    ) -> None:
        self._query = query
        self._hydrate = hydrate
        self._max_list_limit = max_list_limit

    def get_job(self, job_id: str) -> Optional[BatchJobRecord]:
        rows = self._query("SELECT * FROM batch_jobs WHERE job_id=?", (job_id,))
        return self._hydrate(rows[0]) if rows else None

    def find_by_idempotency(
        self, client: str, idempotency_key: str,
    ) -> Optional[BatchJobRecord]:
        if not idempotency_key:
            return None
        rows = self._query(
            "SELECT * FROM batch_jobs WHERE client=? AND idempotency_key=?",
            (client, idempotency_key),
        )
        return self._hydrate(rows[0]) if rows else None

    def list_jobs(
        self,
        *,
        client: Optional[str] = None,
        environment: Optional[str] = None,
        provider: Optional[str] = None,
        state: Optional[Any] = None,
        limit: int,
        before: Optional[float] = None,
        offset: int = 0,
    ) -> List[BatchJobRecord]:
        limit = max(1, min(int(limit or 0) or self._max_list_limit,
                           self._max_list_limit))
        clauses = ["1=1"]
        params: List[Any] = []
        for column, value in (("client", client), ("environment", environment),
                              ("provider", provider)):
            if value:
                clauses.append(f"{column}=?")
                params.append(value)
        if state is not None:
            state_value = state.value if isinstance(state, BatchJobState) else str(state)
            clauses.append("state=?")
            params.append(state_value)
        if before is not None:
            clauses.append("created_at<?")
            params.append(float(before))
        params.append(limit)
        sql = ("SELECT * FROM batch_jobs WHERE " + " AND ".join(clauses) +
               " ORDER BY created_at DESC LIMIT ?")
        if offset and int(offset) > 0:
            sql += " OFFSET ?"
            params.append(int(offset))
        return [self._hydrate(row) for row in self._query(sql, params)]

    def list_resumable_native_jobs(self) -> List[BatchJobRecord]:
        """Select every pollable native job without pagination drift."""
        rows = self._query(
            "SELECT * FROM batch_jobs "
            "WHERE mode='native' AND state IN ('queued', 'running') "
            "AND upstream_batch_id IS NOT NULL AND upstream_batch_id != '' "
            "ORDER BY created_at ASC",
            (),
        )
        return [self._hydrate(row) for row in rows]

    def count_jobs_in_states(self, states: Sequence[BatchJobState]) -> int:
        if not states:
            return 0
        placeholders = ",".join("?" for _ in states)
        rows = self._query(
            "SELECT COUNT(*) AS n FROM batch_jobs WHERE state IN (%s)" % placeholders,
            tuple(state.value for state in states),
        )
        return int(rows[0]["n"])

    def count_jobs(self) -> int:
        rows = self._query("SELECT COUNT(*) AS n FROM batch_jobs", ())
        return int(rows[0]["n"])

    def count_active_jobs(self, conn: Any,
                          provider: Optional[str] = None) -> int:
        """Count active jobs inside the caller's submission transaction.

        ``conn`` is borrowed from the store's existing write transaction. This
        method performs no connection, lock, or transaction management, so
        capacity checks remain atomic with idempotency handling and insertion.
        """
        sql = (
            "SELECT COUNT(*) FROM batch_jobs "
            "WHERE state NOT IN ('completed', 'failed', 'cancelled')")
        params: tuple[Any, ...] = ()
        if provider:
            sql += " AND provider = ?"
            params = (provider,)
        row = conn.execute(sql, params).fetchone()
        return int(row[0]) if row else 0
