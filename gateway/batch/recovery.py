"""Apply interrupted-job lifecycle and liability recovery on a store transaction.

The caller owns the SQLite connection, lock, transaction, and commit. This
module coordinates the pure restart classification with the existing payload
and budget repositories on that one transaction snapshot.
"""
from __future__ import annotations

from typing import Any, Dict, List

from gateway.batch.budget_recovery import (
    restore_budget_reservations,
    retain_uncertain_transition,
)
from gateway.batch.job import BatchJobState
from gateway.batch.recovery_policy import classify_interrupted_job


def reconcile_interrupted_jobs(
    *, conn: Any, payloads: Any, reservations: Any,
    terminal_states: tuple, now: float,
    budget_guard: Any = None, accounting_service: Any = None,
) -> Dict[str, List[str]]:
    """Apply restart dispositions and restore retained budget exposure.

    All database changes use ``conn`` supplied by ``BatchJobStore`` so job,
    payload, and reservation changes remain one atomic transaction.
    """
    summary: Dict[str, List[str]] = {
        "uncertain": [], "queued": [], "resumable": [], "failed": []}
    # Expired staging is missing payload for reconciliation.
    payloads.delete_expired(conn, now)
    rows = conn.execute("SELECT * FROM batch_jobs").fetchall()
    for row in rows:
        job_id = str(row["job_id"])
        state = str(row["state"])
        remote = str(row["upstream_batch_id"] or "")
        disposition = classify_interrupted_job(
            state=state,
            mode=str(row["mode"]),
            has_remote_id=bool(remote),
            submit_attempts=int(row["submit_attempts"] or 0),
            has_payload=payloads.exists(conn, job_id),
        )
        if disposition.summary_bucket is not None:
            summary[disposition.summary_bucket].append(job_id)
        target = disposition.target_state
        if target is None:
            continue

        conn.execute(
            "UPDATE batch_jobs SET state=?, updated_at=? WHERE job_id=?",
            (target.value, now, job_id))
        if target in terminal_states:
            payloads.delete_by_job(conn, job_id)

        if target == BatchJobState.UNCERTAIN:
            retain_uncertain_transition(
                conn=conn, reservations=reservations,
                guard=_budget_guard(budget_guard, accounting_service),
                job_id=job_id, now=now,
            )
        elif target == BatchJobState.FAILED:
            reservations.update_status_by_job(
                conn, job_id, status="released_unspent",
                outcome="restart_reconcile_failed", now=now,
                only_if_reserved=True,
            )

    guard = _budget_guard(budget_guard, accounting_service)
    ledger = (getattr(accounting_service, "ledger", None)
              if accounting_service is not None else None)
    if ledger is None and guard is not None:
        ledger = getattr(guard, "_ledger", None)
    restore_budget_reservations(
        conn=conn, reservations=reservations, guard=guard,
        ledger=ledger, summary=summary, now=now)
    return summary


def _budget_guard(budget_guard: Any, accounting_service: Any) -> Any:
    if budget_guard is not None:
        return budget_guard
    return (getattr(accounting_service, "guard", None)
            if accounting_service is not None else None)
