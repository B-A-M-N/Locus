"""Restore durable batch spend exposure into accounting owners.

The caller supplies BatchJobStore's active SQLite transaction and the existing
reservation repository. This module owns no connection, lock, transaction, or
schema: callers retain those boundaries while this module replays durable
reservation rows into the accounting authority idempotently.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

from gateway.batch.native_common import BatchBudgetNotConfigured


def retain_uncertain_transition(*, conn: Any, reservations: Any,
                                guard: Any, job_id: str, now: float) -> None:
    """Retain a reservation when job-state recovery classifies it uncertain."""
    row = reservations.get(conn, job_id)
    if row is None or row["status"] != "reserved":
        return
    if guard is not None:
        try:
            guard.retain_liability(
                reservation_id=str(row["reservation_id"]),
                attempt_id=f"batch-{job_id}",
                client_identity=str(row["client"]),
                provider=str(row["provider"]),
                account=str(row["account"]),
                amount=Decimal(str(row["amount_usd"])),
                is_batch=True,
                note="restart_reconcile_uncertain",
            )
        except Exception:
            # Keep existing behavior: durable status remains retained, and
            # the next startup retries the idempotent accounting restoration.
            pass
    reservations.update_status_by_job(
        conn, job_id, status="retained",
        outcome="restart_reconcile_uncertain", now=now,
    )


def restore_budget_reservations(*, conn: Any, reservations: Any,
                                guard: Any, ledger: Any,
                                summary: Dict[str, List[str]], now: float) -> None:
    """Rebuild retained, active, and inconsistent reservation exposure.

    Job-state classification is already complete in ``summary``. SQL status
    updates use the caller's transaction; in-memory guard and ledger APIs are
    idempotent so a later SQLite rollback can be safely replayed at startup.
    """
    retained_rows = reservations.list_by_status(
        conn, ("retained", "retained_partial"))
    if retained_rows:
        if guard is None:
            raise BatchBudgetNotConfigured(
                f"cannot restore {len(retained_rows)} retained batch liabilities on restart: "
                "no budget guard is wired; failing closed"
            )
        for row in retained_rows:
            reservation_id = str(row["reservation_id"])
            attempt_id = f"batch-{row['job_id']}"
            created_at = (
                datetime.fromtimestamp(float(row["created_at"]), timezone.utc)
                if "created_at" in row.keys() and row["created_at"]
                else datetime.now(timezone.utc)
            )
            guard.retain_liability(
                reservation_id=reservation_id,
                attempt_id=attempt_id,
                client_identity=str(row["client"]),
                provider=str(row["provider"]),
                account=str(row["account"]),
                amount=Decimal(str(row["amount_usd"])),
                is_batch=True,
                note=str(row["outcome"] or "restored_retained_liability"),
                at=created_at,
            )
            if ledger is not None and hasattr(ledger, "settle_attempt_lifecycle"):
                try:
                    ledger.settle_attempt_lifecycle(attempt_id, "uncertain")
                except Exception:
                    pass

    active_job_ids = list(
        set(summary.get("queued", [])) | set(summary.get("resumable", [])))
    if active_job_ids:
        active_rows = reservations.list_for_jobs(conn, active_job_ids)
        if active_rows:
            if guard is None:
                raise BatchBudgetNotConfigured(
                    f"cannot restore {len(active_rows)} active batch reservations on restart: "
                    "no budget guard is wired; failing closed"
                )
            for row in active_rows:
                created_at = (
                    datetime.fromtimestamp(float(row["created_at"]), timezone.utc)
                    if "created_at" in row.keys() and row["created_at"]
                    else datetime.now(timezone.utc)
                )
                guard.restore_hold(
                    reservation_id=str(row["reservation_id"]),
                    amount=Decimal(str(row["amount_usd"])),
                    client_identity=str(row["client"]),
                    provider=str(row["provider"]),
                    account=str(row["account"]),
                    is_batch=True,
                    at=created_at,
                )

    inconsistent_rows = [
        row for row in reservations.list_reserved_with_job_state(conn)
        if str(row["job_id"]) not in active_job_ids
    ]
    if inconsistent_rows:
        if guard is None:
            raise BatchBudgetNotConfigured(
                f"cannot reconstruct {len(inconsistent_rows)} inconsistent terminal batch reservations on restart: "
                "no budget guard is wired; failing closed"
            )
        for row in inconsistent_rows:
            reservation_id = str(row["reservation_id"])
            attempt_id = f"batch-{row['job_id']}"
            created_at = (
                datetime.fromtimestamp(float(row["created_at"]), timezone.utc)
                if "created_at" in row.keys() and row["created_at"]
                else datetime.now(timezone.utc)
            )
            guard.retain_liability(
                reservation_id=reservation_id,
                attempt_id=attempt_id,
                client_identity=str(row["client"]),
                provider=str(row["provider"]),
                account=str(row["account"]),
                amount=Decimal(str(row["amount_usd"])),
                is_batch=True,
                note="inconsistent_terminal_reservation_reconstructed",
                at=created_at,
            )
            reservations.update_status_by_reservation(
                conn, reservation_id, status="retained",
                outcome="inconsistent_terminal_reservation_reconstructed",
                now=now,
            )
            if ledger is not None and hasattr(ledger, "settle_attempt_lifecycle"):
                try:
                    ledger.settle_attempt_lifecycle(attempt_id, "uncertain")
                except Exception:
                    pass
            summary.setdefault("reconstructed_terminal", []).append(
                str(row["job_id"]))
