"""SQL repository for durable batch budget reservation rows.

This repository maps reservation rows and issues their SQL on a caller-owned
SQLite connection. It never opens, commits, rolls back, or closes a
connection: ``BatchJobStore`` retains transaction, locking, schema, and job
lifecycle ownership, including compound job-plus-budget transitions.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional, Sequence


class BatchBudgetReservationRepository:
    """Map and mutate reservation rows using the store's active transaction."""

    @staticmethod
    def _record(row: Any) -> Dict[str, Any]:
        record = {
            "job_id": str(row["job_id"]),
            "reservation_id": str(row["reservation_id"]),
            "client": str(row["client"]),
            "provider": str(row["provider"]),
            "account": str(row["account"]),
            "model": str(row["model"]),
            "estimate_micros": int(row["estimate_micros"]),
            "amount_usd": str(row["amount_usd"]),
            "status": str(row["status"]),
            "outcome": str(row["outcome"] or ""),
            "created_at": float(row["created_at"]),
            "updated_at": float(row["updated_at"]),
        }
        keys = row.keys()
        if "job_state" in keys:
            record["job_state"] = row["job_state"]
        return record

    def record(
        self,
        conn: Any,
        *,
        job_id: str,
        reservation_id: str,
        client: str,
        provider: str,
        account: str,
        model: str,
        estimate_micros: int,
        amount_usd: str,
        status: str,
        now: float,
    ) -> None:
        conn.execute(
            "INSERT OR REPLACE INTO batch_budget_reservations "
            "(job_id, reservation_id, client, provider, account, model, "
            " estimate_micros, amount_usd, status, outcome, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?)",
            (
                str(job_id),
                str(reservation_id),
                str(client),
                str(provider),
                str(account),
                str(model or ""),
                int(estimate_micros),
                str(amount_usd),
                str(status),
                float(now),
                float(now),
            ),
        )

    def get(self, conn: Any, job_id: str) -> Optional[Dict[str, Any]]:
        row = conn.execute(
            "SELECT * FROM batch_budget_reservations WHERE job_id=?",
            (str(job_id),),
        ).fetchone()
        return None if row is None else self._record(row)

    def update(
        self,
        conn: Any,
        job_id: str,
        *,
        status: str,
        outcome: str,
        amount_usd: Optional[float],
        now: float,
    ) -> bool:
        if amount_usd is not None:
            cursor = conn.execute(
                "UPDATE batch_budget_reservations SET status=?, outcome=?, "
                "amount_usd=?, updated_at=? WHERE job_id=?",
                (str(status), str(outcome), str(amount_usd), float(now), str(job_id)),
            )
        else:
            cursor = conn.execute(
                "UPDATE batch_budget_reservations SET status=?, outcome=?, "
                "updated_at=? WHERE job_id=?",
                (str(status), str(outcome), float(now), str(job_id)),
            )
        return cursor.rowcount > 0

    def update_status_by_job(
        self,
        conn: Any,
        job_id: str,
        *,
        status: str,
        outcome: str,
        now: float,
        only_if_reserved: bool = False,
    ) -> None:
        where = "job_id=? AND status='reserved'" if only_if_reserved else "job_id=?"
        conn.execute(
            "UPDATE batch_budget_reservations SET status=?, outcome=?, updated_at=? "
            f"WHERE {where}",
            (str(status), str(outcome), float(now), str(job_id)),
        )

    def update_status_by_reservation(
        self,
        conn: Any,
        reservation_id: str,
        *,
        status: str,
        outcome: str,
        now: float,
    ) -> None:
        conn.execute(
            "UPDATE batch_budget_reservations SET status=?, outcome=?, updated_at=? "
            "WHERE reservation_id=?",
            (str(status), str(outcome), float(now), str(reservation_id)),
        )

    def list_by_status(
        self, conn: Any, statuses: Sequence[str]
    ) -> List[Dict[str, Any]]:
        if not statuses:
            return []
        placeholders = ",".join("?" for _ in statuses)
        rows = conn.execute(
            "SELECT * FROM batch_budget_reservations WHERE status IN ("
            f"{placeholders})",
            tuple(str(status) for status in statuses),
        ).fetchall()
        return [self._record(row) for row in rows]

    def list_for_jobs(self, conn: Any, job_ids: Iterable[str]) -> List[Dict[str, Any]]:
        ids = tuple(str(job_id) for job_id in job_ids)
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        rows = conn.execute(
            "SELECT * FROM batch_budget_reservations WHERE job_id IN ("
            f"{placeholders}) AND status='reserved'",
            ids,
        ).fetchall()
        return [self._record(row) for row in rows]

    def list_reserved_with_job_state(self, conn: Any) -> List[Dict[str, Any]]:
        rows = conn.execute(
            "SELECT r.*, j.state as job_state FROM batch_budget_reservations r "
            "LEFT JOIN batch_jobs j ON r.job_id = j.job_id "
            "WHERE r.status = 'reserved'"
        ).fetchall()
        return [self._record(row) for row in rows]

    def list_active(self, conn: Any) -> List[Dict[str, Any]]:
        return self.list_by_status(conn, ("reserved",))
