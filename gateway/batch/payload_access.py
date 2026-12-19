"""Trusted access policy for staged batch request payloads.

The store supplies an already-locked connection/transaction. This module owns
the executor trust check, SUBMITTING gate, expiry policy, and payload decoding,
but never opens, commits, or rolls back a database connection.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Optional

from gateway.batch.job import BatchJobState


@dataclass(frozen=True)
class BatchExecutorAuthority:
    """Trusted executor identity derived from pinned runtime context."""

    executor_id: str
    generation: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.executor_id, str) or not self.executor_id.strip():
            raise ValueError("executor authority requires a non-empty executor_id")
        if isinstance(self.generation, bool) or not isinstance(self.generation, int):
            raise ValueError("executor authority generation must be an int")


def executor_id_from_authority(authority: Any) -> Optional[str]:
    """Extract trusted authority from the concrete type or pinned generation."""
    if isinstance(authority, BatchExecutorAuthority):
        return authority.executor_id
    try:
        from gateway.runtime.context import RuntimeGeneration
    except Exception:
        return None
    if isinstance(authority, RuntimeGeneration):
        nested = getattr(authority, "batch_executor_authority", None)
        if isinstance(nested, BatchExecutorAuthority):
            return nested.executor_id
        nested = authority.controllers.get("batch_executor")
        if isinstance(nested, BatchExecutorAuthority):
            return nested.executor_id
    return None


def read_executor_payload(*, conn: Any, payloads: Any, job_id: str,
                          now: float,
                          deserialize: Callable[[Optional[str]], Any]
                          ) -> Optional[list[Any]]:
    """Read a SUBMITTING job payload from the caller's consistent snapshot.

    Expired payload deletion is issued through the supplied repository and is
    part of the caller's transaction. The caller must hold the store write lock
    and have begun an immediate transaction so another process cannot change
    job state between validation and payload access.
    """
    row = payloads.read_executor_row(conn, job_id)
    if row is None or str(row["state"]) != BatchJobState.SUBMITTING.value:
        return None
    if float(row["expires_at"]) <= now:
        payloads.delete_by_job(conn, job_id)
        return None
    data = deserialize(row["payload_json"])
    return data if isinstance(data, list) else None


def read_owner_payload(*, conn: Any, payloads: Any, job_id: str,
                       client: Optional[str], now: float,
                       deserialize: Callable[[Optional[str]], Any]
                       ) -> Optional[list[Any]]:
    """Read staged payload for its owner from the caller's transaction.

    The job owner and payload owner are checked from one joined row. Expiry
    cleanup and decoding share that transaction, which the store owns.
    """
    if client is None or not str(client).strip():
        raise ValueError("get_staged_payload requires a non-empty client")
    row = payloads.read_owner_row(conn, job_id)
    if row is None:
        return None
    if str(row["job_client"]) != str(client):
        return None
    if float(row["expires_at"]) <= now:
        payloads.delete_by_job(conn, job_id)
        return None
    if str(row["payload_client"]) != str(client):
        return None
    data = deserialize(row["payload_json"])
    return data if isinstance(data, list) else None
