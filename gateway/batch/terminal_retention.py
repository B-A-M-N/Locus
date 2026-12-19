"""Coordinated retention policy for terminal batch jobs and artifacts."""
from __future__ import annotations

from typing import Any, Callable, Sequence


def prune_terminal_in_transaction(*, conn: Any, payloads: Any, artifacts: Any,
                                 terminal_states: Sequence[str], cutoff: float,
                                 now: Callable[[], float]) -> int:
    """Apply the terminal retention order on the Store-owned transaction.

    Expired payloads/artifacts are pruned independently of the job cutoff.
    Related artifacts and staged payloads are removed before job rows; result
    rows continue to cascade from the job delete in the same transaction.
    """
    terminal = tuple(terminal_states)
    payloads.delete_terminal_before(conn, terminal, cutoff)
    payloads.delete_expired(conn, now())
    artifacts.delete_expired(conn, now())
    artifacts.delete_terminal_before(conn, terminal, cutoff)
    cursor = conn.execute(
        "DELETE FROM batch_jobs WHERE state IN (?,?,?) AND updated_at<?",
        (*terminal, cutoff))
    return max(0, cursor.rowcount)
