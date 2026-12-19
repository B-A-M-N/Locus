"""SQL and terminal-cleanup policy for caller-owned batch-job transactions."""
from __future__ import annotations

from typing import Any, Callable, Iterable, Optional, Sequence


def update_state_in_transaction(
        conn: Any, *, job_id: str, state: Any,
        upstream_batch_id: Optional[str], now: float,
        terminal_states: Iterable[Any],
        delete_staged_payload: Callable[[Any, str], None]) -> None:
    """Apply an unconditional state update and terminal payload cleanup.

    The caller owns connection creation, locking, transaction boundaries,
    rollback, and retry. The injected cleanup receives this same connection so
    the state change and staged-payload deletion commit or roll back together.
    """
    if upstream_batch_id is not None:
        conn.execute(
            "UPDATE batch_jobs SET state=?, upstream_batch_id=?, updated_at=? "
            "WHERE job_id=?",
            (state.value, upstream_batch_id, now, job_id),
        )
    else:
        conn.execute(
            "UPDATE batch_jobs SET state=?, updated_at=? WHERE job_id=?",
            (state.value, now, job_id),
        )
    if state in terminal_states:
        delete_staged_payload(conn, job_id)


def transition_if_in_transaction(
        conn: Any, *, job_id: str,
        from_states: Sequence[Any], to_state: Any,
        upstream_batch_id: Optional[str], now: float,
        terminal_states: Iterable[Any],
        delete_staged_payload: Callable[[Any, str], None]) -> bool:
    """Compare-and-transition and clean payload only for the winning CAS."""
    if not from_states:
        return False
    placeholders = ",".join("?" for _ in from_states)
    state_values = tuple(state.value for state in from_states)
    if upstream_batch_id is not None:
        cursor = conn.execute(
            "UPDATE batch_jobs SET state=?, upstream_batch_id=?, updated_at=? "
            f"WHERE job_id=? AND state IN ({placeholders})",
            (to_state.value, upstream_batch_id, now, job_id, *state_values),
        )
    else:
        cursor = conn.execute(
            "UPDATE batch_jobs SET state=?, updated_at=? "
            f"WHERE job_id=? AND state IN ({placeholders})",
            (to_state.value, now, job_id, *state_values),
        )
    won = cursor.rowcount == 1
    if won and to_state in terminal_states:
        delete_staged_payload(conn, job_id)
    return won
