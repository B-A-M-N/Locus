"""Recovery policy for a submission that loses a uniqueness race."""
from __future__ import annotations

from typing import Callable, Optional, TypeVar

T = TypeVar("T")


def resolve_integrity_race(
        validate_replay: Callable[[], Optional[str]],
        load_job: Callable[[str], Optional[T]]) -> Optional[T]:
    """Resolve a post-rollback uniqueness conflict as an exact replay.

    The caller supplies operations backed by its canonical store. This owner
    decides the recovery sequence but does not open connections, manage a
    transaction, or choose how an unmatched integrity error is reported.
    Conflicting idempotency keys continue to propagate from ``validate_replay``.
    """
    job_id = validate_replay()
    if job_id is None:
        return None
    record = load_job(job_id)
    if record is None:
        raise RuntimeError("submission record vanished after integrity error")
    return record
