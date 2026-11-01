"""Pure retry safety policy for one completed physical attempt."""

from __future__ import annotations

from typing import Any, Optional

from gateway.lifecycle_retry import retryable_failure
from gateway.lifecycle_types import ExecutionOutcome, RetryDecision


def evaluate_retry_policy(
    *,
    attempt: Any,
    status: Optional[int],
    category: Optional[str],
    outcome: ExecutionOutcome,
    state: Any,
    output_committed: bool,
    attempts_so_far: int,
    idempotent: bool,
    provider_supports_retry: bool,
    policy: str,
    max_attempts: int,
    retry_unknown: bool,
) -> RetryDecision:
    """Decide whether another dispatch is safe from a pinned state view."""
    if outcome is ExecutionOutcome.UNKNOWN and (not retry_unknown or not idempotent):
        return RetryDecision(
            RetryDecision.UNCERTAIN_OUTCOME,
            "execution outcome unknown: must not be treated as unexecuted; "
            "the request must terminate UNCERTAIN rather than replay",
        )
    if output_committed:
        return RetryDecision(
            RetryDecision.RETRY_REFUSED,
            "client-visible output already committed; replay would "
            "duplicate a response the client has seen",
        )
    if state.is_terminal:
        return RetryDecision(
            RetryDecision.RETRY_REFUSED,
            f"logical request already terminal ({state.name})",
        )
    proven_not_executed = outcome in (
        ExecutionOutcome.NOT_SENT,
        ExecutionOutcome.NOT_EXECUTED,
    )
    if not idempotent and not proven_not_executed:
        return RetryDecision(
            RetryDecision.RETRY_REFUSED,
            "operation semantics: non-idempotent operations may only "
            "retry when this attempt is proven not to have executed",
        )
    if policy == "never":
        return RetryDecision(
            RetryDecision.RETRY_REFUSED,
            "request policy forbids retries",
        )
    if policy == "idempotent-only" and not idempotent:
        return RetryDecision(
            RetryDecision.RETRY_REFUSED,
            "request policy allows retries only for idempotent operations",
        )
    if not proven_not_executed and not provider_supports_retry:
        return RetryDecision(
            RetryDecision.RETRY_REFUSED,
            "provider/adapter does not declare retry support",
        )
    if attempts_so_far >= max_attempts:
        return RetryDecision(
            RetryDecision.RETRY_REFUSED,
            f"attempt budget exhausted ({attempts_so_far}/{max_attempts})",
        )
    if not retryable_failure(int(status or 0), category or ""):
        return RetryDecision(
            RetryDecision.RETRY_REFUSED,
            f"failure is not transient per existing policy "
            f"(status={status!r}, category={category!r})",
        )
    return RetryDecision(
        RetryDecision.RETRY_ALLOWED,
        f"transient failure (status={status!r}, category={category!r}) with "
        "idempotent semantics, provider retry support and remaining budget",
    )
