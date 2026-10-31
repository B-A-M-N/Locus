"""Classify a recorded failed attempt before retry authorization."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class FailedAttemptClassification:
    """Failure facts consumed by the coordinator's retry/terminal branch."""

    reason: str
    stub_strikes: int
    verdict: str = ""
    decision: Any = None
    terminal_disposition: str = ""


def classify_failed_attempt(
    *,
    logical: Any,
    physical: Any,
    result: Any,
    delivery_error: str,
    output_committed: Any,
    guard_fuse_enabled: bool,
    stub_strikes: int,
    stub_retry_budget: int,
    decide_after_failure: Any,
    idempotent: bool,
    provider_supports_retry: bool,
    policy: str,
    max_attempts: int,
    lifecycle_v2: bool,
    log_entry: Any,
) -> FailedAttemptClassification:
    """Apply failure classification and retry policy, but never authorize it.

    Attempt recording already happened before entry. The returned verdict is
    only advisory: `authorize_retry` remains the sole retry transition owner.
    """
    if result.terminal_incomplete:
        reason = "truncated upstream response (status=%s)" % result.status
    else:
        reason = (result.error.message if result.error is not None
                  else "upstream failure (status=%s)" % result.status)
    if delivery_error:
        reason = ("%s; delivery failed: %s" % (reason, delivery_error)
                  if reason else "delivery failed: %s" % delivery_error)

    if (getattr(getattr(getattr(result, "error", None), "kind", None),
                "value", "") == "incomplete_response"):
        if log_entry is not None:
            try:
                log_entry.retry_decision = "no_retry_incomplete"
                log_entry.gateway_error_code = "UPSTREAM_RESPONSE_INCOMPLETE"
            except Exception:
                pass
        try:
            from gateway.lifecycle import RequestState
            logical.transition(
                RequestState.FAILED,
                "provider returned an incomplete terminal response")
        except Exception:
            pass
        return FailedAttemptClassification(
            reason="UPSTREAM_RESPONSE_INCOMPLETE: " + reason,
            stub_strikes=stub_strikes,
            terminal_disposition="failed",
        )

    from gateway.runtime.coordinator_guard import handle_no_progress

    guard = handle_no_progress(
        logical=logical,
        result=result,
        output_committed=output_committed,
        guard_fuse_enabled=guard_fuse_enabled,
        log_entry=log_entry,
        stub_strikes=stub_strikes,
        stub_retry_budget=stub_retry_budget,
    )
    if guard.terminal_reason:
        return FailedAttemptClassification(
            reason=guard.terminal_reason,
            stub_strikes=guard.stub_strikes,
            terminal_disposition="failed",
        )

    verdict, decision = decide_after_failure(
        logical,
        physical,
        idempotent=idempotent,
        provider_supports_retry=provider_supports_retry,
        policy=policy,
        max_attempts=max_attempts,
        lifecycle_v2=lifecycle_v2,
    )
    if guard.stub_reason and verdict == "refuse":
        try:
            from gateway.lifecycle import RequestState
            logical.transition(
                RequestState.FAILED,
                "provider stub retry refused by request policy")
        except Exception:
            pass
        if log_entry is not None:
            try:
                log_entry.retry_decision = "stub_retry_refused"
                log_entry.failure_category = "provider_stub"
                log_entry.final_gateway_outcome = "provider_stub"
            except Exception:
                pass
        return FailedAttemptClassification(
            reason=(
                "GATEWAY_PROVIDER_STUB: provider returned %s; retry is "
                "unavailable for this request" % guard.stub_reason),
            stub_strikes=guard.stub_strikes,
            terminal_disposition="failed",
        )
    return FailedAttemptClassification(
        reason=reason,
        stub_strikes=guard.stub_strikes,
        verdict=verdict,
        decision=decision,
    )
