"""Release, wait, and reacquire admission for an authorized retry."""
from __future__ import annotations

import time
from typing import Any

from gateway.lifecycle import RequestState


CAPACITY_REASONS = frozenset({
    "admission_capacity", "model_capacity", "credential_capacity",
    "provider_circuit_open",
})
RETRY_DECISION_FOR_ABANDON_CODE = {
    "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN": "cooldown_exceeds_budget",
    "GATEWAY_RETRY_BUDGET_EXHAUSTED": "retry_budget_exhausted",
    "GATEWAY_RETRY_ADMISSION_TIMEOUT": "admission_capacity_timeout",
    "GATEWAY_RETRY_ADMISSION_REJECTED": "admission_rejected",
}


def reenter_for_retry(*, logical: Any, physical_number: int,
                      result: Any, retry_wait: Any, cancel_check: Any,
                      admission: Any, retry_deadline_s: Any,
                      log_entry: Any = None) -> Any:
    """Release-then-wait-then-readmit for one retry.

    The current physical ticket is released before any wait. A 429 delegates
    cooldown timing to admission; other transients use cancel-aware bounded
    backoff. Returns None when dispatch may continue or a terminal
    ``(outcome, reason)`` pair when cancellation or re-admission refusal wins.
    """
    status = int(getattr(result, "status", 0) or 0)
    is_429 = status == 429
    queue_wait = admission.queue_wait_s()
    if retry_deadline_s is not None:
        remaining = retry_deadline_s - time.monotonic()
    else:
        remaining = None

    def _cancelled(reason: str) -> Any:
        logical.cancel(reason)
        return ("cancelled", reason)

    def _abandoned(code: str, message: str, diagnostic: Any) -> Any:
        reason = "%s: %s" % (code, message)
        try:
            logical.transition(RequestState.REJECTED, reason)
        except Exception:
            pass
        # Preserve the legacy per-attempt retry-decision vocabulary. An
        # explicit diagnostic decision wins over the code mapping.
        decision = None
        try:
            decision = diagnostic.get("retry_decision")
        except Exception:
            pass
        if not decision:
            decision = RETRY_DECISION_FOR_ABANDON_CODE.get(
                code, "admission_unavailable")
        return ("abandoned", "%s [retry_decision=%s]" % (reason, decision))

    # A 429 whose cooldown exceeds the budget, or whose retry budget is
    # already exhausted, is abandoned before releasing the current ticket.
    if is_429:
        if cancel_check is not None and cancel_check():
            return _cancelled("cancel requested before retry wait")
        readiness = admission.controller().retry_readiness(
            admission.client, admission.RETRY_PRIORITY,
            admission.route_model, retry_deadline_s)
        if readiness.get("cooldown_exceeds_retry_budget"):
            return _abandoned(
                "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
                "upstream rate limit cooldown exceeds this request's retry budget",
                readiness)
        if remaining is not None and remaining <= 0:
            return _abandoned(
                "GATEWAY_RETRY_BUDGET_EXHAUSTED",
                "upstream returned 429 and the retry budget is exhausted",
                readiness)

    # Release before waiting, so another request can use the ticket during
    # backoff or provider cooldown. The holder owns ticket settlement.
    retry_cancelled = False
    try:
        retry_cancelled = bool(cancel_check is not None and cancel_check())
    except Exception:
        retry_cancelled = False
    admission.release(
        cancel_check=cancel_check,
        retry_deadline_s=retry_deadline_s,
        outcome="cancelled" if retry_cancelled else "failed")
    try:
        logical.transition(
            RequestState.QUEUED,
            "attempt %d failed: retry admission wait" % physical_number)
    except Exception:
        pass

    if not is_429:
        wait_s = 0.0
        if retry_wait is not None:
            try:
                wait_s = (retry_wait(physical_number, None)
                          if callable(retry_wait) else retry_wait)
            except Exception:
                wait_s = 0.0
        wait_s = max(0.0, float(wait_s or 0.0))
        if remaining is not None:
            wait_s = min(wait_s, max(0.0, remaining))
        end = time.monotonic() + wait_s
        while True:
            if cancel_check is not None and cancel_check():
                return _cancelled("cancel requested during retry backoff")
            now = time.monotonic()
            if now >= end:
                break
            time.sleep(min(0.05, end - now))
        if (retry_deadline_s is not None
                and time.monotonic() >= retry_deadline_s):
            return _abandoned(
                "GATEWAY_RETRY_BUDGET_EXHAUSTED",
                "retry budget exhausted during backoff", {})

    # Re-enter at retry priority, bounded by the logical deadline and the
    # configured queue wait. Admission remains the ticket/queue authority.
    if remaining is not None:
        remaining = retry_deadline_s - time.monotonic()
        timeout_s = max(0.001, min(queue_wait, remaining))
    else:
        timeout_s = max(0.001, queue_wait)
    diagnostic: Any = {}
    event = admission.reacquire(
        timeout_s=timeout_s,
        wait_for_cooldown=is_429,
        attempt=physical_number + 1,
        log_entry=log_entry,
        cancel_check=cancel_check,
        result_diagnostic=diagnostic)
    if event is None:
        if diagnostic.get("rejection_reason") == "client_disconnected":
            return _cancelled(
                "client disconnected during retry admission wait")
        if is_429:
            readiness = admission.controller().retry_readiness(
                admission.client, admission.RETRY_PRIORITY,
                admission.route_model, retry_deadline_s)
            direct = diagnostic.get("rejection_reason", "")
            readiness["admission_attempt_rejection_reason"] = direct
            if (readiness.get("cooldown_exceeds_retry_budget")
                    and direct not in CAPACITY_REASONS):
                return _abandoned(
                    "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
                    "upstream rate limit cooldown exceeds this request's retry budget",
                    readiness)
            timed_out = (
                retry_deadline_s is not None
                and time.monotonic() >= retry_deadline_s
            ) or direct == "admission_timeout"
            if timed_out:
                readiness["retry_decision"] = "admission_capacity_timeout"
                return _abandoned(
                    "GATEWAY_RETRY_ADMISSION_TIMEOUT",
                    "gateway could not admit a retry within the available capacity",
                    readiness)
            readiness["retry_decision"] = "admission_rejected"
            return _abandoned(
                "GATEWAY_RETRY_ADMISSION_REJECTED",
                "gateway could not admit a retry within the available capacity",
                readiness)
        return _abandoned(
            "GATEWAY_RETRY_ADMISSION_TIMEOUT",
            "gateway retry admission timeout", diagnostic)
    try:
        logical.transition(
            RequestState.ADMITTED,
            "retry re-admitted at priority %d" % admission.RETRY_PRIORITY)
    except Exception:
        pass
    return None
