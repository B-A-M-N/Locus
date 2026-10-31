"""No-progress, runaway-fuse, and provider-stub retry policy."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from gateway.lifecycle import RequestState


@dataclass(frozen=True)
class GuardFailureDecision:
    stub_strikes: int
    stub_reason: str = ""
    terminal_reason: str = ""


def handle_no_progress(*, logical: Any, result: Any,
                       output_committed: Any, guard_fuse_enabled: bool,
                       log_entry: Any, stub_strikes: int,
                       stub_retry_budget: int) -> GuardFailureDecision:
    """Apply guard and provider-stub policy to an unsuccessful attempt.

    A non-empty ``terminal_reason`` means the logical request must stop.
    Otherwise the caller continues into the standard lifecycle retry rules.
    """
    verdict = getattr(result, "guard_verdict", None)
    if verdict is None or not bool(getattr(verdict, "no_progress", False)):
        return GuardFailureDecision(stub_strikes)

    try:
        committed = bool(output_committed()) if output_committed else False
    except Exception:
        committed = True
    stub_reason = str(getattr(verdict, "stub_reason", "") or "")

    if log_entry is not None:
        try:
            if stub_reason:
                log_entry.stub_reason = stub_reason
            log_entry.guard_disposition = str(
                getattr(verdict, "disposition", "") or "")
            log_entry.guard_detector = str(
                getattr(verdict, "detector", "") or "")
            log_entry.guard_fingerprint = str(
                getattr(verdict, "fingerprint", "") or "")
            log_entry.guard_reason = str(
                getattr(verdict, "guard_reason", "") or "")
            attempts = getattr(log_entry, "physical_attempts", None) or []
            if attempts:
                last = attempts[-1]
                if stub_reason and not last.get("stub_reason"):
                    last["stub_reason"] = stub_reason
                if not last.get("guard_disposition"):
                    last["guard_disposition"] = log_entry.guard_disposition
                    last["guard_detector"] = log_entry.guard_detector
        except Exception:
            pass

    from gateway.streaming import is_local_precommit_failure
    if not committed and is_local_precommit_failure(verdict):
        logical.transition(
            RequestState.FAILED, "local precommit failure; no replay")
        return GuardFailureDecision(
            stub_strikes, stub_reason,
            "GATEWAY_PRECOMMIT_FAILED: unclassified upstream completion; "
            "no replay")

    if committed:
        try:
            logical.transition(
                RequestState.FAILED,
                "non-progressing completion after downstream commitment")
        except Exception:
            pass
        return GuardFailureDecision(
            stub_strikes, stub_reason,
            "non-progressing completion after downstream commitment; "
            "not replayed")

    if bool(getattr(verdict, "tripped", False)) and guard_fuse_enabled:
        try:
            logical.transition(RequestState.FAILED, "runaway fuse tripped")
        except Exception:
            pass
        try:
            wasted = int(getattr(verdict, "wasted_tokens", 0) or 0)
        except Exception:
            wasted = 0
        if log_entry is not None:
            try:
                log_entry.fuse_tripped = True
                log_entry.fuse_wasted_tokens = wasted
                log_entry.retry_decision = "fuse_tripped"
                log_entry.failure_category = "provider_stub_runaway"
                log_entry.final_gateway_outcome = "suspended_runaway"
            except Exception:
                pass
        return GuardFailureDecision(
            stub_strikes, stub_reason,
            "GATEWAY_RUNAWAY_NO_PROGRESS: runaway no-progress backstop "
            "tripped")

    if stub_reason:
        stub_strikes += 1
        budget = max(1, int(stub_retry_budget or 0))
        if stub_strikes >= budget:
            try:
                logical.transition(RequestState.FAILED, "stub budget exhausted")
            except Exception:
                pass
            if log_entry is not None:
                try:
                    log_entry.retry_decision = "stub_budget_exhausted"
                    log_entry.failure_category = "provider_stub"
                    log_entry.upstream_outcome = "stub_budget_exhausted"
                    log_entry.final_gateway_outcome = "stub_budget_exhausted"
                    log_entry.error = (
                        "provider returned %s %d times; refusing further "
                        "attempts" % (stub_reason, budget))
                    attempts = getattr(
                        log_entry, "physical_attempts", None) or []
                    if attempts and not attempts[-1].get("retry_decision"):
                        attempts[-1]["retry_decision"] = "stub_budget_exhausted"
                except Exception:
                    pass
            return GuardFailureDecision(
                stub_strikes, stub_reason,
                "GATEWAY_PROVIDER_STUB: provider returned %s %d times; "
                "refusing further attempts" % (stub_reason, budget))

    return GuardFailureDecision(stub_strikes, stub_reason)
