"""Budget reconciliation, admission re-entry, and pacing for retries."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from gateway.lifecycle import RequestState


@dataclass(frozen=True)
class RetryTransition:
    current_reservation: Any
    terminal_override: Any
    continue_attempts: bool
    outcome: str = ""
    reason: str = ""


@dataclass(frozen=True)
class RetryContext:
    logical: Any
    physical: Any
    plan: Any
    current_reservation: Any
    recorded_entry: Any
    last_result: Any
    result: Any
    decision: Any
    retry_wait: Any
    cancel_check: Any
    admission: Any
    retry_deadline_s: Any
    log_entry: Any
    terminal_override: Any
    authorize_retry_attempt: Any
    money_is_resolved: Any
    reenter_for_retry: Any
    retry_wait_observed: Any = None


def _is_go_authoritative(admission: Any) -> bool:
    """Whether this retry attempt is already budget-gated by Go.

    Go-authoritative attempts enforce retry capacity at admission
    (``AdmissionHolder.reacquire`` via the Go sidecar) and never take
    a Python physical retry slot. Python/shadow/legacy attempts keep
    the existing ``_admit_retry_under_budget`` gate byte-identical.
    """
    try:
        return getattr(admission, "capacity_mode", "python") == "go"
    except Exception:
        return False


def _admit_retry_under_budget(admission: Any) -> bool:
    """Bind a re-admitted retry to the shared concurrent retry budget.

    Grants exactly one budget slot for ``admission``'s provider scope
    and records it on the holder (released alongside the ticket).
    Returns True when the retry may dispatch. Returns True
    unconditionally on the legacy path (no shared budget or no
    controller), preserving existing behavior there. Fail-closed: a
    budget that errors or refuses yields False, so no attempt is
    dispatched without budget cover.
    """
    try:
        controller = admission.controller()
    except Exception:
        return True
    budget = getattr(controller, "shared_budget", None)
    if budget is None:
        return True
    acquire = getattr(budget, "acquire_retry_slot", None)
    if not callable(acquire):
        return True
    provider = getattr(admission, "provider", "") or ""
    try:
        granted = acquire(provider)
    except Exception:
        return False
    if not granted:
        return False
    note = getattr(admission, "note_retry_slot", None)
    if callable(note):
        try:
            note(provider)
        except Exception:
            pass
        return True
    # A holder that cannot record the slot cannot release it later:
    # hand the slot back and let the already-admitted retry proceed
    # (legacy behavior) rather than leaking budget accounting.
    release = getattr(budget, "release_retry_slot", None)
    if callable(release):
        try:
            release(provider)
        except Exception:
            pass
    return True


def authorize_retry(context: RetryContext) -> RetryTransition:
    """Authorize the next attempt only after prior spend and admission settle."""
    logical = context.logical
    physical = context.physical
    authorized = context.authorize_retry_attempt(
        context.plan, context.current_reservation, context.recorded_entry,
        context.last_result, physical.number)
    if authorized == "unreconciled":
        logical.transition(
            RequestState.FAILED,
            "budget reconcile failed for attempt %d; accounting degraded, "
            "no further attempts" % physical.number,
        )
        return RetryTransition(
            context.current_reservation, context.terminal_override, False,
            "uncertain",
            "budget reconciliation failed; accounting degraded, no further "
            "attempts dispatched",
        )
    if authorized == "denied":
        logical.transition(
            RequestState.FAILED,
            "retry denied: budget exhausted for attempt %d"
            % (physical.number + 1),
        )
        terminal_override = context.terminal_override
        if context.money_is_resolved(context.last_result,
                                     context.recorded_entry):
            from gateway.accounting.service import SettlementOutcome
            terminal_override = SettlementOutcome.COMPLETED
        return RetryTransition(
            context.current_reservation, terminal_override, False,
            "abandoned",
            "GATEWAY_RETRY_BUDGET_EXHAUSTED: recorded spend plus the next "
            "attempt's exposure exceeds the budget; attempt %d not dispatched"
            % (physical.number + 1),
        )

    current_reservation = context.current_reservation
    reauthorized = (authorized is not None
                    and authorized is not current_reservation)
    if reauthorized:
        current_reservation = authorized

    if context.admission is not None:
        abandoned = context.reenter_for_retry(
            logical=logical,
            physical_number=physical.number,
            result=context.result,
            retry_wait=context.retry_wait,
            cancel_check=context.cancel_check,
            admission=context.admission,
            retry_deadline_s=context.retry_deadline_s,
            log_entry=context.log_entry,
        )
        if abandoned is not None:
            terminal_override = context.terminal_override
            if reauthorized:
                from gateway.accounting.service import SettlementOutcome
                terminal_override = (
                    SettlementOutcome.CONFIRMED_NOT_EXECUTED)
            return RetryTransition(
                current_reservation, terminal_override, False,
                abandoned[0], abandoned[1],
            )
        # The retry re-admitted: bind it to the per-scope concurrent
        # retry budget before dispatching. Original attempts never
        # hold a budget slot; a retry that cannot take one is
        # abandoned WITHOUT dispatching, so a storm on one target
        # can neither consume all execution capacity nor starve
        # unrelated providers. The just-acquired physical ticket is
        # unwound with a non-blocking release, exactly as if
        # re-admission had refused it.
        #
        # Go-authoritative attempts skip the Python physical slot:
        # Go already owns that budget (enforced at re-admission via
        # the sidecar), so a second Python gate would double-gate
        # and under-admit. Logical quotas, retry-safety decisions,
        # and spending reconciliation above are unaffected.
        #
        # The fresh Go grant alone does NOT authorize dispatch: the
        # retry thread parked in ingress for the backoff, so it must
        # take the local execution slot through the shared grant
        # handoff first. A failed handoff settles the new grant and
        # abandons without dispatch.
        if _is_go_authoritative(context.admission):
            try:
                _handoff_fault = (
                    context.admission.acquire_execution_for_retry(
                        cancel_check=context.cancel_check,
                        deadline_s=context.retry_deadline_s))
            except Exception:
                _handoff_fault = "execution_capacity"
            if _handoff_fault is not None:
                if _handoff_fault == "client_disconnected":
                    return RetryTransition(
                        current_reservation,
                        context.terminal_override, False,
                        "cancelled",
                        "client disconnected before retry dispatch",
                    )
                try:
                    logical.transition(
                        RequestState.REJECTED,
                        "retry execution handoff failed: %s"
                        % _handoff_fault)
                except Exception:
                    pass
                return RetryTransition(
                    current_reservation,
                    context.terminal_override, False,
                    "abandoned",
                    "GATEWAY_RETRY_EXECUTION_UNAVAILABLE: retry "
                    "execution slot unavailable (%s); attempt %d not "
                    "dispatched" % (_handoff_fault,
                                    physical.number + 1),
                )
            return RetryTransition(
                current_reservation, context.terminal_override, True)
        if not _admit_retry_under_budget(context.admission):
            try:
                context.admission.release(transition=False)
            except Exception:
                pass
            reason = (
                "GATEWAY_RETRY_BUDGET_EXHAUSTED: concurrent retry "
                "budget exhausted for this scope; attempt %d not "
                "dispatched" % (physical.number + 1)
            )
            try:
                logical.transition(
                    RequestState.REJECTED, reason)
            except Exception:
                pass
            return RetryTransition(
                current_reservation, context.terminal_override, False,
                "abandoned",
                "%s [retry_decision=retry_budget_exhausted]" % reason,
            )
        return RetryTransition(
            current_reservation, context.terminal_override, True)

    if context.retry_wait is not None:
        wait_s = (context.retry_wait(physical.number, context.decision)
                  if callable(context.retry_wait) else context.retry_wait)
        if context.retry_deadline_s is not None:
            remaining_s = max(
                0.0, context.retry_deadline_s - time.monotonic())
            wait_s = min(float(wait_s or 0.0), remaining_s)
        wait_s = float(wait_s or 0.0)
        if wait_s and wait_s > 0:
            # The wait is sliced so a disconnected client (or a
            # draining server) aborts the backoff instead of holding
            # the worker for the full delay and noticing one wait too
            # late. This mirrors the admission path's cancel-aware
            # park in _reenter_for_retry; a single backoff policy,
            # not two.
            if (context.cancel_check is not None
                    and context.cancel_check()):
                logical.cancel("cancel requested before retry wait")
                return RetryTransition(
                    context.current_reservation,
                    context.terminal_override, False,
                    "cancelled", "cancel requested before retry wait",
                )
            wait_started = time.monotonic()
            end = wait_started + float(wait_s)
            while True:
                now = time.monotonic()
                if now >= end:
                    break
                time.sleep(min(0.05, end - now))
                if (context.cancel_check is not None
                        and context.cancel_check()):
                    if context.retry_wait_observed is not None:
                        try:
                            context.retry_wait_observed(
                                max(0.0, time.monotonic() - wait_started))
                        except Exception:
                            pass
                    logical.cancel(
                        "cancel requested during retry backoff")
                    return RetryTransition(
                        context.current_reservation,
                        context.terminal_override, False,
                        "cancelled",
                        "cancel requested during retry backoff",
                    )
            if context.retry_wait_observed is not None:
                try:
                    context.retry_wait_observed(
                        max(0.0, time.monotonic() - wait_started))
                except Exception:
                    pass
    return RetryTransition(
        current_reservation, context.terminal_override, True)
