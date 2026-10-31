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
        return RetryTransition(
            current_reservation, context.terminal_override, True)

    if context.retry_wait is not None:
        wait_s = (context.retry_wait(physical.number, context.decision)
                  if callable(context.retry_wait) else context.retry_wait)
        if context.retry_deadline_s is not None:
            remaining_s = max(
                0.0, context.retry_deadline_s - time.monotonic())
            wait_s = min(float(wait_s or 0.0), remaining_s)
        if wait_s and wait_s > 0:
            wait_started = time.monotonic()
            time.sleep(wait_s)
            if context.retry_wait_observed is not None:
                try:
                    context.retry_wait_observed(
                        max(0.0, time.monotonic() - wait_started))
                except Exception:
                    pass
    return RetryTransition(
        current_reservation, context.terminal_override, True)
