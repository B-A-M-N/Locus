"""Terminal reservation settlement for a completed logical execution."""

from __future__ import annotations

from typing import Any, Callable

from gateway.accounting.service import SettlementOutcome


def settle_terminal_execution(
    *,
    plan: Any,
    state: Any,
    budget_ownership: Any,
    settle_budget: Callable[..., Any],
    settlement_for: Callable[..., Any],
    money_is_resolved: Callable[..., bool],
) -> None:
    """Settle the current reservation once from terminal execution evidence."""
    if state.settlement_started:
        return
    # Claim the single settlement authority before invoking accounting;
    # re-entry after an exception can never settle the reservation twice.
    state.settlement_started = True

    terminal = state.terminal_override or settlement_for(
        state.terminal_disposition, state.may_have_executed)
    if (state.terminal_override is None
            and terminal == SettlementOutcome.UNCERTAIN_EXECUTION
            and state.terminal_disposition != "uncertain"
            and money_is_resolved(state.latest_result, state.recorded_entry)):
        # A recorded spend (or proven non-execution) must not be counted
        # again as retained estimated liability.
        terminal = SettlementOutcome.COMPLETED
    if (state.terminal_override is None
            and terminal == SettlementOutcome.COMPLETED
            and state.terminal_disposition == "completed"
            and state.current_reservation is not None
            and not money_is_resolved(
                state.latest_result, state.recorded_entry)):
        # Successful delivery without durable spend evidence keeps the
        # conservative hold instead of claiming financial completion.
        terminal = SettlementOutcome.UNCERTAIN_EXECUTION
    try:
        settle_budget(plan, state.current_reservation, terminal)
    finally:
        if budget_ownership is not None:
            # Scope cleanup is now a no-op and cannot release retained
            # uncertain liability.
            budget_ownership.mark_settled()
