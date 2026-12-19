"""Prepare one physical attempt before crossing the dispatch boundary."""

from __future__ import annotations

from dataclasses import dataclass
import time
from typing import Any

from gateway.lifecycle import ExecutionOutcome, ReplayBlocked, RequestState
from gateway.runtime.coordinator_support import physical_attempt_id


@dataclass(frozen=True)
class AttemptPreparation:
    """Either an authorized dispatch input or a terminal loop decision."""

    physical: Any = None
    attempt_id: str = ""
    eligibility: Any = None
    timeout: float = 0.0
    should_dispatch: bool = False


def prepare_next_attempt(
    *,
    logical: Any,
    state: Any,
    options: Any,
    plan: Any,
    route_name: str,
    credential_id: str,
    credential_version: str,
    adapter_name: str,
    target: Any,
    request: Any,
    cancel_check: Any,
    retry_deadline_s: Any,
    log_entry: Any,
    health_gate: Any = None,
) -> AttemptPreparation:
    """Apply cancellation/deadline checks and authorize the next attempt.

    This function stops before the irreversible dispatch marker. The caller
    still records dispatch immediately before invoking the provider, and owns
    delivery, attempt recording, retry authorization, and settlement.
    """
    if cancel_check is not None and cancel_check():
        logical.cancel("cancel requested before next attempt")
        state.terminal_disposition = "cancelled"
        state.terminal_reason = "cancel requested"
        return AttemptPreparation()
    if logical.cancellation_requested:
        logical.cancel("cancellation requested")
        state.terminal_disposition = "cancelled"
        state.terminal_reason = "cancellation requested"
        return AttemptPreparation()
    if retry_deadline_s is not None and time.monotonic() >= retry_deadline_s:
        state.terminal_disposition = "failed"
        state.terminal_reason = (
            "end-to-end request budget expired before dispatch")
        return AttemptPreparation()

    try:
        physical = logical.begin_attempt()
    except ReplayBlocked:
        # Committed output must never replay. Since commitment implies prior
        # dispatch, keep the conservative execution liability.
        state.may_have_executed = True
        return AttemptPreparation()

    attempt_id = physical_attempt_id(plan.logical_request_id, physical.number)
    state.attempt_ids.append(attempt_id)
    state.attempt_count += 1
    state.latest_attempt = physical

    from gateway.runtime.coordinator_dispatch import authorize_dispatch

    eligibility = authorize_dispatch(
        route_name=route_name,
        credential_id=credential_id or "",
        credential_version=credential_version or "",
        adapter_name=adapter_name,
        target=target,
        request=request,
    )
    if eligibility.refusal is not None:
        state.latest_result = eligibility.refusal
        state.terminal_reason = eligibility.reason
        if log_entry is not None:
            try:
                log_entry.gateway_error_code = eligibility.error_code
                log_entry.retry_decision = eligibility.retry_decision
            except Exception:
                pass
        try:
            logical.transition(
                RequestState.FAILED, eligibility.transition_reason)
        except Exception:
            pass
        state.terminal_disposition = "failed"
        return AttemptPreparation()

    # D-1: Go-mode provider-health recheck at the final send boundary.
    # The sidecar owns capacity; provider policy (circuits, cooldowns,
    # pauses) is re-verified here so a route that degraded after
    # admission never dispatches. Python mode passes no gate (its
    # legacy controller path is untouched). A refusal is NOT_SENT —
    # never a replay trigger.
    if health_gate is not None:
        try:
            _health_reason = str(health_gate() or "")
        except Exception:
            _health_reason = "provider_health_unavailable"
        if _health_reason:
            from gateway.providers.base import (
                ProviderError, ProviderErrorKind)
            from gateway.providers.execution import AttemptResult
            _kind_by_reason = {
                "provider_circuit_open":
                    ProviderErrorKind.UPSTREAM_OUTAGE,
                "rate_limit_backoff": ProviderErrorKind.RATE_LIMITED,
                "model_paused": ProviderErrorKind.UPSTREAM_OUTAGE,
                "target_identity_mismatch":
                    ProviderErrorKind.INVALID_REQUEST,
            }
            _kind = _kind_by_reason.get(
                _health_reason, ProviderErrorKind.UNKNOWN)
            message = ("refused before dispatch: provider health gate "
                       "%s" % (_health_reason,))
            refusal = AttemptResult(
                adapter_name=adapter_name,
                target=target,
                request=request,
                error=ProviderError(kind=_kind, message=message),
                evidence=ExecutionOutcome.NOT_SENT,
            )
            state.latest_result = refusal
            state.terminal_reason = (
                "provider health gate before dispatch: " + message)
            if log_entry is not None:
                try:
                    log_entry.gateway_error_code = (
                        "PROVIDER_" + _health_reason.upper())
                    log_entry.retry_decision = (
                        "no_retry_provider_health_" + _health_reason)
                except Exception:
                    pass
            try:
                logical.transition(
                    RequestState.FAILED,
                    "provider health gate before dispatch; no replay")
            except Exception:
                pass
            state.terminal_disposition = "failed"
            return AttemptPreparation()

    attempt_timeout = options.timeout
    if retry_deadline_s is not None:
        remaining_s = retry_deadline_s - time.monotonic()
        if remaining_s <= 0:
            logical.complete_attempt(
                physical,
                status=0,
                outcome_category="request_deadline",
                execution_outcome=ExecutionOutcome.NOT_SENT,
            )
            state.terminal_disposition = "failed"
            state.terminal_reason = (
                "end-to-end request budget expired before dispatch")
            return AttemptPreparation()
        attempt_timeout = min(float(options.timeout), remaining_s)

    return AttemptPreparation(
        physical=physical,
        attempt_id=attempt_id,
        eligibility=eligibility,
        timeout=attempt_timeout,
        should_dispatch=True,
    )
