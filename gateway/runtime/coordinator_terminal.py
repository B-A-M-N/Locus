"""Terminal reservation settlement for a completed logical execution."""

from __future__ import annotations

from typing import Any, Callable

from gateway.accounting.service import SettlementOutcome
from gateway.router.affinity import (
    PhysicalAttemptCacheCandidate,
    observe_cache_outcome,
    publish_successful_candidate,
    session_key_digest as _skd,
)
from gateway.router.cache_evidence import canonical_credential_cache_scope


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
    if (terminal == SettlementOutcome.COMPLETED
            and state.terminal_disposition == "completed"
            and state.terminal_override is None):
        # Affinity is learned only after budget settlement and ownership
        # cleanup both succeed, from a completed attempt whose provider result
        # and downstream delivery passed validation. A store failure is only
        # a lost preference, never a request failure or reason to retry.
        try:
            gen = getattr(plan, "generation", None)
            gen_cfg = getattr(gen, "config", None) if gen is not None else None
            cache_opt_mode = str(
                getattr(gen, "cache_optimization_mode", None)
                or getattr(gen_cfg, "cache_optimization_mode", "observe")
                or "observe"
            ).strip().lower()
            if cache_opt_mode == "disabled":
                return
            # LOC-R32-005: Prefer typed immutable PhysicalAttemptCacheCandidate
            # from the actual completed physical attempt over plan-level candidate.
            phys_cand = getattr(state, "physical_cache_candidate", None)
            if isinstance(phys_cand, PhysicalAttemptCacheCandidate):
                candidate = phys_cand.to_affinity_candidate()
                prefix_char = phys_cand.serialized_prefix or getattr(plan, "prefix_characterization", None)
                predicted_tok = phys_cand.predicted_reusable_tokens
                cred_lineage = phys_cand.credential_cache_scope
            else:
                candidate = getattr(plan, "affinity_candidate", None)
                prefix_char = getattr(plan, "prefix_characterization", None)
                prediction = getattr(plan, "cache_prediction", None)
                predicted_tok = (
                    getattr(prediction, "expected_reusable_tokens", None)
                    if prediction is not None
                    else None
                )
                cred_lineage = canonical_credential_cache_scope(
                    str(getattr(state, "credential_id", "") or ""),
                    getattr(state, "credential_version", ""),
                ) or str(getattr(getattr(candidate, "target", None), "credential_lineage", "") or "")
            publish_successful_candidate(candidate)
            latest = getattr(state, "latest_result", None)
            # R30-002: Read canonical ProviderUsage.cache_telemetry (NOT usage.cache).
            usage = getattr(latest, "usage", None) if latest is not None else None
            telemetry = getattr(usage, "cache_telemetry", None) if usage is not None else None
            if telemetry is None and latest is not None:
                telemetry = getattr(latest, "cache_telemetry", None)
            # R30-002: Use canonical physical attempt_id from state.attempt_ids.
            attempt_ids = getattr(state, "attempt_ids", None) or ()
            attempt_id = str(
                (phys_cand.attempt_id if isinstance(phys_cand, PhysicalAttemptCacheCandidate) and phys_cand.attempt_id else "")
                or (
                    attempt_ids[-1]
                    if attempt_ids
                    else getattr(latest, "attempt_id", "") or getattr(state, "attempt_id", "") or ""
                )
            )
            # LOC-R31-004: Require affirmatively authenticated principal
            # (authenticated is True, never missing/None/False) for learned locality.
            principal = getattr(plan, "principal", None)
            if getattr(principal, "authenticated", False) is not True:
                telemetry = None
            if telemetry is not None:
                observe_cache_outcome(
                    candidate=candidate,
                    logical_request_id=str(getattr(plan, "logical_request_id", "") or ""),
                    attempt_id=attempt_id,
                    cache_telemetry=telemetry,
                    prefix_characterization=prefix_char,
                    predicted_reusable_tokens=predicted_tok,
                    credential_lineage=cred_lineage,
                )
            # LOC-R32-006: Feed validated turn completion into generation-owned
            # CachePreservationController (disabled by default; pause tracker still
            # records empirical cadence without dispatching any background refresh).
            _pres_ctrl = getattr(gen, "preservation_controller", None) if gen is not None else None
            if _pres_ctrl is not None and candidate is not None and getattr(candidate, "client_session_id", ""):
                _sess_d = _skd(candidate.client_session_id)
                if hasattr(_pres_ctrl, "pause_tracker") and _pres_ctrl.pause_tracker is not None:
                    _pres_ctrl.pause_tracker.record_turn_completed(_sess_d)
        except Exception:
            pass
