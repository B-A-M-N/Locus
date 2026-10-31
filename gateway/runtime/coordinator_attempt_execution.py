"""Run and classify one authorized physical coordinator attempt."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from gateway.lifecycle import RequestState
from gateway.runtime.context import RequestPlan
from gateway.runtime.coordinator_attempt_record import record_attempt_outcome


@dataclass(frozen=True)
class AttemptDispatch:
    """Result of one eligible attempt invocation."""

    result: Any
    eligibility: Any


@dataclass(frozen=True)
class AttemptDelivery:
    """Provider result after downstream delivery observation."""

    result: Any
    error: str = ""
    commitment_error: str = ""


def _dispatch_one_attempt(
    *, run_attempt: Any, eligibility: Any, plan: RequestPlan,
    physical: Any, adapter: Any, target: Any, request: Any,
    credential: Any, required_features: Any, timeout: float,
    deadline_monotonic: Any, max_body_bytes: Any, max_stream_bytes: Any,
    adapter_terminal_detection: bool, adapter_name: str, reservation: Any,
    budget_ownership: Any, record_dispatch: Any,
) -> AttemptDispatch:
    """Invoke one already-authorized physical attempt; never retries."""
    from gateway.runtime.coordinator_dispatch import invoke_attempt

    # The dispatch marker and ownership boundary precede the provider call.
    # Any exception after this point must retain uncertain liability.
    record_dispatch(plan, reservation=reservation)
    if budget_ownership is not None:
        budget_ownership.mark_dispatched()
    result = invoke_attempt(
        run_attempt,
        adapter=adapter,
        target=target,
        request=request,
        credential=credential,
        required_features=required_features,
        timeout=timeout,
        deadline_monotonic=deadline_monotonic,
        max_body_bytes=max_body_bytes,
        max_stream_bytes=max_stream_bytes,
        adapter_terminal_detection=adapter_terminal_detection,
        adapter_name=adapter_name,
    )
    return AttemptDispatch(result=result, eligibility=eligibility)


def _deliver_attempt(
    *, logical: Any, physical: Any, attempt_id: str, result: Any,
    dispatch_generation: int, deliver: Any, output_committed: Any,
) -> AttemptDelivery:
    """Deliver and observe one result without making retry decisions."""
    from gateway.lifecycle import ReplayBlocked, TerminalAlreadyRecorded

    deliver_error = ""
    if deliver is not None:
        try:
            amended = deliver(
                attempt_id=attempt_id,
                attempt_number=physical.number,
                result=result,
            )
        except Exception as exc:
            # Delivery failure never rewrites provider execution evidence.
            deliver_error = "%s: %s" % (type(exc).__name__, exc)
            amended = None
        if amended is not None:
            result = amended
    try:
        if getattr(result, "route_disable_generation", 0) in (0, None):
            result.route_disable_generation = dispatch_generation
    except Exception:
        pass

    if output_committed is not None:
        try:
            committed = bool(output_committed())
        except Exception:
            # An unreadable wire state is commitment-uncertain and blocks replay.
            committed = True
        if committed:
            try:
                logical.commit_output("downstream output committed")
            except (TerminalAlreadyRecorded, ReplayBlocked):
                pass
            except Exception:
                return AttemptDelivery(
                    result=result,
                    error=deliver_error,
                    commitment_error=(
                        "output-commitment recording failed; "
                        "no further attempts"),
                )
    return AttemptDelivery(result=result, error=deliver_error)


@dataclass(frozen=True)
class AttemptStep:
    """Outcome for the logical loop after one physical attempt."""

    retry_decision: Any = None
    should_retry: bool = False


def run_prepared_attempt(
    *,
    coordinator: Any,
    plan: Any,
    logical: Any,
    state: Any,
    options: Any,
    preparation: Any,
    credential_id: str,
    credential_version: str,
    adapter: Any,
    target: Any,
    request: Any,
    credential: Any,
    required_features: Any,
    deadline_monotonic: Any,
    max_body_bytes: Any,
    max_stream_bytes: Any,
    budget_ownership: Any,
    run_attempt: Any,
    deliver: Any,
    output_committed: Any,
    log_entry: Any,
) -> AttemptStep:
    """Dispatch, deliver, record, and classify one prepared attempt.

    The logical loop retains retry authorization and re-admission. This helper
    owns the ordered single-attempt pipeline, including provider truth being
    recorded before a retry verdict is returned.
    """
    physical = preparation.physical
    attempt_id = preparation.attempt_id
    result_generation = preparation.eligibility.route_generation
    adapter_name = getattr(adapter, "name", "unknown") or "unknown"

    dispatch = _dispatch_one_attempt(
        eligibility=preparation.eligibility,
        plan=plan,
        physical=physical,
        adapter=adapter,
        target=target,
        request=request,
        credential=credential,
        required_features=required_features,
        timeout=preparation.timeout,
        deadline_monotonic=deadline_monotonic,
        max_body_bytes=max_body_bytes,
        max_stream_bytes=max_stream_bytes,
        adapter_terminal_detection=options.adapter_terminal_detection,
        adapter_name=adapter_name,
        reservation=state.current_reservation,
        budget_ownership=budget_ownership,
        record_dispatch=lambda current_plan, reservation: (
            coordinator.note_attempt_dispatch(
                current_plan, attempt_id=attempt_id,
                reservation=reservation)),
        run_attempt=run_attempt,
    )
    delivery = _deliver_attempt(
        logical=logical,
        physical=physical,
        attempt_id=attempt_id,
        result=dispatch.result,
        dispatch_generation=result_generation,
        deliver=deliver,
        output_committed=output_committed,
    )
    result = delivery.result
    deliver_error = delivery.error
    if delivery.commitment_error:
        state.latest_result = result
        state.terminal_disposition = "uncertain"
        state.terminal_reason = delivery.commitment_error
        return AttemptStep()

    state.latest_result = result
    evidence_name = getattr(
        getattr(result, "evidence", None), "name",
        getattr(result, "evidence", None))
    if evidence_name not in ("NOT_SENT", "NOT_EXECUTED"):
        state.may_have_executed = True
    attempt_record = record_attempt_outcome(
        logical=logical,
        physical=physical,
        plan=plan,
        result=result,
        attempt_id=attempt_id,
        credential_id=credential_id,
        credential_version=credential_version,
        record_attempt_result=coordinator.record_attempt_result,
    )
    succeeded = attempt_record.succeeded
    if attempt_record.error:
        state.terminal_disposition = "uncertain"
        state.terminal_reason = attempt_record.error
        return AttemptStep()
    state.recorded_entry = attempt_record.recorded_entry
    if succeeded:
        if deliver_error:
            # Provider truth and spend are already recorded. A delivery
            # failure cannot be replayed because commitment is possible or
            # uncertain.
            logical.transition(
                RequestState.RESPONSE_STARTED, "upstream response accepted")
            logical.transition(
                RequestState.FAILED,
                "downstream delivery failed: %s" % deliver_error[:200],
            )
            state.terminal_disposition = "failed"
            state.terminal_reason = (
                "delivery failed: %s (upstream %s accepted)"
                % (deliver_error, result.status))
            return AttemptStep()
        logical.transition(
            RequestState.RESPONSE_STARTED, "upstream response accepted")
        logical.transition(
            RequestState.COMPLETED,
            "attempt %d completed" % physical.number,
        )
        state.terminal_disposition = "completed"
        state.terminal_reason = ""
        return AttemptStep()

    from gateway.runtime.coordinator_failure import classify_failed_attempt

    failure = classify_failed_attempt(
        logical=logical,
        physical=physical,
        result=result,
        delivery_error=deliver_error,
        output_committed=output_committed,
        guard_fuse_enabled=options.guard_fuse_enabled,
        stub_strikes=state.stub_strikes,
        stub_retry_budget=options.stub_retry_budget,
        decide_after_failure=coordinator.decide_after_failure,
        idempotent=options.idempotent,
        provider_supports_retry=options.provider_supports_retry,
        policy=options.policy,
        max_attempts=options.max_attempts,
        lifecycle_v2=options.lifecycle_v2,
        log_entry=log_entry,
    )
    state.stub_strikes = failure.stub_strikes
    state.terminal_reason = failure.reason
    if failure.terminal_disposition:
        state.terminal_disposition = failure.terminal_disposition
        return AttemptStep()
    if failure.verdict == "retry":
        return AttemptStep(
            retry_decision=failure.decision,
            should_retry=True,
        )
    if failure.verdict == "uncertain":
        state.terminal_disposition = "uncertain"
        return AttemptStep()
    logical.transition(
        RequestState.FAILED,
        "attempt %d failed: %s"
        % (physical.number, state.terminal_reason[:200]),
    )
    state.terminal_disposition = "failed"
    return AttemptStep()
