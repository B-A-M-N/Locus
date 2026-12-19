from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator_support import LogicalOutcome
from gateway.runtime.coordinator_attempt_execution import (
    _deliver_attempt,
    _dispatch_one_attempt,
)


@dataclass(frozen=True)
class ExecutionOptions:
    """Immutable policy inputs for one logical execution."""

    timeout: float
    max_attempts: int
    idempotent: bool
    policy: str
    provider_supports_retry: bool
    retry_total_seconds: float
    adapter_terminal_detection: bool
    lifecycle_v2: bool
    guard_fuse_enabled: bool
    stub_retry_budget: int


@dataclass
class ExecutionState:
    """Request-local lifecycle facts; deliberately not a dependency bag."""

    logical: Any
    current_reservation: Any
    terminal_disposition: str = "failed"
    terminal_reason: str = "no attempts executed"
    latest_attempt: Any = None
    latest_result: Any = None
    attempt_count: int = 0
    attempt_ids: list[str] = field(default_factory=list)
    recorded_entry: Any = None
    terminal_override: Any = None
    may_have_executed: bool = False
    stub_strikes: int = 0
    settlement_started: bool = False


class CoordinatorExecutionMixin:
    def execute_logical_request(
        self,
        plan: RequestPlan,
        resources: RequestResources,
        *,
        adapter: Any,
        target: Any,
        request: Any,
        credential: Any,
        required_features: Any = (),
        timeout: float = 60.0,
        max_body_bytes: Any = None,
        max_stream_bytes: Any = None,
        max_attempts: int = 3,
        idempotent: bool = False,
        policy: str = "default",
        provider_supports_retry: bool = False,
        reservation: Any = None,
        budget_ownership: Any = None,
        credential_id: str = "",
        credential_version: str = "",
        cancel_check: Any = None,
        execute: Any = None,
        retry_wait: Any = None,
        retry_wait_observed: Any = None,
        deliver: Any = None,
        output_committed: Any = None,
        admission: Any = None,
        retry_total_seconds: float = 0,
        log_entry: Any = None,
        adapter_terminal_detection: bool = False,
        lifecycle_v2: bool = True,
        guard_fuse_enabled: bool = True,
        stub_retry_budget: int = 2,
    ) -> Any:
        """Execute the authorized plan through lifecycle-authorized attempts.

        The coordinator owns the attempt loop; the ADAPTER owns each
        physical attempt (via ``gateway.providers.execution``); the
        LIFECYCLE owns every retry/terminal decision. The optional
        ``deliver`` hook is the handler-owned per-attempt completion --
        telemetry observation plus downstream relay -- called as
        ``deliver(attempt_id=..., attempt_number=...,
        result=...)`` after each attempt result is produced and before
        it is categorized, recorded, and fed to the lifecycle. It
        returns the (possibly amended) result: a relay that observed
        truncation or delivery failure must mark the result
        accordingly so accounting and retry decisions run on truth,
        not on headers. ``None`` (the default) skips delivery and
        preserves the existing record-only behavior. Even with
        delivery, success here records RESPONSE_STARTED then COMPLETED
        for the attempt, but never calls ``commit_output`` --
        downstream commitment is observed at the wire, not assumed.
        The optional ``output_committed`` probe reports exactly that
        wire observation (a zero-argument callable returning True once
        downstream headers or bytes have been committed); when it
        fires, the coordinator records the commitment on the logical
        request so no later attempt can replay committed output.

        Safety rules: an UNKNOWN execution outcome terminates UNCERTAIN
        (exactly once, via the lifecycle) and is never replayed; pass
        ``lifecycle_v2=False`` only for the explicit legacy contract
        (UNKNOWN retries per the legacy transient policy, with
        double-execution risk); a truncated 2xx is a failure, never a
        completed success; the
        budget reservation settles on every exit path. ``retry_wait``
        spaces redispatches (callable or seconds); None keeps legacy
        timing until the call site wires ``lifecycle.retry_delay``.
        ``admission`` is the request-owned ``AdmissionHolder``: when
        present, each retry releases its physical ticket before the wait
        and re-admits after (direct re-admit parity), so at most one
        physical ticket is held per logical request at any time. None
        preserves the hold-ticket behavior for callers that own admission
        elsewhere (unit tests).
        """
        from gateway.lifecycle import (
            LogicalRequest,
            RequestState,
        )
        from gateway.providers.execution import execute_attempt

        options = ExecutionOptions(
            timeout=timeout,
            max_attempts=max_attempts,
            idempotent=idempotent,
            policy=policy,
            provider_supports_retry=provider_supports_retry,
            retry_total_seconds=retry_total_seconds,
            adapter_terminal_detection=adapter_terminal_detection,
            lifecycle_v2=lifecycle_v2,
            guard_fuse_enabled=guard_fuse_enabled,
            stub_retry_budget=stub_retry_budget,
        )
        run_attempt = execute or execute_attempt
        logical = LogicalRequest(request_id=plan.logical_request_id)
        route_name = (
            getattr(getattr(plan, "route", None), "environment", "") or "")
        # Admission was acquired by stage 3b before this runs; these
        # transitions only record the already-authorized path.
        logical.transition(
            RequestState.AUTHORIZED, "coordinator: identity authorized")
        logical.transition(
            RequestState.ROUTED, "coordinator: executable target bound")
        logical.pin_selection(
            route_name, credential_id or "", credential_version or "")
        logical.transition(
            RequestState.QUEUED, "coordinator: admission acquired")
        logical.transition(
            RequestState.ADMITTED, "coordinator: execution starting")
        state = ExecutionState(logical=logical,
                               current_reservation=reservation)

        adapter_name = getattr(adapter, "name", "unknown") or "unknown"
        # Hoisted out of the hot attempt path: feature validation input
        # is fixed for the whole logical request.
        features = tuple(required_features or ())
        # P0-01: strikes of classified warmup stubs this logical
        # request (fuse-only no-progress verdicts charge only the
        # guard's own backstop, never this counter -- legacy parity).
        # One monotonic budget covers queue time, the first provider attempt,
        # backoff, re-admission, and later attempts. The handler records the
        # logical request start before admission; direct coordinator callers
        # start the same budget here.
        request_started_s = time.monotonic()
        if log_entry is not None:
            try:
                recorded_start = float(
                    getattr(log_entry, "monotonic_started", 0.0) or 0.0)
                if recorded_start > 0:
                    request_started_s = recorded_start
            except (TypeError, ValueError):
                pass
        retry_deadline_s: Any = (
            request_started_s + options.retry_total_seconds
            if options.retry_total_seconds > 0 else None)
        # Provenance for the terminal settlement: money may have moved
        # only when an attempt's evidence is not proven non-dispatch.
        # Unknown/None evidence counts as possibly executed (the
        # conservative direction); only NOT_SENT/NOT_EXECUTED prove
        # the provider never ran.
        # P0-03: one reservation does not authorize unlimited attempts.
        # The reservation that covered attempt N is reconciled before
        # attempt N+1 is authorized (see the retry branch); the terminal
        # settle below releases whatever hold is current then. The last
        # recorded ledger entry decides whether recorded spend already
        # accounts for the money (release) or uncertainty remains
        # (retain). ``terminal_override`` carries a money-state the
        # coarse outcome mapping cannot see (budget-denied retry after
        # fully recorded spend; re-admission abandon of a hold whose
        # attempt provably never dispatched).
        try:
            while True:
                from gateway.runtime.coordinator_attempt_preparation import (
                    prepare_next_attempt,
                )
                preparation = prepare_next_attempt(
                    logical=logical,
                    state=state,
                    options=options,
                    plan=plan,
                    route_name=route_name,
                    credential_id=credential_id,
                    credential_version=credential_version,
                    adapter_name=adapter_name,
                    target=target,
                    request=request,
                    cancel_check=cancel_check,
                    retry_deadline_s=retry_deadline_s,
                    log_entry=log_entry,
                    health_gate=getattr(
                        reservation, "go_dispatch_health_reason", None),
                )
                if not preparation.should_dispatch:
                    break
                physical = preparation.physical
                from gateway.runtime.coordinator_attempt_execution import (
                    run_prepared_attempt,
                )
                step = run_prepared_attempt(
                    coordinator=self,
                    plan=plan,
                    logical=logical,
                    state=state,
                    options=options,
                    preparation=preparation,
                    credential_id=credential_id,
                    credential_version=credential_version,
                    adapter=adapter,
                    target=target,
                    request=request,
                    credential=credential,
                    required_features=features,
                    deadline_monotonic=retry_deadline_s,
                    max_body_bytes=max_body_bytes,
                    max_stream_bytes=max_stream_bytes,
                    budget_ownership=budget_ownership,
                    run_attempt=run_attempt,
                    deliver=deliver,
                    output_committed=output_committed,
                    log_entry=log_entry,
                )
                if not step.should_retry:
                    break
                _decision = step.retry_decision
                result = state.latest_result
                from gateway.runtime.coordinator_retry import (
                    RetryContext, authorize_retry,
                )
                transition = authorize_retry(RetryContext(
                    logical=logical,
                    physical=physical,
                    plan=plan,
                    current_reservation=state.current_reservation,
                    recorded_entry=state.recorded_entry,
                    last_result=state.latest_result,
                    result=result,
                    decision=_decision,
                    retry_wait=retry_wait,
                    retry_wait_observed=retry_wait_observed,
                    cancel_check=cancel_check,
                    admission=admission,
                    retry_deadline_s=retry_deadline_s,
                    log_entry=log_entry,
                    terminal_override=state.terminal_override,
                    authorize_retry_attempt=self._authorize_retry_attempt,
                    money_is_resolved=self._money_is_resolved,
                    reenter_for_retry=self._reenter_for_retry,
                ))
                state.current_reservation = transition.current_reservation
                state.terminal_override = transition.terminal_override
                if transition.continue_attempts:
                    continue
                state.terminal_disposition = transition.outcome
                state.terminal_reason = transition.reason
                break
        finally:
            self._finalize_execution(
                plan=plan,
                state=state,
                budget_ownership=budget_ownership,
            )
        return LogicalOutcome(
            status=state.terminal_disposition,
            result=state.latest_result,
            attempts=state.attempt_count,
            attempt_ids=tuple(state.attempt_ids),
            reason=state.terminal_reason,
        )

    def _finalize_execution(
        self,
        *,
        plan: RequestPlan,
        state: ExecutionState,
        budget_ownership: Any,
    ) -> None:
        """Compatibility seam delegating to terminal settlement authority."""
        from gateway.runtime.coordinator_terminal import settle_terminal_execution

        settle_terminal_execution(
            plan=plan,
            state=state,
            budget_ownership=budget_ownership,
            settle_budget=self.settle_budget,
            settlement_for=self._settlement_for,
            money_is_resolved=self._money_is_resolved,
        )
