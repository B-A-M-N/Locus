from __future__ import annotations

import time
from dataclasses import dataclass, replace
from typing import Any, Optional

from gateway.runtime.context import (
    RequestPlan, RequestResources, RuntimeGeneration, new_logical_request_id,
)
from gateway.runtime.coordinator_support import *  # shared protocol helpers
from gateway.runtime.coordinator_support import _attempt_category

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
        idempotent: bool = True,
        policy: str = "default",
        provider_supports_retry: bool = True,
        reservation: Any = None,
        budget_ownership: Any = None,
        credential_id: str = "",
        credential_version: str = "",
        cancel_check: Any = None,
        execute: Any = None,
        retry_wait: Any = None,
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
            ExecutionOutcome,
            LogicalRequest,
            ReplayBlocked,
            RequestState,
            TerminalAlreadyRecorded,
        )
        from gateway.providers.base import (
            AdapterCapabilitiesError,
            PreDispatchValidationError,
            ProviderError,
            ProviderErrorKind,
        )
        from gateway.providers.execution import AttemptResult, execute_attempt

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

        adapter_name = getattr(adapter, "name", "unknown") or "unknown"
        # Hoisted out of the hot attempt path: feature validation input
        # is fixed for the whole logical request.
        features = tuple(required_features or ())
        outcome = "failed"
        reason = "no attempts executed"
        last_result: Any = None
        # P0-01: strikes of classified warmup stubs this logical
        # request (fuse-only no-progress verdicts charge only the
        # guard's own backstop, never this counter -- legacy parity).
        stub_strikes = 0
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
            request_started_s + retry_total_seconds
            if retry_total_seconds > 0 else None)
        attempt_ids: list = []
        # Provenance for the terminal settlement: money may have moved
        # only when an attempt's evidence is not proven non-dispatch.
        # Unknown/None evidence counts as possibly executed (the
        # conservative direction); only NOT_SENT/NOT_EXECUTED prove
        # the provider never ran.
        may_have_executed = False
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
        current_reservation = reservation
        recorded_entry: Any = None
        terminal_override: Any = None
        try:
            while True:
                if cancel_check is not None and cancel_check():
                    logical.cancel("cancel requested before next attempt")
                    outcome, reason = "cancelled", "cancel requested"
                    break
                if logical.cancellation_requested:
                    logical.cancel("cancellation requested")
                    outcome, reason = "cancelled", "cancellation requested"
                    break
                if (retry_deadline_s is not None
                        and time.monotonic() >= retry_deadline_s):
                    outcome = "failed"
                    reason = "end-to-end request budget expired before dispatch"
                    break
                try:
                    physical = logical.begin_attempt()
                except ReplayBlocked:
                    # Committed output must never replay: the last
                    # result stands as the terminal truth. The attempt
                    # provably executed (commitment implies dispatch),
                    # so uncertain liability is retained, never erased.
                    may_have_executed = True
                    break
                attempt_id = physical_attempt_id(
                    plan.logical_request_id, physical.number)
                attempt_ids.append(attempt_id)
                # Authoritative dispatch authorization (P0): the final
                # boundary before a physical upstream attempt. A route
                # disabled after credential acquisition and admission
                # still denies THIS dispatch -- each retry re-checks,
                # so a disable issued mid-retry takes effect on the
                # next attempt. Already-authorized in-flight attempts
                # settle normally; denial is for new dispatches only.
                # Proven pre-dispatch refusal: no ledger dispatch
                # marker, no socket, evidence NOT_SENT, no replay.
                from gateway.credentials.route_state import (
                    RouteDisabledError as _RouteDisabled,
                    disable_version as _route_version,
                    require_route_enabled as _require_route,
                )
                try:
                    dispatch_generation = (
                        _require_route(route_name)
                        if (route_name or "").strip() else 0)
                except _RouteDisabled as exc:
                    result = AttemptResult(
                        adapter_name=adapter_name,
                        target=target,
                        request=request,
                        error=ProviderError(
                            kind=ProviderErrorKind.ROUTE_DISABLED,
                            message="refused before dispatch: %s" % (exc,),
                        ),
                        evidence=ExecutionOutcome.NOT_SENT,
                        route_disable_generation=(
                            _route_version(route_name)),
                    )
                    last_result = result
                    reason = ("route disabled, no dispatch: %s"
                              % (result.error.message,))
                    if log_entry is not None:
                        try:
                            log_entry.gateway_error_code = (
                                "ROUTE_DISABLED")
                            log_entry.retry_decision = (
                                "no_retry_route_disabled")
                        except Exception:
                            pass
                    try:
                        logical.transition(
                            RequestState.FAILED,
                            "route disabled before dispatch; no replay")
                    except Exception:
                        pass
                    outcome = "failed"
                    break
                # P0-1: recheck credential eligibility against the BOUND
                # identity before every dispatch, including retries. A
                # provider-confirmed exhaustion recorded after the
                # initial check (or during an earlier attempt) must
                # stop the next attempt locally: no ledger dispatch
                # marker, no socket, evidence NOT_SENT, no replay.
                # Empty credential_id means a legacy/test caller that
                # never bound an identity: nothing to recheck.
                _cred_id = credential_id or ""
                if _cred_id:
                    try:
                        from gateway.credentials.health import (
                            default_registry as _health_registry)
                        _ck_ok, _ck_state, _ck_detail = (
                            _health_registry().dispatchable(
                                _cred_id,
                                credential_version=credential_version or None))
                    except Exception:
                        _ck_ok, _ck_state, _ck_detail = True, "", ""
                    if not _ck_ok:
                        result = AttemptResult(
                            adapter_name=adapter_name,
                            target=target,
                            request=request,
                            error=ProviderError(
                                kind=ProviderErrorKind
                                .CREDENTIAL_UNAVAILABLE,
                                message=(
                                    "refused before dispatch: "
                                    "credential %s is %s: %s"
                                    % (_cred_id, _ck_state,
                                       _ck_detail)),
                            ),
                            evidence=ExecutionOutcome.NOT_SENT,
                        )
                        last_result = result
                        reason = ("credential ineligible, no dispatch: "
                                  "%s" % (result.error.message,))
                        if log_entry is not None:
                            try:
                                log_entry.gateway_error_code = (
                                    "CREDENTIAL_UNAVAILABLE")
                                log_entry.retry_decision = (
                                    "no_retry_credential_unavailable")
                            except Exception:
                                pass
                        try:
                            logical.transition(
                                RequestState.FAILED,
                                "credential ineligible before dispatch; "
                                "no replay")
                        except Exception:
                            pass
                        outcome = "failed"
                        break
                attempt_timeout = timeout
                if retry_deadline_s is not None:
                    remaining_s = retry_deadline_s - time.monotonic()
                    if remaining_s <= 0:
                        logical.complete_attempt(
                            physical, status=0,
                            outcome_category="request_deadline",
                            execution_outcome=ExecutionOutcome.NOT_SENT)
                        outcome = "failed"
                        reason = (
                            "end-to-end request budget expired before dispatch")
                        break
                    attempt_timeout = min(float(timeout), remaining_s)
                self.note_attempt_dispatch(
                    plan, attempt_id=attempt_id,
                    # P0-02: the marker must cite the reservation that
                    # actually authorized THIS attempt (reauthorized on
                    # retry), never the original logical reservation.
                    reservation=current_reservation)
                if budget_ownership is not None:
                    # P0-03: dispatch is now possible; scope cleanup
                    # from here on retains uncertain liability instead
                    # of proving non-execution.
                    budget_ownership.mark_dispatched()
                try:
                    result = run_attempt(
                        adapter=adapter,
                        target=target,
                        request=request,
                        credential=credential,
                        required_features=features,
                        timeout=attempt_timeout,
                        deadline_monotonic=retry_deadline_s,
                        max_body_bytes=max_body_bytes,
                        max_stream_bytes=max_stream_bytes,
                        adapter_terminal_detection=adapter_terminal_detection,
                    )
                except (AdapterCapabilitiesError,
                        PreDispatchValidationError) as exc:
                    # Proven pre-dispatch refusal: no socket was opened,
                    # so non-dispatch is certain. Local failure, no replay.
                    kind = (ProviderErrorKind.CAPABILITY_ERROR
                            if isinstance(exc, AdapterCapabilitiesError)
                            else ProviderErrorKind.INVALID_REQUEST)
                    result = AttemptResult(
                        adapter_name=adapter_name,
                        target=target,
                        request=request,
                        error=ProviderError(
                            kind=kind,
                            message="refused before dispatch: %s" % (exc,),
                        ),
                        evidence=ExecutionOutcome.NOT_SENT,
                    )
                except Exception as exc:
                    # The boundary raised AFTER (or around) an unknown
                    # dispatch point: conservative UNKNOWN, never NOT_SENT.
                    result = AttemptResult(
                        adapter_name=adapter_name,
                        target=target,
                        request=request,
                        error=ProviderError(
                            kind=ProviderErrorKind.UNKNOWN,
                            message="attempt raised: %s: %s" % (
                                type(exc).__name__, exc),
                        ),
                        evidence=ExecutionOutcome.UNKNOWN,
                    )
                deliver_error = ""
                if deliver is not None:
                    try:
                        amended = deliver(
                            attempt_id=attempt_id,
                            attempt_number=physical.number,
                            result=result,
                        )
                    except Exception as exc:
                        # C1-02: a delivery/observation failure must
                        # not rewrite the attempt's execution history.
                        # The adapter-produced result stands (its
                        # evidence still drives dispatch truth below);
                        # the delivery failure is recorded in the
                        # reason and never settles as proven
                        # non-execution.
                        deliver_error = "%s: %s" % (
                            type(exc).__name__, exc)
                        amended = None
                    if amended is not None:
                        result = amended
                # Pin the authorizing policy generation on the final
                # result (delivery may have replaced the object above):
                # dispatch records cite the exact route-policy version
                # that authorized this attempt. Best-effort; never
                # breaks the attempt record.
                try:
                    if getattr(result, "route_disable_generation", 0) in (
                            0, None):
                        result.route_disable_generation = (
                            dispatch_generation)
                except Exception:
                    pass
                if output_committed is not None:
                    try:
                        committed = bool(output_committed())
                    except Exception:
                        # The wire observation itself failed: commitment
                        # is UNCERTAIN, and uncertain commitment never
                        # permits replay. Assume committed (block any
                        # further attempt) rather than risk
                        # double-delivering bytes the downstream may
                        # already hold.
                        committed = True
                    if committed:
                        try:
                            logical.commit_output(
                                "downstream output committed")
                        except (TerminalAlreadyRecorded, ReplayBlocked):
                            pass
                        except Exception:
                            # C1-02: the commitment record itself
                            # failed -- lifecycle state is now
                            # untrustworthy, so no further attempt may
                            # dispatch. Terminal UNCERTAIN retains the
                            # liability; last_result carries the
                            # adapter truth for the outcome.
                            last_result = result
                            outcome = "uncertain"
                            reason = ("output-commitment recording "
                                      "failed; no further attempts")
                            break
                last_result = result
                evidence_name = getattr(
                    getattr(result, "evidence", None), "name",
                    getattr(result, "evidence", None))
                if evidence_name not in ("NOT_SENT", "NOT_EXECUTED"):
                    may_have_executed = True
                category = _attempt_category(result)
                succeeded = (
                    result.error is None
                    and 200 <= int(result.status or 0) < 300
                    and not result.terminal_incomplete
                )
                try:
                    # Credential-scoped health: a provider-confirmed
                    # quota/auth rejection marks THAT key unavailable
                    # for new dispatches (other keys unaffected); a
                    # success clears a transient cooldown -- but only
                    # when this attempt started at or after the last
                    # state change, so an older in-flight success can
                    # never clear a newer cooldown.
                    # Best-effort: never breaks the attempt record.
                    from gateway.credentials.health import default_registry
                    _err_kind = getattr(
                        getattr(getattr(result, "error", None),
                                "kind", None), "value", "") or ""
                    if _err_kind in ("quota_exhausted", "auth_failure",
                                     "rate_limited") or succeeded:
                        # P0-1: record against the BOUND identity only.
                        # The old env-var guess is removed: an empty
                        # credential_id means a legacy/test caller with
                        # no bound identity, and inventing one here
                        # would attribute one credential's exhaustion
                        # to an unrelated identity sharing the
                        # environment. No identity: no health update.
                        _identity = credential_id or ""
                        if _identity:
                            _registry = default_registry()
                            if _err_kind == "quota_exhausted":
                                _registry.mark_exhausted(
                                    _identity,
                                    "provider reported quota exhaustion",
                                    credential_version=(
                                        credential_version or None))
                            elif _err_kind == "auth_failure":
                                _registry.mark_auth_failed(
                                    _identity,
                                    "provider rejected the credential",
                                    credential_version=(
                                        credential_version or None))
                            elif _err_kind == "rate_limited":
                                _retry_after = 60.0
                                try:
                                    _retry_after = float(
                                        getattr(result.error, "retry_after",
                                                60.0) or 60.0)
                                except (TypeError, ValueError):
                                    _retry_after = 60.0
                                _registry.mark_rate_limited(
                                    _identity, retry_after_s=_retry_after,
                                    credential_version=(
                                        credential_version or None))
                            elif succeeded:
                                _registry.note_success(
                                    _identity,
                                    observed_at=getattr(
                                        physical, "started_at", None),
                                    credential_version=(
                                        credential_version or None))
                except Exception:
                    pass
                try:
                    logical.complete_attempt(
                        physical,
                        status=result.status or None,
                        outcome_category=category,
                        execution_outcome=result.evidence,
                    )
                    recorded_entry = self.record_attempt_result(
                        plan,
                        result,
                        attempt_id=attempt_id,
                        credential_id=credential_id,
                        credential_version=credential_version,
                        attempt=physical.number,
                        # Waste is about outcome, not order: failed
                        # attempts (including the first) are waste; the
                        # attempt that produces the useful response is
                        # not.
                        wasted=(not succeeded),
                    )
                except Exception as exc:
                    # C1-02: lifecycle finalization or usage
                    # persistence failed after a possible dispatch.
                    # Terminal UNCERTAIN (liability retained, never
                    # proven non-execution) on untrustworthy outcome
                    # state -- never a retry, never non-execution.
                    outcome = "uncertain"
                    reason = ("attempt outcome recording failed: %s: "
                              "%s" % (type(exc).__name__, exc))
                    break
                if succeeded:
                    if deliver_error:
                        # P1-03: upstream succeeded but downstream
                        # delivery failed. The provider truth stands --
                        # the attempt record, usage and spend above are
                        # already persisted and provider-health success
                        # was already observed -- but the logical
                        # request did NOT complete end-to-end. Never
                        # retry: downstream commitment is possible or
                        # uncertain, so redispatch could double-deliver.
                        logical.transition(
                            RequestState.RESPONSE_STARTED,
                            "upstream response accepted",
                        )
                        logical.transition(
                            RequestState.FAILED,
                            "downstream delivery failed: %s"
                            % deliver_error[:200],
                        )
                        outcome, reason = (
                            "failed",
                            "delivery failed: %s (upstream %s accepted)"
                            % (deliver_error, result.status),
                        )
                        break
                    logical.transition(
                        RequestState.RESPONSE_STARTED,
                        "upstream response accepted",
                    )
                    logical.transition(
                        RequestState.COMPLETED,
                        "attempt %d completed" % physical.number,
                    )
                    outcome, reason = "completed", ""
                    break
                if result.terminal_incomplete:
                    reason = ("truncated upstream response "
                              "(status=%s)" % (result.status,))
                else:
                    reason = (
                        result.error.message if result.error is not None
                        else "upstream failure (status=%s)" % (result.status,)
                    )
                if deliver_error:
                    # C1-02: keep provider execution and downstream
                    # delivery outcomes separate -- the upstream truth
                    # above stands, the delivery failure is appended,
                    # never substituted.
                    reason = (("%s; delivery failed: %s"
                               % (reason, deliver_error))
                              if reason else
                              "delivery failed: %s" % deliver_error)
                if (getattr(getattr(getattr(result, "error", None),
                                    "kind", None), "value", "")
                        == "incomplete_response"):
                    # An explicit provider terminal says execution occurred
                    # but did not complete. Never replay it, including when
                    # the client is idempotent or legacy unknown-retry is on.
                    if log_entry is not None:
                        try:
                            log_entry.retry_decision = "no_retry_incomplete"
                            log_entry.gateway_error_code = (
                                "UPSTREAM_RESPONSE_INCOMPLETE")
                        except Exception:
                            pass
                    try:
                        logical.transition(
                            RequestState.FAILED,
                            "provider returned an incomplete terminal response")
                    except Exception:
                        pass
                    outcome, reason = (
                        "failed", "UPSTREAM_RESPONSE_INCOMPLETE: " + reason)
                    break
                stub_reason = ""
                guard_verdict = getattr(result, "guard_verdict", None)
                if (guard_verdict is not None and bool(
                        getattr(guard_verdict, "no_progress", False))):
                    # P0-01: non-progressing completion (classified
                    # warmup stub or unclassified no-progress). Never
                    # a success even at HTTP 200. The fuse tier trips
                    # first, then the stub budget bites; otherwise fall
                    # through to the standard retry machinery (nothing
                    # was committed downstream on the precommit path,
                    # and "transport" stays retryable).
                    try:
                        committed_now = (
                            bool(output_committed())
                            if output_committed is not None else False)
                    except Exception:
                        # Uncertain commitment never replays.
                        committed_now = True
                    stub_reason = str(
                        getattr(guard_verdict, "stub_reason", "")
                        or "")
                    if log_entry is not None:
                        try:
                            if stub_reason:
                                log_entry.stub_reason = stub_reason
                            log_entry.guard_disposition = str(
                                getattr(guard_verdict, "disposition",
                                        "") or "")
                            log_entry.guard_detector = str(
                                getattr(guard_verdict, "detector", "")
                                or "")
                            log_entry.guard_fingerprint = str(
                                getattr(guard_verdict, "fingerprint",
                                        "") or "")
                            log_entry.guard_reason = str(
                                getattr(guard_verdict, "guard_reason",
                                        "") or "")
                            try:
                                attempts_rec = getattr(
                                    log_entry, "physical_attempts",
                                    None) or []
                                if attempts_rec:
                                    last_rec = attempts_rec[-1]
                                    if (stub_reason and not last_rec.get(
                                            "stub_reason")):
                                        last_rec["stub_reason"] = (
                                            stub_reason)
                                    if not last_rec.get(
                                            "guard_disposition"):
                                        last_rec["guard_disposition"] = (
                                            log_entry.guard_disposition)
                                        last_rec["guard_detector"] = (
                                            log_entry.guard_detector)
                            except Exception:
                                pass
                        except Exception:
                            pass
                    from gateway.streaming import is_local_precommit_failure
                    if not committed_now and is_local_precommit_failure(guard_verdict):
                        logical.transition(RequestState.FAILED,
                                           "local precommit failure; no replay")
                        outcome, reason = (
                            "failed", "GATEWAY_PRECOMMIT_FAILED: "
                            "unclassified upstream completion; no replay")
                        break
                    if committed_now:
                        # Committed output can never replay: terminal
                        # failure, spend already recorded above.
                        try:
                            logical.transition(
                                RequestState.FAILED,
                                "non-progressing completion after "
                                "downstream commitment")
                        except Exception:
                            pass
                        outcome, reason = (
                            "failed",
                            "non-progressing completion after downstream "
                            "commitment; not replayed",
                        )
                        break
                    if (bool(getattr(guard_verdict, "tripped", False))
                            and guard_fuse_enabled):
                        try:
                            logical.transition(
                                RequestState.FAILED,
                                "runaway fuse tripped")
                        except Exception:
                            pass
                        wasted = 0
                        try:
                            wasted = int(getattr(
                                guard_verdict, "wasted_tokens", 0)
                                or 0)
                        except Exception:
                            wasted = 0
                        if log_entry is not None:
                            try:
                                log_entry.fuse_tripped = True
                                log_entry.fuse_wasted_tokens = wasted
                                log_entry.retry_decision = "fuse_tripped"
                                log_entry.failure_category = (
                                    "provider_stub_runaway")
                                log_entry.final_gateway_outcome = (
                                    "suspended_runaway")
                            except Exception:
                                pass
                        outcome, reason = (
                            "failed",
                            "GATEWAY_RUNAWAY_NO_PROGRESS: runaway "
                            "no-progress backstop tripped",
                        )
                        break
                    if stub_reason:
                        stub_strikes += 1
                        if stub_strikes >= max(
                                1, int(stub_retry_budget or 0)):
                            budget = max(
                                1, int(stub_retry_budget or 0))
                            try:
                                logical.transition(
                                    RequestState.FAILED,
                                    "stub budget exhausted")
                            except Exception:
                                pass
                            if log_entry is not None:
                                try:
                                    log_entry.retry_decision = (
                                        "stub_budget_exhausted")
                                    log_entry.failure_category = (
                                        "provider_stub")
                                    log_entry.upstream_outcome = (
                                        "stub_budget_exhausted")
                                    log_entry.final_gateway_outcome = (
                                        "stub_budget_exhausted")
                                    log_entry.error = (
                                        "provider returned %s %d "
                                        "times; refusing further "
                                        "attempts"
                                        % (stub_reason, budget))
                                    try:
                                        attempts_rec = getattr(
                                            log_entry,
                                            "physical_attempts",
                                            None) or []
                                        if attempts_rec and not (
                                                attempts_rec[-1].get(
                                                    "retry_decision")):
                                            attempts_rec[-1][
                                                "retry_decision"] = (
                                                "stub_budget_exhausted")
                                    except Exception:
                                        pass
                                except Exception:
                                    pass
                            outcome, reason = (
                                "failed",
                                "GATEWAY_PROVIDER_STUB: provider "
                                "returned %s %d times; refusing "
                                "further attempts"
                                % (stub_reason, budget),
                            )
                            break
                    # Strike/fuse budgets allow another attempt: the
                    # standard lifecycle + re-admission machinery below
                    # authorizes it (or refuses with its own typed
                    # outcome).
                verdict, _decision = self.decide_after_failure(
                    logical,
                    physical,
                    idempotent=idempotent,
                    provider_supports_retry=provider_supports_retry,
                    policy=policy,
                    max_attempts=max_attempts,
                    lifecycle_v2=lifecycle_v2,
                )
                if stub_reason and verdict == "refuse":
                    # A no-progress completion is a classified provider
                    # response even when large-request retry policy is zero.
                    # Surface it as a gateway stub failure instead of
                    # collapsing it into the generic upstream-transport 502.
                    try:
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
                    outcome, reason = (
                        "failed",
                        "GATEWAY_PROVIDER_STUB: provider returned %s; "
                        "retry is unavailable for this request"
                        % stub_reason,
                    )
                    break
                if verdict == "retry":
                    # P0-03: money is cumulative across physical
                    # attempts. Reconcile attempt N (actuals are already
                    # in the ledger; uncertain exposure is retained as
                    # liability), then authorize attempt N+1 on top of
                    # everything recorded so far. A denial ends the
                    # logical request here -- no further physical attempt
                    # may dispatch on this reservation.
                    authorized = self._authorize_retry_attempt(
                        plan, current_reservation, recorded_entry,
                        last_result, physical.number)
                    if authorized == "unreconciled":
                        logical.transition(
                            RequestState.FAILED,
                            "budget reconcile failed for attempt %d; "
                            "accounting degraded, no further attempts"
                            % physical.number,
                        )
                        outcome, reason = (
                            "uncertain",
                            "budget reconciliation failed; accounting "
                            "degraded, no further attempts dispatched",
                        )
                        break
                    if authorized == "denied":
                        logical.transition(
                            RequestState.FAILED,
                            "retry denied: budget exhausted for attempt %d"
                            % (physical.number + 1),
                        )
                        outcome, reason = (
                            "abandoned",
                            "GATEWAY_RETRY_BUDGET_EXHAUSTED: "
                            "recorded spend plus the next attempt's "
                            "exposure exceeds the budget; attempt %d "
                            "not dispatched"
                            % (physical.number + 1),
                        )
                        if self._money_is_resolved(
                                last_result, recorded_entry):
                            # The finished attempt's spend is fully
                            # accounted (recorded actuals or proven
                            # non-execution): the terminal settle must
                            # release, not retain on top of the books.
                            from gateway.accounting.service import (
                                SettlementOutcome,
                            )
                            terminal_override = (
                                SettlementOutcome.COMPLETED)
                        break
                    reauthorized = (
                        authorized is not None
                        and authorized is not current_reservation)
                    if reauthorized:
                        current_reservation = authorized
                    # Direct re-admit parity (row 76): when the call
                    # site hands over admission ownership, the physical
                    # ticket is released BEFORE any wait and re-admitted
                    # after -- at most one ticket per logical request.
                    if admission is not None:
                        abandoned = self._reenter_for_retry(
                            logical=logical,
                            physical_number=physical.number,
                            result=result,
                            retry_wait=retry_wait,
                            cancel_check=cancel_check,
                            admission=admission,
                            retry_deadline_s=retry_deadline_s,
                            log_entry=log_entry,
                        )
                        if abandoned is not None:
                            outcome, reason = abandoned
                            if reauthorized:
                                # The fresh hold above covered an attempt
                                # that provably never dispatched
                                # (re-admission failed): release it as
                                # non-execution at terminal settle, never
                                # retain it as uncertain liability.
                                from gateway.accounting.service import (
                                    SettlementOutcome,
                                )
                                terminal_override = (
                                    SettlementOutcome
                                    .CONFIRMED_NOT_EXECUTED)
                            break
                        continue
                    # Retry Discipline: never hammer a failing upstream
                    # with a zero-delay redispatch. The wait itself is a
                    # policy input (lifecycle.retry_delay at the call
                    # site): a callable receives (attempt_number,
                    # decision) and returns seconds; a bare number sleeps
                    # that long. Default None preserves legacy timing
                    # until the call site wires the policy.
                    if retry_wait is not None:
                        wait_s = (retry_wait(physical.number, _decision)
                                  if callable(retry_wait) else retry_wait)
                        if retry_deadline_s is not None:
                            remaining_s = max(
                                0.0, retry_deadline_s - time.monotonic())
                            wait_s = min(float(wait_s or 0.0), remaining_s)
                        if wait_s and wait_s > 0:
                            time.sleep(wait_s)
                    continue
                if verdict == "uncertain":
                    outcome = "uncertain"
                    break
                logical.transition(
                    RequestState.FAILED,
                    "attempt %d failed: %s"
                    % (physical.number, reason[:200]),
                )
                outcome = "failed"
                break
        finally:
            from gateway.accounting.service import SettlementOutcome
            terminal = terminal_override or self._settlement_for(
                outcome, may_have_executed)
            if (terminal_override is None
                    and terminal == SettlementOutcome.UNCERTAIN_EXECUTION
                    and outcome != "uncertain"
                    and self._money_is_resolved(
                        last_result, recorded_entry)):
                # The last attempt's spend is fully accounted --
                # recorded actuals or proven non-execution -- so
                # retaining the estimate on top of the books would
                # double-count it. Release instead. (A lifecycle-
                # UNKNOWN outcome keeps its retain: the transport may
                # have moved money the books cannot see.)
                terminal = SettlementOutcome.COMPLETED
            if (terminal_override is None
                    and terminal == SettlementOutcome.COMPLETED
                    and outcome == "completed"
                    and current_reservation is not None
                    and not self._money_is_resolved(
                        last_result, recorded_entry)):
                # C1-03: a 2xx whose spend was never durably recorded
                # (missing/unpriced usage) must not release the hold
                # as COMPLETED. Retain the conservative exposure --
                # successful HTTP delivery is not proven financial
                # settlement. Observation-only requests (no
                # reservation) keep their legacy COMPLETED path.
                terminal = SettlementOutcome.UNCERTAIN_EXECUTION
            try:
                self.settle_budget(plan, current_reservation, terminal)
            finally:
                if budget_ownership is not None:
                    # P0-03: the coordinator settled (release or
                    # retained liability, both durable-or-degraded);
                    # scope cleanup from here on is a no-op and can
                    # never release a retained uncertain liability.
                    budget_ownership.mark_settled()
        return LogicalOutcome(
            status=outcome,
            result=last_result,
            attempts=len(attempt_ids),
            attempt_ids=tuple(attempt_ids),
            reason=reason,
        )
