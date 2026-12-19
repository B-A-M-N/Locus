"""Run and classify one authorized physical coordinator attempt."""

from __future__ import annotations

import collections
from dataclasses import dataclass, replace as _dc_replace
import threading
import time
from typing import Any, Dict

from gateway.context.characterization import characterize_serialized_provider_request
from gateway.lifecycle import RequestState
from gateway.providers.transport_backend import (
    ManagedTransportAttempt,
    TransportExecutionContext,
)
from gateway.providers.transport_policy import TransportPolicy
from gateway.router.affinity import (
    CacheAffinityTarget,
    PhysicalAttemptCacheCandidate,
)
from gateway.router.cache_evidence import canonical_credential_cache_scope
from gateway.runtime.context import RequestPlan
from gateway.runtime.coordinator_attempt_record import record_attempt_outcome

_PHYSICAL_DISPATCH_LOCK = threading.Lock()
_PHYSICAL_DISPATCH_ACTIVE: Dict[str, int] = collections.defaultdict(int)


def make_target_dispatch_key(
    provider: str = "",
    account: str = "",
    environment: str = "",
    model: str = "",
    endpoint: str = "",
) -> str:
    """Build a canonical physical dispatch target key from pinned execution identities."""
    from gateway.router.target_identity import TargetIdentity, serialize_target_identity
    return serialize_target_identity(TargetIdentity(
        provider, account, environment, model, endpoint))


def _extract_dispatch_target_identity(
    plan: Any, target: Any, request: Any = None, coordinator: Any = None
) -> Tuple[str, str, str, str, str]:
    """Extract (provider, account, environment, executable_model, endpoint) from execution context."""
    # 1. Provider
    provider = ""
    if target is not None:
        provider = getattr(target, "provider", "") or ""
    if not provider and plan is not None:
        provider = getattr(plan, "target_provider", "") or getattr(plan, "route_provider", "") or ""
    if not provider and coordinator is not None:
        provider = (
            getattr(coordinator, "provider_id", "")
            or getattr(getattr(coordinator, "config", None), "provider_id", "")
            or ""
        )

    # 2. Account
    account = ""
    if target is not None:
        account = getattr(target, "account", "") or ""
    if not account and plan is not None:
        route = getattr(plan, "route", None)
        if route is not None:
            account = getattr(route, "account", "") or ""
    if not account and coordinator is not None:
        account = getattr(coordinator, "account", "") or ""

    # 3. Environment
    environment = ""
    if target is not None:
        environment = getattr(target, "environment", "") or ""
    if not environment and plan is not None:
        route = getattr(plan, "route", None)
        if route is not None:
            environment = getattr(route, "environment", "") or ""
    if not environment and coordinator is not None:
        environment = getattr(coordinator, "environment", "") or ""

    # 4. Executable model
    model = ""
    if target is not None:
        model = (
            getattr(target, "model_id", "")
            or getattr(target, "model", "")
            or getattr(target, "registry_model", "")
            or ""
        )
    if not model and plan is not None:
        model = (
            getattr(plan, "upstream_model_id", "")
            or getattr(plan, "target_model", "")
            or getattr(plan, "route_model", "")
            or ""
        )
    if not model and target is not None:
        model = getattr(target, "name", "") or ""

    # 5. Endpoint / forwarded path
    endpoint = ""
    if target is not None:
        endpoint = getattr(target, "forwarded_path", "") or getattr(target, "endpoint", "") or ""
    if not endpoint and request is not None:
        endpoint = getattr(request, "path", "") or getattr(request, "endpoint", "") or ""
    if not endpoint and plan is not None:
        route = getattr(plan, "route", None)
        if route is not None:
            endpoint = getattr(route, "endpoint", "") or getattr(route, "forwarded_path", "") or ""

    return str(provider or ""), str(account or ""), str(environment or ""), str(model or ""), str(endpoint or "")


def _get_target_dispatch_key(plan: Any, target: Any, request: Any = None, coordinator: Any = None) -> str:
    prov, acc, env, mod, ep = _extract_dispatch_target_identity(plan, target, request, coordinator)
    return make_target_dispatch_key(prov, acc, env, mod, ep)


def _track_physical_dispatch_start(key: str, coordinator: Any = None) -> int:
    with _PHYSICAL_DISPATCH_LOCK:
        _PHYSICAL_DISPATCH_ACTIVE[key] += 1
        current = _PHYSICAL_DISPATCH_ACTIVE[key]
        if coordinator is not None:
            c_counts = getattr(coordinator, "_active_physical_dispatches", None)
            if c_counts is None:
                c_counts = collections.defaultdict(int)
                setattr(coordinator, "_active_physical_dispatches", c_counts)
            c_counts[key] = current
        return current


def _track_physical_dispatch_end(key: str, coordinator: Any = None) -> None:
    with _PHYSICAL_DISPATCH_LOCK:
        if key in _PHYSICAL_DISPATCH_ACTIVE:
            _PHYSICAL_DISPATCH_ACTIVE[key] -= 1
            if _PHYSICAL_DISPATCH_ACTIVE[key] <= 0:
                _PHYSICAL_DISPATCH_ACTIVE.pop(key, None)
        if coordinator is not None:
            c_counts = getattr(coordinator, "_active_physical_dispatches", None)
            if c_counts is not None and key in c_counts:
                c_counts[key] -= 1
                if c_counts[key] <= 0:
                    c_counts.pop(key, None)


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
    attempt_id: str = "", credential_version: str = "",
) -> AttemptDispatch:
    """Invoke one already-authorized physical attempt; never retries."""
    from gateway.runtime.coordinator_dispatch import invoke_attempt

    # LOC-R31-015: Propagate pinned generation transport backend, Vector socket,
    # expected UID, and typed TransportExecutionContext into invoke_attempt.
    gen = getattr(plan, "generation", None)
    gen_cfg = getattr(gen, "config", None) if gen is not None else None
    tb = str(
        getattr(gen, "transport_backend", None)
        or getattr(gen_cfg, "transport_backend", "python")
        or "python"
    ).strip().lower()
    # LOC-R35-010: read the CANONICAL generation fields. The pinned
    # generation publishes vector_transport_socket / _expected_uid; the
    # shorter names are backend kwargs used only at the invoke boundary.
    # Explicit `is None` handling keeps a pinned UID of 0 meaningful.
    gen_socket = getattr(gen, "vector_transport_socket", None)
    gen_uid = getattr(gen, "vector_transport_expected_uid", None)
    if gen_socket is None:
        gen_socket = getattr(gen_cfg, "vector_transport_socket", None)
    if gen_uid is None:
        gen_uid = getattr(gen_cfg, "vector_transport_expected_uid", None)
    vec_socket = str(gen_socket or "") or None
    vec_uid = gen_uid
    transport_context = None
    if tb in {"vector", "shadow"}:
        eff_policy = (
            getattr(adapter, "_transport_policy", None)
            or getattr(gen_cfg, "transport_policy", None)
            or TransportPolicy(allow_http=False, follow_redirects=False, use_environment_proxies=False)
        )
        eff_deadline = (
            float(deadline_monotonic)
            if deadline_monotonic is not None
            else (time.monotonic() + float(timeout or 60.0))
        )
        m_attempt = ManagedTransportAttempt(
            logical_request_id=str(getattr(plan, "logical_request_id", "") or ""),
            attempt_id=str(attempt_id or getattr(physical, "attempt_id", "") or ""),
            runtime_generation=int(getattr(gen, "generation", 0) or 0),
            provider=str(getattr(target, "provider", "") or ""),
            account=str(getattr(target, "account", "") or ""),
            model=str(getattr(target, "model_id", "") or getattr(plan, "target_model", "") or ""),
            credential_version=str(credential_version or getattr(credential, "version", "") or ""),
            deadline_monotonic=eff_deadline,
            max_response_bytes=int(max_body_bytes or 8 * 1024 * 1024),
            max_stream_bytes=int(max_stream_bytes or 32 * 1024 * 1024),
        )
        transport_context = TransportExecutionContext(
            attempt=m_attempt,
            transport_policy=eff_policy,
            timeout_seconds=float(timeout or 60.0),
            stream=bool(getattr(request, "stream", False)),
            synthetic_comparison=(tb == "shadow"),
        )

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
        transport_backend=tb,
        vector_socket=vec_socket,
        vector_expected_uid=vec_uid,
        transport_context=transport_context,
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
    # LOC-R31-004 / LOC-R32-005: Propagate actual bound credential lineage AND
    # typed immutable PhysicalAttemptCacheCandidate onto ExecutionState (replaced
    # on each attempt/retry so terminal learning binds ONLY the completed attempt).
    try:
        state.credential_id = credential_id or ""
        state.credential_version = credential_version or ""
        base_cand = getattr(plan, "affinity_candidate", None)
        sid = (
            getattr(base_cand, "client_session_id", "")
            or getattr(plan, "session_id", "")
            or ""
        )
        if sid:
            cred_scope = canonical_credential_cache_scope(credential_id, credential_version)
            pred_obj = getattr(plan, "cache_prediction", None)
            pred_tok = (
                getattr(pred_obj, "expected_reusable_tokens", None)
                if pred_obj is not None
                else None
            )
            state.physical_cache_candidate = PhysicalAttemptCacheCandidate(
                logical_request_id=str(getattr(plan, "logical_request_id", "") or ""),
                attempt_id=str(attempt_id or ""),
                principal_name=str(
                    getattr(base_cand, "principal_name", "")
                    or getattr(getattr(plan, "principal", None), "name", "")
                    or ""
                ),
                model_key=str(
                    getattr(base_cand, "model_key", "")
                    or getattr(plan, "route_model", "")
                    or model_id
                ),
                client_session_id=str(sid),
                target=CacheAffinityTarget(
                    provider=str(provider or ""),
                    account=str(account or ""),
                    model_id=str(model_id or ""),
                    registry_model=str(
                        getattr(target, "registry_model", "")
                        or getattr(plan, "target_model", "")
                        or model_id
                    ),
                    credential_lineage=cred_scope,
                ),
                credential_cache_scope=cred_scope,
                serialized_prefix=getattr(plan, "prefix_characterization", None),
                predicted_reusable_tokens=pred_tok,
            )
    except Exception:
        pass

    provider, account, environment, model_id, endpoint = _extract_dispatch_target_identity(
        plan=plan, target=target, request=request, coordinator=coordinator
    )
    dispatch_key = make_target_dispatch_key(
        provider=provider,
        account=account,
        environment=environment,
        model=model_id,
        endpoint=endpoint,
    )

    if log_entry is not None:
        try:
            from gateway.observability.logentry import bounded_log_field
            # The canonical target must remain intact for outcome ownership,
            # while the dataclass field is serialized to JSONL and must stay
            # bounded. The private runtime attribute is deliberately dynamic
            # (not a dataclass field), so it is never written to the log.
            log_entry.dispatch_target_key = bounded_log_field(dispatch_key)
            log_entry._pinned_dispatch_target_key = dispatch_key
            if hasattr(log_entry, "account") and account and not getattr(log_entry, "account", ""):
                log_entry.account = account
            if hasattr(log_entry, "environment") and environment and not getattr(log_entry, "environment", ""):
                log_entry.environment = environment
            if getattr(log_entry, "admission_concurrency", None) is None:
                admission_owner = getattr(coordinator, "admission", None)
                ctl_fn = getattr(admission_owner, "controller", None)
                ctl = ctl_fn() if callable(ctl_fn) else admission_owner
                if ctl is not None and hasattr(ctl, "_active_by_model"):
                    model_key = ctl._model_key(model_id) if hasattr(ctl, "_model_key") else model_id
                    with getattr(ctl, "_condition", threading.Lock()):
                        log_entry.admission_concurrency = int(
                            ctl._active_by_model.get(model_key, 0) or 0
                        )
        except Exception:
            pass

    t_dispatch_start = time.monotonic()
    t_dispatch_end = None
    disp_conc = _track_physical_dispatch_start(dispatch_key, coordinator)
    if log_entry is not None:
        log_entry.dispatch_concurrency = disp_conc

    try:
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
            attempt_id=attempt_id,
            credential_version=credential_version,
        )
    finally:
        t_dispatch_end = time.monotonic()
        _track_physical_dispatch_end(dispatch_key, coordinator)

    try:
        if hasattr(dispatch, "result") and dispatch.result is not None:
            dispatch.result.dispatch_start_monotonic = t_dispatch_start
            dispatch.result.dispatch_end_monotonic = t_dispatch_end
            dispatch.result.dispatch_concurrency = disp_conc
            # LOC-R32-004: Bind provider-specific post-serialization prefix characterization
            # from the actual ProviderRequest built by the adapter onto the physical candidate.
            phys_cand = getattr(state, "physical_cache_candidate", None)
            prov_req = getattr(dispatch.result, "request", None)
            if phys_cand is not None and prov_req is not None:
                ser_prefix = characterize_serialized_provider_request(
                    prov_req,
                    adapter_name=adapter_name,
                    upstream_model=model_id,
                    principal_id=phys_cand.principal_name,
                    session_id=phys_cand.client_session_id,
                )
                if ser_prefix is not None:
                    state.physical_cache_candidate = _dc_replace(
                        phys_cand, serialized_prefix=ser_prefix
                    )
    except Exception:
        pass
    if log_entry is not None:
        try:
            log_entry.dispatch_start_monotonic = t_dispatch_start
            log_entry.dispatch_end_monotonic = t_dispatch_end
            log_entry.dispatch_concurrency = disp_conc
        except Exception:
            pass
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
