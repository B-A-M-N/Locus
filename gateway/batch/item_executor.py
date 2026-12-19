"""One-item batch admission, inference, and permit settlement."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Optional

from gateway.batch.job import (
    BatchRequestResult, JobUsageSummary, RequestOutcome, UsageFigure,
    UsageProvenance,
)
from gateway.router.affinity import (
    CacheAffinityCandidate,
    CacheAffinityTarget,
    extract_client_session_id,
    publish_successful_candidate,
)


@dataclass(frozen=True)
class BatchItemContext:
    """All pinned inputs needed to execute and settle one batch item."""

    controller: Any
    job_id: str
    index: int
    item: Mapping[str, Any]
    builder: Callable
    execute: Callable
    adapter: Any
    target: Any
    credential: Any
    queue_wait: float
    model_for_admission: Optional[str]
    priority: int
    client: str
    provider: str
    max_background_inflight: Optional[int]
    go_authority: Any
    capacity_mode: str
    environment: str
    runtime_generation: int
    policy_generation: int
    capacity_scope: Optional[Mapping[str, Any]]


class BatchItemExecutor:
    """Own one item's admission, provider call, and exactly-once cleanup."""

    def __init__(self, *, now: Callable[[], float],
                 job_cancel_requested: Callable[[str], bool],
                 acquire_provider_slot: Callable[..., Any],
                 release_provider_slot: Callable[[Any], None],
                 gateway_worker_id: Callable[[], str]) -> None:
        self._now = now
        self._job_cancel_requested = job_cancel_requested
        self._acquire_provider_slot = acquire_provider_slot
        self._release_provider_slot = release_provider_slot
        self._gateway_worker_id = gateway_worker_id

    def run(self, context: BatchItemContext) -> BatchRequestResult:
        controller = context.controller
        job_id = context.job_id
        index = context.index
        item = context.item
        builder = context.builder
        execute = context.execute
        adapter = context.adapter
        target = context.target
        credential = context.credential
        queue_wait = context.queue_wait
        model_for_admission = context.model_for_admission
        priority = context.priority
        client = context.client
        provider = context.provider
        max_background_inflight = context.max_background_inflight
        go_authority = context.go_authority
        capacity_mode = context.capacity_mode
        environment = context.environment
        runtime_generation = context.runtime_generation
        policy_generation = context.policy_generation
        capacity_scope = context.capacity_scope
        request = builder(index, item)
        model = str(getattr(request, "model", "") or "") or (model_for_admission or "")
        evidence = ""
        status = 0
        error_kind = error_code = ""
        outcome = RequestOutcome.UNCERTAIN
        upstream_id = ""
        duration_ms: Optional[float] = None
        input_tokens = output_tokens = None
        inp_prov = out_prov = UsageProvenance.UNKNOWN

        admission_entry = None
        go_permit = None
        started = self._now()
        sem = None
        effective_provider = provider or str(getattr(target, "provider", "") or "")
        if effective_provider and max_background_inflight:
            try:
                sem = self._acquire_provider_slot(effective_provider, max_background_inflight, timeout=queue_wait)
            except TimeoutError:
                outcome = RequestOutcome.FAILED
                error_kind = "admission_denied"
                error_code = "GATEWAY_AT_CAPACITY"
                evidence = "provider_background_capacity_expired"
                status = 503
                return BatchRequestResult(
                    index=index, outcome=outcome, status=status,
                    provider=effective_provider,
                    account=str(getattr(target, "account", "")),
                    model=model, error_kind=error_kind,
                    error_code=error_code, evidence=evidence,
                    duration_ms=max(0.0, (self._now() - started) * 1000.0),
                )
        execute_allowed = True
        pending_affinity_candidate = None
        try:
            if capacity_mode == "go":
                if go_authority is None:
                    outcome = RequestOutcome.UNCERTAIN
                    error_kind = "capacity_authority_unavailable"
                    evidence = "go_authority_missing"
                    status = 503
                    execute_allowed = False
                elif self._job_cancel_requested(job_id):
                    outcome = RequestOutcome.CANCELLED
                    error_kind = "cancelled"
                    evidence = "cancelled_before_admission"
                    execute_allowed = False
                else:
                    from gateway.batch.go_admission import (
                        GoBatchAdmissionDenied, GoBatchAdmissionUncertain,
                        acquire_go_batch_permit,
                    )
                    from gateway.runtime.capacity_authority import CapacityRequest
                    scope = dict(capacity_scope or {})
                    binding_fields = {
                        "client_id": client or job_id,
                        "provider_id": str(getattr(target, "provider", "") or effective_provider),
                        "account_id": str(getattr(target, "account", "") or ""),
                        "environment": str(environment or ""),
                        "model_id": str(scope.get("model") or model),
                        "target_id": str(scope.get("target_id") or ""),
                        "endpoint": str(scope.get("endpoint") or
                                        getattr(target, "base_url", "") or ""),
                        "credential_scope": str(scope.get("credential_scope") or ""),
                    }
                    if not all(binding_fields.values()):
                        outcome = RequestOutcome.FAILED
                        status = 503
                        error_kind = "capacity_binding_missing"
                        evidence = "go_capacity_binding_incomplete"
                        execute_allowed = False
                    elif not int(policy_generation or 0):
                        outcome = RequestOutcome.FAILED
                        status = 503
                        error_kind = "capacity_policy_unverified"
                        evidence = "go_capacity_policy_revision_missing"
                        execute_allowed = False
                    else:
                        logical_id = "batch-%s-%d" % (job_id, int(index))
                        capacity_request = CapacityRequest(
                            logical_request_id=logical_id,
                            attempt_id="a1", attempt_kind="initial",
                            client_id=binding_fields["client_id"],
                            provider_id=binding_fields["provider_id"],
                            account_id=binding_fields["account_id"],
                            environment=binding_fields["environment"],
                            model_id=binding_fields["model_id"],
                            target_id=binding_fields["target_id"],
                            workload_class="background", priority=priority,
                            deadline_unix_nano=(time.time_ns() + int(queue_wait * 1e9)
                                                if queue_wait > 0 else time.time_ns()),
                            runtime_generation=int(scope.get(
                                "runtime_generation", runtime_generation) or 0),
                            policy_generation=int(policy_generation or 0),
                            idempotency_key="batch-%s-%d-a1" % (job_id, int(index)),
                            credential_scope=binding_fields["credential_scope"],
                            worker_id=self._gateway_worker_id(),
                            endpoint=binding_fields["endpoint"],
                        )
                        cancel_check = lambda: self._job_cancel_requested(job_id)
                        try:
                            go_permit = acquire_go_batch_permit(
                                go_authority, capacity_request,
                                timeout_s=queue_wait,
                                cancel_check=cancel_check)
                        except GoBatchAdmissionDenied as exc:
                            outcome = (RequestOutcome.CANCELLED if exc.cancelled
                                       else RequestOutcome.FAILED)
                            error_kind = ("cancelled" if exc.cancelled
                                          else "admission_denied")
                            error_code = ("" if exc.cancelled
                                          else "GATEWAY_AT_CAPACITY")
                            evidence = str(exc)[:160]
                            execute_allowed = False
                        except GoBatchAdmissionUncertain as exc:
                            outcome = RequestOutcome.UNCERTAIN
                            error_kind = "capacity_authority_uncertain"
                            evidence = str(exc)[:160]
                            execute_allowed = False
            elif controller is not None:
                if queue_wait <= 0.0:
                    outcome = RequestOutcome.FAILED
                    error_kind = "admission_denied"
                    error_code = "GATEWAY_AT_CAPACITY"
                    evidence = "queue_deadline_expired"
                    status = 503
                    execute_allowed = False
                else:
                    admission_entry = controller.request_admission(
                        client or job_id, priority=priority, model=model,
                        timeout=queue_wait,
                        provider=str(getattr(target, "provider", "") or ""),
                        account=str(getattr(target, "account", "") or ""),
                        credential=str(getattr(target, "provider", "") or ""))
                    if admission_entry is not None:
                        admitted = controller.wait_for_admission(
                            admission_entry, timeout=queue_wait)
                        if not admitted:
                            outcome = RequestOutcome.FAILED
                            error_kind = "admission_denied"
                            error_code = "GATEWAY_AT_CAPACITY"
                            evidence = "denied_before_dispatch"
                            status = 503
                            execute_allowed = False
            else:
                # Test-only no-admission hook; see run_gateway_managed note.
                pass

            if execute_allowed:
                try:
                    result = execute(
                        adapter=adapter, target=target, request=request,
                        credential=credential)
                except Exception as exc:
                    # The adapter may raise after writing the upstream request.
                    # Without typed pre-dispatch proof, execution status is
                    # unknown; retain it as UNCERTAIN.
                    try:
                        from gateway.providers.types import PreDispatchValidationError
                        predispatch = isinstance(exc, PreDispatchValidationError)
                    except Exception:
                        predispatch = False
                    if predispatch:
                        outcome = RequestOutcome.FAILED
                        error_kind = "provider_request_rejected_before_send"
                        evidence = "provider_predispatch_validation"
                    else:
                        outcome = RequestOutcome.UNCERTAIN
                        error_kind = "provider_execution_outcome_unknown"
                        evidence = "provider_execution_raised"
                else:
                    status = int(getattr(result, "status", 0))
                    error = getattr(result, "error", None)
                    evidence = str(getattr(getattr(
                        result, "evidence", None), "value", ""))
                    terminal_incomplete = bool(getattr(result, "terminal_incomplete", False))
                    if error is None and not terminal_incomplete and 200 <= status < 300:
                        outcome = RequestOutcome.COMPLETED
                        # LOC-R32-015: Prepare attempt-local affinity candidate here,
                        # but NEVER publish until AFTER authoritative permit settlement
                        # and admission release complete with outcome == COMPLETED.
                        try:
                            session_id = extract_client_session_id(item, {})
                            if session_id:
                                cred_lineage = str(
                                    (capacity_scope or {}).get("credential_scope", "")
                                    or getattr(credential, "credential_id", "")
                                    or ""
                                )
                                pending_affinity_candidate = CacheAffinityCandidate(
                                    principal_name=str(client or ""),
                                    model_key=str(model_for_admission or model),
                                    client_session_id=session_id,
                                    target=CacheAffinityTarget(
                                        provider=str(getattr(target, "provider", "") or effective_provider),
                                        account=str(getattr(target, "account", "") or ""),
                                        model_id=model,
                                        registry_model=str((capacity_scope or {}).get("model", "") or model),
                                        credential_lineage=cred_lineage,
                                    ),
                                )
                        except Exception:
                            pending_affinity_candidate = None
                    elif terminal_incomplete:
                        outcome = RequestOutcome.UNCERTAIN
                    else:
                        outcome = RequestOutcome.FAILED
                        error_kind = str(getattr(getattr(error, "kind", None), "value", "") or "")
                        error_code = str(getattr(error, "provider_code", "") or "")
                    usage = getattr(result, "usage", None)
                    if usage is not None:
                        input_tokens = self._token_value(usage, "input_tokens")
                        output_tokens = self._token_value(usage, "output_tokens")
                        if input_tokens is not None:
                            inp_prov = UsageProvenance.KNOWN
                        if output_tokens is not None:
                            out_prov = UsageProvenance.KNOWN
            duration_ms = max(0.0, (self._now() - started) * 1000.0)
        finally:
            if go_permit is not None:
                try:
                    release_outcome = {
                        RequestOutcome.COMPLETED: "succeeded",
                        RequestOutcome.FAILED: "failed",
                        RequestOutcome.CANCELLED: "cancelled",
                        RequestOutcome.UNCERTAIN: "uncertain",
                    }.get(outcome, "uncertain")
                    go_permit.settle(outcome=release_outcome)
                except Exception:
                    outcome = RequestOutcome.UNCERTAIN
                    error_kind = error_kind or "capacity_authority_settlement_uncertain"
            if admission_entry is not None and controller is not None:
                try:
                    controller.release(client or job_id, priority, model,
                                       ticket=admission_entry)
                except Exception:
                    # A failed release must not mask the request outcome, but
                    # it must be observable. Surface it as uncertain so restart
                    # reconciliation accounts for the possibly-leaked slot.
                    outcome = RequestOutcome.UNCERTAIN
                    error_kind = error_kind or "admission_release_failed"
            self._release_provider_slot(sem)
        if pending_affinity_candidate is not None and outcome == RequestOutcome.COMPLETED:
            try:
                publish_successful_candidate(pending_affinity_candidate)
            except Exception:
                pass
        return BatchRequestResult(
            index=index, outcome=outcome, status=status,
            provider=str(getattr(target, "provider", "")),
            account=str(getattr(target, "account", "")),
            model=model, upstream_id=upstream_id, error_kind=error_kind,
            error_code=error_code, evidence=evidence, duration_ms=duration_ms,
            usage=JobUsageSummary(
                input_tokens=UsageFigure(input_tokens, inp_prov),
                output_tokens=UsageFigure(output_tokens, out_prov),
                cost_usd=UsageFigure.unknown(),
                cost_micros=UsageFigure.unknown()),
        )


    @staticmethod
    def _token_value(usage: Any, attr: str) -> Optional[int]:
        token = getattr(usage, attr, None)
        if token is None:
            return None
        prov = getattr(token, "provenance", None)
        if prov is not None and getattr(prov, "value", None) == "reported":
            value = getattr(token, "value", None)
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                return value
        return None
