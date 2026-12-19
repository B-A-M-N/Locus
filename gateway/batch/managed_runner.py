"""The ONE owner of gateway-managed batch execution.

Extracted (F04) from gateway.batch.service: the executor that runs each
request through the EXISTING inference leaf under the EXISTING admission
machinery was a method cluster on BatchSubmissionService. It is now
ManagedBatchRunner, holding the durable store, the admission controller,
the clock and the provider-capacity registry. Per-request admission is
bounded at background priority and released exactly once; a failed
release is surfaced as UNCERTAIN so restart reconciliation accounts for
a possibly-leaked slot. Terminal-state and claim guards are preserved
verbatim: a terminal job never re-runs, an UNCERTAIN job is only ever
reconciled, and the PENDING->SUBMITTING CAS makes a duplicate executor
lose the claim.
"""
from __future__ import annotations

import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from gateway.batch.job import (
    BatchExecutionMode, BatchJobState, BatchRequestResult,
    JobUsageSummary, RequestOutcome, UsageFigure, UsageProvenance,
)
from gateway.batch.provider_capacity import ProviderCapacityRegistry
from gateway.providers.execution import execute_attempt
from gateway.providers.transport_backend import (
    ManagedTransportAttempt,
    TransportExecutionContext,
)
from gateway.providers.transport_policy import TransportPolicy
from gateway.batch.service import (
    BATCH_ADMISSION_PRIORITY, BATCH_ENDPOINT, DEFAULT_QUEUE_WAIT_SECONDS,
    _TERMINAL_JOB_STATES, BatchJobAlreadyClaimed, BatchJobAlreadyTerminal,
    BatchJobNotRunnable, BatchJobNotFound,
)


class ManagedBatchRunner:
    """Executes gateway-managed jobs through the existing inference leaf."""

    def __init__(self, store, admission_controller=None, now=None,
                 provider_capacity=None) -> None:
        self.store = store
        self.admission_controller = admission_controller
        self._now = now or time.time
        self.provider_capacity = provider_capacity or ProviderCapacityRegistry

    def _acquire_provider_slot(self, provider, limit=None, timeout=60.0):
        return self.provider_capacity._acquire_provider_slot(
            provider, limit=limit, timeout=timeout)

    def _release_provider_slot(self, auth):
        return self.provider_capacity._release_provider_slot(auth)

    def run_gateway_managed(
        self,
        job_id: str,
        *,
        requests: Sequence[Mapping[str, Any]],
        adapter: Any = None,
        target: Any = None,
        credential: Any = None,
        execution_resolver: Optional[Callable[[int, Mapping[str, Any]], Tuple[Any, Any, Any]]] = None,
        request_builder: Optional[Callable[[int, Mapping[str, Any]], Any]] = None,
        runner: Optional[Callable[..., Any]] = None,
        admission_controller: Any = None,
        queue_wait: float = DEFAULT_QUEUE_WAIT_SECONDS,
        model_for_admission: Optional[str] = None,
        priority: int = BATCH_ADMISSION_PRIORITY,
        client: Optional[str] = None,
        max_concurrency: int = 1,
        provider: str = "",
        max_background_inflight: Optional[int] = None,
        capacity_mode: str = "python",
        go_authority: Any = None,
        environment: str = "",
        runtime_generation: int = 0,
        policy_generation: int = 0,
    ) -> BatchJobRecord:
        """Execute a gateway-managed job through the existing inference leaf.

        Each request acquires ONE bounded admission reservation at the
        caller's ``priority`` (default background), runs ``execute_attempt``
        through the provided adapter (``runner`` defaults to it), releases
        the reservation exactly once, and persists a per-request result.
        Admission is recorded under the real client identity (``client`` or
        the job's owning client) and the resolved provider/account/model so
        route-specific budgets and quota accounting see the true caller.

        ``admission_controller`` overrides the service-wide one when given.
        If no admission controller is configured, admission is skipped (an
        insecure test-only path; production callers always supply one).
        """
        queue_wait = max(0.0, float(queue_wait))
        priority = int(priority)
        if not 0 <= priority <= 3:
            raise ValueError("batch admission priority must be 0-3")
        controller = admission_controller or self.admission_controller
        if controller is None:
            # Explicitly opt-in test hook: exercising the inference leaf
            # without a controller is allowed only for caller-injected mocks
            # that end-to-end loopback fetch bypass admission in tests.
            pass

        # A job that already reached a terminal state must not run again: the
        # requests would be re-sent upstream and their usage recorded twice.
        # The idempotency key makes a duplicate SUBMISSION collapse into the
        # existing job, so the guard here is what stops a repeated execution
        # of that job from re-billing.
        current = self.store.get_job(job_id)
        if current is None:
            raise BatchJobNotFound(job_id)
        if current.state in _TERMINAL_JOB_STATES:
            raise BatchJobAlreadyTerminal(current.state)
        if current.state == BatchJobState.UNCERTAIN:
            raise BatchJobNotRunnable(
                "an UNCERTAIN job must be reconciled, never dispatched again")
        # Single-worker claim: PENDING->SUBMITTING (CAS). A concurrent
        # executor loses the claim and never dispatches a second copy.
        if current.state == BatchJobState.PENDING:
            claimed = self.store.claim_submission(job_id)
            if claimed is None:
                raise BatchJobAlreadyClaimed(job_id)
        elif (current.state == BatchJobState.QUEUED
              and current.mode == BatchExecutionMode.GATEWAY_MANAGED):
            if not self.store.transition_if(
                    job_id, (BatchJobState.QUEUED,), BatchJobState.SUBMITTING):
                raise BatchJobAlreadyClaimed(job_id)
        else:
            raise BatchJobAlreadyClaimed(job_id)

        effective_client = client or (current.client if current is not None else "")
        builder = request_builder or self._default_request_builder
        execute = runner or self._default_runner

        # Claimed (SUBMITTING) -> RUNNING: we are this job's sole executor.
        self._transition(job_id, BatchJobState.RUNNING)
        results: List[BatchRequestResult] = []
        max_workers = max(1, max_concurrency)
        job_started = self._now()
        try:
            if max_workers > 1 and len(requests) > 1:
                from gateway.batch.dispatch_window import run_dispatch_window

                def _execute_parallel_item(idx: int) -> BatchRequestResult:
                    item = requests[idx]
                    resolved_context = (execution_resolver(idx, item)
                                        if execution_resolver is not None
                                        else (adapter, target, credential))
                    req_adapter, req_target, req_credential = resolved_context[:3]
                    req_scope = (resolved_context[3]
                                 if len(resolved_context) > 3 else {})
                    elapsed = max(0.0, self._now() - job_started)
                    req_wait = max(0.0, queue_wait - elapsed)
                    target_prov = provider or str(getattr(req_target, "provider", "") or "")
                    return self._run_one(
                        controller, job_id, idx, item, builder, execute,
                        req_adapter, req_target, req_credential, req_wait,
                        model_for_admission, priority=priority, client=effective_client,
                        provider=target_prov, max_background_inflight=max_background_inflight,
                        go_authority=go_authority, capacity_mode=capacity_mode,
                        environment=environment, runtime_generation=runtime_generation,
                        policy_generation=policy_generation, capacity_scope=req_scope)

                def _cancel_requested() -> bool:
                    current_job = self.store.get_job(job_id)
                    return bool(current_job is not None and current_job.cancel_requested)

                window = run_dispatch_window(
                    total=len(requests), max_workers=max_workers,
                    execute_item=_execute_parallel_item,
                    cancel_requested=_cancel_requested,
                    record_result=lambda result: self.store.record_result(job_id, result),
                    is_uncertain=lambda result: result.outcome == RequestOutcome.UNCERTAIN,
                )
                results.extend(result for _, result in window.results)

                if window.stop_reason == "cancelled":
                    executed_indices = {r.index for r in results}
                    for remaining in range(len(requests)):
                        if remaining not in executed_indices:
                            res = BatchRequestResult(
                                index=remaining, outcome=RequestOutcome.CANCELLED,
                                error_kind="cancelled", evidence="cancelled_before_dispatch")
                            results.append(res)
                            self.store.record_result(job_id, res)
                    results.sort(key=lambda r: r.index)
                    usage = self._aggregate_usage(results)
                    self.store.set_usage(job_id, usage)
                    self._transition(job_id, BatchJobState.CANCELLED)
                    return self.store.get_job(job_id)  # type: ignore[return-value]

                uncertain = window.stop_reason == "uncertain"
                if uncertain:
                    for remaining in range(window.next_index, len(requests)):
                        res = BatchRequestResult(
                            index=remaining,
                            outcome=RequestOutcome.CANCELLED,
                            error_kind="not_dispatched",
                            evidence="not_dispatched_after_uncertain")
                        results.append(res)
                        self.store.record_result(job_id, res)

                usage = self._aggregate_usage(results)
                self.store.set_usage(job_id, usage)
                self._transition(
                    job_id, BatchJobState.UNCERTAIN if uncertain
                    else BatchJobState.COMPLETED)
            else:
                for index, item in enumerate(requests):
                    # Cancellation is reconciled at request boundaries: a job
                    # flagged while RUNNING stops before the next upstream
                    # dispatch and is marked CANCELLED only for the unexecuted
                    # remainder. Already-recorded results stand.
                    current_job = self.store.get_job(job_id)
                    if current_job is not None and current_job.cancel_requested:
                        for remaining in range(index, len(requests)):
                            results.append(BatchRequestResult(
                                index=remaining, outcome=RequestOutcome.CANCELLED,
                                error_kind="cancelled", evidence="cancelled_before_dispatch"))
                            self.store.record_result(job_id, results[-1])
                        usage = self._aggregate_usage(results)
                        self.store.set_usage(job_id, usage)
                        self._transition(job_id, BatchJobState.CANCELLED)
                        return self.store.get_job(job_id)  # type: ignore[return-value]
                    resolved_context = (execution_resolver(index, item)
                                        if execution_resolver is not None
                                        else (adapter, target, credential))
                    req_adapter, req_target, req_credential = resolved_context[:3]
                    req_scope = (resolved_context[3]
                                 if len(resolved_context) > 3 else {})
                    elapsed = max(0.0, self._now() - job_started)
                    req_wait = max(0.0, queue_wait - elapsed)
                    target_prov = provider or str(getattr(req_target, "provider", "") or "")
                    result = self._run_one(
                        controller, job_id, index, item, builder, execute,
                        req_adapter, req_target, req_credential, req_wait,
                        model_for_admission, priority=priority,
                        client=effective_client,
                        provider=target_prov,
                        max_background_inflight=max_background_inflight,
                        go_authority=go_authority, capacity_mode=capacity_mode,
                        environment=environment,
                        runtime_generation=runtime_generation,
                        policy_generation=policy_generation,
                        capacity_scope=req_scope)
                    results.append(result)
                    self.store.record_result(job_id, result)
                    if result.outcome == RequestOutcome.UNCERTAIN:
                        for remaining in range(index + 1, len(requests)):
                            res = BatchRequestResult(
                                index=remaining,
                                outcome=RequestOutcome.CANCELLED,
                                error_kind="not_dispatched",
                                evidence="not_dispatched_after_uncertain")
                            results.append(res)
                            self.store.record_result(job_id, res)
                        usage = self._aggregate_usage(results)
                        self.store.set_usage(job_id, usage)
                        self._transition(job_id, BatchJobState.UNCERTAIN)
                        return self.store.get_job(job_id)  # type: ignore[return-value]
                usage = self._aggregate_usage(results)
                self.store.set_usage(job_id, usage)
                self._transition(job_id, BatchJobState.COMPLETED)
        except Exception:
            # A hard failure mid-run leaves partial per-request results
            # durable; mark the job failed (never completed) so restart
            # reconciliation treats it as needing attention.
            self._transition(job_id, BatchJobState.FAILED)
            raise
        return self.store.get_job(job_id)  # type: ignore[return-value]

    def _run_one(self, controller: Any, job_id: str, index: int,
                 item: Mapping[str, Any], builder: Callable,
                 execute: Callable, adapter: Any, target: Any, credential: Any,
                 queue_wait: float, model_for_admission: Optional[str],
                 priority: int = BATCH_ADMISSION_PRIORITY,
                 client: str = "",
                 provider: str = "",
                 max_background_inflight: Optional[int] = None,
                 go_authority: Any = None,
                 capacity_mode: str = "python",
                 environment: str = "",
                 runtime_generation: int = 0,
                 policy_generation: int = 0,
                 capacity_scope: Optional[Mapping[str, Any]] = None) -> BatchRequestResult:
        """Compatibility adapter to the typed single-item execution owner."""
        from gateway.batch.item_executor import BatchItemContext, BatchItemExecutor

        context = BatchItemContext(
            controller=controller, job_id=job_id, index=index, item=item,
            builder=builder, execute=execute, adapter=adapter, target=target,
            credential=credential, queue_wait=queue_wait,
            model_for_admission=model_for_admission, priority=priority,
            client=client, provider=provider,
            max_background_inflight=max_background_inflight,
            go_authority=go_authority, capacity_mode=capacity_mode,
            environment=environment, runtime_generation=runtime_generation,
            policy_generation=policy_generation,
            capacity_scope=capacity_scope,
        )
        executor = BatchItemExecutor(
            now=self._now,
            job_cancel_requested=self._job_cancel_requested,
            acquire_provider_slot=self._acquire_provider_slot,
            release_provider_slot=self._release_provider_slot,
            gateway_worker_id=self._gateway_worker_id,
        )
        return executor.run(context)

    def _job_cancel_requested(self, job_id: str) -> bool:
        try:
            current = self.store.get_job(job_id)
            return bool(current is not None and current.cancel_requested)
        except Exception:
            # A failed cancellation read cannot authorize another wait or
            # dispatch when the caller is already queued.
            return True

    @staticmethod
    def _gateway_worker_id() -> str:
        from gateway.runtime.capacity_authority import gateway_worker_id
        return gateway_worker_id()

    def _request_result(self, index, outcome, status, provider, target, model,
                        error_kind, error_code, evidence, started):
        return BatchRequestResult(
            index=index, outcome=outcome, status=status,
            provider=provider,
            account=str(getattr(target, "account", "") or ""),
            model=model, error_kind=error_kind, error_code=error_code,
            evidence=evidence,
            duration_ms=max(0.0, (self._now() - started) * 1000.0),
            usage=JobUsageSummary(
                input_tokens=UsageFigure.unknown(),
                output_tokens=UsageFigure.unknown(),
                cost_usd=UsageFigure.unknown(),
                cost_micros=UsageFigure.unknown()),
        )

    # -- helpers ------------------------------------------------------------

    @staticmethod
    def _default_request_builder(index: int, item: Mapping[str, Any]) -> Any:
        from gateway.providers.types import CanonicalRequest
        return CanonicalRequest(
            endpoint=BATCH_ENDPOINT,
            model=str(item.get("model") or ""),
            stream=False,
            payload=dict(item),
            tools=(),
        )

    @staticmethod
    def _default_runner(
        *,
        adapter,
        target,
        request,
        credential,
        transport_backend: str = "python",
        vector_socket: str = "",
        vector_expected_uid: Optional[int] = None,
        runtime_generation: int = 0,
        logical_request_id: str = "",
        attempt_id: str = "",
    ) -> Any:
        _tb = str(transport_backend or "python").strip().lower()
        if _tb in {"vector", "shadow"}:
            eff_policy = (
                getattr(adapter, "_transport_policy", None)
                or TransportPolicy(allow_http=False, follow_redirects=False, use_environment_proxies=False)
            )
            m_attempt = ManagedTransportAttempt(
                logical_request_id=str(logical_request_id or "batch-item"),
                attempt_id=str(attempt_id or "batch-att-1"),
                runtime_generation=int(runtime_generation or 0),
                provider=str(getattr(target, "provider", "") or ""),
                account=str(getattr(target, "account", "") or ""),
                model=str(getattr(request, "model", "") or ""),
                credential_version=str(getattr(credential, "version", "") or getattr(credential, "credential_id", "") or ""),
                deadline_monotonic=time.monotonic() + 60.0,
                max_response_bytes=8 * 1024 * 1024,
                max_stream_bytes=32 * 1024 * 1024,
            )
            t_ctx = TransportExecutionContext(
                attempt=m_attempt,
                transport_policy=eff_policy,
                timeout_seconds=60.0,
                stream=False,
                synthetic_comparison=(_tb == "shadow"),
            )
            return execute_attempt(
                adapter=adapter,
                target=target,
                request=request,
                credential=credential,
                timeout=60.0,
                transport_backend=_tb,
                vector_socket=vector_socket,
                vector_expected_uid=vector_expected_uid,
                transport_context=t_ctx,
            )
        return execute_attempt(
            adapter=adapter, target=target, request=request,
            credential=credential, timeout=60.0)

    @staticmethod
    def _token_value(usage: Any, attr: str) -> Optional[int]:
        """Compatibility projection delegated to the item execution owner."""
        from gateway.batch.item_executor import BatchItemExecutor
        return BatchItemExecutor._token_value(usage, attr)

    @staticmethod
    def _aggregate_usage(results: Sequence[BatchRequestResult]) -> JobUsageSummary:
        if not results:
            # Empty aggregation is consistently UNKNOWN for tokens and
            # money -- never a fabricated zero KNOWN total.
            return JobUsageSummary(
                input_tokens=UsageFigure.unknown(),
                output_tokens=UsageFigure.unknown(),
                cost_usd=UsageFigure.unknown(),
                cost_micros=UsageFigure.unknown())
        def aggregate(attr: str) -> Tuple[Optional[int], UsageProvenance]:
            values = [
                r.usage.__getattribute__(attr).value for r in results
                if r.usage.__getattribute__(attr).provenance == UsageProvenance.KNOWN
                and r.usage.__getattribute__(attr).value is not None]
            all_known = all(
                r.usage.__getattribute__(attr).provenance == UsageProvenance.KNOWN
                and r.usage.__getattribute__(attr).value is not None
                for r in results)
            if all_known:
                return sum(values), UsageProvenance.KNOWN
            # A total that would silently omit unknown parts must not be
            # presented as authoritative or as an estimate of the whole.
            return None, UsageProvenance.UNKNOWN

        input_tokens, inp_prov = aggregate("input_tokens")
        output_tokens, out_prov = aggregate("output_tokens")
        # Money: aggregate integer microdollars only when every part has
        # the same non-unknown provenance; mixing KNOWN/ESTIMATED/UNKNOWN
        # never produces a fabricated total. A historical whole-dollar
        # cost_usd is never used as a precise figure.
        def aggregate_micros() -> Tuple[Optional[int], UsageProvenance]:
            figs = [r.usage.cost_micros for r in results]
            if figs and all(f.provenance == UsageProvenance.KNOWN and f.value is not None for f in figs):
                total = 0
                for f in figs:
                    total += int(f.value or 0)
                return total, UsageProvenance.KNOWN
            if figs and all(f.provenance == UsageProvenance.ESTIMATED and f.value is not None for f in figs):
                total = 0
                for f in figs:
                    total += int(f.value or 0)
                return total, UsageProvenance.ESTIMATED
            return None, UsageProvenance.UNKNOWN
        cost_micros, cost_prov = aggregate_micros()
        # No price engine is wired here, so cost is never presented as
        # billed/KNOWN unless every per-request figure already is.
        return JobUsageSummary(
            input_tokens=UsageFigure(input_tokens, inp_prov),
            output_tokens=UsageFigure(output_tokens, out_prov),
            cost_usd=UsageFigure.unknown(),
            cost_micros=UsageFigure(cost_micros, cost_prov))

    def _transition(self, job_id: str, state: BatchJobState) -> None:
        self.store.update_state(job_id, state)

    # -- queries ------------------------------------------------------------
