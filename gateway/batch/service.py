"""Batch submission service: fail-closed authorization, idempotent submission,
and the gateway-managed execution strategy.

Two distinct responsibilities, both reusing existing Locus infrastructure:

1. **Authorization** uses the existing identity/scope machinery
   (``gateway.security.Principal`` + the shared scope policy from
   ``gateway.security.authorization``). There is no second authorization
   system: a submission without an authorized client identity fails closed,
   and provider/account scope is enforced with the same functions the live
   request path applies.

2. **Gateway-managed execution** runs each request through the EXISTING
   inference leaf (``gateway.providers.execution.execute_attempt``) under the
   EXISTING admission machinery (an ``AdmissionController``), so batch work
   acquires bounded admission at background priority and cannot starve
   interactive traffic. Native batch delegation is capability-gated in
   ``gateway.batch`` and never attempted here.

Idempotency is enforced in the durable store (unique ``(client,
idempotency_key)``): the ``created`` flag from ``store.submit`` is the ONE
gate to any upstream action. A replayed submission (``created`` False) never
touches upstream and never double-counts spend.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, BatchRequestResult,
    JobUsageSummary, RequestOutcome, UsageFigure, UsageProvenance,
)
from gateway.batch.store import BatchJobStore
from gateway.security.authorization import (
    allows_account_scope, allows_provider_scope,
)
from gateway.security.auth import AuthenticationFailed, AuthorizationDenied

#: Batch requests are always submitted as non-streaming chat completions and
#: compete for admission at background priority so interactive (foreground)
#: traffic keeps preference. This matches :mod:`gateway.retries` classifying
#: /v1/batches as ancillary.
BATCH_ADMISSION_PRIORITY = 2
BATCH_ENDPOINT = "chat"

#: A job in one of these states has finished; running it again would re-send
#: its requests upstream and record their usage a second time.
_TERMINAL_JOB_STATES = frozenset({
    BatchJobState.COMPLETED, BatchJobState.FAILED, BatchJobState.CANCELLED,
})


class BatchNotNativeCapable(ValueError):
    """A job requested native delegation to a provider that does not declare it."""


class BatchJobNotFound(LookupError):
    """The referenced job does not exist."""


class BatchJobAlreadyTerminal(RuntimeError):
    """The job already reached a terminal state and must not run again."""

    def __init__(self, state: BatchJobState) -> None:
        super().__init__(f"The batch job already reached {state.value}.")
        self.state = state


# Default per-request admission wait bound for gateway-managed execution.
DEFAULT_QUEUE_WAIT_SECONDS = 60.0


@dataclass
class BatchSubmission:
    """An idempotent submission request already passed through authorization."""

    client: str
    environment: str
    provider: str
    account: str
    idempotency_key: str
    mode: BatchExecutionMode
    requests: List[Mapping[str, Any]] = field(default_factory=list)
    #: The submitter-chosen stable id (uuid4 by default). The durable store
    #: keys on (client, idempotency_key); job_id is the stable external id.
    job_id: str = field(default_factory=lambda: uuid.uuid4().hex)


class BatchSubmissionService:
    """Owns the batch submission path and the gateway-managed executor.

    The service holds the durable store and an optional admission controller
    used only by the gateway-managed strategy. It performs NO provider I/O of
    its own beyond delegating to the existing inference path; native batch
    submission (Increments 2-3) delegates to the provider adapter the same
    way, gated by ``FEATURE_NATIVE_BATCH``.
    """

    def __init__(self, store: BatchJobStore,
                 admission_controller: Any = None,
                 now: Optional[Callable[[], float]] = None) -> None:
        self.store = store
        self.admission_controller = admission_controller
        self._now = now or time.time

    # -- authorization (reuses the existing identity/scope system) ----------

    def authorize_submission(
        self, principal: Any, *, provider: str, account: str
    ) -> None:
        """Enforce provider/account scope using the shared request-path policy.

        ``principal`` is the already-resolved ``gateway.security.Principal``
        an HTTP endpoint (Increment 2-3) produces via the existing identity
        layer. Fail closed: a missing principal, or a principal whose
        provider/account grants exclude this destination, is refused exactly
        as the live request path refuses an unauthorized caller.
        """
        if principal is None:
            raise AuthenticationFailed(
                "an authorized client identity is required to submit a batch job")
        permissions = getattr(principal, "permissions", None)
        if permissions is None:
            raise AuthenticationFailed(
                "batch submission requires a principal with resolved permissions")
        if not allows_provider_scope(permissions, provider, account):
            raise AuthorizationDenied(
                f"provider '{provider}' is not permitted for batch submission "
                f"by this client")
        if not allows_account_scope(permissions, account):
            raise AuthorizationDenied(
                f"account '{account}' is not permitted for batch submission "
                f"by this client")

    @staticmethod
    def resolve_execution_mode(requested: str, provider_caps: Any) -> BatchExecutionMode:
        """Resolve a submission/operator-requested mode against provider caps.

        ``requested`` is one of ``"provider_default"`` (let the provider's
        declared capability decide), ``"native"`` (require a native
        asynchronous batch API), or ``"gateway_managed"`` (run through the
        gateway's existing inference path). Resolution never silently
        weakens an explicit native request: it raises
        :class:`BatchNotNativeCapable` when the provider does not declare
        ``FEATURE_NATIVE_BATCH`` but the caller asked for native delegation.
        """
        from gateway.batch.job import BatchExecutionMode as _Mode
        from gateway.providers.capabilities import native_batch_mode
        from gateway.providers.types import FEATURE_NATIVE_BATCH
        requested = str(requested or "").strip().lower()
        if requested == "native":
            if provider_caps is None or not provider_caps.has_feature(
                    FEATURE_NATIVE_BATCH):
                raise BatchNotNativeCapable(
                    "native batch delegation requested but the provider does "
                    "not declare native batch support")
            return _Mode.NATIVE
        if requested == "gateway_managed":
            return _Mode.GATEWAY_MANAGED
        # provider_default (and any unknown spelling -> default resolution).
        if provider_caps is None:
            # An unregistered/unknown provider has no declared capability, so
            # never claim native support: fall back to gateway-managed.
            return _Mode.GATEWAY_MANAGED
        return _Mode(native_batch_mode(provider_caps))

    # -- idempotent submission ----------------------------------------------

    def submit_job(
        self,
        *,
        submission: BatchSubmission,
        principal: Any,
    ) -> Tuple[BatchJobRecord, bool]:
        """Authorize, then persist a job exactly once. Returns ``(record, created)``.

        Raised before any durable write:

        - :class:`AuthenticationFailed` when no authorized principal is given.
        - :class:`AuthorizationDenied` when provider/account scope excludes it.

        ``created`` is True only for the FIRST submission of a given
        ``(client, idempotency_key)``; only then may the caller take an
        upstream action. A replay returns the stored record with
        ``created`` False and must NOT contact the provider.
        """
        self.authorize_submission(
            principal, provider=submission.provider, account=submission.account)
        now = self._now()
        record = BatchJobRecord(
            job_id=submission.job_id,
            client=submission.client,
            environment=submission.environment,
            provider=submission.provider,
            account=submission.account,
            mode=submission.mode,
            state=BatchJobState.PENDING,
            idempotency_key=submission.idempotency_key,
            requests=[self._request_descriptor(i, item)
                      for i, item in enumerate(submission.requests)],
            request_count=len(submission.requests),
            created_at=now,
            updated_at=now,
        )
        return self.store.submit(record)

    @staticmethod
    def _request_descriptor(index: int, item: Mapping[str, Any]) -> Dict[str, Any]:
        """A bounded, content-free durable descriptor for one submitted request.

        Records the index, the model identifier, and a normalized fingerprint
        of the serialized body. Prompt/response contents never enter the
        durable job store; the fingerprint lets operators confirm a stored
        request corresponds to a known submission without storing content.
        """
        import hashlib as _hashlib
        import json as _json
        model = str(item.get("model") or "")
        body = _json.dumps(dict(item), separators=(",", ":"), sort_keys=True)
        fingerprint = _hashlib.sha256(body.encode("utf-8")).hexdigest()[:32]
        return {"index": index, "model": model, "fingerprint": fingerprint}

    # -- gateway-managed execution via the EXISTING inference path ----------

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

        effective_client = client or (current.client if current is not None else "")
        builder = request_builder or self._default_request_builder
        execute = runner or self._default_runner

        self._transition(job_id, BatchJobState.RUNNING)
        results: List[BatchRequestResult] = []
        try:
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
                if execution_resolver is not None:
                    req_adapter, req_target, req_credential = execution_resolver(index, item)
                else:
                    req_adapter, req_target, req_credential = adapter, target, credential
                result = self._run_one(
                    controller, job_id, index, item, builder, execute,
                    req_adapter, req_target, req_credential, queue_wait,
                    model_for_admission, priority=priority,
                    client=effective_client)
                results.append(result)
                self.store.record_result(job_id, result)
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
                 client: str = "") -> BatchRequestResult:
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
        started = self._now()
        try:
            if controller is not None:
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
                        return BatchRequestResult(
                            index=index, outcome=outcome, status=status,
                            provider=str(getattr(target, "provider", "")),
                            account=str(getattr(target, "account", "")),
                            model=model, error_kind=error_kind,
                            error_code=error_code, evidence=evidence,
                            duration_ms=max(0.0, (self._now() - started) * 1000.0),
                        )
            else:
                # Test-only no-admission hook; see run_gateway_managed note.
                pass

            result = execute(
                adapter=adapter, target=target, request=request,
                credential=credential)
            status = int(getattr(result, "status", 0))
            error = getattr(result, "error", None)
            evidence = str(getattr(getattr(
                result, "evidence", None), "value", ""))
            terminal_incomplete = bool(getattr(result, "terminal_incomplete", False))
            if error is None and not terminal_incomplete and 200 <= status < 300:
                outcome = RequestOutcome.COMPLETED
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
        return BatchRequestResult(
            index=index, outcome=outcome, status=status,
            provider=str(getattr(target, "provider", "")),
            account=str(getattr(target, "account", "")),
            model=model, upstream_id=upstream_id, error_kind=error_kind,
            error_code=error_code, evidence=evidence, duration_ms=duration_ms,
            usage=JobUsageSummary(
                input_tokens=UsageFigure(input_tokens, inp_prov),
                output_tokens=UsageFigure(output_tokens, out_prov),
                cost_usd=UsageFigure.unknown()),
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
    def _default_runner(*, adapter, target, request, credential) -> Any:
        from gateway.providers.execution import execute_attempt
        return execute_attempt(
            adapter=adapter, target=target, request=request,
            credential=credential, timeout=60.0)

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

    @staticmethod
    def _aggregate_usage(results: Sequence[BatchRequestResult]) -> JobUsageSummary:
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
        # No price engine is wired in Increment 1, so cost is never presented
        # as billed/KNOWN. Future pricing reuse marks it KNOWN with a real price.
        return JobUsageSummary(
            input_tokens=UsageFigure(input_tokens, inp_prov),
            output_tokens=UsageFigure(output_tokens, out_prov),
            cost_usd=UsageFigure.unknown())

    def _transition(self, job_id: str, state: BatchJobState) -> None:
        self.store.update_state(job_id, state)

    # -- queries ------------------------------------------------------------

    def get_job(self, job_id: str) -> Optional[BatchJobRecord]:
        return self.store.get_job(job_id)

    def list_jobs(self, *, client: Optional[str] = None, limit: int = 200
                  ) -> List[BatchJobRecord]:
        return self.store.list_jobs(client=client, limit=limit)

    def active_job_count(self) -> int:
        """Number of jobs that are still in flight or awaiting reconciliation."""
        return self.store.count_jobs_in_states((
            BatchJobState.PENDING, BatchJobState.QUEUED,
            BatchJobState.RUNNING, BatchJobState.UNCERTAIN))

    def cancel_job(self, job_id: str) -> Tuple[Optional[BatchJobRecord], str]:
        """Cancel a job with explicit semantics per state.

        Returns ``(record, action)`` where ``action`` is one of:

        - ``"cancelled"`` - a PENDING/QUEUED job was cancelled locally (no
          visible output was ever possible).
        - ``"cancellation_requested"`` - a RUNNING/UNCERTAIN job was flagged
          for cancellation; the owning executor reconciles it, converting to
          CANCELLED only when it proves nothing visible was delivered.
        - ``"terminal"`` - the job was already in a terminal state.
        - ``"not_found"`` - no such job.
        """
        record = self.store.get_job(job_id)
        if record is None:
            return None, "not_found"
        if record.state in (BatchJobState.COMPLETED, BatchJobState.FAILED,
                            BatchJobState.CANCELLED):
            return record, "terminal"
        if record.state in (BatchJobState.PENDING, BatchJobState.QUEUED):
            updated = self.store.cancel_pending(job_id)
            return updated, "cancelled"
        updated = self.store.set_cancel_requested(job_id, True)
        return updated, "cancellation_requested"


__all__ = [
    "BATCH_ADMISSION_PRIORITY", "BatchNotNativeCapable", "BatchSubmission",
    "BatchSubmissionService",
]