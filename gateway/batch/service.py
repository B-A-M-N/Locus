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
from gateway.batch.access_policy import BatchAccessPolicy
from gateway.batch.policy import BatchSubmissionPolicy
from gateway.batch.provider_capacity import (
    ProviderCapacityAuthority, ProviderCapacityRegistry,
)
from gateway.batch.store import (
    BatchJobStore, BatchStagingError, IdempotencyConflict, PayloadStagingTooLarge,
    _validate_cap, _validate_ttl,
)
from gateway.security.authorization import (
    allows_account_scope, allows_provider_scope, allows_model_scope,
    scope_family_present, PERMISSION_MODEL_PREFIX,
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


@dataclass(frozen=True)
class RetentionStageResult:
    """Content-free outcome for one independent retention sweep."""

    removed_count: int = 0
    completed: bool = True
    failure_code: Optional[str] = None


@dataclass(frozen=True)
class RetentionResult:
    """Immutable, content-free evidence for both retention sweeps."""

    staged_payloads: RetentionStageResult
    terminal_jobs: RetentionStageResult

    @property
    def removed_count(self) -> int:
        return (self.staged_payloads.removed_count
                + self.terminal_jobs.removed_count)

    @property
    def completed(self) -> bool:
        return (self.staged_payloads.completed
                and self.terminal_jobs.completed)

    @property
    def failure_code(self) -> Optional[str]:
        if self.staged_payloads.failure_code and self.terminal_jobs.failure_code:
            return "multiple_retention_sweeps_failed"
        return (self.staged_payloads.failure_code
                or self.terminal_jobs.failure_code)

    def status_projection(self) -> Dict[str, Any]:
        """Return bounded operator-safe evidence without exception contents."""
        return {
            "removed_count": self.removed_count,
            "completed": self.completed,
            "failure_code": self.failure_code,
            "staged_payloads": {
                "removed_count": self.staged_payloads.removed_count,
                "completed": self.staged_payloads.completed,
                "failure_code": self.staged_payloads.failure_code,
            },
            "terminal_jobs": {
                "removed_count": self.terminal_jobs.removed_count,
                "completed": self.terminal_jobs.completed,
                "failure_code": self.terminal_jobs.failure_code,
            },
        }

    @classmethod
    def failed(cls, failure_code: str) -> "RetentionResult":
        failure = RetentionStageResult(
            removed_count=0, completed=False, failure_code=failure_code)
        return cls(staged_payloads=failure, terminal_jobs=failure)


class BatchNotNativeCapable(ValueError):
    """A job requested native delegation to a provider that does not declare it."""


class BatchJobNotFound(LookupError):
    """The referenced job does not exist."""


class BatchJobAlreadyTerminal(RuntimeError):
    """The job already reached a terminal state and must not run again."""

    def __init__(self, state: BatchJobState) -> None:
        super().__init__(f"The batch job already reached {state.value}.")
        self.state = state


class BatchJobAlreadyClaimed(RuntimeError):
    """Another worker already claimed this job; it must not run twice."""


class BatchJobNotRunnable(RuntimeError):
    """The job is UNCERTAIN (or otherwise not PENDING) and must not be dispatched."""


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
    client_key: Optional[Any] = None
    # ---- executable capacity scope -------------------------------------
    # The Go authority enforces SCOPED concurrency limits, so the
    # background submission's permit must carry the COMPLETE executable
    # identity: the resolved executable model, the canonical target, the
    # endpoint, and the outbound credential-capacity scope (an opaque
    # bucket/fingerprint -- NEVER secret material).
    #
    # These are resolved ONCE at submission validation and travel with
    # the durable record, so the permit can never drift to a different
    # provider, account, model, target, or credential scope.
    model: str = ""
    models: List[str] = field(default_factory=list)
    target_id: str = ""
    endpoint: str = ""
    credential_scope: str = ""
    runtime_generation: int = 0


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
                 now: Optional[Callable[[], float]] = None,
                 *,
                 max_staged_payload_bytes: int = 16 * 1024 * 1024,
                 staging_ttl_seconds: float = 24 * 60 * 60,
                 provider_capacity: Any = None) -> None:
        self.store = store
        self.admission_controller = admission_controller
        self.provider_capacity = provider_capacity or ProviderCapacityRegistry
        self._now = now or time.time
        # Strict numeric validation: bool/str coercion is rejected, never
        # silently manufactured into a cap/TTL (security-relevant config).
        self.max_staged_payload_bytes = _validate_cap(max_staged_payload_bytes)
        self.staging_ttl_seconds = _validate_ttl(staging_ttl_seconds)

    def prune_expired(self, retention_seconds: float) -> RetentionResult:
        """Remove what the retention policy no longer keeps.

        The SERVICE owns the batch retention: it knows the staging TTL
        and applies the terminal-job retention window. The HTTP layer
        asks for the sweep and never decides what to delete, so there
        is one owner of the retention rule.

        Returns separate content-free outcomes so a failed sweep is
        distinguishable from a successful no-op cleanup.
        """
        retention = float(retention_seconds or 0.0)
        staged_payloads = RetentionStageResult()
        try:
            staged_payloads = RetentionStageResult(
                removed_count=int(self.store.prune_staged_payloads() or 0))
        except Exception:
            # A staging sweep failure must not stop the terminal sweep:
            # the two windows are independent.
            staged_payloads = RetentionStageResult(
                completed=False,
                failure_code="staged_payload_prune_failed")
        terminal_jobs = RetentionStageResult()
        if retention > 0:
            try:
                terminal_jobs = RetentionStageResult(
                    removed_count=int(
                        self.store.prune_terminal(
                            self._now() - retention) or 0))
            except Exception:
                terminal_jobs = RetentionStageResult(
                    completed=False,
                    failure_code="terminal_job_prune_failed")
        return RetentionResult(
            staged_payloads=staged_payloads, terminal_jobs=terminal_jobs)

    # Legacy direct-fixture compatibility only. Production services receive
    # their runtime-owned provider capacity owner in __init__; these
    # classmethods preserve the historical class-based integration surface.
    _provider_authorities = ProviderCapacityRegistry._provider_authorities

    @classmethod
    def set_provider_capacity(cls, provider, limit):
        return ProviderCapacityRegistry.set_provider_capacity(provider, limit)

    @classmethod
    def get_provider_authority(cls, provider, default_limit=None):
        return ProviderCapacityRegistry.get_provider_authority(
            provider, default_limit=default_limit)

    @classmethod
    def _acquire_provider_slot(cls, provider, limit=None, timeout=60.0):
        return ProviderCapacityRegistry._acquire_provider_slot(
            provider, limit=limit, timeout=timeout)

    @classmethod
    def _release_provider_slot(cls, auth):
        return ProviderCapacityRegistry._release_provider_slot(auth)

    # -- authorization (reuses the existing identity/scope system) ----------

    # Authorization: ONE owner (gateway.batch.access_policy).

    @staticmethod
    def authorize_submission(principal, *, provider, account,
                             client_key=None, models=None):
        return BatchAccessPolicy.authorize_submission(
            principal, provider=provider, account=account,
            client_key=client_key, models=models)

    @staticmethod
    def authorize_job_access(principal, record, *, client_key=None):
        return BatchAccessPolicy.authorize_job_access(
            principal, record, client_key=client_key)

    @staticmethod
    def resolve_execution_mode(requested: str, provider_caps: Any, *,
                                 provider: str = "",
                                 native_providers: Any = ()) -> BatchExecutionMode:
        """Resolve mode from capability AND operator enablement.

        - ``gateway_managed``: always gateway-managed.
        - ``native`` (explicit): NATIVE only if the provider declares
          ``FEATURE_NATIVE_BATCH`` *and* is in the operator allowlist
          ``native_providers``; otherwise :class:`BatchNotNativeCapable`
          (fail-closed -- never silently weaken to gateway-managed).
        - ``provider_default``: NATIVE only if declared *and* allowlisted;
          otherwise GATEWAY_MANAGED. A declared-but-not-allowlisted
          provider therefore never activates native traffic by default.
        ``native_providers`` defaults to empty, so native is off unless an
        operator explicitly allowlists a provider.
        """
        from gateway.batch.job import BatchExecutionMode as _Mode
        from gateway.providers.capabilities import native_batch_mode
        from gateway.providers.types import FEATURE_NATIVE_BATCH
        requested = str(requested or "").strip().lower()
        allowlist = {str(p).strip().lower() for p in (native_providers or ()) if str(p).strip()}
        provider_name = str(provider or "").strip().lower()
        # Also honour caps.provider when the caller did not name the provider.
        if not provider_name and provider_caps is not None:
            provider_name = str(getattr(provider_caps, "provider", "") or "").strip().lower()
        declared = bool(provider_caps is not None and provider_caps.has_feature(FEATURE_NATIVE_BATCH))
        allowlisted = bool(provider_name and provider_name in allowlist)
        if requested == "native":
            if not declared:
                raise BatchNotNativeCapable(
                    "native batch delegation requested but the provider does "
                    "not declare native batch support")
            if not allowlisted:
                raise BatchNotNativeCapable(
                    "native batch delegation requested for provider "
                    f"{provider_name!r} which is not in the operator native "
                    "allowlist (batch_native_providers)")
            return _Mode.NATIVE
        if requested == "gateway_managed":
            return _Mode.GATEWAY_MANAGED
        if requested != "provider_default":
            raise ValueError(
                f"unknown batch execution mode {requested!r}: valid modes are "
                "'provider_default', 'native', 'gateway_managed'")
        if not declared or not allowlisted:
            return _Mode.GATEWAY_MANAGED
        return _Mode(native_batch_mode(provider_caps))

    # -- idempotent submission ----------------------------------------------

    def submit_job(
        self,
        *,
        submission: BatchSubmission,
        principal: Any,
        client_key: Optional[Any] = None,
        policy: Optional["BatchSubmissionPolicy"] = None,
        max_active_jobs: int = 0,
        max_provider_active_jobs: int = 0,
    ) -> Tuple[BatchJobRecord, bool]:
        """Authorize, then persist a job exactly once. Returns ``(record, created)``.

        Raised before any durable write:

        - :class:`AuthenticationFailed` when no authorized principal is given.
        - :class:`AuthorizationDenied` when provider/account scope excludes it.

        ``policy`` is the submission's OWN staging snapshot (see
        :mod:`gateway.batch.policy`): the caps and TTL the submission's
        pinned generation configured, frozen at the request. When given,
        it is authoritative and the service's construction defaults are
        not consulted -- a shared service never carries per-request
        policy, so one generation's reload cannot re-stage another
        generation's submission under different caps or retention. When
        omitted (explicit non-runtime callers, existing tests), the
        construction defaults apply exactly as before.
        """
        key = client_key or getattr(submission, "client_key", None)
        self.authorize_submission(
            principal, provider=submission.provider, account=submission.account,
            client_key=key,
            models=[str(r.get("model") or "") for r in submission.requests])
        # Validate staging configuration BEFORE any durable write: a bad
        # TTL must fail closed, never silently default. The values come
        # from the SUBMISSION's policy snapshot when one was passed (the
        # handler's path), never from mutable service-wide state.
        cap = (policy.max_staged_payload_bytes if policy is not None
               else self.max_staged_payload_bytes)
        ttl = (policy.staging_ttl_seconds if policy is not None
               else self.staging_ttl_seconds)
        if policy is not None:
            max_active_jobs = policy.max_active_jobs
            max_provider_active_jobs = policy.max_provider_active_jobs
        from gateway.batch.store import BatchStagingError as _BSE
        try:
            _validate_ttl(ttl)
            _validate_cap(cap)
        except ValueError as exc:
            raise _BSE(str(exc)) from exc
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
            # The executable capacity scope travels with the durable
            # record: the Go permit is built from THESE values, so the
            # scope cannot drift between submission and admission.
            model=submission.model,
            models=list(submission.models or []),
            target_id=submission.target_id,
            endpoint=submission.endpoint,
            credential_scope=submission.credential_scope,
            runtime_generation=submission.runtime_generation,
            requests=[self._request_descriptor(i, item)
                      for i, item in enumerate(submission.requests)],
            request_count=len(submission.requests),
            created_at=now,
            updated_at=now,
        )
        # Atomic submit+stage: job row and payload row commit together or
        # not at all. Staging failures propagate as typed
        # BatchStagingError (incl. PayloadStagingTooLarge) -- never
        # swallowed, never returned as a successful job. Exact replays
        # return (existing, False) without restaging; conflicting
        # replays raise IdempotencyConflict (from the store).
        return self.store.submit_with_staged_payload(
            record,
            [dict(r) for r in submission.requests],
            max_total_bytes=cap,
            ttl_seconds=ttl,
            now=now,
            max_active_jobs=max_active_jobs,
            max_provider_active_jobs=max_provider_active_jobs)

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

    # Gateway-managed execution: ONE owner (gateway.batch.managed_runner).

    def _runner(self):
        from gateway.batch.managed_runner import ManagedBatchRunner
        return ManagedBatchRunner(self.store, self.admission_controller,
                                  self._now,
                                  provider_capacity=self.provider_capacity)

    def run_gateway_managed(self, job_id, *, requests, adapter=None,
                            target=None, credential=None,
                            execution_resolver=None, request_builder=None,
                            runner=None, admission_controller=None,
                            queue_wait=DEFAULT_QUEUE_WAIT_SECONDS,
                            model_for_admission=None,
                            priority=BATCH_ADMISSION_PRIORITY, client=None,
                            max_concurrency=1, provider="",
                            max_background_inflight=None,
                            capacity_mode="python", go_authority=None,
                            environment="", runtime_generation=0,
                            policy_generation=0):
        return self._runner().run_gateway_managed(
            job_id, requests=requests, adapter=adapter, target=target,
            credential=credential, execution_resolver=execution_resolver,
            request_builder=request_builder, runner=runner,
            admission_controller=admission_controller,
            queue_wait=queue_wait, model_for_admission=model_for_admission,
            priority=priority, client=client,
            max_concurrency=max_concurrency, provider=provider,
            max_background_inflight=max_background_inflight,
            capacity_mode=capacity_mode, go_authority=go_authority,
            environment=environment, runtime_generation=runtime_generation,
            policy_generation=policy_generation)

    def _run_one(self, *args, **kwargs):
        return self._runner()._run_one(*args, **kwargs)

    def _transition(self, job_id, state):
        self.store.update_state(job_id, state)

    @staticmethod
    def _aggregate_usage(results):
        from gateway.batch.managed_runner import ManagedBatchRunner
        return ManagedBatchRunner._aggregate_usage(results)

    def get_job(self, job_id: str) -> Optional[BatchJobRecord]:
        return self.store.get_job(job_id)

    def get_authorized_job(self, job_id: str, principal: Any, *,
                           client_key: Optional[Any] = None
                           ) -> Optional[BatchJobRecord]:
        """Load a job and revalidate its owner, scope, and key restrictions.

        The caller owns response mapping so client endpoints can keep missing
        and unauthorized jobs indistinguishable, while the canonical service
        composes the durable lookup with the existing access policy.
        """
        record = self.store.get_job(job_id)
        if record is None:
            return None
        self.authorize_job_access(
            principal, record, client_key=client_key)
        return record

    def list_jobs(self, *, client: Optional[str] = None, limit: int = 200
                  ) -> List[BatchJobRecord]:
        return self.store.list_jobs(client=client, limit=limit)

    def active_job_count(self) -> int:
        """Number of jobs that are still in flight or awaiting reconciliation."""
        return self.store.count_jobs_in_states((
            BatchJobState.PENDING, BatchJobState.SUBMITTING, BatchJobState.QUEUED,
            BatchJobState.RUNNING, BatchJobState.UNCERTAIN))

    # -- durable-intent helpers (single store authority) ---------------------

    def claim_job(self, job_id: str) -> Optional[BatchJobRecord]:
        """CAS-claim a PENDING job for this worker, or None if already claimed."""
        return self.store.claim_submission(job_id)

    def reconcile_on_startup(
        self, *, budget_guard: Any = None, accounting_service: Any = None
    ) -> Dict[str, List[str]]:
        """Apply restart reconciliation (see store.reconcile_interrupted)."""
        return self.store.reconcile_interrupted(
            budget_guard=budget_guard, accounting_service=accounting_service
        )

    def get_staged_payload(self, job_id: str, *, client: str) -> Optional[List[Any]]:
        """Owner-only staged-payload retrieval; wrong owner returns None.

        ``client=None`` (or empty) raises ValueError -- there is no
        unauthenticated bypass; internal executor access uses the
        store's authority-derived executor read, not this method.
        """
        if client is None or not str(client).strip():
            raise ValueError("get_staged_payload requires a non-empty client")
        record = self.store.get_job(job_id)
        if record is None or record.client != str(client):
            return None
        return self.store.get_staged_payload(job_id, client=str(client))

    def get_result_artifact(self, job_id: str, *, client: str) -> Any:
        """Owner-only bounded result-artifact retrieval.

        ``client=None`` raises ValueError (no bypass); wrong owner or
        expired/missing artifact returns None.
        """
        if client is None or not str(client).strip():
            raise ValueError("get_result_artifact requires a non-empty client")
        return self.store.get_result_artifact(job_id, client=str(client))

    def cancel_job(self, job_id: str) -> Tuple[Optional[BatchJobRecord], str]:
        """Cancel a job with explicit semantics per state/mode.

        - ``"cancelled"``: PENDING (any mode) or QUEUED gateway-managed --
          local cancel, no upstream work was possible.
        - ``"cancellation_requested"``: QUEUED native (upstream accepted),
          SUBMITTING, RUNNING, or UNCERTAIN -- flag only; the owner
          reconciles/polls and never silently drops upstream work.
        - ``"terminal"`` / ``"not_found"``: as before.
        """
        record = self.store.get_job(job_id)
        if record is None:
            return None, "not_found"
        if record.state in (BatchJobState.COMPLETED, BatchJobState.FAILED,
                            BatchJobState.CANCELLED):
            return record, "terminal"
        local = (
            record.state == BatchJobState.PENDING
            or (record.state == BatchJobState.QUEUED
                and record.mode == BatchExecutionMode.GATEWAY_MANAGED))
        if local:
            updated = self.store.cancel_pending(job_id)
            # cancel_pending itself enforces the same rule; if it refused,
            # fall through to the flag path rather than claiming cancelled.
            if updated is not None and updated.state == BatchJobState.CANCELLED:
                return updated, "cancelled"
            updated = self.store.set_cancel_requested(job_id, True)
            return self._cancel_request_result(updated)
        updated = self.store.set_cancel_requested(job_id, True)
        return self._cancel_request_result(updated)

    @staticmethod
    def _cancel_request_result(
            record: Optional[BatchJobRecord]) -> Tuple[Optional[BatchJobRecord], str]:
        if record is None:
            return None, "not_found"
        if record.state in (BatchJobState.COMPLETED, BatchJobState.FAILED,
                            BatchJobState.CANCELLED):
            return record, "terminal"
        return record, "cancellation_requested"


GatewayBatchService = BatchSubmissionService

__all__ = [
    "BATCH_ADMISSION_PRIORITY", "BatchJobAlreadyClaimed", "BatchJobNotRunnable",
    "BatchNotNativeCapable", "BatchStagingError", "BatchSubmission",
    "BatchSubmissionService", "GatewayBatchService", "IdempotencyConflict",
    "PayloadStagingTooLarge", "ProviderCapacityAuthority",
]
