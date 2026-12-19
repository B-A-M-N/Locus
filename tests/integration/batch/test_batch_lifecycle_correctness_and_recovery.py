"""Lifecycle correctness and automatic recovery tests for native batching.

Addresses P0/P1 verification findings:
1. P0 Native batch duplicate-submission risk:
   - HTTP 429 is a proven rejection before execution: retryable within budget.
   - HTTP 500..599 is ambiguous: may have been accepted upstream before failing.
     Must NOT resubmit: marks UNCERTAIN, retains budget liability, and does not retry.
2. P0 Automatic restart recovery:
   - NativeBatchSupervisor enumerates QUEUED native jobs at startup and resumes polling
     existing upstream IDs without duplicate submission.
3. P1 Atomic Foreground Headroom:
   - Admission controller atomically reserves headroom for priority 0 (foreground) requests
     so background batch requests (priority > 0) cannot exhaust global capacity.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from decimal import Decimal
from pathlib import Path
import pytest

from gateway.accounting.budget_types import BudgetPeriod, BudgetScope, _Limit
from gateway.accounting.budgets import BudgetGuard
from gateway.accounting.ledger import SpendLedger
from gateway.admission import AdmissionController
from gateway.batch.budget import BatchBudget, reserve_batch_budget
from gateway.batch.headroom import ForegroundHeadroomGuard
from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, JobUsageSummary,
    UsageProvenance,
)
from gateway.batch.native_common import (
    BatchHeadroomUnavailable, BatchProviderRetryableError,
)
from gateway.batch.openrouter_executor import OpenRouterNativeBatchExecutor
from gateway.batch.anthropic_executor import AnthropicNativeBatchExecutor
from gateway.batch.openai_executor import OpenAINativeBatchExecutor
from gateway.batch.service import BatchSubmission, BatchSubmissionService
from gateway.batch.store import BatchExecutorAuthority, BatchJobStore
from gateway.batch.supervisor import NativeBatchSupervisor
from gateway.config import GatewayConfig
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, AuthScheme, ProviderCapabilities, TokenCount,
    TranslationMode,
)
from gateway.runtime.context import RuntimeGeneration
from gateway.runtime.batch_runtime_owner import BatchRuntimeOwner
from gateway.runtime.handler_batch import GatewayBatchMixin
from gateway.security.auth import PrincipalResolver


def _reset_legacy_batch_owner(handler_cls):
    handler_cls._legacy_batch_runtime_owner = BatchRuntimeOwner()


@pytest.fixture
def tmp_store():
    with tempfile.TemporaryDirectory() as td:
        store = BatchJobStore(database_path=Path(td) / "batch-test.sqlite3")
        yield store


def _guard(limit="500.00"):
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, Decimal(limit)),),
    )
    return guard, ledger


def _principal(client="test-client"):
    resolver = PrincipalResolver(
        permissions_by_client={client: ("traffic:use",)},
        default_permissions=("traffic:use",))
    return resolver.resolve_authenticated(client, "fp-0000000000000000")


def _submit(store, job_id="job-1", client="test-client", requests=None, provider="openrouter"):
    service = BatchSubmissionService(store)
    sub = BatchSubmission(
        client=client, environment="prod", provider=provider, account="prod",
        idempotency_key=f"k-{job_id}", mode=BatchExecutionMode.NATIVE,
        requests=requests or [{"model": "m", "messages": [{"role": "user", "content": "hi"}]}],
        job_id=job_id)
    record, created = service.submit_job(submission=sub, principal=_principal(client))
    assert created
    return service, record


# ==============================================================================
# P0: Distinguish Proven 429 Rejection from Ambiguous 5xx Submit
# ==============================================================================

class _Transport:
    def __init__(self, script):
        self.script = list(script)

    def __call__(self, method, url, headers=None, body=None):
        if not self.script:
            item = (200, {"id": "default-id"})
        else:
            item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        status, payload = item
        return status, {}, json.dumps(payload).encode("utf-8")


def test_openrouter_submit_500_is_ambiguous_and_marked_uncertain(tmp_store):
    _submit(tmp_store, job_id="job-500", provider="openrouter")
    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    # 500 response from provider during POST /batches
    transport = _Transport([(500, {"error": {"message": "Internal error"}})])
    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=transport)

    with pytest.raises(BatchProviderRetryableError) as exc_info:
        executor.submit("job-500", model="m", endpoint="chat")

    assert "ambiguous 5xx" in str(exc_info.value).lower() or "uncertain" in str(exc_info.value).lower()
    job = tmp_store.get_job("job-500")
    # Must be UNCERTAIN, never left in SUBMITTING to avoid duplicate execution
    assert job.state == BatchJobState.UNCERTAIN
    assert job.submit_attempts == 0  # not counted as retryable attempt


def test_anthropic_submit_500_is_ambiguous_and_marked_uncertain(tmp_store):
    _submit(tmp_store, job_id="job-ant-500", provider="anthropic",
            requests=[{"model": "claude-x", "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}]}])
    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="anthropic", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.X_API_KEY,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    transport = _Transport([(500, {"error": {"type": "api_error"}})])
    executor = AnthropicNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("anthropic",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=transport)

    with pytest.raises(BatchProviderRetryableError):
        executor.submit("job-ant-500")

    job = tmp_store.get_job("job-ant-500")
    assert job.state == BatchJobState.UNCERTAIN


def test_openai_submit_503_is_ambiguous_and_marked_uncertain(tmp_store):
    _submit(tmp_store, job_id="job-oai-503", provider="openai",
            requests=[{"model": "gpt-x", "input": "hi"}])
    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openai", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    # 1. File upload succeeds
    # 2. Batch create returns 503 Service Unavailable
    transport = _Transport([
        (200, {"id": "file-123", "bytes": 10}),
        (503, {"error": {"message": "Service unavailable"}}),
    ])
    executor = OpenAINativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openai",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=transport)

    with pytest.raises(BatchProviderRetryableError):
        executor.submit("job-oai-503", model="gpt-x")

    job = tmp_store.get_job("job-oai-503")
    assert job.state == BatchJobState.UNCERTAIN


def test_openrouter_submit_429_is_proven_rejection_and_retries(tmp_store):
    _submit(tmp_store, job_id="job-429", provider="openrouter")
    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    # 429 rate limit is provably rejected before batch creation
    transport = _Transport([(429, {"error": {"message": "Rate limited"}})])
    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=transport)

    with pytest.raises(BatchProviderRetryableError):
        executor.submit("job-429", model="m", endpoint="chat")

    job = tmp_store.get_job("job-429")
    # Must remain SUBMITTING and claimable
    assert job.state == BatchJobState.SUBMITTING
    assert job.submit_attempts == 1


# ==============================================================================
# P0: Automatic Native Polling Supervisor
# ==============================================================================

def test_supervisor_resumes_queued_native_job_at_startup(tmp_store):
    # Set up a job in QUEUED state with upstream_batch_id (as left by restart recovery)
    job_id = "job-sup-1"
    _submit(tmp_store, job_id=job_id, provider="openrouter")
    tmp_store.claim_submission(job_id)
    tmp_store.update_state(job_id, BatchJobState.QUEUED, upstream_batch_id="remote-batch-sup")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    polled_event = threading.Event()

    class PollingTransport:
        def __call__(self, method, url, headers=None, body=None):
            if method == "GET" and "remote-batch-sup" in url:
                polled_event.set()
                payload = {
                    "id": "remote-batch-sup", "status": "completed",
                    "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                    "results": [
                        {"id": "r0", "custom_id": "req-0",
                         "response": {"status_code": 200, "request_id": "req_up_0",
                                      "body": {"id": "gen-0", "model": "m",
                                               "usage": {"prompt_tokens": 10, "completion_tokens": 20}}}}
                    ],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
                }
                return 200, {}, json.dumps(payload).encode("utf-8")
            return 200, {}, b"{}"

    def _factory(**kw):
        return OpenRouterNativeBatchExecutor(
            store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
            principal=_principal(kw.get("principal") or "test-client"),
            authority=authority,
            credential_resolver=lambda p, a, e: "test-secret",
            transport=PollingTransport())

    from gateway.runtime.context import RuntimeGeneration
    gen = RuntimeGeneration(
        generation=1, config=None, controllers={},
        batch_executor_authority=authority)

    supervisor = NativeBatchSupervisor()
    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen, policy={"native_providers": ("openrouter",)},
        executor_factory=_factory)

    assert resumed == 1
    assert polled_event.wait(timeout=5.0)

    # Wait for the job to reach terminal state in store
    deadline = time.time() + 5.0
    final_job = None
    while time.time() < deadline:
        final_job = tmp_store.get_job(job_id)
        if final_job.state == BatchJobState.COMPLETED:
            break
        time.sleep(0.05)

    assert final_job is not None
    assert final_job.state == BatchJobState.COMPLETED


# ==============================================================================
# P1: Atomic Foreground Headroom in AdmissionController
# ==============================================================================

def test_atomic_foreground_headroom_reservation():
    # Global capacity 2, reserve 1 for foreground
    config = GatewayConfig(
        max_concurrent_global=2,
        max_concurrent_per_client=2,
        max_concurrent_per_model=2,
        model_max_concurrent=2,
        batch_foreground_headroom_enabled=True,
        batch_foreground_headroom_reserve=1,
        log_enabled=False,
    )
    controller = AdmissionController(config)

    # 1. Admit one background request (priority 2) -> active = 1
    bg_ticket1 = controller.request_admission("bg-client", priority=2, timeout=1.0)
    assert controller.wait_for_admission(bg_ticket1, 1.0)
    assert controller._active_count == 1

    # 2. Second background request (priority 2) must be REJECTED/QUEUED because
    # effective ceiling for background work is max_concurrent_global - reserve = 1!
    bg_ticket2 = controller.request_admission("bg-client", priority=2, timeout=0.1)
    assert not controller.wait_for_admission(bg_ticket2, 0.1)
    assert controller._active_count == 1

    # 3. A foreground request (priority 0) MUST BE ADMITTED immediately
    # because it has access to the full global capacity (2)!
    fg_ticket = controller.request_admission("fg-client", priority=0, timeout=1.0)
    assert controller.wait_for_admission(fg_ticket, 1.0)
    assert controller._active_count == 2

    # Clean up releases
    controller.release("bg-client", priority=2, model="", ticket=bg_ticket1)
    controller.release("fg-client", priority=0, model="", ticket=fg_ticket)
    assert controller._active_count == 0


def test_headroom_reduced_capacity_degraded_and_cooldown():
    # Degraded/cooldown capacity 1, reserve 1 -> effective background capacity MUST be 0!
    config = GatewayConfig(
        max_concurrent_global=4,
        degraded_max_concurrent=1,
        cooldown_max_concurrent=1,
        max_concurrent_per_client=4,
        max_concurrent_per_model=4,
        model_max_concurrent=4,
        batch_foreground_headroom_enabled=True,
        batch_foreground_headroom_reserve=1,
        log_enabled=False,
    )
    controller = AdmissionController(config)

    # 1. Normal state: global 4, reserve 1 -> background capacity 3, foreground capacity 4
    assert controller._effective_max_concurrent(priority=2) == 3
    assert controller._effective_max_concurrent(priority=0) == 4

    # 2. Degraded state: capacity drops to 1
    controller._health_state = "degraded"
    controller._degraded_since = controller._clock()
    assert controller._effective_max_concurrent(priority=2) == 0
    assert controller._effective_max_concurrent(priority=0) == 1

    # Background request (priority 2) must be refused
    bg_ticket = controller.request_admission("bg-client", priority=2, timeout=0.05)
    assert not controller.wait_for_admission(bg_ticket, 0.05)
    assert controller._active_count == 0

    # Foreground request (priority 0) MUST occupy the single reserved slot
    fg_ticket = controller.request_admission("fg-client", priority=0, timeout=1.0)
    assert controller.wait_for_admission(fg_ticket, 1.0)
    assert controller._active_count == 1
    controller.release("fg-client", priority=0, model="", ticket=fg_ticket)

    # 3. Cooldown state: capacity is 1, reserve is 1
    controller._health_state = "healthy"
    controller._account_rate_limit.not_before = controller._clock() + 60.0
    assert controller._is_in_cooldown()
    # Effective background capacity is 0, foreground capacity is 1
    assert controller._effective_max_concurrent(priority=2) == 0
    assert controller._effective_max_concurrent(priority=0) == 1

    # During active rate-limit cooldown, the provider-enforced backoff applies
    # (reserved foreground capacity does NOT override an active provider backoff)
    bg_ticket2 = controller.request_admission("bg-client", priority=2, timeout=0.05)
    assert not controller.wait_for_admission(bg_ticket2, 0.05)
    fg_ticket2 = controller.request_admission("fg-client", priority=0, timeout=0.05)
    assert not controller.wait_for_admission(fg_ticket2, 0.05)


# ==============================================================================
# Handler Path, Running Job Recovery, Pagination, and Retryability
# ==============================================================================

def test_cold_start_handler_path_no_deadlock(tmp_path):
    store_file = tmp_path / "handler-batch.sqlite3"
    old_env = os.environ.get("LOCUS_BATCH_JOB_STORE_PATH")
    os.environ["LOCUS_BATCH_JOB_STORE_PATH"] = str(store_file)

    try:
        # Pre-seed the store with a QUEUED native job with an upstream batch ID
        store = BatchJobStore(database_path=store_file)
        _submit(store, job_id="job-cold-1", provider="openrouter")
        store.claim_submission("job-cold-1")
        store.update_state("job-cold-1", BatchJobState.QUEUED, upstream_batch_id="remote-cold-1")

        polled_event = threading.Event()

        class HandlerLoopbackTransport:
            def __call__(self, method, url, headers=None, body=None):
                if method == "GET" and "remote-cold-1" in url:
                    polled_event.set()
                    payload = {
                        "id": "remote-cold-1", "status": "completed",
                        "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                        "results": [
                            {"id": "r0", "custom_id": "req-0",
                             "response": {"status_code": 200, "request_id": "req_1",
                                          "body": {"id": "gen-1", "model": "m",
                                                   "usage": {"prompt_tokens": 5, "completion_tokens": 10}}}}
                        ],
                        "usage": {"prompt_tokens": 5, "completion_tokens": 10, "total_tokens": 15},
                    }
                    return 200, {}, json.dumps(payload).encode("utf-8")
                return 200, {}, b"{}"

        authority = BatchExecutorAuthority("cold-authority", 1)
        caps = ProviderCapabilities(
            provider="openrouter", protocol_family="test",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset({FEATURE_NATIVE_BATCH}))

        config = GatewayConfig(
            batch_enabled=True,
            batch_native_providers=("openrouter",),
            log_enabled=False,
        )
        admission = AdmissionController(config)
        resolver = PrincipalResolver(
            permissions_by_client={"test-client": ("traffic:use", "provider:openrouter")},
            default_permissions=("traffic:use", "provider:openrouter"))

        gen = RuntimeGeneration(
            generation=1,
            config=config,
            controllers={"prod": admission, "admission": admission},
            batch_executor_authority=authority,
            principal_resolver=resolver,
        )

        class MockHandler(GatewayBatchMixin):
            def __init__(self, cfg, generation):
                self.config = cfg
                self.generation = generation
                self._transport = HandlerLoopbackTransport()
                self.service_lookups = 0

            def _get_batch_service(self):
                self.service_lookups += 1
                return super()._get_batch_service()

            def _native_executor_for(self, *, provider, principal,
                                     environment, generation, policy,
                                     batch_service=None):
                # Recovery must use the candidate passed by the runtime owner
                # instead of re-entering service construction.
                svc = batch_service
                assert svc is not None
                return OpenRouterNativeBatchExecutor(
                    store=svc.store,
                    provider_caps=caps,
                    native_providers=("openrouter",),
                    principal=principal,
                    authority=authority,
                    credential_resolver=lambda p, a, e: "test-secret",
                    transport=self._transport,
                )

        # Clear any class-level cached service/supervisor
        _reset_legacy_batch_owner(GatewayBatchMixin)

        handler = MockHandler(config, gen)

        # Cold start: calling _get_batch_service() must NOT deadlock!
        done_flag = threading.Event()
        service_ref = []

        def _cold_start_thread():
            svc = handler._get_batch_service()
            service_ref.append(svc)
            done_flag.set()

        t = threading.Thread(target=_cold_start_thread, daemon=True)
        t.start()
        assert done_flag.wait(timeout=5.0), "Cold-start DEADLOCKED in _batch_service_lock!"
        assert len(service_ref) == 1
        assert polled_event.wait(timeout=5.0), "Supervisor did not resume polling the recovered job!"

        # Job reaches completed
        deadline = time.time() + 5.0
        while time.time() < deadline:
            j = store.get_job("job-cold-1")
            if j.state == BatchJobState.COMPLETED:
                break
            time.sleep(0.05)
        assert store.get_job("job-cold-1").state == BatchJobState.COMPLETED
        assert handler.service_lookups == 1
    finally:
        _reset_legacy_batch_owner(GatewayBatchMixin)
        if old_env is None:
            os.environ.pop("LOCUS_BATCH_JOB_STORE_PATH", None)
        else:
            os.environ["LOCUS_BATCH_JOB_STORE_PATH"] = old_env


def test_batch_recovery_factory_preserves_strict_callback_signature():
    from gateway.runtime.batch_runtime_owner import _accepts_keyword

    def strict_factory(provider, principal, environment, generation, policy):
        return None

    def extensible_factory(**kwargs):
        return None

    assert not _accepts_keyword(strict_factory, "batch_service")
    assert _accepts_keyword(extensible_factory, "batch_service")


def test_recovery_includes_running_jobs_with_upstream_id(tmp_store):
    # Native batch job in RUNNING state with upstream ID must NOT be marked UNCERTAIN
    _submit(tmp_store, job_id="job-run-1", provider="openrouter")
    tmp_store.claim_submission("job-run-1")
    tmp_store.update_state("job-run-1", BatchJobState.QUEUED, upstream_batch_id="remote-run-1")
    tmp_store.update_state("job-run-1", BatchJobState.RUNNING)

    # Reconcile interrupted
    summary = tmp_store.reconcile_interrupted()
    assert "job-run-1" in summary["queued"]
    assert "job-run-1" not in summary["uncertain"]

    job = tmp_store.get_job("job-run-1")
    assert job.state == BatchJobState.RUNNING
    assert job.upstream_batch_id == "remote-run-1"

    polled = threading.Event()

    class RunTransport:
        def __call__(self, method, url, headers=None, body=None):
            polled.set()
            payload = {
                "id": "remote-run-1", "status": "completed",
                "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                "results": [
                    {"id": "r0", "custom_id": "req-0",
                     "response": {"status_code": 200, "request_id": "req_run",
                                  "body": {"id": "gen-run", "model": "m",
                                           "usage": {"prompt_tokens": 2, "completion_tokens": 4}}}}
                ],
                "usage": {"prompt_tokens": 2, "completion_tokens": 4, "total_tokens": 6},
            }
            return 200, {}, json.dumps(payload).encode("utf-8")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    def _factory(**kw):
        return OpenRouterNativeBatchExecutor(
            store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
            principal=_principal("test-client"), authority=authority,
            credential_resolver=lambda p, a, e: "test-secret",
            transport=RunTransport())

    gen = RuntimeGeneration(
        generation=1, config=None, controllers={},
        batch_executor_authority=authority)

    supervisor = NativeBatchSupervisor()
    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen, policy={"native_providers": ("openrouter",)},
        executor_factory=_factory)

    assert resumed == 1
    assert polled.wait(timeout=5.0)

    deadline = time.time() + 5.0
    while time.time() < deadline:
        if tmp_store.get_job("job-run-1").state == BatchJobState.COMPLETED:
            break
        time.sleep(0.05)
    assert tmp_store.get_job("job-run-1").state == BatchJobState.COMPLETED


def test_recovery_retryable_after_unavailable_executor_and_failed_poll(tmp_store):
    job_id = "job-retryable-1"
    _submit(tmp_store, job_id=job_id, provider="openrouter")
    tmp_store.claim_submission(job_id)
    tmp_store.update_state(job_id, BatchJobState.QUEUED, upstream_batch_id="remote-retryable")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    supervisor = NativeBatchSupervisor()
    gen = RuntimeGeneration(
        generation=1, config=None, controllers={},
        batch_executor_authority=authority)

    # Pass 1: Executor unavailable (e.g. factory returns None)
    retry_policy = {"native_providers": ("openrouter",), "supervisor_base_backoff": 0.0}
    resumed_1 = supervisor.resume_recovered_jobs(
        tmp_store, gen, policy=retry_policy,
        executor_factory=lambda **kw: None)
    assert resumed_1 == 0
    assert not supervisor.is_polling(job_id)

    # Pass 2: Executor returns a transport that fails during poll
    class FailingTransport:
        def __call__(self, method, url, headers=None, body=None):
            raise ConnectionResetError("simulated transient network glitch")

    failing_exec = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=FailingTransport())

    resumed_2 = supervisor.resume_recovered_jobs(
        tmp_store, gen, policy=retry_policy,
        executor_factory=lambda **kw: failing_exec)
    assert resumed_2 == 1

    # Wait for the failing thread to exit and unregister
    deadline = time.time() + 5.0
    while time.time() < deadline:
        if not supervisor.is_polling(job_id):
            break
        time.sleep(0.05)
    assert not supervisor.is_polling(job_id)
    # Job is still QUEUED (not permanently skipped)
    assert tmp_store.get_job(job_id).state == BatchJobState.QUEUED

    # Pass 3: Succeeded executor
    class SuccessTransport:
        def __call__(self, method, url, headers=None, body=None):
            payload = {
                "id": "remote-retryable", "status": "completed",
                "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                "results": [
                    {"id": "r0", "custom_id": "req-0",
                     "response": {"status_code": 200, "request_id": "req_succ",
                                  "body": {"id": "gen-succ", "model": "m",
                                           "usage": {"prompt_tokens": 1, "completion_tokens": 1}}}}
                ],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            }
            return 200, {}, json.dumps(payload).encode("utf-8")

    success_exec = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=SuccessTransport())

    resumed_3 = supervisor.resume_recovered_jobs(
        tmp_store, gen, policy=retry_policy,
        executor_factory=lambda **kw: success_exec)
    assert resumed_3 == 1

    deadline = time.time() + 5.0
    while time.time() < deadline:
        if tmp_store.get_job(job_id).state == BatchJobState.COMPLETED:
            break
        time.sleep(0.05)
    assert tmp_store.get_job(job_id).state == BatchJobState.COMPLETED


def test_recovery_pagination_over_100_jobs(tmp_store):
    total_jobs = 105
    for i in range(total_jobs):
        jid = f"job-pag-{i:03d}"
        _submit(tmp_store, job_id=jid, provider="openrouter")
        tmp_store.claim_submission(jid)
        tmp_store.update_state(jid, BatchJobState.QUEUED, upstream_batch_id=f"remote-pag-{i}")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    class CompletedTransport:
        def __call__(self, method, url, headers=None, body=None):
            return 200, {}, json.dumps({
                "id": "remote-pag", "status": "completed",
                "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                "results": [
                    {"id": "r0", "custom_id": "req-0",
                     "response": {"status_code": 200, "request_id": "req_1",
                                  "body": {"id": "gen-1", "model": "m",
                                           "usage": {"prompt_tokens": 1, "completion_tokens": 1}}}}
                ],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            }).encode("utf-8")

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=CompletedTransport())

    supervisor = NativeBatchSupervisor()
    gen = RuntimeGeneration(
        generation=1, config=None, controllers={},
        batch_executor_authority=authority)

    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen,
        policy={"native_providers": ("openrouter",), "supervisor_max_concurrent_polls": 200},
        executor_factory=lambda **kw: executor)

    assert resumed == total_jobs, f"Expected {total_jobs} resumed across pagination, got {resumed}"
    supervisor.stop(timeout=15.0)


def test_no_unauthorized_polling_on_recovered_job(tmp_store):
    job_id = "job-unauth-1"
    _submit(tmp_store, job_id=job_id, client="disallowed-client", provider="openrouter")
    tmp_store.claim_submission(job_id)
    tmp_store.update_state(job_id, BatchJobState.QUEUED, upstream_batch_id="remote-unauth-1")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    # Resolver configures disallowed-client only for anthropic, NOT openrouter
    resolver = PrincipalResolver(
        permissions_by_client={"disallowed-client": ("traffic:use", "provider:anthropic")},
        default_permissions=())

    gen = RuntimeGeneration(
        generation=1, config=None, controllers={},
        batch_executor_authority=authority,
        principal_resolver=resolver)

    supervisor = NativeBatchSupervisor()

    def _factory(**kw):
        return OpenRouterNativeBatchExecutor(
            store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
            principal=kw.get("principal"), authority=authority,
            credential_resolver=lambda p, a, e: "test-secret")

    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen, policy={"native_providers": ("openrouter",)},
        executor_factory=_factory)

    assert resumed == 0
    assert not supervisor.is_polling(job_id)


def test_recovery_loop_automatically_recovers_after_transient_failure(tmp_store):
    job_id = "job-auto-loop-1"
    _submit(tmp_store, job_id=job_id, provider="openrouter")
    tmp_store.claim_submission(job_id)
    tmp_store.update_state(job_id, BatchJobState.QUEUED, upstream_batch_id="remote-auto-loop-1")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    call_count = [0]

    class FlakyThenSuccessTransport:
        def __call__(self, method, url, headers=None, body=None):
            call_count[0] += 1
            if call_count[0] == 1:
                # First attempt fails with transient network error
                raise ConnectionResetError("simulated transient network drop")
            # Subsequent attempts succeed
            payload = {
                "id": "remote-auto-loop-1", "status": "completed",
                "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                "results": [
                    {"id": "r0", "custom_id": "req-0",
                     "response": {"status_code": 200, "request_id": "req_auto",
                                  "body": {"id": "gen-auto", "model": "m",
                                           "usage": {"prompt_tokens": 3, "completion_tokens": 7}}}}
                ],
                "usage": {"prompt_tokens": 3, "completion_tokens": 7, "total_tokens": 10},
            }
            return 200, {}, json.dumps(payload).encode("utf-8")

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=FlakyThenSuccessTransport())

    supervisor = NativeBatchSupervisor()
    gen = RuntimeGeneration(
        generation=1, config=None, controllers={},
        batch_executor_authority=authority)

    # Start the supervisor recovery loop with rapid 0.1s scan interval
    supervisor.start_recovery_loop(
        tmp_store, gen, policy={"native_providers": ("openrouter",)},
        executor_factory=lambda **kw: executor,
        scan_interval=0.1)

    try:
        # Wait for the job to reach COMPLETED automatically WITHOUT any further external calls!
        deadline = time.time() + 5.0
        final_job = None
        while time.time() < deadline:
            final_job = tmp_store.get_job(job_id)
            if final_job.state == BatchJobState.COMPLETED:
                break
            time.sleep(0.05)

        assert final_job is not None
        assert final_job.state == BatchJobState.COMPLETED
        # Must have attempted at least twice (failure then auto-recovery)
        assert call_count[0] >= 2
    finally:
        supervisor.stop(timeout=2.0)


def test_supervisor_concurrency_ceiling(tmp_store):
    total_jobs = 6
    for i in range(total_jobs):
        jid = f"job-ceil-{i}"
        _submit(tmp_store, job_id=jid, provider="openrouter")
        tmp_store.claim_submission(jid)
        tmp_store.update_state(jid, BatchJobState.QUEUED, upstream_batch_id=f"remote-ceil-{i}")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    active_observed = []
    concurrency_ceiling = 2
    gate = threading.Event()

    class GatedTransport:
        def __call__(self, method, url, headers=None, body=None):
            gate.wait(timeout=2.0)
            return 200, {}, json.dumps({
                "id": "remote-ceil", "status": "completed",
                "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                "results": [
                    {"id": "r0", "custom_id": "req-0",
                     "response": {"status_code": 200, "request_id": "req_ceil",
                                  "body": {"id": "gen-ceil", "model": "m",
                                           "usage": {"prompt_tokens": 1, "completion_tokens": 1}}}}
                ],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            }).encode("utf-8")

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=GatedTransport())

    supervisor = NativeBatchSupervisor()
    gen = RuntimeGeneration(
        generation=1, config=None, controllers={},
        batch_executor_authority=authority)

    # Resume with ceiling of 2
    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen,
        policy={"native_providers": ("openrouter",), "supervisor_max_concurrent_polls": concurrency_ceiling},
        executor_factory=lambda **kw: executor)

    # Only 2 jobs should have been spawned due to concurrency ceiling
    assert resumed == concurrency_ceiling
    assert len(supervisor.active_job_ids) == concurrency_ceiling

    # Release the gate so threads finish
    gate.set()
    supervisor.stop(timeout=2.0)


# ==============================================================================
# Hardening: Stale-Thread Pruning, Startup Lifecycle, and Revocation Verification
# ==============================================================================

def test_stale_completed_dispatch_threads_do_not_exhaust_supervisor_ceiling(tmp_store):
    """P0 Finding: Completed dispatch threads must not exhaust supervisor concurrency limit."""
    supervisor = NativeBatchSupervisor()

    # 1. Simulate 15 completed dispatch threads tracked via track_poll
    # Default supervisor ceiling is 10; without pruning, 15 dead threads would block recovery.
    for i in range(15):
        jid = f"dispatch-{i}"
        t = threading.Thread(target=lambda: None)
        t.start()
        t.join()  # Thread is dead
        supervisor.track_poll(jid, t)

    # Inactive threads are pruned on checking active_job_ids
    assert len(supervisor.active_job_ids) == 0

    # Test explicit untrack_poll
    dummy_t = threading.Thread(target=lambda: None)
    supervisor.track_poll("untrack-me", dummy_t)
    assert "untrack-me" in supervisor._active_polls
    supervisor.untrack_poll("untrack-me")
    assert "untrack-me" not in supervisor._active_polls

    # 2. Add 3 resumable jobs in store
    for i in range(3):
        jid = f"resumable-after-dispatch-{i}"
        _submit(tmp_store, job_id=jid, provider="openrouter")
        tmp_store.claim_submission(jid)
        tmp_store.update_state(jid, BatchJobState.QUEUED, upstream_batch_id=f"remote-resumable-{i}")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    class SuccessTransport:
        def __call__(self, method, url, headers=None, body=None):
            return 200, {}, json.dumps({
                "id": "remote-resumable", "status": "completed",
                "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                "results": [
                    {"id": "r0", "custom_id": "req-0",
                     "response": {"status_code": 200, "request_id": "req_res",
                                  "body": {"id": "gen-res", "model": "m",
                                           "usage": {"prompt_tokens": 1, "completion_tokens": 1}}}}
                ],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            }).encode("utf-8")

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=SuccessTransport())

    gen = RuntimeGeneration(
        generation=1, config=None, controllers={},
        batch_executor_authority=authority)

    # Resume recovered jobs with concurrency ceiling of 10.
    # Must resume all 3 jobs without being blocked by the 15 stale dispatch threads.
    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen,
        policy={"native_providers": ("openrouter",), "supervisor_max_concurrent_polls": 10},
        executor_factory=lambda **kw: executor)

    assert resumed == 3
    supervisor.stop(timeout=2.0)


def test_autonomous_supervisor_recovery_at_startup_without_http_requests(tmp_store, monkeypatch):
    """P1 Finding: Batch service & supervisor start at startup without HTTP requests."""
    from gateway.runtime.handler_batch import initialize_batch_runtime
    from gateway.runtime.lifecycle_shutdown import shutdown_runtime
    from http.server import ThreadingHTTPServer

    # Create a job to recover
    jid = "startup-auto-job"
    _submit(tmp_store, job_id=jid, provider="openrouter")
    tmp_store.claim_submission(jid)
    tmp_store.update_state(jid, BatchJobState.QUEUED, upstream_batch_id="remote-startup-auto")

    # Point default store path to tmp_store
    monkeypatch.setenv("LOCUS_BATCH_JOB_STORE_PATH", str(tmp_store.database_path))

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    completed_event = threading.Event()

    class StartupTransport:
        def __call__(self, method, url, headers=None, body=None):
            completed_event.set()
            return 200, {}, json.dumps({
                "id": "remote-startup-auto", "status": "completed",
                "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                "results": [
                    {"id": "r0", "custom_id": "req-0",
                     "response": {"status_code": 200, "request_id": "req_startup",
                                  "body": {"id": "gen-startup", "model": "m",
                                           "usage": {"prompt_tokens": 1, "completion_tokens": 1}}}}
                ],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            }).encode("utf-8")

    config = GatewayConfig(
        batch_enabled=True,
        batch_native_providers=("openrouter",),
        upstream="http://127.0.0.1:9",
        status_api_key="opsecret-000000000000",
    )

    class DummyHandler(GatewayBatchMixin):
        _legacy_batch_runtime_owner = BatchRuntimeOwner()

        def _native_executor_for(self, **kw):
            return executor

    # Clear any class-level cached service/supervisor
    _reset_legacy_batch_owner(GatewayBatchMixin)
    _reset_legacy_batch_owner(DummyHandler)

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=StartupTransport())

    DummyHandler.config = config
    gen = RuntimeGeneration(
        generation=1, config=config, controllers={"openrouter": None},
        batch_executor_authority=authority,
        principal_resolver=PrincipalResolver(default_permissions=("traffic:use", "*")))
    DummyHandler.generation = gen

    # Initialize batch runtime at startup (NO HTTP requests made)
    service = initialize_batch_runtime(handler=DummyHandler)
    assert service is not None

    try:
        # Wait for the recovery loop to pick up and complete the job
        assert completed_event.wait(timeout=5.0)
        deadline = time.time() + 5.0
        final_job = None
        while time.time() < deadline:
            final_job = tmp_store.get_job(jid)
            if final_job.state == BatchJobState.COMPLETED:
                break
            time.sleep(0.05)
        assert final_job is not None
        assert final_job.state == BatchJobState.COMPLETED
    finally:
        # Verify clean server shutdown stops the supervisor
        dummy_server = ThreadingHTTPServer(("127.0.0.1", 0), DummyHandler)
        threading.Thread(target=dummy_server.serve_forever, daemon=True).start()
        sup = DummyHandler._legacy_batch_runtime_owner.supervisor
        shutdown_runtime(
            dummy_server, handler=DummyHandler, supervisor=sup, timeout=2.0)
        if sup is not None:
            assert sup._stop_event.is_set()


def test_batch_runtime_without_injected_handler_does_not_import_entrypoint(
        monkeypatch):
    import builtins
    from gateway.runtime.handler_batch import initialize_batch_runtime

    original_import = builtins.__import__
    entrypoint_imports = []

    def observe_import(name, *args, **kwargs):
        if name == "gateway.runtime.entrypoint":
            entrypoint_imports.append(name)
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", observe_import)
    assert initialize_batch_runtime() is None
    assert entrypoint_imports == []


def test_recovered_client_removed_or_revoked_fails_closed(tmp_store, tmp_path):
    """P1 Finding: Stored client owner must be authenticated, eligible, and not revoked."""
    jid = "revocation-test-job"
    _submit(tmp_store, job_id=jid, client="revoked-client", provider="openrouter")
    tmp_store.claim_submission(jid)
    tmp_store.update_state(jid, BatchJobState.QUEUED, upstream_batch_id="remote-revoked-up")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    poll_attempted = threading.Event()

    class FailTransport:
        def __call__(self, method, url, headers=None, body=None):
            poll_attempted.set()
            return 200, {}, b"{}"

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("revoked-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=FailTransport())

    # Case 1: Client is removed from configured client_permissions in authenticated mode
    config_auth = GatewayConfig(
        client_identity_mode="authenticated",
        client_permissions={"other-client": ("traffic:use",)},
    )
    resolver = PrincipalResolver(
        permissions_by_client={"other-client": ("traffic:use",)},
        default_permissions=("traffic:use",),
    )
    gen = RuntimeGeneration(
        generation=1, config=config_auth, controllers={},
        batch_executor_authority=authority,
        principal_resolver=resolver)

    supervisor = NativeBatchSupervisor()
    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen,
        policy={"native_providers": ("openrouter",)},
        executor_factory=lambda **kw: executor)

    assert resumed == 0
    assert not poll_attempted.is_set()

    # Case 2: Client permission explicitly denied in batch policy
    config_deny = GatewayConfig(batch_client_permissions={"revoked-client": "deny"})
    gen_deny = RuntimeGeneration(
        generation=1, config=config_deny, controllers={},
        batch_executor_authority=authority,
        principal_resolver=resolver)

    resumed_deny = supervisor.resume_recovered_jobs(
        tmp_store, gen_deny,
        policy={"native_providers": ("openrouter",), "client_permissions": {"revoked-client": "deny"}},
        executor_factory=lambda **kw: executor)

    assert resumed_deny == 0
    assert not poll_attempted.is_set()

    # Case 3: Revoked API key in client API key store
    from gateway.credentials.client_api_keys import client_api_key_store
    key_store_file = str(tmp_path / "client-keys.json")
    kstore = client_api_key_store(key_store_file)
    kstore.create(name="revoked-client", environments=("prod",), production_environments=("prod",))
    # Revoke the key
    kstore.revoke("revoked-client")

    config_keystore = GatewayConfig(
        client_identity_mode="authenticated",
        client_key_store_path=key_store_file,
    )
    gen_keystore = RuntimeGeneration(
        generation=1, config=config_keystore, controllers={},
        batch_executor_authority=authority,
        principal_resolver=resolver)

    resumed_keystore = supervisor.resume_recovered_jobs(
        tmp_store, gen_keystore,
        policy={"native_providers": ("openrouter",)},
        executor_factory=lambda **kw: executor)

    assert resumed_keystore == 0
    assert not poll_attempted.is_set()


def test_class_based_sighup_reload_refreshes_supervisor(tmp_store, monkeypatch):
    """P1 Finding: SIGHUP reload passing GatewayHandler class must refresh supervisor without TypeError."""
    from gateway.config import ConfigManager
    from gateway.runtime.entrypoint import GatewayHandler
    from gateway.runtime.reload import reload_config

    monkeypatch.setenv("LOCUS_BATCH_JOB_STORE_PATH", str(tmp_store.database_path))

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    class ReloadHandler(GatewayHandler):
        _legacy_batch_runtime_owner = BatchRuntimeOwner()

        def _native_executor_for(self, **kw):
            return OpenRouterNativeBatchExecutor(
                store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
                principal=_principal("test-client"), authority=authority,
                credential_resolver=lambda p, a, e: "test-secret",
                transport=lambda *a, **k: (200, {}, b"{}"))

    cfg1 = GatewayConfig(
        batch_enabled=True,
        batch_native_providers=("openrouter",),
        batch_max_active_jobs=4,
        upstream="http://127.0.0.1:9",
        status_api_key="opsecret-000000000000",
    )
    manager = ConfigManager(cfg1, source="env")
    ReloadHandler.config_manager = manager
    ReloadHandler.config = cfg1

    from gateway.runtime.composition import build_generation, Runtime
    gen1 = build_generation(cfg1, generation_number=1, source="env")
    runtime = Runtime(generation=gen1, manager=manager)
    ReloadHandler.runtime = runtime
    from gateway.runtime.composition import publish_runtime_to_handler
    publish_runtime_to_handler(runtime, ReloadHandler)

    # Initial start of supervisor
    from gateway.runtime.handler_batch import initialize_batch_runtime
    initialize_batch_runtime(runtime=runtime, handler=ReloadHandler)
    sup = runtime.batch_runtime_owner.supervisor
    assert sup is not None
    assert sup._loop_params.get("policy", {}).get("max_active_jobs") == 4

    # Simulate reload with changed policy
    cfg2 = GatewayConfig(
        batch_enabled=True,
        batch_native_providers=("openrouter",),
        batch_max_active_jobs=8,
        upstream="http://127.0.0.1:9",
        status_api_key="opsecret-000000000000",
    )
    monkeypatch.setattr("gateway.runtime.reload.build_reload_candidate", lambda prev, src: cfg2)

    # Real class-based SIGHUP reload
    # Production SIGHUP supplies the runtime explicitly, so a stale class
    # mirror cannot redirect reload preparation to another manager.
    stale_runtime = Runtime(
        generation=build_generation(cfg1, generation_number=99, source="test"),
        manager=ConfigManager(cfg1, source="stale"))
    ReloadHandler.runtime = stale_runtime
    res = reload_config(ReloadHandler, runtime=runtime)
    assert res is not None
    assert ReloadHandler.runtime is runtime

    # Verify supervisor was refreshed with new policy without any TypeError
    assert sup._loop_params.get("policy", {}).get("max_active_jobs") == 8
    assert not sup._stop_event.is_set()

    # Simulate reload disabling batch
    cfg3 = GatewayConfig(
        batch_enabled=False,
        upstream="http://127.0.0.1:9",
        status_api_key="opsecret-000000000000",
    )
    monkeypatch.setattr("gateway.runtime.reload.build_reload_candidate", lambda prev, src: cfg3)
    res2 = reload_config(ReloadHandler)
    assert res2 is not None
    assert sup._stop_event.is_set()


def test_authenticated_client_with_permissions_but_no_credentials_fails_closed(tmp_store):
    """P1 Finding: In authenticated mode, permission grants do not imply credential registration."""
    jid = "perm-only-job"
    _submit(tmp_store, job_id=jid, client="perm-only-client", provider="openrouter")
    tmp_store.claim_submission(jid)
    tmp_store.update_state(jid, BatchJobState.QUEUED, upstream_batch_id="remote-perm-up")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    poll_attempted = threading.Event()

    class FailTransport:
        def __call__(self, method, url, headers=None, body=None):
            poll_attempted.set()
            return 200, {}, b"{}"

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("perm-only-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=FailTransport())

    # Client has permissions configured in resolver, but NO static credentials and NO key store
    config_auth = GatewayConfig(
        client_identity_mode="authenticated",
        client_credentials=(),  # No credentials for perm-only-client!
    )
    resolver = PrincipalResolver(
        permissions_by_client={"perm-only-client": ("traffic:use", "provider:openrouter")},
        default_permissions=("traffic:use",),
    )
    gen = RuntimeGeneration(
        generation=1, config=config_auth, controllers={},
        batch_executor_authority=authority,
        principal_resolver=resolver)

    supervisor = NativeBatchSupervisor()
    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen,
        policy={"native_providers": ("openrouter",)},
        executor_factory=lambda **kw: executor)

    # Must fail closed: permission grant alone is NOT credential registration!
    assert resumed == 0
    assert not poll_attempted.is_set()


def test_key_store_unreadable_or_corrupt_fails_closed_when_required(tmp_store, tmp_path):
    """P1 Finding: An unreadable key store fails closed when required to establish eligibility."""
    jid = "keystore-fail-job"
    _submit(tmp_store, job_id=jid, client="app-client", provider="openrouter")
    tmp_store.claim_submission(jid)
    tmp_store.update_state(jid, BatchJobState.QUEUED, upstream_batch_id="remote-ks-up")

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    poll_attempted = threading.Event()

    class FailTransport:
        def __call__(self, method, url, headers=None, body=None):
            poll_attempted.set()
            return 200, {}, b"{}"

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("app-client"), authority=authority,
        credential_resolver=lambda p, a, e: "test-secret",
        transport=FailTransport())

    # Point to an unreadable/corrupt file
    corrupt_file = tmp_path / "corrupt-keys.json"
    corrupt_file.write_text("NOT_JSON")

    config_corrupt = GatewayConfig(
        client_identity_mode="authenticated",
        client_key_store_path=str(corrupt_file),
    )
    resolver = PrincipalResolver(
        permissions_by_client={"app-client": ("traffic:use", "provider:openrouter")},
        default_permissions=("traffic:use",),
    )
    gen = RuntimeGeneration(
        generation=1, config=config_corrupt, controllers={},
        batch_executor_authority=authority,
        principal_resolver=resolver)

    supervisor = NativeBatchSupervisor()
    # app-client requires key-store to prove eligibility, but key store is corrupt -> fail closed
    resumed = supervisor.resume_recovered_jobs(
        tmp_store, gen,
        policy={"native_providers": ("openrouter",)},
        executor_factory=lambda **kw: executor)

    assert resumed == 0
    assert not poll_attempted.is_set()

    # But if app-client ALSO has a static credential in config, it remains eligible
    from gateway.config_clients import ClientCredential
    config_with_static = GatewayConfig(
        client_identity_mode="authenticated",
        client_key_store_path=str(corrupt_file),
        client_credentials=(ClientCredential(name="app-client", secret="s-001"),),
    )
    gen_static = RuntimeGeneration(
        generation=1, config=config_with_static, controllers={},
        batch_executor_authority=authority,
        principal_resolver=resolver)

    sup_static = NativeBatchSupervisor()
    resumed_static = sup_static.resume_recovered_jobs(
        tmp_store, gen_static,
        policy={"native_providers": ("openrouter",)},
        executor_factory=lambda **kw: executor)

    assert resumed_static == 1
    assert poll_attempted.wait(timeout=2.0)
    sup_static.stop(timeout=2.0)


def test_supervisor_stop_bounds_worker_joins_by_deadline():
    """Shutdown concern: stop(timeout) bounds the entire join duration within deadline."""
    supervisor = NativeBatchSupervisor()
    gate = threading.Event()

    def _slow_worker():
        gate.wait(timeout=5.0)

    # Spawn 5 slow worker threads
    for i in range(5):
        t = threading.Thread(target=_slow_worker)
        t.start()
        supervisor.track_poll(f"slow-{i}", t)

    start = time.monotonic()
    # stop with 0.15s timeout
    supervisor.stop(timeout=0.15)
    elapsed = time.monotonic() - start

    # Stop must have returned promptly bounded by deadline (~0.15 - 0.3s), NOT 5 * 0.15 = 0.75s+
    assert elapsed < 0.45
    gate.set()  # release threads


def test_startup_recovery_failure_raises(monkeypatch, tmp_path):
    """P2 Finding: Startup batch initialization failure is visible and rejects startup."""
    from gateway.runtime.handler_batch import initialize_batch_runtime
    from gateway.runtime.startup import initialize_gateway_runtime

    # Point store path to an unwritable directory/file
    bad_dir = tmp_path / "bad_dir"
    bad_dir.mkdir()
    bad_dir.chmod(0o400)
    unwritable = str(bad_dir / "subdir" / "bad.sqlite3")
    monkeypatch.setenv("LOCUS_BATCH_JOB_STORE_PATH", unwritable)
    # This test exercises BATCH runtime initialization, not the wasted-work
    # fuse. The fuse requires the runaway_guard dependency, which a bare
    # test environment does not carry; disable it so the assertion observes
    # the batch failure instead of the fuse gate (LOC-R35-14 follow-up).
    monkeypatch.setenv("LOCUS_FUSE", "0")

    config = GatewayConfig(
        batch_enabled=True,
        upstream="http://127.0.0.1:9",
        status_api_key="opsecret-000000000000",
        # The config is constructed directly (not from_env), so the env
        # override alone would not reach it; disable the fuse here because
        # this test exercises BATCH runtime init, not the fuse.
        fuse_enabled=False,
    )

    class DummyHandler(GatewayBatchMixin):
        _legacy_batch_runtime_owner = BatchRuntimeOwner()

    DummyHandler.config = config

    class MockParser:
        def __init__(self):
            self.error_message = None
        def error(self, msg):
            self.error_message = msg
            raise RuntimeError(msg)

    # 1. initialize_batch_runtime raises RuntimeError instead of returning None
    with pytest.raises(RuntimeError):
        initialize_batch_runtime(handler=DummyHandler)

    # 2. initialize_gateway_runtime rejects startup via parser.error
    parser = MockParser()
    with pytest.raises(RuntimeError) as excinfo:
        initialize_gateway_runtime(config, DummyHandler, parser)
    assert "failed to initialize batch runtime" in str(excinfo.value)


def test_supervisor_recovery_loop_startup_failure_raises(monkeypatch, tmp_store):
    """Fault-injection regression: Supervisor recovery loop startup failure is visible and rejects startup."""
    from gateway.runtime.handler_batch import initialize_batch_runtime
    from gateway.runtime.startup import initialize_gateway_runtime

    monkeypatch.setenv("LOCUS_BATCH_JOB_STORE_PATH", str(tmp_store.database_path))
    # BATCH runtime failure injection, not the fuse; see the sibling test
    # above (LOC-R35-14 follow-up).
    monkeypatch.setenv("LOCUS_FUSE", "0")

    config = GatewayConfig(
        batch_enabled=True,
        upstream="http://127.0.0.1:9",
        status_api_key="opsecret-000000000000",
        # The config is constructed directly (not from_env), so the env
        # override alone would not reach it; disable the fuse here because
        # this test exercises BATCH runtime init, not the fuse.
        fuse_enabled=False,
    )

    authority = BatchExecutorAuthority("test-exec", 1)
    gen = RuntimeGeneration(
        generation=1, config=config, controllers={},
        batch_executor_authority=authority,
    )

    class FailingSupervisor(NativeBatchSupervisor):
        def start_recovery_loop(self, *args, **kwargs):
            raise RuntimeError("simulated supervisor recovery loop failure")

    class DummyHandler(GatewayBatchMixin):
        _legacy_batch_runtime_owner = BatchRuntimeOwner()
        generation = gen

    DummyHandler._legacy_batch_runtime_owner.supervisor = FailingSupervisor()

    DummyHandler.config = config

    class MockParser:
        def __init__(self):
            self.error_message = None
        def error(self, msg):
            self.error_message = msg
            raise RuntimeError(msg)

    # 1. initialize_batch_runtime raises RuntimeError wrapping the supervisor error
    with pytest.raises(RuntimeError) as excinfo:
        initialize_batch_runtime(handler=DummyHandler)
    assert "simulated supervisor recovery loop failure" in str(excinfo.value)
    assert DummyHandler._legacy_batch_runtime_owner.service is None

    # 2. initialize_gateway_runtime fails loudly via parser.error
    from gateway.runtime.composition import Runtime
    startup_runtime = Runtime(generation=gen)
    startup_runtime.batch_runtime_owner.supervisor = FailingSupervisor()
    monkeypatch.setattr(
        "gateway.runtime.startup.build_runtime",
        lambda *args, **kwargs: startup_runtime)
    parser = MockParser()
    with pytest.raises(RuntimeError) as excinfo:
        initialize_gateway_runtime(config, DummyHandler, parser)
    assert "failed to initialize batch runtime" in str(excinfo.value)
    assert "simulated supervisor recovery loop failure" in str(excinfo.value)


def test_concurrent_cold_start_waits_for_recovery_initialization(monkeypatch, tmp_store):
    from gateway.runtime.handler_batch import initialize_batch_runtime

    monkeypatch.setenv("LOCUS_BATCH_JOB_STORE_PATH", str(tmp_store.database_path))
    config = GatewayConfig(
        batch_enabled=True,
        upstream="http://127.0.0.1:9",
        status_api_key="opsecret-000000000000",
        # The config is constructed directly (not from_env), so the env
        # override alone would not reach it; disable the fuse here because
        # this test exercises BATCH runtime init, not the fuse.
        fuse_enabled=False,
    )
    gen = RuntimeGeneration(
        generation=1, config=config, controllers={},
        batch_executor_authority=BatchExecutorAuthority("test-exec", 1),
    )
    entered = threading.Event()
    release = threading.Event()
    second_started = threading.Event()
    second_done = threading.Event()
    failures = []

    class BlockingFailSupervisor(NativeBatchSupervisor):
        calls = 0

        def start_recovery_loop(self, *args, **kwargs):
            self.calls += 1
            if self.calls == 1:
                entered.set()
                assert release.wait(3)
            raise RuntimeError("recovery initialization failed")

    class DummyHandler(GatewayBatchMixin):
        _legacy_batch_runtime_owner = BatchRuntimeOwner()
        generation = gen

    DummyHandler._legacy_batch_runtime_owner.supervisor = BlockingFailSupervisor()

    DummyHandler.config = config

    def initialize():
        try:
            initialize_batch_runtime(handler=DummyHandler)
        except RuntimeError as exc:
            failures.append(str(exc))

    def initialize_second():
        second_started.set()
        try:
            initialize()
        finally:
            second_done.set()

    first = threading.Thread(target=initialize)
    second = threading.Thread(target=initialize_second)
    first.start()
    assert entered.wait(2)
    second.start()
    assert second_started.wait(2)
    time.sleep(0.05)
    assert not second_done.is_set()
    assert DummyHandler._legacy_batch_runtime_owner.service is None

    release.set()
    first.join(3)
    second.join(3)
    assert not first.is_alive() and not second.is_alive()
    assert len(failures) == 2
    assert DummyHandler._legacy_batch_runtime_owner.service is None
