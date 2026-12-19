"""Regression tests for durable batch budget settlement and restart reconciliation.

Verifies:
1. reserve_batch_budget persists reservation to SQLite store (batch_budget_reservations).
2. settle() updates persistent reservation status to 'settled'.
3. reconcile_interrupted() on UNCERTAIN retains liability in the BudgetGuard and marks store 'retained'.
4. cancel_pending() marks store 'released_unspent'.
5. Restart hydration: an executor resuming polling for a QUEUED job hydrates the budget reservation from the store and settles it upon terminal completion.
6. Headroom guard integration: ForegroundHeadroomGuard instance works directly with native executors.
"""
from __future__ import annotations

import tempfile
from decimal import Decimal
from pathlib import Path
import pytest

from gateway.accounting.budget_types import BudgetPeriod, BudgetScope, _Limit
from gateway.accounting.budgets import BudgetGuard
from gateway.accounting.ledger import SpendLedger
from gateway.batch.budget import BatchBudget, reserve_batch_budget
from gateway.batch.headroom import ForegroundHeadroomGuard
from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, JobUsageSummary,
    UsageProvenance,
)
from gateway.batch.service import BatchSubmission, BatchSubmissionService
from gateway.batch.native_common import BatchHeadroomUnavailable
from gateway.batch.openrouter_executor import OpenRouterNativeBatchExecutor
from gateway.batch.store import BatchExecutorAuthority, BatchJobStore
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, AuthScheme, ProviderCapabilities, TokenCount,
    TranslationMode,
)
from gateway.security.auth import PrincipalResolver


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


def _submit(store, job_id="job-1", client="test-client", requests=None):
    service = BatchSubmissionService(store)
    sub = BatchSubmission(
        client=client, environment="prod", provider="openrouter", account="prod",
        idempotency_key=f"k-{job_id}", mode=BatchExecutionMode.NATIVE,
        requests=requests or [{"model": "m", "messages": [{"role": "user", "content": "hi"}]}],
        job_id=job_id)
    record, created = service.submit_job(submission=sub, principal=_principal(client))
    assert created
    return service, record


def test_durable_budget_persisted_and_settled(tmp_store):
    guard, ledger = _guard()
    job_id = "batch-job-1"
    _submit(tmp_store, job_id=job_id)
    budget = reserve_batch_budget(
        job_id=job_id, client="test-client", provider="openrouter",
        account="prod", model="m", estimate_micros=1_000_000,
        budget_usd=1.0, budget_guard=guard, store=tmp_store)

    assert budget is not None
    # Check that reservation was persisted in store
    res = tmp_store.get_budget_reservation(job_id)
    assert res is not None
    assert res["job_id"] == job_id
    assert res["status"] == "reserved"
    assert res["estimate_micros"] == 1_000_000
    assert res["client"] == "test-client"

    # Settle known usage
    usage = JobUsageSummary(
        input_tokens=TokenCount(100, UsageProvenance.KNOWN),
        output_tokens=TokenCount(200, UsageProvenance.KNOWN),
    )
    outcome = budget.settle(usage)
    assert outcome == "settled"

    # Check that store was updated
    res2 = tmp_store.get_budget_reservation(job_id)
    assert res2["status"] == "settled"


def test_restart_reconciliation_retains_uncertain_budget(tmp_store):
    guard, ledger = _guard()
    job_id = "batch-job-uncertain"

    # Create job in SUBMITTING state (no remote id -> crash window)
    _submit(tmp_store, job_id=job_id)
    tmp_store.claim_submission(job_id)

    # Reserve budget for it
    budget = reserve_batch_budget(
        job_id=job_id, client="test-client", provider="openrouter",
        account="prod", model="m", estimate_micros=2_500_000,
        budget_usd=2.5, budget_guard=guard, store=tmp_store)
    assert budget is not None

    res = tmp_store.get_budget_reservation(job_id)
    assert res["status"] == "reserved"

    # Simulate process restart reconciliation: SUBMITTING without remote id -> UNCERTAIN
    summary = tmp_store.reconcile_interrupted(budget_guard=guard)
    assert job_id in summary["uncertain"]

    # Verify that the store marked the reservation as retained
    res2 = tmp_store.get_budget_reservation(job_id)
    assert res2["status"] == "retained"
    assert res2["outcome"] == "restart_reconcile_uncertain"

    # Verify that BudgetGuard retained liability for the estimate ($2.50)
    assert len(guard._liabilities) == 1
    liab = guard._liabilities[0]
    assert liab.attempt_id == f"batch-{job_id}"
    assert liab.amount == Decimal("2.500000")


def test_cancel_pending_releases_budget_reservation(tmp_store):
    guard, ledger = _guard()
    job_id = "batch-job-cancel"

    _submit(tmp_store, job_id=job_id)

    reserve_batch_budget(
        job_id=job_id, client="test-client", provider="openrouter",
        account="prod", model="m", estimate_micros=500_000,
        budget_usd=0.5, budget_guard=guard, store=tmp_store)

    assert tmp_store.get_budget_reservation(job_id)["status"] == "reserved"

    # Locally cancel pending job
    tmp_store.cancel_pending(job_id)

    res = tmp_store.get_budget_reservation(job_id)
    assert res["status"] == "released_unspent"
    assert res["outcome"] == "cancelled_pending"


def test_executor_hydrates_persisted_budget_after_restart(tmp_store):
    guard, ledger = _guard()
    job_id = "batch-job-poll-restart"

    _submit(tmp_store, job_id=job_id)
    tmp_store.claim_submission(job_id)
    tmp_store.update_state(job_id, BatchJobState.QUEUED, upstream_batch_id="remote-batch-999")

    # Persist reservation
    reserve_batch_budget(
        job_id=job_id, client="test-client", provider="openrouter",
        account="prod", model="m", estimate_micros=1_500_000,
        budget_usd=1.5, budget_guard=guard, store=tmp_store)

    # New executor instance (simulating post-restart process)
    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    class FakeTransport:
        def request(self, method, url, headers=None, body=None):
            if method == "GET":
                return 200, {
                    "id": "remote-batch-999", "status": "completed",
                    "total_requests": 1, "completed_requests": 1, "failed_requests": 0,
                    "usage": {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
                }
            return 200, {}

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority, budget_guard=guard,
        transport=FakeTransport())

    # Notice executor._budgets is empty initially (restart)
    assert job_id not in executor._budgets

    # Settle budget through executor
    usage = JobUsageSummary(
        input_tokens=TokenCount(10, UsageProvenance.KNOWN),
        output_tokens=TokenCount(20, UsageProvenance.KNOWN),
    )
    executor._settle_budget(job_id, usage=usage, terminal="completed")

    # Store reservation must now be settled
    res = tmp_store.get_budget_reservation(job_id)
    assert res["status"] == "settled"


def test_headroom_guard_callable_integration(tmp_store):
    from gateway.admission import AdmissionController
    from gateway.config import GatewayConfig

    config = GatewayConfig(
        max_concurrent_global=2, max_concurrent_per_client=2,
        max_concurrent_per_model=2, model_max_concurrent=2,
        log_enabled=False)
    controller = AdmissionController(config)

    guard = ForegroundHeadroomGuard(controller, reserve=1, enabled=True)
    # ForegroundHeadroomGuard instance is callable
    assert callable(guard)

    authority = BatchExecutorAuthority("test-exec", 1)
    caps = ProviderCapabilities(
        provider="openrouter", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))

    executor = OpenRouterNativeBatchExecutor(
        store=tmp_store, provider_caps=caps, native_providers=("openrouter",),
        principal=_principal("test-client"), authority=authority,
        require_foreground_headroom=True, headroom_guard=guard)

    rec = BatchJobRecord(
        job_id="j-hr", client="test-client", environment="prod", provider="openrouter",
        account="a", mode=BatchExecutionMode.NATIVE, state=BatchJobState.PENDING,
        idempotency_key="k", request_count=1)

    # 0 active work: headroom check passes without exception
    executor._check_headroom(rec)

    # Saturate capacity: 2 active background work
    e1 = controller.request_admission("c1", 2, 1.0, "")
    controller.wait_for_admission(e1, 1.0)
    e2 = controller.request_admission("c2", 2, 1.0, "")
    controller.wait_for_admission(e2, 1.0)

    # Headroom check fails closed with BatchHeadroomUnavailable
    with pytest.raises(BatchHeadroomUnavailable):
        executor._check_headroom(rec)

    controller.release("c1", 2, "", ticket=e1)
    controller.release("c2", 2, "", ticket=e2)
