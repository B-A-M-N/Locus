"""Acceptance and regression tests for durable batch spending enforcement.

Covers Increment 2 requirements:
1. derive_batch_estimate_micros fails closed on missing output ceiling, unpriced models, invalid requests.
2. BudgetScope.BATCH limits batch inference without constraining interactive inference.
3. Concurrent native jobs competing for remaining budget: no over-admission.
4. Database write failure after in-memory reservation releases the hold immediately (no leaked hold).
5. Exact idempotency replay reuses existing reservation without double-allocating.
6. Process restart restores outstanding budget exposure for queued remote jobs before accepting new work.
7. Cross-provider cumulative spending enforcement under shared batch ceiling.
8. Candidate validation enforces prerequisites (enforce mode, durable ledger, price table, single process).
9. Budget contraction below existing liabilities blocks new exposure without corrupting existing jobs.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
from decimal import Decimal
from pathlib import Path
from unittest import mock
from unittest.mock import MagicMock
import pytest

from gateway.accounting.budget_types import (
    BudgetDecision,
    BudgetExceededError,
    BudgetHold,
    BudgetPeriod,
    BudgetScope,
    _Limit,
)
from gateway.accounting.budgets import BudgetGuard
from gateway.accounting.ledger import SpendLedger, SpendQuery
from gateway.accounting.ledger_types import SpendEntry
from gateway.accounting.pricing import ModelPrice, PriceTable, PriceVersion
from gateway.accounting.service import AccountingService
from gateway.accounting.usage import UsageObservation
from gateway.batch.budget import (
    BatchBudget,
    derive_batch_estimate_micros,
    reserve_batch_budget,
    validate_estimate_micros,
)
from gateway.batch.job import (
    BatchExecutionMode,
    BatchJobRecord,
    BatchJobState,
    BatchRequestResult,
    JobUsageSummary,
    RequestOutcome,
    UsageProvenance,
)
from gateway.batch.native_common import BatchBudgetNotConfigured
from gateway.batch.service import BatchSubmission, BatchSubmissionService
from gateway.batch.store import BatchExecutorAuthority, BatchJobStore
from gateway.config import GatewayConfig
from gateway.config_validation import validate_gateway_config
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH,
    AuthScheme,
    ProviderCapabilities,
    TokenCount,
    TranslationMode,
)


from gateway.security.auth import PrincipalResolver


def _create_price_table():
    prices = {
        "m-priced": ModelPrice(
            input_rate=Decimal("0.000010"),   # $10 / 1M tokens
            output_rate=Decimal("0.000030"),  # $30 / 1M tokens
        ),
        "anthropic/claude-3-opus": ModelPrice(
            input_rate=Decimal("0.000015"),
            output_rate=Decimal("0.000075"),
        ),
        "openai/gpt-4o": ModelPrice(
            input_rate=Decimal("0.000005"),
            output_rate=Decimal("0.000015"),
        ),
    }
    return PriceTable("openrouter", "v1", rates=prices)


def _submit(store, job_id, client="client-a", provider="openrouter", account="prod", requests=None):
    service = BatchSubmissionService(store)
    sub = BatchSubmission(
        client=client, environment="prod", provider=provider, account=account,
        idempotency_key=f"k-{job_id}", mode=BatchExecutionMode.NATIVE,
        requests=requests or [{"model": "m", "max_tokens": 100, "messages": [{"role": "user", "content": "hi"}]}],
        job_id=job_id)
    resolver = PrincipalResolver(
        permissions_by_client={client: ("traffic:use",)},
        default_permissions=("traffic:use",))
    principal = resolver.resolve_authenticated(client, "fp-0000000000000000")
    service.submit_job(submission=sub, principal=principal)


@pytest.fixture
def tmp_store():
    with tempfile.TemporaryDirectory() as td:
        store = BatchJobStore(database_path=Path(td) / "batch-test.sqlite3")
        yield store


def test_derive_batch_estimate_fails_closed_without_output_ceiling():
    """Missing max_tokens / max_completion_tokens must fail closed (return None), never default 4096."""
    prices = _create_price_table()
    req_without_max = [
        {"model": "m-priced", "messages": [{"role": "user", "content": "hello"}]}
    ]
    # Must NOT default to 4096; must return None because output ceiling is unbounded!
    est = derive_batch_estimate_micros(req_without_max, prices=prices)
    assert est is None, f"Expected None for request without output bound, got {est}"

    # Declared positive max_tokens succeeds
    req_with_max = [
        {"model": "m-priced", "max_tokens": 100, "messages": [{"role": "user", "content": "hello"}]}
    ]
    est2 = derive_batch_estimate_micros(req_with_max, prices=prices)
    assert est2 is not None and est2 > 0

    # max_completion_tokens also accepted
    req_with_max_comp = [
        {"model": "m-priced", "max_completion_tokens": 50, "messages": [{"role": "user", "content": "hello"}]}
    ]
    est3 = derive_batch_estimate_micros(req_with_max_comp, prices=prices)
    assert est3 is not None and est3 > 0

    # Negative or non-integer max_tokens fails closed
    req_invalid_max = [
        {"model": "m-priced", "max_tokens": -5, "messages": [{"role": "user", "content": "hello"}]}
    ]
    assert derive_batch_estimate_micros(req_invalid_max, prices=prices) is None

    # Fractional max_tokens must be strictly rejected (not truncated to int)
    req_float_max_1 = [
        {"model": "m-priced", "max_tokens": 1.9, "messages": [{"role": "user", "content": "hello"}]}
    ]
    assert derive_batch_estimate_micros(req_float_max_1, prices=prices) is None

    req_float_max_2 = [
        {"model": "m-priced", "max_tokens": 100.7, "messages": [{"role": "user", "content": "hello"}]}
    ]
    assert derive_batch_estimate_micros(req_float_max_2, prices=prices) is None

    # Boolean max_tokens rejected
    req_bool_max = [
        {"model": "m-priced", "max_tokens": True, "messages": [{"role": "user", "content": "hello"}]}
    ]
    assert derive_batch_estimate_micros(req_bool_max, prices=prices) is None

    # String max_tokens rejected
    req_str_max = [
        {"model": "m-priced", "max_tokens": "100", "messages": [{"role": "user", "content": "hello"}]}
    ]
    assert derive_batch_estimate_micros(req_str_max, prices=prices) is None


def test_derive_batch_estimate_fails_closed_with_unpriced_model():
    """Unpriced models must return None, refusing budget-enforced dispatch."""
    prices = _create_price_table()
    req = [
        {"model": "unknown-unpriced-model", "max_tokens": 100, "messages": [{"role": "user", "content": "hi"}]}
    ]
    assert derive_batch_estimate_micros(req, prices=prices) is None


def test_budget_scope_batch_does_not_constrain_interactive_inference():
    """BudgetScope.BATCH ceiling applies only to batch workload, never interactive requests."""
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (
            _Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("10.00")),
            _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, Decimal("100.00")),
        ),
    )

    # Interactive check: should evaluate GLOBAL ($100), not BATCH ($10)
    decision = guard.check(projected_cost=Decimal("15.00"), is_batch=False)
    assert decision.allowed is True
    assert decision.limit == Decimal("100.00")

    # Batch check: evaluates BATCH ($10), so $15 is denied
    decision_batch = guard.check(projected_cost=Decimal("15.00"), is_batch=True)
    assert decision_batch.allowed is False
    assert decision_batch.limit == Decimal("10.00")
    assert decision_batch.scope == BudgetScope.BATCH


def test_two_concurrent_native_jobs_competing_for_last_budget(tmp_store):
    """Simultaneous multi-threaded reservation attempts competing for budget: no over-admission."""
    ledger = SpendLedger()
    # Batch budget of $1.00
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )

    thread_count = 4
    for i in range(thread_count):
        _submit(tmp_store, job_id=f"job-concurrent-{i}", client=f"client-{i}")

    barrier = threading.Barrier(thread_count)
    results = [None] * thread_count
    exceptions = [None] * thread_count

    def _worker(idx: int):
        barrier.wait()
        try:
            results[idx] = reserve_batch_budget(
                job_id=f"job-concurrent-{idx}", client=f"client-{idx}", provider="openrouter",
                account="acc", model="m", estimate_micros=600_000,
                budget_usd=1.0, budget_guard=guard, store=tmp_store)
        except Exception as exc:
            exceptions[idx] = exc

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(thread_count)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Exactly 1 thread must succeed with $0.60, and the remaining 3 must fail with BudgetExceededError
    successes = [r for r in results if r is not None]
    failures = [e for e in exceptions if isinstance(e, BudgetExceededError)]
    assert len(successes) == 1, f"Expected exactly 1 success, got {len(successes)}"
    assert len(failures) == 3, f"Expected 3 BudgetExceededErrors, got {len(failures)}"
    assert len(guard._holds) == 1
    assert guard._holds[0].amount == Decimal("0.600000")


def test_database_write_failure_after_in_memory_reservation_releases_hold():
    """Database write failure in record_budget_reservation must release in-memory hold immediately."""
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )

    # Mock store that fails on record_budget_reservation
    faulty_store = MagicMock()
    faulty_store.get_budget_reservation.return_value = None
    faulty_store.record_budget_reservation.side_effect = RuntimeError("SQLite disk I/O error")

    with pytest.raises(RuntimeError, match="SQLite disk I/O error"):
        reserve_batch_budget(
            job_id="job-db-fault", client="client-a", provider="openrouter",
            account="acc", model="m", estimate_micros=500_000,
            budget_usd=1.0, budget_guard=guard, store=faulty_store)

    # In-memory hold MUST be released (not leaked on guard)
    assert len(guard._holds) == 0, f"Leaked in-memory holds found: {guard._holds}"


def test_idempotency_replay_reuses_existing_reservation(tmp_store):
    """Exact idempotency replay must reuse existing reservation rather than allocate a second hold."""
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )

    job_id = "job-idempotent-replay"
    _submit(tmp_store, job_id=job_id, client="client-a")
    # First submission reserves $0.60
    b1 = reserve_batch_budget(
        job_id=job_id, client="client-a", provider="openrouter",
        account="acc", model="m", estimate_micros=600_000,
        budget_usd=1.0, budget_guard=guard, store=tmp_store)
    assert b1 is not None
    assert len(guard._holds) == 1

    # Replay with same job_id must reuse existing reservation, not allocate second $0.60 hold
    # (If it allocated a second $0.60, it would fail with BudgetExceededError since $0.60+$0.60 > $1.00)
    b2 = reserve_batch_budget(
        job_id=job_id, client="client-a", provider="openrouter",
        account="acc", model="m", estimate_micros=600_000,
        budget_usd=1.0, budget_guard=guard, store=tmp_store)
    assert b2 is not None
    # Still only 1 hold outstanding, not 2
    assert len(guard._holds) == 1


def test_restart_reconciliation_restores_queued_job_exposure(tmp_store):
    """Process restart restores outstanding budget exposure for queued remote jobs before accepting new work."""
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )

    job_id = "job-remote-queued"
    # Remote job was submitted, queued upstream with remote id
    service = BatchSubmissionService(tmp_store)
    sub = BatchSubmission(
        client="client-a", environment="prod", provider="openrouter", account="prod",
        idempotency_key="k-remote-1", mode=BatchExecutionMode.NATIVE,
        requests=[{"model": "m", "messages": [{"role": "user", "content": "hi"}]}],
        job_id=job_id)
    from gateway.security.auth import PrincipalResolver
    resolver = PrincipalResolver(
        permissions_by_client={"client-a": ("traffic:use",)},
        default_permissions=("traffic:use",))
    principal = resolver.resolve_authenticated("client-a", "fp-0000000000000000")
    service.submit_job(submission=sub, principal=principal)
    tmp_store.claim_submission(job_id)
    tmp_store.update_state(job_id, BatchJobState.QUEUED, upstream_batch_id="remote-openrouter-batch-123")

    # Record durable reservation of $0.80
    tmp_store.record_budget_reservation(
        job_id=job_id, reservation_id="res-remote-1",
        client="client-a", provider="openrouter", account="prod",
        model="m", estimate_micros=800_000, amount_usd="0.800000",
        status="reserved")

    # Verify that in-memory guard is currently empty (simulating freshly restarted process)
    assert len(guard._holds) == 0

    # Reconcile restart
    summary = tmp_store.reconcile_interrupted(budget_guard=guard)
    assert job_id in summary["queued"]

    # The $0.80 exposure MUST be restored in guard
    assert len(guard._holds) == 1
    assert guard._holds[0].amount == Decimal("0.800000")

    # A new job requesting $0.30 MUST be rejected because $0.80 (restored) + $0.30 = $1.10 > $1.00
    with pytest.raises(BudgetExceededError):
        reserve_batch_budget(
            job_id="job-new-after-restart", client="client-b", provider="openrouter",
            account="prod", model="m", estimate_micros=300_000,
            budget_usd=1.0, budget_guard=guard, store=tmp_store)


def test_cross_provider_cumulative_spending(tmp_store):
    """Spend across OpenRouter and Anthropic both count towards the shared batch ceiling."""
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )

    _submit(tmp_store, job_id="job-or-1", client="client-a", provider="openrouter")
    _submit(tmp_store, job_id="job-ant-1", client="client-b", provider="anthropic")

    # OpenRouter reserves $0.60
    b_or = reserve_batch_budget(
        job_id="job-or-1", client="client-a", provider="openrouter",
        account="acc-or", model="m", estimate_micros=600_000,
        budget_usd=1.0, budget_guard=guard, store=tmp_store)
    assert b_or is not None

    # Anthropic attempts to reserve $0.50 -> must fail against shared ceiling
    with pytest.raises(BudgetExceededError):
        reserve_batch_budget(
            job_id="job-ant-1", client="client-b", provider="anthropic",
            account="acc-ant", model="m", estimate_micros=500_000,
            budget_usd=1.0, budget_guard=guard, store=tmp_store)


def test_reloading_reduced_budget_blocks_new_exposure_without_corrupting_existing(tmp_store):
    """Reducing configured budget below existing liabilities blocks new exposure without corrupting existing jobs."""
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("10.00")),),
    )

    _submit(tmp_store, job_id="job-retained-1", client="client-a", provider="openrouter")
    _submit(tmp_store, job_id="job-after-reduction", client="client-b", provider="openrouter")

    # Job 1 reserves $6.00 and is retained as uncertain liability
    b1 = reserve_batch_budget(
        job_id="job-retained-1", client="client-a", provider="openrouter",
        account="acc", model="m", estimate_micros=6_000_000,
        budget_usd=10.0, budget_guard=guard, store=tmp_store)
    b1.settle(None, terminal="uncertain")
    assert len(guard._liabilities) == 1

    # Reload: budget reduced to $5.00
    new_guard = guard.with_policy((
        _Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("5.00")),
    ))

    # Existing liability ($6.00) already exceeds new budget ($5.00). New reservation ($1.00) must be denied.
    with pytest.raises(BudgetExceededError):
        reserve_batch_budget(
            job_id="job-after-reduction", client="client-b", provider="openrouter",
            account="acc", model="m", estimate_micros=1_000_000,
            budget_usd=5.0, budget_guard=new_guard, store=tmp_store)


def test_positive_batch_budget_candidate_validation():
    """Positive LOCUS_BATCH_BUDGET_USD requires enforce mode, durable accounting, ledger/prices paths, process count <= 1."""
    config = GatewayConfig(
        upstream="http://127.0.0.1:1",
        batch_enabled=True,
        batch_budget_usd=5.0,
    )
    # Default env has budget_mode=observe -> fails closed
    with pytest.raises(ValueError, match="requires LOCUS_BUDGET_MODE=enforce"):
        validate_gateway_config(config)

    with tempfile.TemporaryDirectory() as td:
        dummy_ledger = Path(td) / "ledger.sqlite3"
        dummy_prices = Path(td) / "prices.json"
        dummy_prices.write_text('{"rates": {}}')

        # With all required conditions satisfied
        env_good = {
            "LOCUS_BUDGET_MODE": "enforce",
            "LOCUS_ACCOUNTING_MODE": "durable",
            "LOCUS_LEDGER_PATH": str(dummy_ledger),
            "LOCUS_PRICES_PATH": str(dummy_prices),
            "LOCUS_PROCESS_COUNT": "1",
        }
        with mock.patch.dict(os.environ, env_good):
            validate_gateway_config(config)

        # Multi-process enforce fails closed
        env_multi = dict(env_good, LOCUS_PROCESS_COUNT="2")
        with mock.patch.dict(os.environ, env_multi):
            with pytest.raises(ValueError, match="enforced budgets cannot share an accounting domain"):
                validate_gateway_config(config)

        # Memory accounting fails closed
        env_mem = dict(env_good, LOCUS_ACCOUNTING_MODE="memory")
        with mock.patch.dict(os.environ, env_mem):
            with pytest.raises(ValueError, match="requires durable accounting storage"):
                validate_gateway_config(config)


def test_repeated_restarts_preserve_uncertain_liabilities(tmp_store):
    """P0 remediation: repeated process restarts never erase unresolved uncertain liabilities."""
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )

    job_id = "job-multi-restart-liability"
    _submit(tmp_store, job_id=job_id, client="client-a")
    reserve_batch_budget(
        job_id=job_id, client="client-a", provider="openrouter",
        account="acc", model="m", estimate_micros=800_000,
        budget_usd=1.0, budget_guard=guard, store=tmp_store)

    # Simulate crash before completion: job in SUBMITTING without payload
    tmp_store.update_state(job_id, BatchJobState.SUBMITTING)
    with tmp_store._write_lock:
        conn = tmp_store._connect()
        conn.execute("DELETE FROM batch_job_payloads WHERE job_id=?", (job_id,))
        conn.commit()
        conn.close()

    # Restart 1: job transitions to UNCERTAIN, reservation to 'retained'
    s1 = tmp_store.reconcile_interrupted(budget_guard=guard)
    assert job_id in s1["uncertain"]
    assert len(guard._liabilities) == 1
    assert guard._liabilities[0].amount == Decimal("0.800000")

    # Restart 2: Fresh BudgetGuard instance (simulating killed process restart)
    fresh_guard_2 = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    assert len(fresh_guard_2._liabilities) == 0
    s2 = tmp_store.reconcile_interrupted(budget_guard=fresh_guard_2)
    # The $0.80 uncertain liability MUST be restored on the 2nd restart!
    assert len(fresh_guard_2._liabilities) == 1
    assert fresh_guard_2._liabilities[0].amount == Decimal("0.800000")

    # A new $0.80 reservation attempt MUST be denied because $0.80 (retained) + $0.80 = $1.60 > $1.00
    with pytest.raises(BudgetExceededError):
        reserve_batch_budget(
            job_id="job-new-denied-restart-2", client="client-b", provider="openrouter",
            account="acc", model="m", estimate_micros=800_000,
            budget_usd=1.0, budget_guard=fresh_guard_2, store=tmp_store)

    # Restart 3: Another fresh BudgetGuard instance
    fresh_guard_3 = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    tmp_store.reconcile_interrupted(budget_guard=fresh_guard_3)
    assert len(fresh_guard_3._liabilities) == 1
    assert fresh_guard_3._liabilities[0].amount == Decimal("0.800000")

    # Still denied on restart 3
    with pytest.raises(BudgetExceededError):
        reserve_batch_budget(
            job_id="job-new-denied-restart-3", client="client-c", provider="openrouter",
            account="acc", model="m", estimate_micros=800_000,
            budget_usd=1.0, budget_guard=fresh_guard_3, store=tmp_store)


def test_native_batch_settlement_per_request_pricing_and_failure_protection(tmp_store):
    """P0 remediation: Every completed billable request books priced amount before exposure is released.
    Unpriced models, missing models, or failed ledger writes retain exposure and protect the budget."""
    from gateway.accounting.service import AccountingService
    from gateway.accounting.ledger import SpendQuery
    from gateway.batch.job import BatchRequestResult, RequestOutcome

    prices = _create_price_table()
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    svc = AccountingService(ledger, guard, prices)

    # Scenario A: Settle a batch where model was "" at reservation, but results have priced models
    job_id_a = "job-settle-priced"
    _submit(tmp_store, job_id=job_id_a)
    b_a = reserve_batch_budget(
        job_id=job_id_a, client="client-a", provider="openrouter",
        account="acc", model="", estimate_micros=600_000,
        budget_usd=1.0, budget_guard=guard, accounting_service=svc, store=tmp_store)

    results_a = [
        BatchRequestResult(
            index=0, outcome=RequestOutcome.COMPLETED, status=200,
            provider="openrouter", account="acc", model="m-priced",
            usage=JobUsageSummary(
                input_tokens=TokenCount(1000, UsageProvenance.KNOWN),
                output_tokens=TokenCount(2000, UsageProvenance.KNOWN),
            )),
        BatchRequestResult(
            index=1, outcome=RequestOutcome.COMPLETED, status=200,
            provider="openrouter", account="acc", model="anthropic/claude-3-opus",
            usage=JobUsageSummary(
                input_tokens=TokenCount(500, UsageProvenance.KNOWN),
                output_tokens=TokenCount(1000, UsageProvenance.KNOWN),
            )),
    ]
    outcome_a = b_a.settle(results=results_a)
    assert outcome_a == "settled"
    assert b_a.hold.released is True

    # Assert that spend ledger rows were created and cost is strictly > 0
    entries = list(ledger.entries())
    assert len(entries) == 2
    assert all(e.cost is not None and e.cost > Decimal("0") for e in entries)
    total_batch_spend = ledger.sum_spend(SpendQuery(is_batch=True))
    # m-priced: 1000 * $0.000010 + 2000 * $0.000030 = $0.01 + $0.06 = $0.07
    # claude-3-opus: 500 * $0.000015 + 1000 * $0.000075 = $0.0075 + $0.075 = $0.0825
    # total = $0.1525
    assert total_batch_spend == Decimal("0.152500")

    # Scenario B: Settlement failure path: One request has an unpriced model
    job_id_b = "job-settle-unpriced"
    _submit(tmp_store, job_id=job_id_b)
    b_b = reserve_batch_budget(
        job_id=job_id_b, client="client-a", provider="openrouter",
        account="acc", model="", estimate_micros=500_000,
        budget_usd=1.0, budget_guard=guard, accounting_service=svc, store=tmp_store)

    results_b = [
        BatchRequestResult(
            index=0, outcome=RequestOutcome.COMPLETED, status=200,
            provider="openrouter", account="acc", model="unknown-unpriced-model",
            usage=JobUsageSummary(
                input_tokens=TokenCount(1000, UsageProvenance.KNOWN),
                output_tokens=TokenCount(2000, UsageProvenance.KNOWN),
            )),
    ]
    outcome_b = b_b.settle(results=results_b)
    # Must NOT settle as $0 spend! Must fail closed and retain liability!
    assert outcome_b == "retained"
    assert len(guard._liabilities) == 1
    assert guard._liabilities[0].amount == Decimal("0.500000")


def test_end_to_end_acceptance_workflow_openrouter_openai_anthropic(tmp_store):
    """End-to-end acceptance sequence:
    1. Configure $1.00 batch limit with price table.
    2. Submit and complete priced native batch, verifying nonzero durable ledger charge and released reservation.
    3. Create another batch with $0.80 of uncertain exposure.
    4. Simulate two independent process restarts using fresh accounting and store.
    5. Verify another $0.80 submission is denied after each restart.
    6. Verify for OpenRouter, OpenAI, and Anthropic with concurrent submissions."""
    from gateway.accounting.service import AccountingService
    from gateway.accounting.ledger import SpendQuery
    from gateway.batch.job import BatchRequestResult, RequestOutcome

    prices = _create_price_table()

    for prov, test_model in [
        ("openrouter", "m-priced"),
        ("openai", "openai/gpt-4o"),
        ("anthropic", "anthropic/claude-3-opus"),
    ]:
        with tempfile.TemporaryDirectory() as td:
            local_store = BatchJobStore(database_path=Path(td) / "batch.sqlite3")
            ledger = SpendLedger()
            guard = BudgetGuard(
                ledger,
                (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
            )
            svc = AccountingService(ledger, guard, prices)

            # Step 1 & 2: Submit and complete priced native batch
            job_1 = f"e2e-{prov}-completed"
            _submit(local_store, job_id=job_1, provider=prov)
            b1 = reserve_batch_budget(
                job_id=job_1, client="client-a", provider=prov, account="prod",
                model=test_model, estimate_micros=100_000, budget_usd=1.0,
                budget_guard=guard, accounting_service=svc, store=local_store)
            assert b1 is not None

            res1 = [
                BatchRequestResult(
                    index=0, outcome=RequestOutcome.COMPLETED, status=200,
                    provider=prov, account="prod", model=test_model,
                    usage=JobUsageSummary(
                        input_tokens=TokenCount(1000, UsageProvenance.KNOWN),
                        output_tokens=TokenCount(1000, UsageProvenance.KNOWN),
                    )),
            ]
            outcome = b1.settle(results=res1)
            assert outcome == "settled"
            assert b1.hold.released is True
            charge = ledger.sum_spend(SpendQuery(is_batch=True))
            assert charge > Decimal("0")

            # Step 3: Create another batch with $0.80 uncertain exposure
            job_2 = f"e2e-{prov}-uncertain"
            _submit(local_store, job_id=job_2, provider=prov)
            b2 = reserve_batch_budget(
                job_id=job_2, client="client-b", provider=prov, account="prod",
                model=test_model, estimate_micros=800_000, budget_usd=1.0,
                budget_guard=guard, accounting_service=svc, store=local_store)
            # Retain exposure as uncertain
            b2.settle(None, terminal="uncertain")
            assert len(guard._liabilities) == 1

            # Step 4 & 5: Simulate two independent process restarts
            for restart_num in (1, 2):
                fresh_guard = BudgetGuard(
                    ledger,
                    (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
                )
                local_store.reconcile_interrupted(budget_guard=fresh_guard)
                assert len(fresh_guard._liabilities) == 1
                assert fresh_guard._liabilities[0].amount == Decimal("0.800000")

                # Verify another $0.80 submission is denied after each restart
                with pytest.raises(BudgetExceededError):
                    _submit(local_store, job_id=f"e2e-{prov}-denied-{restart_num}", provider=prov)
                    reserve_batch_budget(
                        job_id=f"e2e-{prov}-denied-{restart_num}", client="client-c", provider=prov,
                        account="prod", model=test_model, estimate_micros=800_000,
                        budget_usd=1.0, budget_guard=fresh_guard, store=local_store)


def test_failed_durability_write_preserves_hold_and_recovers_inconsistent_terminal_record(tmp_path):
    """P0 fault injection: when store update fails during settlement,

    1. The hold must NOT be released.
    2. Budget guard/accounting must be marked degraded.
    3. New billable reservations must be denied under degraded state.
    4. When job state becomes terminal and process restarts, the inconsistent
       terminal record ('reserved' reservation for a terminal job) is reconstructed
       into an uncertain liability in BudgetGuard.
    5. Multiple subsequent restarts preserve the reconstructed liability.
    """
    import sqlite3
    from gateway.accounting.budgets import AccountingDegradedError

    db_path = str(tmp_path / "durability_fault.sqlite3")
    store = BatchJobStore(database_path=db_path)
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    prices = _create_price_table()
    service = AccountingService(ledger, guard, prices)

    job_id = "job-durability-fault"
    _submit(store, job_id=job_id, provider="openrouter")
    budget = reserve_batch_budget(
        job_id=job_id, client="client-a", provider="openrouter", account="prod",
        model="m-priced", estimate_micros=800_000, budget_usd=1.0,
        budget_guard=guard, accounting_service=service, store=store,
    )
    assert budget is not None
    assert len(guard._holds) == 1
    assert not budget.hold.released

    # Inject failure into store.update_budget_reservation
    orig_update = store.update_budget_reservation

    def fail_update(*args, **kwargs):
        raise sqlite3.OperationalError("injected disk I/O failure on reservation update")

    store.update_budget_reservation = fail_update

    # Settle attempts to retain (settlement failure)
    with pytest.raises(sqlite3.OperationalError):
        budget.settle(None, terminal="failed_network")

    # Invariant 1: Hold is NOT released!
    assert not budget.hold.released
    # Invariant 2: Guard is degraded!
    assert guard.degraded
    # Invariant 3: New billable reservation is refused because accounting is degraded!
    _submit(store, job_id="job-degraded-denied", provider="openrouter")
    with pytest.raises(AccountingDegradedError):
        reserve_batch_budget(
            job_id="job-degraded-denied", client="client-b", provider="openrouter", account="prod",
            model="m-priced", estimate_micros=100_000, budget_usd=1.0,
            budget_guard=guard, accounting_service=service, store=store,
        )

    # Restore real store update method
    store.update_budget_reservation = orig_update

    # Now simulate what a terminal executor poll can do: mark the job COMPLETED
    store.update_state(job_id, BatchJobState.COMPLETED)
    # Reservation in SQLite is still 'reserved', while job is 'completed' (inconsistent terminal record)
    res = store.get_budget_reservation(job_id)
    assert res["status"] == "reserved"

    # Simulate 1st restart:
    guard_restart_1 = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    summary = store.reconcile_interrupted(budget_guard=guard_restart_1)
    assert job_id in summary.get("reconstructed_terminal", [])
    assert len(guard_restart_1._liabilities) == 1
    assert guard_restart_1._liabilities[0].amount == Decimal("0.800000")
    # Reservation status in DB is now updated to 'retained'
    res_after = store.get_budget_reservation(job_id)
    assert res_after["status"] == "retained"

    # Under $1.00 budget, $0.80 is retained. A new $0.80 request must be DENIED!
    _submit(store, job_id="job-restart-denied", provider="openrouter")
    with pytest.raises(BudgetExceededError):
        reserve_batch_budget(
            job_id="job-restart-denied", client="client-c", provider="openrouter", account="prod",
            model="m-priced", estimate_micros=800_000, budget_usd=1.0,
            budget_guard=guard_restart_1, store=store,
        )

    # Simulate 2nd restart:
    guard_restart_2 = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    store.reconcile_interrupted(budget_guard=guard_restart_2)
    assert len(guard_restart_2._liabilities) == 1
    assert guard_restart_2._liabilities[0].amount == Decimal("0.800000")


def test_mixed_batch_outcome_settlement_conservative_reconciliation(tmp_path):
    """Mixed batch outcomes:

    - Completed requests with known usage are priced and recorded in the ledger.
    - Failed requests WITHOUT definitive zero-charge evidence retain conservative liability.
    - Total exposure = booked spend + retained liability (no double counting).
    - Failed requests WITH definitive zero-charge evidence do not retain liability.
    """
    db_path = str(tmp_path / "mixed.sqlite3")
    store = BatchJobStore(database_path=db_path)
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    prices = _create_price_table()
    service = AccountingService(ledger, guard, prices)

    # 1. Mixed batch with 1 completed priced request and 1 failed request without usage
    job_1 = "job-mixed-unknown"
    _submit(store, job_id=job_1, provider="openrouter")
    b1 = reserve_batch_budget(
        job_id=job_1, client="client-a", provider="openrouter", account="prod",
        model="m-priced", estimate_micros=10_000, budget_usd=1.0,
        budget_guard=guard, accounting_service=service, store=store,
    )
    assert b1 is not None

    res_mixed = [
        BatchRequestResult(
            index=0, outcome=RequestOutcome.COMPLETED, status=200,
            provider="openrouter", account="prod", model="m-priced",
            usage=JobUsageSummary(
                input_tokens=TokenCount(100, UsageProvenance.KNOWN),
                output_tokens=TokenCount(200, UsageProvenance.KNOWN),
            ),
        ),
        BatchRequestResult(
            index=1, outcome=RequestOutcome.FAILED, status=500,
            provider="openrouter", account="prod", model="m-priced",
            error_kind="internal_error",
            usage=JobUsageSummary(),  # no usage
        ),
    ]

    outcome1 = b1.settle(results=res_mixed)
    assert outcome1 == "retained_partial"
    assert b1.hold.released is True

    # Check ledger spend: req 0 is priced (100*10e-6 + 200*30e-6 = 0.001 + 0.006 = 0.007)
    spend = ledger.sum_spend(SpendQuery(is_batch=True))
    assert spend == Decimal("0.007000")
    # Check retained liability: 0.010 - 0.007 = 0.003
    assert len(guard._liabilities) == 1
    assert guard._liabilities[0].amount == Decimal("0.003000")
    # Total exposure = spend (0.007) + liability (0.003) = 0.010
    total_exposure = spend + sum((l.amount for l in guard._liabilities), Decimal("0"))
    assert total_exposure == Decimal("0.010000")

    # Verify reservation in store is 'retained_partial'
    res1 = store.get_budget_reservation(job_1)
    assert res1["status"] == "retained_partial"
    assert Decimal(str(res1["amount_usd"])) == Decimal("0.003")

    # 2. Batch with 1 completed request and 1 failed request WITH definitive 0-token proof
    job_2 = "job-mixed-proven-zero"
    _submit(store, job_id=job_2, provider="openrouter")
    b2 = reserve_batch_budget(
        job_id=job_2, client="client-b", provider="openrouter", account="prod",
        model="m-priced", estimate_micros=10_000, budget_usd=1.0,
        budget_guard=guard, accounting_service=service, store=store,
    )
    assert b2 is not None

    res_zero = [
        BatchRequestResult(
            index=0, outcome=RequestOutcome.COMPLETED, status=200,
            provider="openrouter", account="prod", model="m-priced",
            usage=JobUsageSummary(
                input_tokens=TokenCount(100, UsageProvenance.KNOWN),
                output_tokens=TokenCount(200, UsageProvenance.KNOWN),
            ),
        ),
        BatchRequestResult(
            index=1, outcome=RequestOutcome.FAILED, status=400,
            provider="openrouter", account="prod", model="m-priced",
            evidence="confirmed_not_executed",
            usage=JobUsageSummary(
                input_tokens=TokenCount(0, UsageProvenance.KNOWN),
                output_tokens=TokenCount(0, UsageProvenance.KNOWN),
            ),
        ),
    ]

    liab_count_before = len(guard._liabilities)
    outcome2 = b2.settle(results=res_zero)
    assert outcome2 == "settled"
    assert b2.hold.released is True
    # No new liability created!
    assert len(guard._liabilities) == liab_count_before
    res2 = store.get_budget_reservation(job_2)
    assert res2["status"] == "settled"

    # 3. Batch with 1 completed request and 1 failed request with ESTIMATED zero tokens
    # P1 invariant: estimated zero is NOT proof of no billing; exposure must stay retained!
    job_3 = "job-mixed-estimated-zero"
    _submit(store, job_id=job_3, provider="openrouter")
    b3 = reserve_batch_budget(
        job_id=job_3, client="client-c", provider="openrouter", account="prod",
        model="m-priced", estimate_micros=10_000, budget_usd=1.0,
        budget_guard=guard, accounting_service=service, store=store,
    )
    assert b3 is not None

    res_est_zero = [
        BatchRequestResult(
            index=0, outcome=RequestOutcome.COMPLETED, status=200,
            provider="openrouter", account="prod", model="m-priced",
            usage=JobUsageSummary(
                input_tokens=TokenCount(100, UsageProvenance.KNOWN),
                output_tokens=TokenCount(200, UsageProvenance.KNOWN),
            ),
        ),
        BatchRequestResult(
            index=1, outcome=RequestOutcome.FAILED, status=500,
            provider="openrouter", account="prod", model="m-priced",
            usage=JobUsageSummary(
                input_tokens=TokenCount(0, UsageProvenance.ESTIMATED),
                output_tokens=TokenCount(0, UsageProvenance.ESTIMATED),
            ),
        ),
    ]

    outcome3 = b3.settle(results=res_est_zero)
    # Must NOT settle cleanly as $0; must retain liability!
    assert outcome3 == "retained_partial"
    assert b3.hold.released is True
    # Retained liability for the uncertain remainder: 0.010 - 0.007 = 0.003
    res3 = store.get_budget_reservation(job_3)
    assert res3["status"] == "retained_partial"
    assert Decimal(str(res3["amount_usd"])) == Decimal("0.003")


def test_missing_durable_row_returns_false_enters_degraded_and_preserves_hold(tmp_path):
    """P0 fault injection: when update_budget_reservation returns False (missing row)

    during _retain(), settle(), or release_unspent(),
    1. It must be treated as a durability failure.
    2. The in-memory hold must NOT be released.
    3. Accounting / BudgetGuard must be marked degraded.
    4. New billable dispatches must be refused (AccountingDegradedError).
    """
    from gateway.accounting.budgets import AccountingDegradedError

    # 1. Test in _retain() via settle failure
    db1 = str(tmp_path / "missing_retain.sqlite3")
    store1 = BatchJobStore(database_path=db1)
    ledger1 = SpendLedger()
    guard1 = BudgetGuard(
        ledger1,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    prices = _create_price_table()
    service1 = AccountingService(ledger1, guard1, prices)

    job_1 = "job-missing-retain"
    _submit(store1, job_id=job_1, provider="openrouter")
    b1 = reserve_batch_budget(
        job_id=job_1, client="client-a", provider="openrouter", account="prod",
        model="m-priced", estimate_micros=800_000, budget_usd=1.0,
        budget_guard=guard1, accounting_service=service1, store=store1,
    )
    assert b1 is not None
    assert len(guard1._holds) == 1

    # Delete the durable reservation row directly from SQLite
    conn = store1._connect()
    conn.execute("DELETE FROM batch_budget_reservations WHERE job_id=?", (job_1,))
    conn.commit()
    conn.close()

    # Settle attempts to retain (settlement failure)
    with pytest.raises(RuntimeError) as exc_info:
        b1.settle(None, terminal="failed_network")
    assert "returned False" in str(exc_info.value)

    # Invariant: hold is kept!
    assert b1.hold.released is False
    assert len(guard1._holds) == 1
    # Invariant: guard is degraded!
    assert guard1.degraded is True
    # Invariant: new billable reservation is denied!
    _submit(store1, job_id="job-denied-degraded", provider="openrouter")
    with pytest.raises(AccountingDegradedError):
        reserve_batch_budget(
            job_id="job-denied-degraded", client="client-b", provider="openrouter", account="prod",
            model="m-priced", estimate_micros=100_000, budget_usd=1.0,
            budget_guard=guard1, accounting_service=service1, store=store1,
        )

    # 2. Test in settle() when outcome is settled but row missing
    db2 = str(tmp_path / "missing_settle.sqlite3")
    store2 = BatchJobStore(database_path=db2)
    ledger2 = SpendLedger()
    guard2 = BudgetGuard(
        ledger2,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    service2 = AccountingService(ledger2, guard2, prices)

    job_2 = "job-missing-settle"
    _submit(store2, job_id=job_2, provider="openrouter")
    b2 = reserve_batch_budget(
        job_id=job_2, client="client-a", provider="openrouter", account="prod",
        model="m-priced", estimate_micros=50_000, budget_usd=1.0,
        budget_guard=guard2, accounting_service=service2, store=store2,
    )
    assert b2 is not None

    conn = store2._connect()
    conn.execute("DELETE FROM batch_budget_reservations WHERE job_id=?", (job_2,))
    conn.commit()
    conn.close()

    res_good = [
        BatchRequestResult(
            index=0, outcome=RequestOutcome.COMPLETED, status=200,
            provider="openrouter", account="prod", model="m-priced",
            usage=JobUsageSummary(
                input_tokens=TokenCount(100, UsageProvenance.KNOWN),
                output_tokens=TokenCount(100, UsageProvenance.KNOWN),
            ),
        ),
    ]
    with pytest.raises(RuntimeError) as exc_info2:
        b2.settle(results=res_good)
    assert "returned False" in str(exc_info2.value)
    assert b2.hold.released is False
    assert guard2.degraded is True

    # 3. Test in release_unspent() when row missing
    db3 = str(tmp_path / "missing_unspent.sqlite3")
    store3 = BatchJobStore(database_path=db3)
    ledger3 = SpendLedger()
    guard3 = BudgetGuard(
        ledger3,
        (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("1.00")),),
    )
    service3 = AccountingService(ledger3, guard3, prices)

    job_3 = "job-missing-release-unspent"
    _submit(store3, job_id=job_3, provider="openrouter")
    b3 = reserve_batch_budget(
        job_id=job_3, client="client-a", provider="openrouter", account="prod",
        model="m-priced", estimate_micros=50_000, budget_usd=1.0,
        budget_guard=guard3, accounting_service=service3, store=store3,
    )
    assert b3 is not None

    conn = store3._connect()
    conn.execute("DELETE FROM batch_budget_reservations WHERE job_id=?", (job_3,))
    conn.commit()
    conn.close()

    with pytest.raises(RuntimeError) as exc_info3:
        b3.release_unspent()
    assert "returned False" in str(exc_info3.value)
    assert b3.hold.released is False
    assert guard3.degraded is True


def test_native_executors_mocked_transport_lifecycle(tmp_path):
    """Instantiate OpenRouter, OpenAI, and Anthropic native batch executors with

    mocked transports and verified end-to-end priced lifecycle:
    submission -> reserve -> poll -> results JSONL -> settle -> ledger spend.
    """
    from gateway.batch.openrouter_executor import OpenRouterNativeBatchExecutor
    from gateway.batch.openai_executor import OpenAINativeBatchExecutor
    from gateway.batch.anthropic_executor import AnthropicNativeBatchExecutor

    def _caps(provider):
        return ProviderCapabilities(
            provider=provider, protocol_family="test",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset({FEATURE_NATIVE_BATCH}))

    resolver = PrincipalResolver(
        permissions_by_client={"client-a": ("traffic:use",)},
        default_permissions=("traffic:use",))
    principal = resolver.resolve_authenticated("client-a", "fp-0000000000000000")

    prices = _create_price_table()

    # --- 1. OpenRouter Native Executor ---
    db1 = str(tmp_path / "exec_or.sqlite3")
    store1 = BatchJobStore(database_path=db1)
    ledger1 = SpendLedger()
    guard1 = BudgetGuard(ledger1, (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("10.00")),))
    svc1 = AccountingService(ledger1, guard1, prices)

    or_requests = [{
        "custom_id": "req-0",
        "method": "POST",
        "url": "/v1/chat/completions",
        "body": {"model": "m-priced", "max_tokens": 100, "messages": [{"role": "user", "content": "hi"}]},
    }]
    _submit(store1, job_id="or-job-1", provider="openrouter", requests=or_requests)

    class OpenRouterFakeTransport:
        def __call__(self, method, url, headers=None, body=None):
            if method == "POST" and "/batches" in url:
                return 200, {}, json.dumps({"id": "or-remote-1", "status": "queued"}).encode()
            if method == "GET" and "/batches/or-remote-1" in url:
                return 200, {}, json.dumps({
                    "id": "or-remote-1", "status": "completed",
                    "results": [{
                        "custom_id": "req-0",
                        "response": {
                            "status_code": 200,
                            "request_id": "req-1",
                            "body": {
                                "model": "m-priced",
                                "usage": {"prompt_tokens": 50, "completion_tokens": 50, "total_tokens": 100},
                            },
                        },
                    }],
                }).encode()
            return 404, {}, b"{}"

    or_exec = OpenRouterNativeBatchExecutor(
        store=store1, provider_caps=_caps("openrouter"), native_providers=("openrouter",),
        principal=principal, authority=BatchExecutorAuthority("test-or", 1),
        budget_guard=guard1, accounting_service=svc1, transport=OpenRouterFakeTransport(),
        credential_resolver=lambda p, a, e: "test-secret",
        estimate_micros=100_000, budget_usd=10.0,
    )
    or_exec.submit("or-job-1", model="m-priced", endpoint="chat")
    assert len(guard1._holds) == 1
    hold1 = guard1._holds[0]
    rec1 = or_exec.poll_until_terminal("or-job-1")
    assert rec1.state == BatchJobState.COMPLETED
    assert hold1.released is True
    assert len(guard1._holds) == 0
    assert ledger1.sum_spend(SpendQuery(is_batch=True)) > Decimal("0")
    assert store1.get_budget_reservation("or-job-1")["status"] == "settled"

    # --- 2. OpenAI Native Executor ---
    db2 = str(tmp_path / "exec_oai.sqlite3")
    store2 = BatchJobStore(database_path=db2)
    ledger2 = SpendLedger()
    guard2 = BudgetGuard(ledger2, (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("10.00")),))
    svc2 = AccountingService(ledger2, guard2, prices)

    oai_requests = [{
        "custom_id": "req-0",
        "method": "POST",
        "url": "/v1/chat/completions",
        "body": {"model": "openai/gpt-4o", "max_tokens": 100, "messages": [{"role": "user", "content": "hi"}]},
    }]
    _submit(store2, job_id="oai-job-1", provider="openai", requests=oai_requests)

    oai_output_jsonl = json.dumps({
        "id": "batch_req_1",
        "custom_id": "req-0",
        "response": {
            "status_code": 200,
            "request_id": "resp-1",
            "body": {
                "id": "chatcmpl-1",
                "model": "openai/gpt-4o",
                "usage": {"prompt_tokens": 40, "completion_tokens": 60, "total_tokens": 100},
            },
        },
        "error": None,
    }) + "\n"

    class OpenAIFakeTransport:
        def __call__(self, method, url, headers=None, body=None):
            if method == "POST" and "/files" in url:
                return 200, {}, json.dumps({"id": "file-123"}).encode()
            if method == "POST" and "/batches" in url:
                return 200, {}, json.dumps({"id": "batch-oai-1", "status": "validating"}).encode()
            if method == "GET" and "/batches/batch-oai-1" in url:
                return 200, {}, json.dumps({
                    "id": "batch-oai-1", "status": "completed",
                    "output_file_id": "file-out-999",
                }).encode()
            if method == "GET" and "/files/file-out-999/content" in url:
                return 200, {}, oai_output_jsonl.encode()
            return 404, {}, b"{}"

    oai_exec = OpenAINativeBatchExecutor(
        store=store2, provider_caps=_caps("openai"), native_providers=("openai",),
        principal=principal, authority=BatchExecutorAuthority("test-oai", 1),
        budget_guard=guard2, accounting_service=svc2, transport=OpenAIFakeTransport(),
        credential_resolver=lambda p, a, e: "test-secret",
        estimate_micros=100_000, budget_usd=10.0,
    )
    oai_exec.submit("oai-job-1", model="openai/gpt-4o")
    assert len(guard2._holds) == 1
    hold2 = guard2._holds[0]
    rec2 = oai_exec.poll_until_terminal("oai-job-1")
    assert rec2.state == BatchJobState.COMPLETED
    assert hold2.released is True
    assert len(guard2._holds) == 0
    assert ledger2.sum_spend(SpendQuery(is_batch=True)) > Decimal("0")
    assert store2.get_budget_reservation("oai-job-1")["status"] == "settled"

    # --- 3. Anthropic Native Executor ---
    db3 = str(tmp_path / "exec_ant.sqlite3")
    store3 = BatchJobStore(database_path=db3)
    ledger3 = SpendLedger()
    guard3 = BudgetGuard(ledger3, (_Limit(BudgetScope.BATCH, BudgetPeriod.DAILY, Decimal("10.00")),))
    svc3 = AccountingService(ledger3, guard3, prices)

    ant_requests = [{
        "model": "anthropic/claude-3-opus",
        "max_tokens": 100,
        "messages": [{"role": "user", "content": "hi"}],
    }]
    _submit(store3, job_id="ant-job-1", provider="anthropic", requests=ant_requests)

    ant_output_jsonl = json.dumps({
        "custom_id": "req-0",
        "result": {
            "type": "succeeded",
            "message": {
                "id": "msg-1",
                "model": "anthropic/claude-3-opus",
                "usage": {"input_tokens": 40, "output_tokens": 60},
            },
        },
    }) + "\n"

    class AnthropicFakeTransport:
        def __call__(self, method, url, headers=None, body=None):
            if method == "POST" and "/messages/batches" in url:
                return 200, {}, json.dumps({"id": "msgbatch-1", "processing_status": "in_progress"}).encode()
            if method == "GET" and "/messages/batches/msgbatch-1/results" in url:
                return 200, {}, ant_output_jsonl.encode()
            if method == "GET" and "/messages/batches/msgbatch-1" in url:
                return 200, {}, json.dumps({
                    "id": "msgbatch-1", "processing_status": "ended",
                    "results_url": "https://api.anthropic.com/v1/messages/batches/msgbatch-1/results",
                }).encode()
            return 404, {}, b"{}"

    ant_exec = AnthropicNativeBatchExecutor(
        store=store3, provider_caps=_caps("anthropic"), native_providers=("anthropic",),
        principal=principal, authority=BatchExecutorAuthority("test-ant", 1),
        budget_guard=guard3, accounting_service=svc3, transport=AnthropicFakeTransport(),
        credential_resolver=lambda p, a, e: "test-secret",
        estimate_micros=100_000, budget_usd=10.0,
    )
    ant_exec.submit("ant-job-1")
    assert len(guard3._holds) == 1
    hold3 = guard3._holds[0]
    rec3 = ant_exec.poll_until_terminal("ant-job-1")
    assert rec3.state == BatchJobState.COMPLETED
    assert hold3.released is True
    assert len(guard3._holds) == 0
    assert ledger3.sum_spend(SpendQuery(is_batch=True)) > Decimal("0")
    assert store3.get_budget_reservation("ant-job-1")["status"] == "settled"
