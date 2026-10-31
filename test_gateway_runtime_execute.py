"""Coordinator execute_logical_request: lifecycle-authorized attempt loop.

Uses an injected fake ``execute`` (no sockets): proves the coordinator --
not the adapter -- owns retry/terminal decisions, stable attempt IDs,
UNKNOWN-never-replays, truncated-200-is-failure, cancellation, attempt
budget, and budget settlement on every exit path.
"""

from types import SimpleNamespace
import time

import pytest

from gateway.providers.base import (
    AdapterCapabilitiesError,
    ProviderError,
    ProviderErrorKind,
)
from gateway.providers.execution import AttemptResult
from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator import RequestCoordinator
from gateway.transport import OutcomeEvidence


def _plan():
    generation = SimpleNamespace(accounting_service=None, config=None)
    route = SimpleNamespace(environment="test-env")
    return RequestPlan(
        logical_request_id="lreq-test-1",
        generation=generation,
        route=route,
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


def _coord():
    return RequestCoordinator(handler=SimpleNamespace())


def _run(plan, execute, **kwargs):
    resources = RequestResources()
    coord = _coord()
    kwargs.setdefault("adapter", SimpleNamespace(name="fake-adapter"))
    kwargs.setdefault("target", SimpleNamespace(provider="p1"))
    kwargs.setdefault("request", SimpleNamespace(kind="fake"))
    kwargs.setdefault("credential", SimpleNamespace(secret="s3cr3t"))
    with resources:
        return coord.execute_logical_request(plan, resources, execute=execute,
                                             **kwargs)


def _ok(status=200):
    return AttemptResult(adapter_name="fake-adapter",
                         target=SimpleNamespace(provider="p1"),
                         request=SimpleNamespace(kind="fake"),
                         status=status)


def _err(status, kind, evidence=OutcomeEvidence.EXECUTED):
    return AttemptResult(adapter_name="fake-adapter",
                         target=SimpleNamespace(provider="p1"),
                         request=SimpleNamespace(kind="fake"),
                         status=status,
                         error=ProviderError(kind=kind,
                                             message="%s boom" % (kind,)),
                         evidence=evidence)


def test_success_first_try_completes_with_stable_id():
    outcome = _run(_plan(), lambda **kw: _ok())
    assert outcome.status == "completed"
    assert outcome.attempts == 1
    assert outcome.attempt_ids == ("lreq-test-1#a1",)
    assert outcome.result.status == 200


def test_retryable_then_success_replays_once_and_waits():
    calls = []
    waits = []

    def execute(**kw):
        calls.append(1)
        if len(calls) == 1:
            return _err(429, ProviderErrorKind.RATE_LIMITED)
        return _ok()

    outcome = _run(_plan(), execute,
                   retry_wait=lambda n, d: waits.append(n) or 0)
    assert outcome.status == "completed"
    assert outcome.attempts == 2
    assert outcome.attempt_ids == ("lreq-test-1#a1", "lreq-test-1#a2")
    assert waits == [1]


def test_auth_failure_fails_without_retry():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(401, ProviderErrorKind.AUTH_FAILURE)

    outcome = _run(_plan(), execute)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_unknown_defaults_to_no_replay_without_opt_in():
    # C2-01: non-replay of uncertain execution is the DEFAULT. A caller
    # that passes no lifecycle flag gets v2 behavior: one attempt,
    # terminal UNCERTAIN, never a legacy retry of unobserved dispatch.
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(500, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.UNKNOWN)

    outcome = _run(_plan(), execute, max_attempts=3)
    assert outcome.status == "uncertain"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_unknown_evidence_terminates_uncertain_without_replay():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(0, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.UNKNOWN)

    # v2 contract: an unobserved dispatch is never replayed. The
    # legacy path (lifecycle_v2=False) retries UNKNOWN per the old
    # transient policy; these tests pin the safe default explicitly.
    outcome = _run(_plan(), execute, lifecycle_v2=True)
    assert outcome.status == "uncertain"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_reconcile_failure_stops_retries_uncertain():
    # P0-05 loop level: the first attempt fails retryably, but its
    # money cannot be durably reconciled (ledger fault). Fail closed:
    # exactly one dispatch, outcome uncertain (never a claim of
    # non-execution), and the service degraded with the hold kept.
    import dataclasses
    from decimal import Decimal

    from gateway.accounting import (
        AccountingService,
        BudgetGuard,
        SpendLedger,
    )
    from gateway.accounting.budgets import _Limit, BudgetPeriod, BudgetScope
    from gateway.accounting.pricing import PriceTable, ModelPrice

    def make_table():
        return PriceTable(provider="openai", version="2026-03", rates={
            "gpt-test": ModelPrice(input_rate=Decimal("0.001"),
                                   output_rate=Decimal("0.002"))})

    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger, (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                        Decimal("10.00")),))
    service = AccountingService(ledger, guard, make_table())
    plan = dataclasses.replace(
        _serviced_plan(service, logical_id="lreq-p005"),
        target_model="gpt-test",
        generation=SimpleNamespace(accounting_service=service))
    # Legacy retry mode: UNKNOWN is retryable, so the reconcile path
    # runs. No usage is reported, so reconciliation must persist an
    # uncertain liability -- the injected fault breaks exactly that
    # (the final marker flip; dispatch noting itself works).
    reservation = service.preflight(
        client_identity="c", provider="openai", account="a",
        route_id="test-env", model="gpt-test",
        estimate=Decimal("0.40"), attempt_id="lreq-p005")
    real_flip = ledger.settle_attempt_lifecycle

    def fail_flip(*args, **kwargs):
        raise IOError("disk is gone mid-flip")

    ledger.settle_attempt_lifecycle = fail_flip
    calls = []

    def fail_retryably(**kw):
        calls.append(1)
        return AttemptResult(
            adapter_name="fake-adapter",
            target=SimpleNamespace(provider="openai", account="a"),
            request=SimpleNamespace(kind="fake"),
            status=500,
            error=ProviderError(
                kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                message="boom", status=500),
            usage=None,
            evidence=OutcomeEvidence.UNKNOWN)
    try:
        outcome = _run(plan, fail_retryably, max_attempts=3,
                       reservation=reservation, lifecycle_v2=False)
    finally:
        ledger.settle_attempt_lifecycle = real_flip
    assert len(calls) == 1
    assert outcome.status == "uncertain"
    assert service.degraded
    assert len(service._guard._holds) == 1
    recovered = service.recover()
    assert recovered == []
    assert not service.degraded
    assert service._guard._holds == []
    assert len(service._guard._liabilities) == 1


def test_unknown_evidence_retries_under_legacy_opt_out():
    # Legacy contract (explicit opt-out only): with lifecycle_v2 off,
    # UNKNOWN retries per the transient policy instead of terminating
    # UNCERTAIN. A retryable 500 therefore dispatches to the attempt
    # budget, then fails -- never silently, never unlimited.
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(500, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.UNKNOWN)

    outcome = _run(_plan(), execute, lifecycle_v2=False, max_attempts=3)
    assert outcome.status == "failed"
    assert outcome.attempts == 3
    assert len(calls) == 3
    # Legacy contract (explicit opt-out only): with lifecycle_v2 off,
    # UNKNOWN retries per the transient policy instead of terminating
    # UNCERTAIN. A retryable 500 therefore dispatches to the attempt
    # budget, then fails -- never silently, never unlimited.
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(500, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.UNKNOWN)

    outcome = _run(_plan(), execute, lifecycle_v2=False, max_attempts=3)
    assert outcome.status == "failed"
    assert outcome.attempts == 3
    assert len(calls) == 3


def test_truncated_200_is_failure_never_success():
    outcome = _run(_plan(), lambda **kw: AttemptResult(
        adapter_name="fake-adapter",
        target=SimpleNamespace(provider="p1"),
        request=SimpleNamespace(kind="fake"),
        status=200, terminal_incomplete=True,
        evidence=OutcomeEvidence.EXECUTED))
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert "truncated" in outcome.reason


def test_capability_refusal_is_local_failure_no_dispatch():
    def execute(**kw):
        raise AdapterCapabilitiesError("no video here", feature="video")

    outcome = _run(_plan(), execute)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert outcome.result.evidence is OutcomeEvidence.NOT_SENT


def test_unexpected_exception_is_uncertain_not_notsent():
    def execute(**kw):
        raise RuntimeError("socket blew up mid-write?")

    outcome = _run(_plan(), execute, lifecycle_v2=True)
    assert outcome.status == "uncertain"
    assert outcome.attempts == 1


def test_attempt_budget_bounds_retries():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    outcome = _run(_plan(), execute, max_attempts=2)
    assert outcome.status == "failed"
    assert outcome.attempts == 2
    assert len(calls) == 2


def test_committed_output_never_replays():
    # The wire (output_committed probe) saw committed bytes on attempt
    # one; the retryable 500 must not dispatch a second attempt.
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(500, ProviderErrorKind.UPSTREAM_OUTAGE)

    outcome = _run(_plan(), execute, max_attempts=5, retry_wait=0,
                   output_committed=lambda: True)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_non_idempotent_never_replays():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    outcome = _run(_plan(), execute, idempotent=False, max_attempts=3)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_non_idempotent_replays_only_after_proven_not_sent():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(0, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.NOT_SENT)

    outcome = _run(_plan(), execute, idempotent=False, max_attempts=2)
    assert outcome.status == "failed"
    assert outcome.attempts == 2
    assert len(calls) == 2


def test_total_request_budget_clamps_first_attempt_timeout():
    seen_timeouts = []

    def execute(timeout, **kw):
        seen_timeouts.append(timeout)
        return _ok()

    outcome = _run(_plan(), execute, timeout=10,
                   retry_total_seconds=0.1)
    assert outcome.status == "completed"
    assert len(seen_timeouts) == 1
    assert 0 < seen_timeouts[0] <= 0.1


def test_first_attempt_time_counts_against_total_retry_budget():
    calls = []

    def execute(**kw):
        calls.append(1)
        time.sleep(0.04)
        return _err(0, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.NOT_SENT)

    outcome = _run(_plan(), execute, idempotent=False, max_attempts=3,
                   retry_total_seconds=0.02, retry_wait=0)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_pre_admission_time_counts_against_total_request_budget():
    calls = []
    expired_start = SimpleNamespace(
        monotonic_started=time.monotonic() - 0.1)

    def execute(**kw):
        calls.append(1)
        return _ok()

    outcome = _run(
        _plan(), execute, retry_total_seconds=0.02,
        log_entry=expired_start)
    assert outcome.status == "failed"
    assert outcome.attempts == 0
    assert not calls


def test_cancel_before_next_attempt_stops_loop():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    cancelled = {"stop": False}

    def cancel_check():
        return cancelled["stop"]

    def execute2(**kw):
        calls.append(1)
        cancelled["stop"] = True
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    outcome = _run(_plan(), execute2, cancel_check=cancel_check)
    assert outcome.status == "cancelled"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_budget_reservation_settles_on_every_exit():
    settled = []

    class FakeReservation:
        def __init__(self):
            self.settled_with = None

    class FakeService:
        def note_dispatch(self, *a, **k):
            pass

        def record_attempt(self, *a, **k):
            # C1-03: the double carries priced evidence like a real
            # SpendEntry, so a recorded 200 settles COMPLETED.
            from decimal import Decimal
            from types import SimpleNamespace

            return SimpleNamespace(cost=Decimal("0.01"), priced=True)

        def settle(self, reservation, outcome):
            settled.append(outcome)

    generation = SimpleNamespace(accounting_service=FakeService(),
                                 config=None)
    plan = RequestPlan(logical_request_id="lreq-budget",
                       generation=generation,
                       route=SimpleNamespace(environment="test-env"),
                       principal=SimpleNamespace(name="c", permissions=()))
    reservation = FakeReservation()
    # settle() on the fake service ignores the reservation object itself.
    outcome = _run(plan, lambda **kw: _ok(), reservation=reservation)
    assert outcome.status == "completed"
    assert settled == ["completed"]

    settled.clear()
    outcome = _run(plan,
                   lambda **kw: _err(0, ProviderErrorKind.UPSTREAM_OUTAGE,
                                     evidence=OutcomeEvidence.UNKNOWN),
                   reservation=FakeReservation(), lifecycle_v2=True)
    assert outcome.status == "uncertain"
    # P0-4: the logical "uncertain" settles as the typed
    # UNCERTAIN_EXECUTION outcome -- generic strings never reach the
    # accounting service.
    assert settled == ["uncertain_execution"]


def test_wasted_retry_attempts_are_marked():
    seen = []

    class FakeService:
        def note_dispatch(self, *a, **k):
            pass

        def record_attempt(self, observation, **k):
            seen.append(observation)
            return object()

        def settle(self, reservation, outcome):
            pass

    generation = SimpleNamespace(accounting_service=FakeService(),
                                 config=None)
    plan = RequestPlan(logical_request_id="lreq-wasted",
                       generation=generation,
                       route=SimpleNamespace(environment="test-env"),
                       principal=SimpleNamespace(name="c", permissions=()))
    calls = []

    def execute(**kw):
        calls.append(1)
        if len(calls) == 1:
            return _err(429, ProviderErrorKind.RATE_LIMITED)
        return _ok()

    outcome = _run(plan, execute)
    assert outcome.status == "completed"
    assert [o.wasted for o in seen] == [True, False]


def test_outcome_is_immutable_value():
    outcome = _run(_plan(), lambda **kw: _ok())
    with pytest.raises(Exception):
        outcome.status = "failed"


def _real_service(ledger=None):
    from decimal import Decimal

    from gateway.accounting import (
        AccountingService,
        BudgetGuard,
        BudgetPeriod,
        BudgetScope,
        PriceTable,
        SpendLedger,
    )
    from gateway.accounting.budgets import _Limit
    from gateway.accounting.pricing import ModelPrice

    ledger = ledger if ledger is not None else SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                Decimal("1.00")),),
    )
    table = PriceTable(
        provider="openai", version="2026-03",
        rates={"gpt-test": ModelPrice(
            input_rate=Decimal("0.001"),
            output_rate=Decimal("0.002"))},
    )
    return AccountingService(ledger, guard, table, strict_unpriced=True)


def _serviced_plan(service, logical_id="lreq-settle"):
    generation = SimpleNamespace(accounting_service=service, config=None)
    return RequestPlan(
        logical_request_id=logical_id,
        generation=generation,
        route=SimpleNamespace(environment="test-env"),
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


def test_all_not_sent_settles_proven_nonexecution():
    # P0-4: every attempt refused pre-dispatch (no socket opened) must
    # settle CONFIRMED_NOT_EXECUTED -- no retained liability -- and the
    # hold must be released on every path.
    from gateway.accounting import BudgetGuard

    service = _real_service()
    plan = _serviced_plan(service)
    reservation = service.preflight(
        client_identity="client-a", provider="openai", account="a",
        route_id="test-env", model="gpt-test", estimate=__import__(
            "decimal").Decimal("0.40"), attempt_id="p0-4-ns")

    def refuse(**kw):
        raise AdapterCapabilitiesError("nope")

    outcome = _run(plan, refuse, reservation=reservation)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    guard = service._guard
    assert guard._holds == []
    assert guard._liabilities == []


def test_unknown_failure_retains_liability_and_marker():
    # P0-4: an attempt that may have executed settles UNCERTAIN (the
    # estimate stays counted) and keeps its dispatch marker for
    # crash recovery instead of silently releasing.
    from decimal import Decimal

    service = _real_service()
    plan = _serviced_plan(service)
    reservation = service.preflight(
        client_identity="client-a", provider="openai", account="a",
        route_id="test-env", model="gpt-test", estimate=Decimal("0.40"),
        attempt_id="p0-4-un")

    def unknown(**kw):
        return _err(0, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.UNKNOWN)

    outcome = _run(plan, unknown, reservation=reservation,
                   lifecycle_v2=True)
    assert outcome.status == "uncertain"
    guard = service._guard
    assert guard._holds == []
    assert len(guard._liabilities) == 1
    assert guard._liabilities[0].amount == Decimal("0.40")
    # The physical attempt's books landed ($0 recorded) so its marker
    # reads completed; the logical liability marker carries the
    # retained $0.40 estimate durably for restart recovery.
    assert service._ledger.attempt_state("lreq-settle#a1") == "completed"
    assert service._ledger.attempt_state("p0-4-un") == "uncertain"
    assert service.reconcile_unsettled() == []
    outstanding = service._ledger.outstanding_liabilities()
    assert [row["attempt_id"] for row in outstanding] == ["p0-4-un"]
    assert outstanding[0]["estimate_usd"] == Decimal("0.40")


def test_cancel_before_dispatch_releases_cleanly():
    # P0-4: cancellation with zero attempts dispatched settles
    # CONFIRMED_NOT_EXECUTED -- no liability, no marker, hold freed.
    # The generic "cancelled" string must never reach the service.
    from decimal import Decimal

    seen = []
    service = _real_service()

    real_settle = service.settle

    def spy_settle(reservation, outcome):
        seen.append(outcome)
        return real_settle(reservation, outcome)

    service.settle = spy_settle
    plan = _serviced_plan(service)
    reservation = service.preflight(
        client_identity="client-a", provider="openai", account="a",
        route_id="test-env", model="gpt-test", estimate=Decimal("0.40"),
        attempt_id="p0-4-cx")
    outcome = _run(plan, lambda **kw: _ok(), reservation=reservation,
                   cancel_check=lambda: True)
    assert outcome.status == "cancelled"
    assert outcome.attempts == 0
    assert seen == ["confirmed_not_executed"]
    assert service._guard._holds == []
    assert service._guard._liabilities == []
    assert service._ledger.attempt_state("lreq-settle#a1") is None


def test_settlement_error_is_audited_not_raised():
    # P0-4: a settlement failure must never replace the request's
    # actual outcome. The coordinator audits (best effort) and the
    # completed LogicalOutcome still stands.
    import dataclasses

    from gateway.providers.base import (
        ProviderUsage,
        TokenCount,
        UsageProvenance,
    )

    audited = []

    class AuditLog:
        def record(self, action, **fields):
            audited.append((action, fields))

    service = _real_service()
    service._ledger._audit_log = AuditLog()

    real_settle = service.settle

    def broken_settle(reservation, outcome):
        raise RuntimeError("ledger disk on fire")

    service.settle = broken_settle
    # C1-03: the attempt reports priced usage for a priced model, so
    # the terminal settlement under audit is COMPLETED (fully
    # accounted), not an unknown-cost retain.
    plan = dataclasses.replace(
        _serviced_plan(service), target_model="gpt-test")

    def ok_with_usage(**kw):
        return AttemptResult(
            adapter_name="fake-adapter",
            target=SimpleNamespace(provider="openai", account="a"),
            request=SimpleNamespace(kind="fake"),
            status=200,
            usage=ProviderUsage(
                input_tokens=TokenCount(
                    value=1, provenance=UsageProvenance.REPORTED),
                output_tokens=TokenCount(
                    value=0, provenance=UsageProvenance.REPORTED)),
            evidence=OutcomeEvidence.EXECUTED)

    outcome = _run(
        plan, ok_with_usage, reservation=object(),
        target=SimpleNamespace(provider="openai", account="a"))
    assert outcome.status == "completed"
    assert [a for a, _ in audited] == ["settle_failed"]
    assert audited[0][1]["outcome"] == "completed"
    service.settle = real_settle


def test_retry_denied_when_recorded_spend_exhausts_budget():
    # P0-03: $1 budget; attempt 1 executes, records $0.75 of REAL
    # reported usage, then fails retryably (500). The retry must
    # reconcile attempt 1 and re-authorize: $0.75 recorded + $0.75
    # fresh exposure exceeds $1, so attempt 2 must never dispatch.
    import dataclasses
    from decimal import Decimal

    from gateway.providers.base import (
        ProviderUsage,
        TokenCount,
        UsageProvenance,
    )

    service = _real_service()
    plan = dataclasses.replace(
        _serviced_plan(service, logical_id="lreq-p003"),
        target_model="gpt-test")
    reservation = service.preflight(
        client_identity="client-a", provider="openai", account="a",
        route_id="test-env", model="gpt-test", estimate=Decimal("0.75"),
        attempt_id="lreq-p003")
    calls = []

    def fail_expensive_then_ok(**kw):
        calls.append(1)
        if len(calls) == 1:
            return AttemptResult(
                adapter_name="fake-adapter",
                target=SimpleNamespace(provider="openai", account="a"),
                request=SimpleNamespace(kind="fake"),
                status=500,
                error=ProviderError(
                    kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                    message="boom", status=500),
                usage=ProviderUsage(
                    input_tokens=TokenCount(
                        value=750, provenance=UsageProvenance.REPORTED),
                    output_tokens=TokenCount(
                        value=0, provenance=UsageProvenance.REPORTED)),
                evidence=OutcomeEvidence.EXECUTED)
        return _ok()

    outcome = _run(plan, fail_expensive_then_ok, reservation=reservation,
                   target=SimpleNamespace(provider="openai", account="a"),
                   max_attempts=3)
    assert len(calls) == 1
    assert outcome.status == "abandoned"
    assert "GATEWAY_RETRY_BUDGET_EXHAUSTED" in outcome.reason
    assert service._guard._holds == []
    assert service._guard._liabilities == []
    assert service._ledger.sum_spend() == Decimal("0.75")


def test_retry_allowed_when_budget_covers_cumulative_spend():
    # P0-03 guard rail: per-attempt authorization must not deny a retry
    # the budget actually covers. $2 budget; attempt 1 records $0.75
    # then fails; attempt 2 succeeds and records another $0.75.
    import dataclasses
    from decimal import Decimal

    from gateway.accounting import (
        AccountingService,
        BudgetGuard,
        BudgetPeriod,
        BudgetScope,
        PriceTable,
        SpendLedger,
    )
    from gateway.accounting.budgets import _Limit
    from gateway.accounting.pricing import ModelPrice
    from gateway.providers.base import (
        ProviderUsage,
        TokenCount,
        UsageProvenance,
    )

    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, Decimal("2.00")),),
    )
    service = AccountingService(
        ledger, guard,
        PriceTable(provider="openai", version="2026-03", rates={
            "gpt-test": ModelPrice(input_rate=Decimal("0.001"),
                                   output_rate=Decimal("0.002"))}),
        strict_unpriced=True)
    plan = dataclasses.replace(
        _serviced_plan(service, logical_id="lreq-p003-ok"),
        target_model="gpt-test")
    reservation = service.preflight(
        client_identity="client-a", provider="openai", account="a",
        route_id="test-env", model="gpt-test", estimate=Decimal("0.75"),
        attempt_id="lreq-p003-ok")
    calls = []

    def fail_expensive_then_ok(**kw):
        calls.append(1)
        if len(calls) == 1:
            return AttemptResult(
                adapter_name="fake-adapter",
                target=SimpleNamespace(provider="openai", account="a"),
                request=SimpleNamespace(kind="fake"),
                status=500,
                error=ProviderError(
                    kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                    message="boom", status=500),
                usage=ProviderUsage(
                    input_tokens=TokenCount(
                        value=750, provenance=UsageProvenance.REPORTED),
                    output_tokens=TokenCount(
                        value=0, provenance=UsageProvenance.REPORTED)),
                evidence=OutcomeEvidence.EXECUTED)
        return AttemptResult(
            adapter_name="fake-adapter",
            target=SimpleNamespace(provider="openai", account="a"),
            request=SimpleNamespace(kind="fake"),
            status=200,
            usage=ProviderUsage(
                input_tokens=TokenCount(
                    value=750, provenance=UsageProvenance.REPORTED),
                output_tokens=TokenCount(
                    value=0, provenance=UsageProvenance.REPORTED)),
            evidence=OutcomeEvidence.EXECUTED)

    outcome = _run(plan, fail_expensive_then_ok, reservation=reservation,
                   target=SimpleNamespace(provider="openai", account="a"),
                   max_attempts=3)
    assert outcome.status == "completed"
    assert len(calls) == 2
    assert service._ledger.sum_spend() == Decimal("1.50")
    assert service._guard._holds == []
    assert service._guard._liabilities == []


def _settling_service(record=None, settled=None):
    """Accounting double: captures terminal settlements, optional faults."""

    class FakeService:
        def note_dispatch(self, *a, **k):
            pass

        def record_attempt(self, *a, **k):
            if record is not None:
                return record(*a, **k)
            return object()

        def settle(self, reservation, outcome):
            settled.append(outcome)

    return FakeService()


def _executing_plan(logical_id, service):
    generation = SimpleNamespace(accounting_service=service, config=None)
    return RequestPlan(
        logical_request_id=logical_id,
        generation=generation,
        route=SimpleNamespace(environment="test-env"),
        principal=SimpleNamespace(name="c", permissions=()),
    )


def test_deliver_exception_after_dispatch_never_settles_not_executed():
    # C1-02: the relay/observation hook runs before the coordinator
    # updates dispatch truth. A downstream failure there must not
    # erase a dispatched upstream attempt as proven non-execution.
    from gateway.accounting.service import SettlementOutcome

    settled = []
    service = _settling_service(settled=settled)

    def deliver(**kw):
        raise RuntimeError("downstream writer failed")

    outcome = _run(
        _executing_plan("lreq-deliver-fail", service),
        lambda **kw: _err(500, ProviderErrorKind.UPSTREAM_OUTAGE),
        reservation=object(), deliver=deliver, lifecycle_v2=True)
    assert outcome.attempts >= 1
    assert settled, "every exit path must settle the reservation"
    assert SettlementOutcome.CONFIRMED_NOT_EXECUTED not in settled


def test_deliver_exception_after_success_preserves_upstream_truth():
    # C1-02 + P1-03: upstream completed; the relay hook failed. The
    # logical outcome is FAILED, not completed (P1-03 supersedes the
    # old "stays completed" compromise: a 200 the client never
    # received is not end-to-end success) -- but still no replay of
    # executed work, and the settlement never claims proven
    # non-execution.
    from gateway.accounting.service import SettlementOutcome

    settled = []
    service = _settling_service(settled=settled)

    def deliver(**kw):
        raise RuntimeError("relay failed after upstream 200")

    outcome = _run(
        _executing_plan("lreq-deliver-ok", service),
        lambda **kw: _ok(), reservation=object(), deliver=deliver)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert "delivery failed" in outcome.reason
    assert "upstream 200 accepted" in outcome.reason
    assert SettlementOutcome.CONFIRMED_NOT_EXECUTED not in settled


def test_record_exception_after_dispatch_settles_uncertain():
    # C1-02: ledger persistence fails after a dispatched attempt. The
    # request ends UNCERTAIN (liability retained), never proven
    # non-execution, and the exception never escapes the loop.
    from gateway.accounting.service import SettlementOutcome

    settled = []

    def fail_record(*a, **k):
        raise OSError("ledger write failed")

    service = _settling_service(record=fail_record, settled=settled)
    outcome = _run(
        _executing_plan("lreq-record-fail", service),
        lambda **kw: _err(500, ProviderErrorKind.UPSTREAM_OUTAGE),
        reservation=object(), lifecycle_v2=True)
    assert outcome.status == "uncertain"
    assert settled
    assert all(s == SettlementOutcome.UNCERTAIN_EXECUTION for s in settled)


def _priced_service(entries, settled):
    """Double whose ledger entries carry priced/cost evidence per attempt."""

    class FakeService:
        def __init__(self):
            self.calls = 0

        def note_dispatch(self, *a, **k):
            pass

        def record_attempt(self, *a, **k):
            entry = entries[min(self.calls, len(entries) - 1)]
            self.calls += 1
            return entry

        def settle(self, reservation, outcome):
            settled.append(outcome)

    return FakeService()


def _priced(cost, priced):
    from types import SimpleNamespace

    return SimpleNamespace(cost=cost, priced=priced)


def test_completed_with_unknown_cost_retains_exposure():
    # C1-03: a 2xx whose usage never arrived must not release the
    # spending hold as COMPLETED. Retention is the fail-closed
    # settlement until the money is proven.
    from decimal import Decimal

    from gateway.accounting.service import SettlementOutcome

    settled = []
    service = _priced_service(
        [_priced(cost=None, priced=False)], settled)
    outcome = _run(
        _executing_plan("lreq-unknown-cost", service),
        lambda **kw: _ok(), reservation=object())
    assert outcome.status == "completed"
    assert settled == [SettlementOutcome.UNCERTAIN_EXECUTION]


def test_completed_with_reported_zero_cost_releases():
    # C1-03: genuine zero is resolved money, not missing money. A
    # provider-reported zero-cost observation (valid required fields,
    # priced) settles COMPLETED -- the predicate is priced evidence,
    # never ``cost > 0``.
    from decimal import Decimal

    from gateway.accounting.service import SettlementOutcome

    settled = []
    service = _priced_service(
        [_priced(cost=Decimal("0"), priced=True)], settled)
    outcome = _run(
        _executing_plan("lreq-zero-cost", service),
        lambda **kw: _ok(), reservation=object())
    assert outcome.status == "completed"
    assert settled == [SettlementOutcome.COMPLETED]


def test_retry_then_unknown_cost_success_retains():
    # C1-03: failed attempt (unknown cost) reconciled as uncertain,
    # then a 2xx whose usage is also unknown. The terminal settlement
    # must retain, not release.
    from decimal import Decimal
    from types import SimpleNamespace

    from gateway.accounting.service import SettlementOutcome

    settled = []
    service = _priced_service(
        [_priced(cost=None, priced=False),
         _priced(cost=None, priced=False)], settled)
    calls = []

    def execute(**kw):
        calls.append(1)
        if len(calls) == 1:
            return _err(500, ProviderErrorKind.UPSTREAM_OUTAGE)
        return _ok()

    reservation = SimpleNamespace(amount=Decimal("1.00"))
    outcome = _run(
        _executing_plan("lreq-retry-unknown", service),
        execute, reservation=reservation, lifecycle_v2=True)
    assert outcome.status == "completed"
    assert outcome.attempts == 2
    assert settled
    assert settled[-1] == SettlementOutcome.UNCERTAIN_EXECUTION
    assert SettlementOutcome.CONFIRMED_NOT_EXECUTED not in settled


def test_not_sent_marker_reconciles_without_quarantine():
    # P0-4: a dispatch marker for a proven non-dispatch settles to
    # confirmed_not_executed, so restart recovery does not quarantine
    # the scope for money that provably never moved.
    import tempfile

    from gateway.accounting import SqliteSpendLedger

    with tempfile.TemporaryDirectory() as tmp:
        ledger = SqliteSpendLedger(tmp + "/spend.db")
        service = _real_service(ledger)
        attempt_id = "lreq-marker#a1"
        service.note_dispatch(
            attempt_id, provider="openai", account="a",
            model="gpt-test", estimate=__import__(
                "decimal").Decimal("0.40"))
        assert ledger.attempt_state(attempt_id) == "dispatched"
        service.settle_attempt(attempt_id, OutcomeEvidence.NOT_SENT)
        assert ledger.attempt_state(
            attempt_id) == "confirmed_not_executed"
        assert service.reconcile_unsettled() == []
        # Completed books are monotonic: settling again never reopens.
        service.settle_attempt(attempt_id, OutcomeEvidence.EXECUTED)
        assert ledger.attempt_state(
            attempt_id) == "confirmed_not_executed"
        ledger.close()


def test_retry_dispatch_marker_cites_reauthorized_reservation():
    """P0-02: every physical attempt's dispatch marker cites the
    reservation that authorized THAT attempt, not the original
    logical reservation."""
    from decimal import Decimal
    from types import SimpleNamespace

    markers = []
    issued = []

    class FakeReservation:
        def __init__(self, tag, amount):
            self.tag = tag
            self.amount = Decimal(amount)
            self.provider = "p1"
            self.account = "a1"

    class FakeService:
        def preflight(self, **kwargs):
            reservation = FakeReservation(
                "r%d" % (len(issued) + 1), "0.%d" % (len(issued) + 1))
            issued.append(reservation)
            return reservation

        def note_dispatch(self, attempt_id, **kwargs):
            # The service boundary receives the reservation's
            # authorization scalars, not the object itself.
            markers.append((attempt_id, kwargs.get("estimate")))

        def record_attempt(self, *a, **k):
            return SimpleNamespace(cost=Decimal("0.01"), priced=True)

        def settle(self, reservation, outcome):
            pass

    generation = SimpleNamespace(accounting_service=FakeService(),
                                 config=None)
    route = SimpleNamespace(environment="test-env")
    plan = RequestPlan(logical_request_id="lreq-reauth",
                       generation=generation,
                       route=route,
                       principal=SimpleNamespace(name="client-a",
                                                 permissions=()))
    calls = []

    def execute(**kw):
        calls.append(1)
        if len(calls) == 1:
            return _err(429, ProviderErrorKind.RATE_LIMITED)
        return _ok()

    first = FakeReservation("r1", "0.75")
    outcome = _run(plan, execute, reservation=first)
    assert outcome.status == "completed"
    assert [attempt for attempt, _ in markers] == [
        "lreq-reauth#a1", "lreq-reauth#a2"]
    # The first marker cites the original reservation's estimate; the
    # retry marker cites the reauthorized reservation's estimate.
    # (Pre-fix both markers cited the original.)
    assert markers[0][1] == Decimal("0.75")
    assert markers[1][1] == Decimal("0.1")
    assert len(issued) == 1


def _boom_deliver(**kw):
    raise RuntimeError("downstream write failed")


def test_deliver_exception_after_upstream_success_is_failed_not_completed():
    # P1-03: a delivery callback exception after an upstream 200 must
    # not finalize the logical outcome as "completed". The provider
    # truth stands (200 accepted) but end-to-end truth is failure.
    outcome = _run(_plan(), lambda **kw: _ok(), deliver=_boom_deliver)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert "delivery failed" in outcome.reason
    assert "upstream 200 accepted" in outcome.reason
    assert outcome.result.status == 200


def test_deliver_exception_never_retries_despite_retry_budget():
    # P1-03: downstream commitment is possible or uncertain after
    # upstream success, so a delivery failure must never trigger
    # another physical attempt -- even with budget and policy left.
    calls = []

    def execute(**kw):
        calls.append(1)
        return _ok()

    outcome = _run(_plan(), execute, deliver=_boom_deliver,
                   max_attempts=3,
                   retry_wait=lambda n, d: 0)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert len(calls) == 1


def test_deliver_exception_keeps_recorded_spend_without_retained_hold():
    # P1-03: the 200's priced actuals stay on the books (real provider
    # spending is preserved even though the client never got the
    # response), and the terminal settle releases instead of retaining
    # on top of the recorded spend -- no double-count.
    from decimal import Decimal
    from types import SimpleNamespace

    recorded = []
    settled = []

    class FakeService:
        def note_dispatch(self, *a, **k):
            pass

        def record_attempt(self, *a, **k):
            recorded.append(True)
            return SimpleNamespace(cost=Decimal("0.01"), priced=True)

        def settle(self, reservation, outcome):
            settled.append(outcome)

    generation = SimpleNamespace(accounting_service=FakeService(),
                                 config=None)
    plan = RequestPlan(logical_request_id="lreq-deliver-money",
                       generation=generation,
                       route=SimpleNamespace(environment="test-env"),
                       principal=SimpleNamespace(name="c", permissions=()))
    outcome = _run(plan, lambda **kw: _ok(), deliver=_boom_deliver,
                   reservation=SimpleNamespace())
    assert outcome.status == "failed"
    assert recorded == [True]
    assert settled == ["completed"]


def _not_sent_result():
    from gateway.providers.execution import AttemptResult
    return AttemptResult(adapter_name="fake-adapter",
                         target=SimpleNamespace(provider="p1"),
                         request=SimpleNamespace(kind="fake"),
                         status=0,
                         error=None,
                         evidence=OutcomeEvidence.NOT_SENT)


def test_capability_refusal_writes_no_spend_and_settles_nonexecuted():
    # P1-05: a pre-dispatch capability refusal provably never
    # executed. No spend row may exist for it (previously record()
    # marked the marker "completed", after which monotonicity blocked
    # the confirmed_not_executed settle and a restart quarantined the
    # scope). The marker settles straight dispatched ->
    # confirmed_not_executed and recovery finds nothing outstanding.
    from gateway.providers.base import AdapterCapabilitiesError

    service = _real_service()
    plan = _serviced_plan(service, "lreq-nonsend")

    def refuse(**kw):
        raise AdapterCapabilitiesError("nope")

    outcome = _run(plan, refuse)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert service._ledger.entries() == []
    assert (service._ledger.attempt_state("lreq-nonsend#a1")
            == "confirmed_not_executed")
    assert service.reconcile_unsettled() == []


def test_authoritative_nonexecution_writes_no_spend():
    # P1-05: authoritative upstream NOT_EXECUTED evidence also writes
    # no spend row and settles the marker as proven non-execution --
    # the ledger can never convert it into executed spending.
    from gateway.providers.execution import AttemptResult

    service = _real_service()
    plan = _serviced_plan(service, "lreq-noexec")

    def noexec(**kw):
        return AttemptResult(
            adapter_name="fake-adapter",
            target=SimpleNamespace(provider="p1"),
            request=SimpleNamespace(kind="fake"),
            status=500,
            error=None,
            evidence=OutcomeEvidence.NOT_EXECUTED)

    outcome = _run(plan, noexec)
    # Proven non-execution is safe to retry (nothing executed, so no
    # double-execution hazard): every attempt skips the books and
    # settles its own marker as proven non-execution.
    assert outcome.attempts == 3
    assert service._ledger.entries() == []
    for attempt_id in outcome.attempt_ids:
        assert (service._ledger.attempt_state(attempt_id)
                == "confirmed_not_executed")
    assert service.reconcile_unsettled() == []


def test_duplicate_nondispatch_outcome_recording_is_safe():
    # P1-05: recording the same proven non-dispatch twice (retry of
    # the outcome path, redelivery after a crash) is a monotonic
    # no-op: no spend row, no error, marker stays confirmed.
    service = _real_service()
    plan = _serviced_plan(service, "lreq-dup")
    coord = _coord()
    coord.note_attempt_dispatch(plan, attempt_id="lreq-dup#a1")
    first = coord.record_attempt_result(
        plan, _not_sent_result(), attempt_id="lreq-dup#a1")
    second = coord.record_attempt_result(
        plan, _not_sent_result(), attempt_id="lreq-dup#a1")
    assert first is None
    assert second is None
    assert service._ledger.entries() == []
    assert (service._ledger.attempt_state("lreq-dup#a1")
            == "confirmed_not_executed")


def test_executed_unknown_usage_still_marks_completed():
    # P1-05 guard: the non-dispatch skip must not swallow EXECUTED
    # attempts. An executed attempt with unknown usage still records
    # (unpriced) and marks completed -- only proven non-dispatch skips
    # the books.
    service = _real_service()
    plan = _serviced_plan(service, "lreq-exec")

    def unknown(**kw):
        return _err(500, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.UNKNOWN)

    outcome = _run(plan, unknown, lifecycle_v2=True)
    assert outcome.status == "uncertain"
    assert len(service._ledger.entries()) == 1
    assert (service._ledger.attempt_state("lreq-exec#a1")
            == "completed")
