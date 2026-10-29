"""Coordinator execute_logical_request: lifecycle-authorized attempt loop.

Uses an injected fake ``execute`` (no sockets): proves the coordinator --
not the adapter -- owns retry/terminal decisions, stable attempt IDs,
UNKNOWN-never-replays, truncated-200-is-failure, cancellation, attempt
budget, and budget settlement on every exit path.
"""

from types import SimpleNamespace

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


def test_unknown_evidence_terminates_uncertain_without_replay():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(0, ProviderErrorKind.UPSTREAM_OUTAGE,
                    evidence=OutcomeEvidence.UNKNOWN)

    outcome = _run(_plan(), execute)
    assert outcome.status == "uncertain"
    assert outcome.attempts == 1
    assert len(calls) == 1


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

    outcome = _run(_plan(), execute)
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


def test_non_idempotent_never_replays():
    calls = []

    def execute(**kw):
        calls.append(1)
        return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)

    outcome = _run(_plan(), execute, idempotent=False, max_attempts=3)
    assert outcome.status == "failed"
    assert outcome.attempts == 1
    assert len(calls) == 1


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
            return object()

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
                   reservation=FakeReservation())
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

    outcome = _run(plan, unknown, reservation=reservation)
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
    plan = _serviced_plan(service)
    outcome = _run(plan, lambda **kw: _ok(), reservation=object())
    assert outcome.status == "completed"
    assert [a for a, _ in audited] == ["settle_failed"]
    assert audited[0][1]["outcome"] == "completed"
    service.settle = real_settle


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
