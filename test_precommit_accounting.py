"""P1-03: precommit rejection/timeout/classifier-error/disconnect preserve
completion + accounting consistency.

Through the REAL coordinator authorize path with the REAL accounting
service (in-memory ledger, observe guard, priced table): every
precommit-shaped attempt (EXECUTED evidence, no reported usage) settles
UNCERTAIN_EXECUTION -- a retained conservative liability, never proven
non-execution, never a completed success -- exactly once per attempt.
A reported-usage genuine success still settles COMPLETED (control).
And the loop retries an uncommitted classified stub, then succeeds,
with one liability per attempt and no double charge.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import unittest

from gateway.accounting import (
    AccountingService,
    BudgetGuard,
    SpendLedger,
)
from gateway.accounting.budgets import _Limit, BudgetPeriod, BudgetScope
from gateway.accounting.pricing import ModelPrice, PriceTable
from gateway.accounting.usage import observation_from_attempt
from gateway.providers.base import (
    ProviderError,
    ProviderErrorKind,
    ProviderUsage,
    TokenCount,
    UsageProvenance,
)
from gateway.providers.execution import AttemptResult
from gateway.runtime.context import RequestPlan
from gateway.runtime.coordinator import RequestCoordinator
from gateway.streaming import TerminalGuardVerdict


def setUpModule():
    from gateway.credentials import route_state
    route_state.sync_known_environments(())
from gateway.transport import OutcomeEvidence

UTC = timezone.utc
AT = datetime(2026, 3, 4, 12, 0, 0, tzinfo=UTC)

MODEL = "gpt-test"


def _table() -> PriceTable:
    return PriceTable(
        provider="openai",
        version="2026-03",
        rates={MODEL: ModelPrice(
            input_rate=Decimal("0.001"),
            output_rate=Decimal("0.002"),
        )},
    )


def _service():
    ledger = SpendLedger()
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                Decimal("10.00")),),
        now=lambda: AT,
    )
    service = AccountingService(
        ledger, guard, _table(), strict_unpriced=False)
    return service, ledger, guard


def _plan(service, logical_id):
    generation = SimpleNamespace(accounting_service=service, config=None)
    return RequestPlan(
        logical_request_id=logical_id,
        generation=generation,
        route=SimpleNamespace(environment="test-env"),
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


def _coord():
    return RequestCoordinator(handler=SimpleNamespace())


def _target():
    return SimpleNamespace(provider="openai", account="a")


def _result(status=200, *, error=None, evidence=OutcomeEvidence.EXECUTED,
            verdict=None, terminal_incomplete=False, usage=None):
    return AttemptResult(
        adapter_name="fake-adapter",
        target=_target(),
        request=SimpleNamespace(kind="fake"),
        status=status,
        error=error,
        usage=usage,
        evidence=evidence,
        guard_verdict=verdict,
        terminal_incomplete=terminal_incomplete,
    )


def _outage(message):
    return ProviderError(
        kind=ProviderErrorKind.UPSTREAM_OUTAGE, message=message, status=0)


def _stub_verdict():
    return TerminalGuardVerdict(
        no_progress=True,
        stub_reason="response.completed with only a warmup placeholder",
        detector="precommit_gate",
        guard_reason="stub",
    )


def _classifier_error_verdict():
    return TerminalGuardVerdict(
        no_progress=True,
        classification_error=True,
        classification_error_reason="scan: RuntimeError: scan boom",
        detector="scan_precommit_window",
        guard_reason="precommit scan failure",
    )


def _authorize_once(coord, plan, service, result, logical_id, attempt=1,
                    estimate=Decimal("0.40")):
    """Run the real reserve -> dispatch-mark -> record -> authorize
    sequence for one physical attempt; return (reservation, recorded,
    fresh, liabilities-for-attempt)."""
    attempt_id = "%s#a%d" % (logical_id, attempt)
    _, reservation = coord.check_budget(
        plan, estimate, provider="openai", account="a",
        route_id="test-env", model=MODEL, attempt_id=attempt_id)
    coord.note_attempt_dispatch(
        plan, attempt_id=attempt_id, reservation=reservation)
    obs = observation_from_attempt(
        result, client_identity="client-a", account="a", model=MODEL,
        route_id="test-env", attempt=attempt)
    recorded = coord.record_attempt_usage(
        plan, obs, attempt_id=attempt_id)
    assert recorded is not None
    fresh = coord._authorize_retry_attempt(
        plan, reservation, recorded, result, attempt)
    mine = [l for l in service._guard._liabilities
            if getattr(l, "attempt_id", "") == attempt_id]
    return reservation, recorded, fresh, mine


class PrecommitAccountingTests(unittest.TestCase):
    """Each precommit terminal keeps money conservative exactly once."""

    def _rig(self, logical_id):
        service, ledger, guard = _service()
        plan = _plan(service, logical_id)
        return _coord(), plan, service, ledger, guard

    def _assert_single_uncertain_liability(
            self, service, reservation, mine, attempt_id):
        # Exactly one retained liability for this attempt ...
        self.assertEqual(len(mine), 1)
        # ... and re-settling the same reservation never doubles it.
        service.settle(reservation, "uncertain_execution")
        again = [l for l in service._guard._liabilities
                 if getattr(l, "attempt_id", "") == attempt_id]
        self.assertEqual(len(again), 1)

    def test_stub_withheld_retains_single_liability(self):
        logical_id = "lreq-p103-stub"
        coord, plan, service, _, _ = self._rig(logical_id)
        result = _result(
            status=200, error=_outage("non-progressing completion"),
            verdict=_stub_verdict())
        reservation, _, fresh, mine = _authorize_once(
            coord, plan, service, result, logical_id)
        # Retry stays money-authorized (uncommitted explicit rejection).
        self.assertNotIn(fresh, ("denied", "unreconciled"))
        self._assert_single_uncertain_liability(
            service, reservation, mine, logical_id + "#a1")

    def test_stall_timeout_retains_single_liability(self):
        logical_id = "lreq-p103-stall"
        coord, plan, service, _, _ = self._rig(logical_id)
        result = _result(
            status=0,
            error=_outage("upstream incomplete before commit"),
            verdict=TerminalGuardVerdict(
                no_progress=True, detector="precommit_gate",
                guard_reason="precommit stall: upstream incomplete"),
            terminal_incomplete=True)
        reservation, _, fresh, mine = _authorize_once(
            coord, plan, service, result, logical_id)
        self.assertNotIn(fresh, ("denied", "unreconciled"))
        self._assert_single_uncertain_liability(
            service, reservation, mine, logical_id + "#a1")

    def test_classifier_error_retains_single_liability(self):
        logical_id = "lreq-p103-cls"
        coord, plan, service, _, _ = self._rig(logical_id)
        result = _result(
            status=200,
            error=_outage("precommit scan failure"),
            verdict=_classifier_error_verdict())
        reservation, _, fresh, mine = _authorize_once(
            coord, plan, service, result, logical_id)
        self.assertNotIn(fresh, ("denied", "unreconciled"))
        self._assert_single_uncertain_liability(
            service, reservation, mine, logical_id + "#a1")

    def test_disconnect_ambiguous_retains_single_liability(self):
        # Downstream gone mid-stream, upstream provably ran, no usage
        # reported: the money stays uncertain, never completed.
        logical_id = "lreq-p103-disc"
        coord, plan, service, _, _ = self._rig(logical_id)
        result = _result(status=200, terminal_incomplete=True)
        reservation, _, fresh, mine = _authorize_once(
            coord, plan, service, result, logical_id)
        self.assertNotIn(fresh, ("denied", "unreconciled"))
        self._assert_single_uncertain_liability(
            service, reservation, mine, logical_id + "#a1")

    def test_genuine_success_with_usage_settles_completed(self):
        # Control: reported usage + EXECUTED settles COMPLETED with no
        # retained liability -- the proof above is not vacuous.
        logical_id = "lreq-p103-ok"
        coord, plan, service, _, guard = self._rig(logical_id)
        usage = ProviderUsage(
            input_tokens=TokenCount(
                value=100, provenance=UsageProvenance.REPORTED),
            output_tokens=TokenCount(
                value=10, provenance=UsageProvenance.REPORTED),
        )
        result = _result(status=200, usage=usage)
        _, _, fresh, _ = _authorize_once(
            coord, plan, service, result, logical_id)
        self.assertNotIn(fresh, ("denied", "unreconciled"))
        self.assertEqual(guard._liabilities, [])

    def test_stub_retry_then_success_charges_each_attempt_once(self):
        # Retry eligibility: an uncommitted classified stub replays
        # within budget; each physical attempt keeps exactly one
        # money record, and attempts never merge or double.
        logical_id = "lreq-p103-retry"
        service, _, guard = _service()
        plan = _plan(service, logical_id)
        coord = _coord()
        calls = []

        def execute(**kw):
            calls.append(1)
            if len(calls) == 1:
                return _result(
                    status=200,
                    error=_outage("non-progressing completion"),
                    verdict=_stub_verdict())
            return _result(status=200)

        _, reservation = coord.check_budget(
            plan, Decimal("0.40"), provider="openai", account="a",
            route_id="test-env", model=MODEL,
            attempt_id=logical_id + "#a1")
        resources = __import__(
            "gateway.runtime.context",
            fromlist=["RequestResources"]).RequestResources()
        with resources:
            outcome = coord.execute_logical_request(
                plan, resources, execute=execute,
                adapter=SimpleNamespace(name="fake-adapter"),
                target=SimpleNamespace(provider="openai"),
                request=SimpleNamespace(kind="fake"),
                credential=SimpleNamespace(secret="s3cr3t"),
                reservation=reservation,
                stub_retry_budget=2,
                # The fake provider models an explicit request-level replay
                # guarantee; retrying a completed inference is otherwise
                # refused by the coordinator defaults.
                idempotent=True,
                provider_supports_retry=True,
                lifecycle_v2=True,
            )
        self.assertEqual(outcome.status, "completed")
        self.assertEqual(outcome.attempts, 2)
        self.assertEqual(len(calls), 2)
        by_attempt = {}
        for liability in guard._liabilities:
            by_attempt.setdefault(
                getattr(liability, "attempt_id", ""), 0)
            by_attempt[getattr(liability, "attempt_id", "")] += 1
        # Attempt 1 (stub, no usage): one retained liability.
        self.assertEqual(by_attempt.get(logical_id + "#a1"), 1)
        # Attempt 2 (genuine, no usage reported): at most one
        # liability -- never a double charge, never merged into #a1.
        self.assertLessEqual(
            by_attempt.get(logical_id + "#a2", 0), 1)
        self.assertEqual(sum(by_attempt.values()), len(by_attempt))


if __name__ == "__main__":
    unittest.main()
