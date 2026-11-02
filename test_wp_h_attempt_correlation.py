"""WP-H: one logical invocation has correctly correlated physical attempts.

The durable dispatch marker (``attempt_lifecycle``) and the settled attempt
row (``spend_entries`` / ``SpendEntry``) must both carry the logical request
id, so a crash-recovered UNCERTAIN liability is attributable to the logical
request that created it. The request log already carries logical ids; the
durable accounting side must agree in BOTH backends (in-memory + SQLite).

Failing-first: on the unfixed code the coordinator path never passes
``logical_id``, so every durable row stores NULL (see
``CoordinatorAccountingMixin.note_attempt_dispatch``) and ``spend_entries``
has no logical column at all.
"""
from __future__ import annotations

import os
import tempfile
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

from gateway.accounting.budget_types import (
    BudgetPeriod,
    BudgetScope,
    _Limit,
)
from gateway.accounting.budgets import BudgetGuard
from gateway.accounting.ledger import SpendLedger, SpendEntry
from gateway.accounting.pricing import ModelPrice, PriceTable
from gateway.accounting.service import AccountingService
from gateway.accounting.sqlite_ledger import SqliteSpendLedger
from gateway.accounting.usage import normalize_usage
from gateway.runtime.coordinator import RequestCoordinator

AT = datetime(2026, 3, 4, 12, 0, 0, tzinfo=timezone.utc)


def make_prices() -> PriceTable:
    return PriceTable(
        provider="openai",
        version="2026-03",
        rates={
            "gpt-test": ModelPrice(
                input_rate=Decimal("0.001"),
                output_rate=Decimal("0.002"),
            )
        },
    )


def make_service(ledger) -> AccountingService:
    guard = BudgetGuard(
        ledger,
        (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, Decimal("100.00")),),
        now=lambda: AT,
    )
    return AccountingService(ledger, guard, make_prices(),
                             strict_unpriced=False)


def make_plan(service, logical_id: str) -> SimpleNamespace:
    return SimpleNamespace(
        logical_request_id=logical_id,
        generation=SimpleNamespace(accounting_service=service),
        target=SimpleNamespace(provider="openai", account="acct-1"),
        target_model="gpt-test",
        upstream_model_id="",
        client_identity="client-1",
        route=SimpleNamespace(environment="route-a"),
    )


def make_obs(**kw):
    fields = dict(
        provider="openai",
        account="acct-1",
        model="gpt-test",
        route_id="route-a",
        client_identity="client-1",
        credential_id="cred-1",
        credential_version="v7",
        attempt=1,
        wasted=False,
        usage_block={"prompt_tokens": 100, "completion_tokens": 10},
        now=lambda: AT,
    )
    fields.update(kw)
    return normalize_usage(**fields)


class AttemptCorrelationTests(unittest.TestCase):
    """Logical id must survive on durable rows in both backends."""

    def _backends(self):
        """Yield (name, ledger, cleanup) for each durable backend."""
        mem = SpendLedger()
        yield ("memory", mem, lambda: None)
        tmp = tempfile.TemporaryDirectory(prefix="fi-wp-h-")
        self.addCleanup(tmp.cleanup)
        sql = SqliteSpendLedger(os.path.join(tmp.name, "ledger.db"))
        self.addCleanup(sql.close)
        yield ("sqlite", sql, lambda: None)

    def test_dispatch_marker_carries_logical_id(self):
        """A marker written through the real coordinator path is NOT NULL."""
        for name, ledger, _ in self._backends():
            with self.subTest(backend=name):
                service = make_service(ledger)
                coordinator = RequestCoordinator(SimpleNamespace())
                plan = make_plan(service, "req-H-dispatch-1")
                coordinator.note_attempt_dispatch(
                    plan, attempt_id="req-H-dispatch-1#a1")
                markers = ledger.outstanding_liabilities(
                    states=("dispatched",))
                self.assertEqual(len(markers), 1)
                self.assertEqual(markers[0]["attempt_id"],
                                 "req-H-dispatch-1#a1")
                self.assertTrue(markers[0]["logical_id"],
                                "dispatch marker lost its logical id on %s"
                                % name)
                self.assertEqual(markers[0]["logical_id"],
                                 "req-H-dispatch-1")

    def test_crash_recovery_attributes_uncertain_liability(self):
        """Reconciled UNCERTAIN rows point back at the logical request."""
        for name, ledger, _ in self._backends():
            with self.subTest(backend=name):
                service = make_service(ledger)
                coordinator = RequestCoordinator(SimpleNamespace())
                plan = make_plan(service, "req-H-crash-1")
                coordinator.note_attempt_dispatch(
                    plan, attempt_id="req-H-crash-1#a1",
                    reservation=None)
                # Crash: no settlement, no spend record. Recovery:
                unsettled = ledger.reconcile_unsettled()
                self.assertEqual(unsettled, ["req-H-crash-1#a1"])
                liabilities = ledger.outstanding_liabilities()
                self.assertEqual(len(liabilities), 1)
                item = liabilities[0]
                self.assertEqual(item["state"], "uncertain")
                self.assertEqual(item["attempt_id"], "req-H-crash-1#a1")
                self.assertTrue(
                    item["logical_id"],
                    "recovered UNCERTAIN liability is orphaned on %s"
                    % name)
                self.assertEqual(item["logical_id"], "req-H-crash-1")

    def test_two_logical_requests_do_not_collide(self):
        """Distinct logical requests own distinct attempt rows."""
        for name, ledger, _ in self._backends():
            with self.subTest(backend=name):
                service = make_service(ledger)
                coordinator = RequestCoordinator(SimpleNamespace())
                plan_a = make_plan(service, "req-H-A")
                plan_b = make_plan(service, "req-H-B")
                coordinator.note_attempt_dispatch(
                    plan_a, attempt_id="req-H-A#a1")
                coordinator.note_attempt_dispatch(
                    plan_b, attempt_id="req-H-B#a1")
                entry_a = coordinator.record_attempt_usage(
                    plan_a, make_obs(attempt=1),
                    attempt_id="req-H-A#a1")
                entry_b = coordinator.record_attempt_usage(
                    plan_b, make_obs(attempt=1),
                    attempt_id="req-H-B#a1")
                self.assertIsNotNone(entry_a)
                self.assertIsNotNone(entry_b)
                self.assertEqual(
                    getattr(entry_a, "logical_id", None), "req-H-A")
                self.assertEqual(
                    getattr(entry_b, "logical_id", None), "req-H-B")
                stored = {e.attempt_id: e for e in ledger.entries()}
                self.assertEqual(set(stored), {"req-H-A#a1", "req-H-B#a1"})
                self.assertEqual(
                    getattr(stored["req-H-A#a1"], "logical_id", None),
                    "req-H-A")
                self.assertEqual(
                    getattr(stored["req-H-B#a1"], "logical_id", None),
                    "req-H-B")
                rows = ledger.outstanding_liabilities(
                    states=("dispatched", "completed", "uncertain"))
                by_attempt = {m["attempt_id"]: m for m in rows}
                self.assertEqual(by_attempt["req-H-A#a1"]["logical_id"],
                                 "req-H-A")
                self.assertEqual(by_attempt["req-H-B#a1"]["logical_id"],
                                 "req-H-B")

    def test_correlation_preserves_money_arithmetic(self):
        """Logical ids change attribution, never amounts or counts."""
        for name, ledger, _ in self._backends():
            with self.subTest(backend=name):
                service = make_service(ledger)
                coordinator = RequestCoordinator(SimpleNamespace())
                plan = make_plan(service, "req-H-money-1")
                # A bare dispatch marker books no spend.
                coordinator.note_attempt_dispatch(
                    plan, attempt_id="req-H-money-1#a1")
                self.assertEqual(ledger.sum_spend(), Decimal("0"))
                entry = coordinator.record_attempt_usage(
                    plan, make_obs(attempt=1),
                    attempt_id="req-H-money-1#a1")
                self.assertIsNotNone(entry)
                expected = entry.cost
                self.assertIsNotNone(expected)
                # Marker + settlement still charges exactly once, and a
                # replayed write stays idempotent (no double-count).
                again = coordinator.record_attempt_usage(
                    plan, make_obs(attempt=1),
                    attempt_id="req-H-money-1#a1")
                self.assertEqual(again, entry)
                self.assertEqual(ledger.sum_spend(), expected)
                self.assertEqual(len(ledger), 1)

    def test_identical_usage_costs_same_with_or_without_correlation(self):
        """The logical id is provenance metadata, not a money input."""
        ledgers = [pair for pair in self._backends()]
        entries = []
        for name, ledger, _ in ledgers:
            with self.subTest(backend=name):
                service = make_service(ledger)
                coordinator = RequestCoordinator(SimpleNamespace())
                plan = make_plan(service, "req-H-parity-%s" % name)
                entry = coordinator.record_attempt_usage(
                    plan, make_obs(attempt=1),
                    attempt_id="req-H-parity-%s#a1" % name)
                entries.append(entry)
        self.assertEqual(len(entries), 2)
        self.assertEqual(entries[0].cost, entries[1].cost)

    def test_service_record_attempt_accepts_logical_id(self):
        """Service-level write path persists the logical id on the row."""
        for name, ledger, _ in self._backends():
            with self.subTest(backend=name):
                service = make_service(ledger)
                entry = service.record_attempt(
                    make_obs(attempt=1), attempt_id="req-H-svc#a1",
                    logical_id="req-H-svc")
                self.assertEqual(
                    getattr(entry, "logical_id", None), "req-H-svc")
                stored = {e.attempt_id: e for e in ledger.entries()}
                self.assertEqual(
                    getattr(stored["req-H-svc#a1"], "logical_id", None),
                    "req-H-svc")


if __name__ == "__main__":
    unittest.main()
