"""The operator's view of the spend posture and the unresolved liabilities.

An operator who must reconcile money sees it in the credential-gated
status payload, from the owner that holds the facts. These cases pin:

* the guard projects its OWN retained liabilities (no re-derivation from
  a private list by another surface);
* the projection is bounded and content-free;
* the status section reports the effective modes, the price version and
  the reconciliation work;
* a deployment with no accounting service says so instead of guessing.
"""
from __future__ import annotations

import os
import sys
import tempfile
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if os.path.join(ROOT, "ops") not in sys.path:
    sys.path.insert(0, os.path.join(ROOT, "ops"))

from gateway.accounting.budgets import BudgetGuard  # noqa: E402
from gateway.accounting.ledger import SpendLedger, SqliteSpendLedger  # noqa: E402
from gateway.accounting.pricing import PriceTable  # noqa: E402
from gateway.accounting.service import AccountingService  # noqa: E402
from gateway.runtime.operator_status import accounting_status  # noqa: E402
from gateway.runtime.operator_verification import doctor_report  # noqa: E402


def _service():
    ledger = SpendLedger()
    guard = BudgetGuard.unbounded_global(ledger)
    service = AccountingService(
        ledger, guard, PriceTable(provider="*", version="2026-11", rates={}),
        strict_unpriced=False)
    service.accounting_mode = "memory"
    service.budget_mode = "observe"
    return service, guard


class OutstandingLiabilitiesTests(unittest.TestCase):
    def test_the_guard_projects_its_own_liabilities(self):
        ledger = SpendLedger()
        guard = BudgetGuard.unbounded_global(ledger)
        retained = guard.retain_liability(
            reservation_id="r-1", attempt_id="a-1", client_identity="cli",
            provider="freeinference", account="staging",
            amount=Decimal("0.5"), at=None, note="uncertain")
        self.assertTrue(retained.amount == Decimal("0.5"))
        items = guard.outstanding_liabilities()
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["attempt_id"], "a-1")
        self.assertEqual(items[0]["provider"], "freeinference")
        self.assertEqual(items[0]["amount"], "0.5")
        # Reconciling is a separate operation, and the projection follows.
        self.assertEqual(guard.resolve_liability("a-1"), 1)
        self.assertEqual(guard.outstanding_liabilities(), [])

    def test_the_projection_is_bounded(self):
        ledger = SpendLedger()
        guard = BudgetGuard.unbounded_global(ledger)
        for index in range(100):
            guard.retain_liability(
                reservation_id="r-%d" % index, attempt_id="a-%d" % index,
                client_identity="cli", provider="freeinference",
                account="staging", amount=Decimal("0.01"))
        items = guard.outstanding_liabilities()
        self.assertEqual(len(items), 64)
        self.assertEqual(guard.outstanding_liabilities(limit=3), items[:3])

    def test_the_projection_names_no_content(self):
        """The projection's keys are the approved set, and nothing else."""
        ledger = SpendLedger()
        guard = BudgetGuard.unbounded_global(ledger)
        guard.retain_liability(
            reservation_id="r-1", attempt_id="a-1", client_identity="cli",
            provider="freeinference", account="staging",
            amount=Decimal("0.5"), note="uncertain", is_batch=True)
        self.assertEqual(
            sorted(guard.outstanding_liabilities()[0]),
            ["account", "amount", "at", "attempt_id", "client_identity",
             "is_batch", "note", "provider", "reservation_id"])


class AccountingStatusTests(unittest.TestCase):
    def test_the_status_reports_the_spend_posture(self):
        service, guard = _service()
        guard.retain_liability(
            reservation_id="r-1", attempt_id="a-1", client_identity="cli",
            provider="freeinference", account="staging",
            amount=Decimal("0.25"))
        generation = SimpleNamespace(accounting_service=service)
        section = accounting_status(generation)
        self.assertTrue(section["available"], section)
        self.assertEqual(section["accounting_mode"], "memory")
        self.assertEqual(section["budget_mode"], "observe")
        self.assertEqual(section["price_version"], "2026-11")
        self.assertEqual(section["durable_ledger_health"], {
            "state": "NOT_CONFIGURED", "evidence": "memory_ledger"})
        self.assertEqual(
            section["unresolved_liabilities"]["count"], 1, section)
        self.assertEqual(
            section["unresolved_liabilities"]["items"][0]["amount"], "0.25")

    def test_the_status_reports_no_service(self):
        generation = SimpleNamespace(accounting_service=None)
        section = accounting_status(generation)
        self.assertFalse(section["available"], section)

    def test_the_status_reports_an_unreadable_runtime_as_unavailable(self):
        section = accounting_status(None)
        self.assertFalse(section["available"], section)

    def test_sqlite_ledger_reports_bounded_durable_posture(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = SqliteSpendLedger(Path(directory) / "spend.sqlite3")
            try:
                self.assertEqual(ledger.durability_health(), {
                    "state": "PASS",
                    "evidence": "sqlite_wal_full_sync_readable"})
            finally:
                ledger.close()

    def test_sqlite_memory_ledger_is_not_durable(self):
        ledger = SqliteSpendLedger(in_memory=True)
        try:
            self.assertEqual(ledger.durability_health(), {
                "state": "NOT_CONFIGURED", "evidence": "sqlite_memory"})
        finally:
            ledger.close()

    def test_closed_sqlite_ledger_reports_failed_probe(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = SqliteSpendLedger(Path(directory) / "spend.sqlite3")
            ledger.close()
            self.assertEqual(ledger.durability_health(), {
                "state": "FAIL", "evidence": "sqlite_probe_failed"})

    def test_doctor_projects_ledger_health_without_a_provider_probe(self):
        report = doctor_report({"accounting": {
            "available": True,
            "durable_ledger_health": {
                "state": "PASS", "evidence": "sqlite_wal_full_sync_readable"},
        }}, observed_at="now")
        check = report["checks"]["durable_ledger_health"]
        self.assertEqual(check["status"], "PASS")
        self.assertEqual(check["evidence"]["evidence"],
                         "sqlite_wal_full_sync_readable")


if __name__ == "__main__":
    unittest.main()
