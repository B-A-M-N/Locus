"""SQLite ledger corruption/recovery fault tests (real SqliteSpendLedger).

D1 from CHAOS_ASSESSMENT: gateway-specific corrupt ledger path was only
probed with generic sqlite. These tests fault-inject the actual gateway
ledger and assert fail-closed behavior: corruption never silently produces
empty accounting, resets spend, authorizes unsafe work, or loses attempts.
"""
from __future__ import annotations

import os
import sqlite3
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from gateway.accounting import SpendQuery, SqliteSpendLedger, normalize_usage


def make_obs(**kw):
    fields = dict(
        provider="openai", account="acct-1", model="gpt-test",
        route_id="route-a", client_identity="client-1",
        credential_id="cred-1", credential_version="v7",
        attempt=1, wasted=False,
        usage_block={"prompt_tokens": 100, "completion_tokens": 10},
    )
    fields.update(kw)
    return normalize_usage(**fields)


class LedgerCorruptionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="locus-ledger-")
        self.path = str(Path(self.tmp.name) / "ledger.db")

    def tearDown(self):
        self.tmp.cleanup()

    def test_corrupt_file_fails_closed_not_empty(self):
        ledger = SqliteSpendLedger(self.path)
        ledger.record_observation(make_obs(), Decimal("0.10"), "2026-03")
        ledger.close()
        # Corrupt the file in place.
        Path(self.path).write_bytes(b"not a sqlite database" * 100)
        with self.assertRaises(sqlite3.DatabaseError) as cm:
            SqliteSpendLedger(self.path)
        # Fail-closed with a real database error, never a silent
        # empty-success path.
        self.assertIn("not a database", str(cm.exception))
        # File must not have been silently reset to a fresh valid DB.
        self.assertTrue(Path(self.path).read_bytes().startswith(b"not a sqlite"))

    def test_interrupted_write_not_committed(self):
        ledger = SqliteSpendLedger(self.path)
        ledger.record_observation(make_obs(), Decimal("0.10"), "2026-03")
        ledger.close()
        # Simulate interrupted write: uncommitted insert then abrupt close.
        con = sqlite3.connect(self.path)
        con.execute(
            "INSERT INTO spend_entries (attempt_id, provider, account, model,"
            " route_id, client_identity, credential_id, credential_version,"
            " attempt, wasted, priced, price_version, recorded_at)"
            " VALUES ('partial','p','a','m','r','c','cred','v',1,0,0,'','2026-01-01T00:00:00Z')")
        con.close()  # no commit -> rollback
        reopened = SqliteSpendLedger(self.path)
        try:
            self.assertEqual(len(reopened), 1)
            self.assertEqual(reopened.sum_spend(SpendQuery()), Decimal("0.10"))
        finally:
            reopened.close()

    def test_locked_database_second_process_exclusive_open_fails_closed(self):
        # Same-process exclusive opens share the holder by design
        # (sqlite_ledger.py docstring). A second PROCESS must fail closed.
        import subprocess, sys
        ledger = SqliteSpendLedger(self.path, exclusive=True)
        try:
            code = (
                "from gateway.accounting import SqliteSpendLedger;"
                f"SqliteSpendLedger({self.path!r}, exclusive=True)"
            )
            r = subprocess.run([sys.executable, "-c", code],
                               capture_output=True, text=True, timeout=30)
            self.assertNotEqual(r.returncode, 0,
                                f"second process should fail closed: {r.stdout} {r.stderr}")
        finally:
            ledger.close()
        reopened = SqliteSpendLedger(self.path)
        try:
            reopened.record_observation(make_obs(), Decimal("0.05"), "2026-03")
            self.assertEqual(reopened.sum_spend(SpendQuery()), Decimal("0.05"))
        finally:
            reopened.close()

    def test_unavailable_storage_fails_closed(self):
        # Ledger creates missing parent dirs, so use a directory as the
        # ledger path (storage unavailable as a file) instead.
        dir_path = str(Path(self.tmp.name) / "ledger-dir")
        os.makedirs(dir_path)
        with self.assertRaises(sqlite3.OperationalError):
            SqliteSpendLedger(dir_path)

    def test_dispatched_unsettled_reconciles_to_uncertain_on_reopen(self):
        # Real reconciliation path: note_dispatch (durable intent) -> crash
        # (close without settlement) -> reopen -> reconcile_unsettled()
        # marks dispatched as uncertain, retained, no double charge.
        ledger = SqliteSpendLedger(self.path)
        ledger.note_dispatch(
            "attempt-d1-1", provider="openai", account="acct-1",
            model="gpt-test", estimate_usd=Decimal("0.10"),
            price_version="2026-03", client_identity="client-1",
            logical_id="logical-d1-1")
        ledger.close()  # crash before settlement
        reopened = SqliteSpendLedger(self.path)
        try:
            reconciled = reopened.reconcile_unsettled()
            self.assertIn("attempt-d1-1", reconciled)
            liabilities = reopened.outstanding_liabilities()
            self.assertTrue(any(
                r["logical_id"] == "logical-d1-1" and r["state"] == "uncertain"
                for r in liabilities))
            self.assertEqual(len(reopened), 0,
                             "no spend entry should be fabricated by reconcile")
            # Reconcile is idempotent: second call finds nothing new.
            self.assertEqual(reopened.reconcile_unsettled(), [])
        finally:
            reopened.close()

    def test_completed_entry_replays_idempotently_after_restart(self):
        from gateway.accounting import SpendEntry
        obs = make_obs()
        entry = SpendEntry(
            observation=obs, cost=Decimal("0.10"), priced=True,
            price_version="2026-03", provider=obs.provider,
            account=obs.account, model=obs.model, route_id=obs.route_id,
            client_identity=obs.client_identity,
            credential_id=obs.credential_id,
            credential_version=obs.credential_version,
            attempt=obs.attempt, wasted=obs.wasted,
            recorded_at=obs.timestamp, attempt_id="attempt-uncertain-1",
        )
        ledger = SqliteSpendLedger(self.path)
        ledger.record_idempotent(entry)
        ledger.close()  # crash before settlement
        reopened = SqliteSpendLedger(self.path)
        try:
            self.assertEqual(len(reopened), 1)
            self.assertEqual(reopened.sum_spend(SpendQuery()), Decimal("0.10"))
            # Same attempt_id replay is idempotent, never double-charged.
            reopened.record_idempotent(entry)
            self.assertEqual(len(reopened), 1)
            self.assertEqual(reopened.sum_spend(SpendQuery()), Decimal("0.10"))
        finally:
            reopened.close()

    def test_two_separate_observations_are_additive_not_duplicate(self):
        # Legitimately separate observations (distinct attempt rows) sum.
        ledger = SqliteSpendLedger(self.path)
        try:
            ledger.record_observation(make_obs(), Decimal("0.10"), "2026-03")
            ledger.record_observation(make_obs(), Decimal("0.10"), "2026-03")
            self.assertEqual(len(ledger), 2)
            self.assertEqual(ledger.sum_spend(SpendQuery()), Decimal("0.20"))
        finally:
            ledger.close()

    def test_same_attempt_id_replay_is_idempotent(self):
        from gateway.accounting import SpendEntry
        import dataclasses
        obs = make_obs()
        entry = SpendEntry(
            observation=obs, cost=Decimal("0.10"), priced=True,
            price_version="2026-03", provider=obs.provider,
            account=obs.account, model=obs.model, route_id=obs.route_id,
            client_identity=obs.client_identity,
            credential_id=obs.credential_id,
            credential_version=obs.credential_version,
            attempt=obs.attempt, wasted=obs.wasted,
            recorded_at=obs.timestamp, attempt_id="attempt-same-1",
        )
        ledger = SqliteSpendLedger(self.path)
        try:
            ledger.record_idempotent(entry)
            replayed = ledger.record_idempotent(entry)
            self.assertEqual(replayed.attempt_id, "attempt-same-1")
            self.assertEqual(len(ledger), 1)
            self.assertEqual(ledger.sum_spend(SpendQuery()), Decimal("0.10"))
            # A different attempt_id is genuinely new.
            other = dataclasses.replace(entry, attempt_id="attempt-same-2")
            ledger.record_idempotent(other)
            self.assertEqual(len(ledger), 2)
            self.assertEqual(ledger.sum_spend(SpendQuery()), Decimal("0.20"))
        finally:
            ledger.close()


    def test_accounting_service_startup_reconcile_constrains_exposure(self):
        """Startup path: fresh AccountingService over a reopened ledger
        runs the real reconcile_unsettled() (as generation_accounting
        does on fresh open) and the retained liability constrains new
        budget exposure -- no duplicate charge, no unsafe new spend."""
        from gateway.accounting import (
            AccountingService, BudgetExceededError, BudgetGuard,
            BudgetPeriod, BudgetScope, PriceTable)
        from gateway.accounting.budgets import _Limit
        from gateway.accounting.pricing import ModelPrice

        ledger = SqliteSpendLedger(self.path)
        ledger.note_dispatch(
            "attempt-svc-1", provider="openai", account="acct-1",
            model="gpt-test", estimate_usd=Decimal("0.10"),
            price_version="2026-03", client_identity="client-1",
            logical_id="logical-svc-1")
        ledger.close()  # interruption between dispatch and settlement

        reopened = SqliteSpendLedger(self.path)
        table = PriceTable(
            provider="openai", version="2026-03",
            rates={"gpt-test": ModelPrice(
                input_rate=Decimal("0.001"),
                output_rate=Decimal("0.002"))})
        guard = BudgetGuard(
            reopened,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                    Decimal("10.00")),))
        service = AccountingService(reopened, guard, table)
        try:
            self.assertEqual(service.reconcile_unsettled(), ["attempt-svc-1"])
            self.assertEqual(service.recover(), [])
            self.assertEqual(reopened.attempt_state("attempt-svc-1"),
                             "uncertain")
            # Retained $0.10 counts against the $10 daily budget:
            # $9.95 of new exposure is refused, $1.00 is not.
            with self.assertRaises(BudgetExceededError):
                service.preflight(
                    client_identity="client-1", provider="openai",
                    account="acct-1", route_id="route-a", model="gpt-test",
                    estimate=Decimal("9.95"), attempt_id="new-exposure-1")
            reservation = service.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="gpt-test",
                estimate=Decimal("1.00"), attempt_id="new-exposure-2")
            reservation.close()
            # Still no fabricated spend from reconciliation itself.
            self.assertEqual(len(reopened), 0)
            self.assertEqual(
                reopened.sum_spend(SpendQuery()), Decimal("0"))
        finally:
            reopened.close()

    def test_same_attempt_id_conflicting_content_fails_closed(self):
        """Idempotency is content-checked: replaying an attempt_id with
        DIFFERENT content must raise IdempotencyConflictError, never
        silently return the stored entry or overwrite it."""
        import dataclasses

        from gateway.accounting import IdempotencyConflictError, SpendEntry
        obs = make_obs()
        entry = SpendEntry(
            observation=obs, cost=Decimal("0.10"), priced=True,
            price_version="2026-03", provider=obs.provider,
            account=obs.account, model=obs.model, route_id=obs.route_id,
            client_identity=obs.client_identity,
            credential_id=obs.credential_id,
            credential_version=obs.credential_version,
            attempt=obs.attempt, wasted=obs.wasted,
            recorded_at=obs.timestamp, attempt_id="attempt-conflict-1",
        )
        ledger = SqliteSpendLedger(self.path)
        try:
            ledger.record_idempotent(entry)
            tampered = dataclasses.replace(entry, cost=Decimal("9.99"))
            with self.assertRaises(IdempotencyConflictError):
                ledger.record_idempotent(tampered)
            # Original entry untouched, no extra charge.
            self.assertEqual(len(ledger), 1)
            self.assertEqual(
                ledger.sum_spend(SpendQuery()), Decimal("0.10"))
        finally:
            ledger.close()


if __name__ == "__main__":
    unittest.main()
