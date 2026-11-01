from __future__ import annotations

import tempfile
import threading
import unittest
import os
import sqlite3
from types import SimpleNamespace
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from gateway.accounting import (
    AccountingService, BudgetExceededError, BudgetGuard, PriceTable,
    SqliteSpendLedger, SpendLedger, UsageObservation,
)
from gateway.accounting.pricing import ModelPrice
from gateway.providers import TokenCount, UsageProvenance
from gateway.config import GatewayConfig
from gateway.config_clients import ClientCredential
from gateway.runtime.generation_accounting import (
    _build_accounting_service, _compile_input_token_limits,
)


def _service(ledger, limit=100):
    return AccountingService(
        ledger,
        BudgetGuard.unbounded_global(ledger),
        PriceTable(provider="*", version="test", rates={}),
        strict_unpriced=False,
        input_token_limits={"alice": limit},
    )


def _observation(tokens):
    return UsageObservation(
        provider="test-provider", account="test-account", model="m",
        route_id="test", client_identity="alice", credential_id="",
        credential_version="", attempt=1, wasted=False,
        timestamp=datetime.now(timezone.utc),
        input_tokens=(TokenCount(tokens, UsageProvenance.REPORTED)
                      if tokens is not None else None),
    )


class InputTokenQuotaTests(unittest.TestCase):
    def test_http_preflight_binds_first_hold_to_physical_attempt(self):
        from gateway.runtime.http_budget import prepare_http_budget

        ledger = SpendLedger()
        service = AccountingService(
            ledger, BudgetGuard.unbounded_global(ledger),
            PriceTable(provider="test-provider", version="test", rates={
                "m": ModelPrice(input_rate=Decimal("0.000001"),
                                output_rate=Decimal("0.000001")),
            }), strict_unpriced=False,
            input_token_limits={"alice": 100},
        )
        calls = {}
        original_estimate_for = service.estimate_for

        def capture_estimate(observation):
            calls["predicted_input_tokens"] = observation.input_tokens.value
            return original_estimate_for(observation)

        service.estimate_for = capture_estimate

        class Coordinator:
            def check_budget(self, plan, estimate, **kwargs):
                calls.update(kwargs)
                reservation = service.preflight(
                    client_identity="alice", estimate=Decimal(0),
                    attempt_id=kwargs["attempt_id"],
                    estimated_input_tokens=kwargs["estimated_input_tokens"],
                )
                return "reserved", reservation

        class Resources:
            def register_budget_ownership(self, reservation, owner):
                return object()

        generation = SimpleNamespace(accounting_service=service)
        context = prepare_http_budget(
            generation=generation, adapter=None, payload={"max_tokens": 10}, verbatim=False,
            intent=None, target_provider="test-provider",
            target=SimpleNamespace(account="test-account"), model="m",
            env="test", client="alice", spend_credential_id="",
            credential_version="", est_tokens=42,
            coordinator=Coordinator(), plan=SimpleNamespace(),
            request_id="logical-1", resources=Resources(),
            default_max_output_tokens=None,
            predicted_input_tokens=23,
        )
        self.assertEqual(calls["attempt_id"], "logical-1#a1")
        self.assertEqual(context.reservation.estimated_input_tokens, 42)
        self.assertEqual(calls["estimated_input_tokens"], 42)
        self.assertEqual(calls["predicted_input_tokens"], 23)
        self.assertEqual(context.estimated_cost, Decimal("0.000033"))
        context.reservation.release()

    def test_positive_quota_requires_authenticated_identity(self):
        config = GatewayConfig(
            client_quotas={"alice": {"max_input_tokens_per_day": 100}})
        with self.assertRaisesRegex(RuntimeError, "authenticated client identity"):
            _compile_input_token_limits(config)

    def test_positive_quota_requires_durable_accounting(self):
        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("alice", "x" * 40),),
            client_quotas={"alice": {"max_input_tokens_per_day": 100}},
        )
        with patch.dict(os.environ, {
                "LOCUS_ACCOUNTING_MODE": "memory",
                "LOCUS_BUDGET_MODE": "observe",
        }, clear=True):
            with self.assertRaisesRegex(RuntimeError, "requires durable accounting"):
                _build_accounting_service(config)

    def test_durable_observe_mode_enforces_input_token_cap(self):
        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("alice", "x" * 40),),
            client_quotas={"alice": {"max_input_tokens_per_day": 100}},
        )
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(os.environ, {
                    "LOCUS_ACCOUNTING_MODE": "durable",
                    "LOCUS_BUDGET_MODE": "observe",
                    "LOCUS_LEDGER_PATH": str(Path(tmp) / "ledger.sqlite3"),
                    "LOCUS_PROCESS_COUNT": "1",
            }, clear=True):
                service, _ = _build_accounting_service(config)
            self.assertEqual(service._input_token_limits, {"alice": 100})
            reservation = service.preflight(
                client_identity="alice", estimate=Decimal(0),
                estimated_input_tokens=100)
            reservation.release()
            service.ledger.close()

    def test_positive_quota_rejects_declared_multi_process_domain(self):
        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("alice", "x" * 40),),
            client_quotas={"alice": {"max_input_tokens_per_day": 100}},
        )
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(os.environ, {
                    "LOCUS_ACCOUNTING_MODE": "durable",
                    "LOCUS_BUDGET_MODE": "observe",
                    "LOCUS_LEDGER_PATH": str(Path(tmp) / "ledger.sqlite3"),
                    "LOCUS_PROCESS_COUNT": "2",
            }, clear=True):
                with self.assertRaisesRegex(
                        RuntimeError,
                        "cannot share an accounting domain across processes"):
                    _build_accounting_service(config)

    def test_sqlite_lifecycle_migration_adds_token_estimate_column(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "legacy.sqlite3"
            conn = sqlite3.connect(path)
            conn.execute(
                "CREATE TABLE attempt_lifecycle ("
                "attempt_id TEXT PRIMARY KEY, state TEXT NOT NULL, "
                "updated_at TEXT NOT NULL)")
            conn.commit()
            conn.close()

            ledger = SqliteSpendLedger(path)
            try:
                columns = {
                    row[1] for row in ledger._conn.execute(
                        "PRAGMA table_info(attempt_lifecycle)")
                }
                self.assertIn("estimated_input_tokens", columns)
                self.assertIn("client_identity", columns)
                ledger.note_dispatch(
                    "migrated", client_identity="alice",
                    estimated_input_tokens=23)
                self.assertEqual(
                    ledger.outstanding_liabilities(
                        states=("dispatched",))[0][
                            "estimated_input_tokens"], 23)
            finally:
                ledger.close()

    def test_parallel_preflights_reserve_capacity_atomically(self):
        ledger = SpendLedger()
        service = _service(ledger, 100)
        barrier = threading.Barrier(3)
        accepted = []
        errors = []

        def reserve(amount):
            barrier.wait()
            try:
                accepted.append(service.preflight(
                    client_identity="alice", estimate=Decimal(0),
                    estimated_input_tokens=60))
            except BudgetExceededError as exc:
                errors.append(exc)

        threads = [threading.Thread(target=reserve, args=(60,))
                   for _ in range(2)]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join()
        self.assertEqual(len(accepted), 1)
        self.assertEqual(len(errors), 1)
        accepted[0].release()

    def test_live_reservation_is_shared_across_policy_rebuild(self):
        ledger = SpendLedger()
        first = _service(ledger, 100)
        held = first.preflight(
            client_identity="alice", estimate=Decimal(0),
            estimated_input_tokens=70)
        replacement = _service(ledger, 100)
        replacement.share_input_token_state_with(first)
        with self.assertRaises(BudgetExceededError):
            replacement.preflight(
                client_identity="alice", estimate=Decimal(0),
                estimated_input_tokens=31)
        held.release()

    def test_completed_attempt_counts_larger_provider_actual(self):
        ledger = SpendLedger()
        service = _service(ledger, 100)
        reservation = service.preflight(
            client_identity="alice", estimate=Decimal(0),
            attempt_id="attempt-1", estimated_input_tokens=50)
        service.note_dispatch(
            "attempt-1", client_identity="alice",
            estimated_input_tokens=50)
        service.record_attempt(
            _observation(80), attempt_id="attempt-1")
        service.settle(reservation, "completed")

        with self.assertRaises(BudgetExceededError):
            service.preflight(
                client_identity="alice", estimate=Decimal(0),
                estimated_input_tokens=21)
        allowed = service.preflight(
            client_identity="alice", estimate=Decimal(0),
            estimated_input_tokens=20)
        allowed.release()

    def test_uncertain_attempt_survives_sqlite_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "ledger.sqlite3"
            ledger = SqliteSpendLedger(path)
            service = _service(ledger, 100)
            reservation = service.preflight(
                client_identity="alice", estimate=Decimal(0),
                attempt_id="attempt-uncertain",
                estimated_input_tokens=70)
            service.note_dispatch(
                "attempt-uncertain", client_identity="alice",
                estimated_input_tokens=70)
            service.settle(reservation, "uncertain_execution")
            ledger.close()

            recovered = SqliteSpendLedger(path)
            restarted = _service(recovered, 100)
            with self.assertRaises(BudgetExceededError):
                restarted.preflight(
                    client_identity="alice", estimate=Decimal(0),
                    estimated_input_tokens=31)
            allowed = restarted.preflight(
                client_identity="alice", estimate=Decimal(0),
                estimated_input_tokens=30)
            allowed.release()
            recovered.close()

    def test_completed_attempt_uses_dispatch_day_across_midnight(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = SqliteSpendLedger(Path(tmp) / "ledger.sqlite3")
            service = _service(ledger, 100)
            reservation = service.preflight(
                client_identity="alice", estimate=Decimal(0),
                attempt_id="overnight", estimated_input_tokens=20)
            service.note_dispatch(
                "overnight", client_identity="alice",
                estimated_input_tokens=20)
            service.record_attempt(
                _observation(40), attempt_id="overnight")
            today = datetime.now(timezone.utc).date()
            dispatch_day = today - timedelta(days=1)
            dispatch_start = datetime.combine(
                dispatch_day, datetime.min.time(), tzinfo=timezone.utc)
            today_start = datetime.combine(
                today, datetime.min.time(), tzinfo=timezone.utc)
            tomorrow = today_start + timedelta(days=1)
            ledger._conn.execute(
                "UPDATE attempt_lifecycle SET created_at = ? "
                "WHERE attempt_id = ?",
                (dispatch_start.isoformat(), "overnight"),
            )
            ledger._conn.commit()
            service.settle(reservation, "completed")
            self.assertEqual(ledger.input_token_usage(
                "alice", start=dispatch_start, end=today_start), (40, False))
            self.assertEqual(ledger.input_token_usage(
                "alice", start=today_start, end=tomorrow), (0, False))
            ledger.close()

    def test_unknown_same_day_usage_fails_closed(self):
        ledger = SpendLedger()
        service = _service(ledger, 100)
        service.record_attempt(
            _observation(None),
            attempt_id="legacy-unknown")
        with self.assertRaises(BudgetExceededError) as caught:
            service.preflight(
                client_identity="alice", estimate=Decimal(0),
                estimated_input_tokens=1)
        self.assertIn("unresolved", caught.exception.decision.reason)


if __name__ == "__main__":
    unittest.main()
