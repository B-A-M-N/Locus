"""Wave 5 R7: enforced quotas and durable per-attempt accounting.

Proves: scope-correct aggregation (global sees every route; provider,
account and client scopes isolate); atomic reservations (a budget that
fits one concurrent request admits exactly one); durable SQLite
accounting (restart-safe sums, idempotent attempt records, exact Decimal
money, no secret persistence); strict unpriced handling (never silently
zero); and the coordinator's thin preflight/record/settle delegation.
"""

from __future__ import annotations

import dataclasses
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import sys

sys.path.insert(0, str(Path(__file__).parent))

from gateway.accounting import (
    AccountingService,
    BudgetDecision,
    BudgetExceededError,
    BudgetGuard,
    BudgetPeriod,
    BudgetReservation,
    BudgetScope,
    PriceTable,
    SpendLedger,
    SpendQuery,
    SqliteSpendLedger,
    UnpricedEstimateDenied,
    normalize_usage,
)
from gateway.accounting.pricing import ModelPrice
from gateway.accounting.budgets import _Limit
from gateway.runtime.context import RequestResources
from gateway.runtime.coordinator import RequestCoordinator


UTC = timezone.utc
AT = datetime(2026, 3, 4, 12, 0, 0, tzinfo=UTC)


def make_table() -> PriceTable:
    return PriceTable(
        provider="openai",
        version="2026-03",
        rates={"gpt-test": ModelPrice(
            input_rate=Decimal("0.001"),
            output_rate=Decimal("0.002"),
        )},
    )


def make_obs(**kw):
    fields = dict(
        provider="openai", account="acct-1", model="gpt-test",
        route_id="route-a", client_identity="client-1",
        credential_id="cred-1", credential_version="v7",
        attempt=1, wasted=False,
        usage_block={"prompt_tokens": 100, "completion_tokens": 10},
        now=lambda: AT,
    )
    fields.update(kw)
    return normalize_usage(**fields)


def guard_with(*limits, ledger=None, now=lambda: AT):
    ledger = ledger if ledger is not None else SpendLedger()
    return BudgetGuard(ledger, limits, now=now), ledger


def money_limit(scope, period, amount, **kw):
    return _Limit(scope, period, Decimal(amount), **kw)


class ScopeAggregationTests(unittest.TestCase):
    """Every scope aggregates exactly what its policy names."""

    def test_global_limit_sees_spend_on_all_routes(self):
        guard, ledger = guard_with(
            money_limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, "1.00"))
        ledger.record_observation(
            make_obs(route_id="route-a"), Decimal("0.40"), "2026-03")
        ledger.record_observation(
            make_obs(route_id="route-b"), Decimal("0.40"), "2026-03")
        # route_id is accepted but never narrows a global check (Issue B).
        allowed = guard.check(route_id="route-a",
                              projected_cost=Decimal("0.10"))
        self.assertTrue(allowed.allowed)
        self.assertEqual(allowed.spend_so_far, Decimal("0.80"))
        denied = guard.check(route_id="route-a",
                             projected_cost=Decimal("0.30"))
        self.assertFalse(denied.allowed)
        self.assertEqual(denied.spend_so_far, Decimal("0.80"))

    def test_provider_scope_ignores_other_providers(self):
        guard, ledger = guard_with(
            money_limit(BudgetScope.PROVIDER, BudgetPeriod.DAILY, "1.00",
                        provider="openai"))
        ledger.record_observation(make_obs(), Decimal("0.90"), "2026-03")
        ledger.record_observation(
            make_obs(provider="anthropic"), Decimal("5.00"), "2026-03")
        decision = guard.check(provider="openai",
                               projected_cost=Decimal("0.05"))
        self.assertTrue(decision.allowed)
        self.assertEqual(decision.spend_so_far, Decimal("0.90"))

    def test_client_scope_isolates_principals(self):
        guard, ledger = guard_with(
            money_limit(BudgetScope.CLIENT, BudgetPeriod.DAILY, "1.00",
                        client_identity="client-1"))
        ledger.record_observation(make_obs(), Decimal("0.90"), "2026-03")
        ledger.record_observation(
            make_obs(client_identity="client-2"), Decimal("9.00"), "2026-03")
        decision = guard.check(client_identity="client-1",
                               projected_cost=Decimal("0.05"))
        self.assertTrue(decision.allowed)
        self.assertEqual(decision.spend_so_far, Decimal("0.90"))

    def test_account_scope_uses_provider_and_account(self):
        guard, ledger = guard_with(
            money_limit(BudgetScope.ACCOUNT, BudgetPeriod.DAILY, "1.00",
                        provider="openai", account="acct-1"))
        ledger.record_observation(make_obs(), Decimal("0.90"), "2026-03")
        ledger.record_observation(
            make_obs(account="acct-2"), Decimal("9.00"), "2026-03")
        decision = guard.check(provider="openai", account="acct-1",
                               projected_cost=Decimal("0.05"))
        self.assertTrue(decision.allowed)
        self.assertEqual(decision.spend_so_far, Decimal("0.90"))

    def test_account_limit_without_provider_matches_account(self):
        guard, ledger = guard_with(
            money_limit(BudgetScope.ACCOUNT, BudgetPeriod.DAILY, "1.00",
                        account="acct-1"))
        ledger.record_observation(
            make_obs(provider="anthropic"), Decimal("0.90"), "2026-03")
        decision = guard.check(provider="anthropic", account="acct-1",
                               projected_cost=Decimal("0.05"))
        self.assertTrue(decision.allowed)
        self.assertEqual(decision.spend_so_far, Decimal("0.90"))


class AtomicReservationTests(unittest.TestCase):
    """Two concurrent requests against a budget for one: one wins."""

    def test_concurrent_reserve_admits_exactly_one(self):
        guard, _ledger = guard_with(
            money_limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, "1.00"))
        winners = []
        errors = []
        barrier = threading.Barrier(8)

        def worker():
            try:
                barrier.wait(timeout=10)
                hold = guard.reserve(amount=Decimal("0.60"))
                winners.append(hold)
            except BudgetExceededError as exc:
                errors.append(exc)
            except Exception as exc:  # pragma: no cover - must not happen
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(errors), 7)
        for error in errors:
            self.assertIsInstance(error, BudgetExceededError)
            self.assertFalse(error.decision.allowed)
        # The winner's hold counts: nothing else fits until released.
        with self.assertRaises(BudgetExceededError):
            guard.reserve(amount=Decimal("0.50"))
        winners[0].release()
        hold = guard.reserve(amount=Decimal("0.50"))
        hold.release()

    def test_failed_reserve_records_nothing(self):
        guard, _ledger = guard_with(
            money_limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, "1.00"))
        before = list(guard._holds)
        with self.assertRaises(BudgetExceededError):
            guard.reserve(amount=Decimal("2.00"))
        self.assertEqual(guard._holds, before)
        # ... and a later fitting reserve still succeeds.
        hold = guard.reserve(amount=Decimal("0.10"))
        hold.release()

    def test_hold_release_is_idempotent_and_scoped(self):
        guard, _ledger = guard_with(
            money_limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, "1.00"))
        hold = guard.reserve(amount=Decimal("0.60"))
        with hold:  # context-manager use releases on exit
            pass
        hold.release()  # second release is a no-op, never raises
        self.assertEqual(guard._holds, [])

    def test_check_counts_outstanding_holds(self):
        guard, _ledger = guard_with(
            money_limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, "1.00"))
        hold = guard.reserve(amount=Decimal("0.70"))
        try:
            decision = guard.check(projected_cost=Decimal("0.40"))
            self.assertFalse(decision.allowed)
            self.assertEqual(decision.spend_so_far, Decimal("0.70"))
        finally:
            hold.release()
        self.assertTrue(guard.check(projected_cost=Decimal("0.20")).allowed)


class DurableLedgerTests(unittest.TestCase):
    """Kill-and-restart: settled spend survives, replays do not duplicate."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="fi-acct-")
        self.path = str(Path(self.tmp.name) / "ledger.db")

    def tearDown(self):
        self.tmp.cleanup()

    def test_sums_survive_close_and_reopen(self):
        ledger = SqliteSpendLedger(self.path)
        ledger.record_observation(make_obs(), Decimal("0.10"), "2026-03")
        ledger.record_observation(
            make_obs(attempt=2), Decimal("0.20"), "2026-03")
        ledger.close()
        reopened = SqliteSpendLedger(self.path)
        try:
            self.assertEqual(len(reopened), 2)
            self.assertEqual(
                reopened.sum_spend(SpendQuery()), Decimal("0.30"))
        finally:
            reopened.close()

    def test_restart_replay_of_attempt_is_not_a_duplicate_charge(self):
        # The gateway writes the attempt WITH its attempt id, dies before
        # settlement, and on restart replays the same attempt id: the
        # charge lands exactly once and is never erased.
        from gateway.accounting import SpendEntry

        obs = make_obs()
        attributed = SpendEntry(
            observation=obs, cost=Decimal("0.10"), priced=True,
            price_version="2026-03", provider=obs.provider,
            account=obs.account, model=obs.model, route_id=obs.route_id,
            client_identity=obs.client_identity,
            credential_id=obs.credential_id,
            credential_version=obs.credential_version,
            attempt=obs.attempt, wasted=obs.wasted,
            recorded_at=obs.timestamp, attempt_id="attempt-uuid-1",
        )
        ledger = SqliteSpendLedger(self.path)
        ledger.record_idempotent(attributed)
        ledger.close()  # simulated kill between execution and settlement
        reopened = SqliteSpendLedger(self.path)
        try:
            replayed = reopened.record_idempotent(attributed)
            self.assertEqual(len(reopened), 1)
            self.assertEqual(
                reopened.sum_spend(SpendQuery()), Decimal("0.10"))
            self.assertEqual(replayed.attempt_id, "attempt-uuid-1")
            # ... and a different attempt is a genuinely new row.
            other = dataclasses.replace(attributed, attempt_id="attempt-uuid-2")
            reopened.record_idempotent(other)
            self.assertEqual(len(reopened), 2)
            self.assertEqual(
                reopened.sum_spend(SpendQuery()), Decimal("0.20"))
        finally:
            reopened.close()

    def test_unpriced_rows_retained_but_contribute_nothing(self):
        ledger = SqliteSpendLedger(self.path)
        try:
            ledger.record_observation(make_obs(model="mystery"), None, "")
            ledger.record_observation(
                make_obs(model="mystery"), None, "")
            self.assertEqual(len(ledger), 2)
            self.assertEqual(
                ledger.sum_spend(SpendQuery()), Decimal("0"))
        finally:
            ledger.close()

    def test_no_secrets_in_database_bytes(self):
        secret = "upstream-secret-xyz-999"
        ledger = SqliteSpendLedger(self.path)
        try:
            obs = make_obs()
            ledger.record_observation(obs, Decimal("0.01"), "2026-03")
        finally:
            ledger.close()
        raw = Path(self.path).read_bytes()
        self.assertNotIn(secret.encode(), raw)
        self.assertNotIn(b"prompt_tokens", raw)

    def test_memory_and_sqlite_agree(self):
        memory = SpendLedger()
        sqlite = SqliteSpendLedger(":memory:")
        try:
            for attempt in (1, 2):
                obs = make_obs(attempt=attempt)
                memory.record_observation(obs, Decimal("0.05"), "2026-03")
                sqlite.record_observation(obs, Decimal("0.05"), "2026-03")
            self.assertEqual(
                memory.sum_spend(SpendQuery()),
                sqlite.sum_spend(SpendQuery()))
            self.assertEqual(len(memory), len(sqlite))
        finally:
            sqlite.close()


class ServiceOrchestrationTests(unittest.TestCase):
    """preflight -> record_attempt(s) -> settle, with strict unpriced rules."""

    def setUp(self):
        self.ledger = SpendLedger()
        self.guard = BudgetGuard(
            self.ledger,
            (
                _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                       Decimal("1.00")),
                _Limit(BudgetScope.CLIENT, BudgetPeriod.DAILY,
                       Decimal("0.50"), client_identity="client-1"),
            ),
            now=lambda: AT,
        )
        self.service = AccountingService(
            self.ledger, self.guard, make_table())

    def _estimate(self, obs):
        cost = self.service.estimate_for(obs)
        self.assertIsNotNone(cost)
        return cost

    def test_full_flow_settles_and_frees_capacity(self):
        obs = make_obs()
        estimate = self._estimate(obs)
        reservation = self.service.preflight(
            client_identity="client-1", provider="openai", account="acct-1",
            route_id="route-a", model="gpt-test", estimate=estimate,
            attempt_id="req-1",
        )
        self.assertIsInstance(reservation, BudgetReservation)
        # Record the wasted retry AND the final attempt: both consume.
        wasted = make_obs(attempt=1, wasted=True)
        final = make_obs(attempt=2)
        self.service.record_attempt(wasted, attempt_id="req-1-a1")
        self.service.record_attempt(final, attempt_id="req-1-a2")
        self.service.settle(reservation, "completed")
        self.assertEqual(len(self.ledger), 2)
        self.assertEqual(
            self.ledger.sum_spend(SpendQuery()), estimate * 2)
        # Settlement freed the hold: a fresh preflight fits the remainder.
        fresh = self.service.preflight(
            client_identity="client-1", provider="openai", account="acct-1",
            route_id="route-a", model="gpt-test",
            estimate=Decimal("0.20"), attempt_id="req-2",
        )
        self.service.settle(fresh, "completed")

    def test_double_settle_is_safe(self):
        reservation = self.service.preflight(
            client_identity="client-1", provider="openai", account="acct-1",
            route_id="route-a", model="gpt-test",
            estimate=Decimal("0.10"), attempt_id="req-9",
        )
        self.service.settle(reservation, "completed")
        self.service.settle(reservation, "failed")  # never raises
        self.assertEqual(self.guard._holds, [])

    def test_over_budget_preflight_denies_with_decision(self):
        with self.assertRaises(BudgetExceededError) as ctx:
            self.service.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="gpt-test",
                estimate=Decimal("5.00"), attempt_id="req-big",
            )
        self.assertFalse(ctx.exception.decision.allowed)
        self.assertEqual(self.guard._holds, [])

    def test_unpriced_estimate_is_denied_strict_and_zero_lenient(self):
        with self.assertRaises(UnpricedEstimateDenied):
            self.service.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="mystery-model",
                estimate=None, attempt_id="req-myst",
            )
        lenient = AccountingService(
            self.ledger, self.guard, make_table(), strict_unpriced=False)
        reservation = lenient.preflight(
            client_identity="client-1", provider="openai", account="acct-1",
            route_id="route-a", model="mystery-model",
            estimate=None, attempt_id="req-myst2",
        )
        self.assertEqual(reservation.amount, Decimal("0"))
        lenient.settle(reservation, "completed")

    def test_estimate_keeps_reported_provenance(self):
        obs = make_obs()
        provenance = AccountingService.estimate_provenance(obs)
        self.assertEqual(provenance["input_tokens"], "reported")
        self.assertEqual(provenance["output_tokens"], "reported")
        entry = self.service.record_attempt(obs, attempt_id="prov-1")
        self.assertTrue(entry.priced)
        self.assertEqual(entry.price_version, "2026-03")
        self.assertEqual(
            set(entry.observation.reported_fields()),
            {"input_tokens", "output_tokens"})

    def test_reservation_registers_with_request_resources(self):
        resources = RequestResources()
        reservation = self.service.preflight(
            client_identity="client-1", provider="openai", account="acct-1",
            route_id="route-a", model="gpt-test",
            estimate=Decimal("0.10"), attempt_id="req-scope",
        )
        with resources:
            resources.register_callback(reservation.close)
            self.assertEqual(len(self.guard._holds), 1)
        self.assertEqual(self.guard._holds, [])


class CoordinatorBudgetTests(unittest.TestCase):
    """The coordinator coordinates: no policy of its own."""

    def setUp(self):
        self.ledger = SpendLedger()
        self.guard = BudgetGuard(
            self.ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            now=lambda: AT,
        )
        self.service = AccountingService(
            self.ledger, self.guard, make_table())
        self.coordinator = RequestCoordinator(SimpleNamespace())

    def _plan(self, with_service=True):
        generation = SimpleNamespace(
            accounting_service=self.service if with_service else None)
        return SimpleNamespace(
            generation=generation,
            route_provider="openai",
            route=SimpleNamespace(environment="route-a"),
            principal=SimpleNamespace(name="client-1"),
        )

    def test_skipped_without_service(self):
        status, reservation = self.coordinator.check_budget(
            self._plan(with_service=False), Decimal("0.10"))
        self.assertEqual((status, reservation), ("skipped", None))
        self.assertIsNone(
            self.coordinator.record_attempt_usage(
                self._plan(with_service=False), make_obs()))
        self.coordinator.settle_budget(
            self._plan(with_service=False), None, "completed")

    def test_reserve_record_settle_round_trip(self):
        plan = self._plan()
        status, reservation = self.coordinator.check_budget(
            plan, Decimal("0.12"),
            client_identity="client-1", account="acct-1",
            route_id="route-a", model="gpt-test", attempt_id="c-1")
        self.assertEqual(status, "reserved")
        entry = self.coordinator.record_attempt_usage(
            plan, make_obs(), attempt_id="c-1-a1")
        self.assertEqual(entry.cost, Decimal("0.12"))
        self.coordinator.settle_budget(plan, reservation, "completed")
        self.assertEqual(self.guard._holds, [])
        # Denial propagates typed.
        with self.assertRaises(BudgetExceededError):
            self.coordinator.check_budget(
                plan, Decimal("99.00"),
                client_identity="client-1", account="acct-1",
                route_id="route-a", model="gpt-test", attempt_id="c-2")

    def test_budget_follows_executable_target(self):
        # Spend is charged to the provider/account that will execute,
        # not the inbound route's provider.
        generation = SimpleNamespace(
            accounting_service=self.service)
        plan = SimpleNamespace(
            generation=generation,
            route_provider="route-provider",
            target_provider="",
            route=SimpleNamespace(environment="route-a"),
            principal=SimpleNamespace(name="client-1"),
            target=SimpleNamespace(
                provider="target-provider", account="target-acct"),
        )
        status, reservation = self.coordinator.check_budget(
            plan, Decimal("0.05"), attempt_id="t-1")
        self.assertEqual(status, "reserved")
        try:
            self.assertEqual(reservation.provider, "target-provider")
            self.assertEqual(reservation.account, "target-acct")
        finally:
            reservation.release()


if __name__ == "__main__":
    unittest.main()
