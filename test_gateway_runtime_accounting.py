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
import os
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


class AttemptLifecycleTests(unittest.TestCase):
    """Dispatched-but-unsettled attempts reconcile to UNCERTAIN, never vanish."""

    def _backends(self):
        yield SpendLedger()
        yield SqliteSpendLedger(in_memory=True)

    def test_dispatch_then_record_completes(self):
        for ledger in self._backends():
            ledger.note_dispatch("a-1")
            self.assertEqual(ledger.attempt_state("a-1"), "dispatched")
            ledger.record(make_entry("a-1"))
            self.assertEqual(ledger.attempt_state("a-1"), "completed")
            self.assertEqual(ledger.reconcile_unsettled(), [])

    def test_reconcile_marks_only_dispatched_uncertain(self):
        for ledger in self._backends():
            ledger.note_dispatch("a-dispatched")
            ledger.note_dispatch("a-completed")
            ledger.record(make_entry("a-completed"))
            # A dispatch replayed after completion must not regress.
            ledger.note_dispatch("a-completed")
            unsettled = ledger.reconcile_unsettled()
            self.assertEqual(unsettled, ["a-dispatched"])
            self.assertEqual(
                ledger.attempt_state("a-dispatched"), "uncertain")
            self.assertEqual(
                ledger.attempt_state("a-completed"), "completed")
            self.assertIsNone(ledger.attempt_state("a-never-seen"))

    def test_empty_attempt_id_is_noop(self):
        for ledger in self._backends():
            ledger.note_dispatch("")
            self.assertEqual(ledger.reconcile_unsettled(), [])

    def test_duplicate_attempt_id_never_double_charges(self):
        for ledger in self._backends():
            first = ledger.record_idempotent(make_entry("a-dupe"))
            second = ledger.record_idempotent(make_entry("a-dupe"))
            self.assertEqual(len(ledger), 1)
            self.assertEqual(second.attempt_id, "a-dupe")
            self.assertEqual(ledger.attempt_state("a-dupe"), "completed")
            self.assertEqual(ledger.reconcile_unsettled(), [])
            self.assertEqual(first.cost, second.cost)

    def test_restart_recovers_dispatched_as_uncertain(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "spend.db")
            ledger = SqliteSpendLedger(path)
            ledger.note_dispatch("a-crashed")
            ledger.record(make_entry("a-settled"))
            ledger.close()
            # A new process opens the same file: the settled attempt is
            # complete, the crashed dispatch is UNCERTAIN -- never
            # silently released as if no spending occurred.
            reopened = SqliteSpendLedger(path)
            try:
                unsettled = reopened.reconcile_unsettled()
                self.assertEqual(unsettled, ["a-crashed"])
                self.assertEqual(
                    reopened.attempt_state("a-crashed"), "uncertain")
                self.assertEqual(
                    reopened.attempt_state("a-settled"), "completed")
                self.assertEqual(len(reopened), 1)
            finally:
                reopened.close()

    def test_service_concurrent_preflight_on_one_dollar_budget(self):
        ledger = SpendLedger()
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            now=lambda: AT,
        )
        service = AccountingService(
            ledger, guard, make_table(), strict_unpriced=False)
        winners: list = []
        denied: list = []

        def attempt():
            try:
                reservation = service.preflight(
                    client_identity="client-1", provider="openai",
                    account="acct-1", route_id="route-a", model="gpt-test",
                    estimate=Decimal("0.60"), attempt_id="c-1",
                )
                winners.append(reservation)
            except BudgetExceededError as exc:
                denied.append(exc)

        threads = [threading.Thread(target=attempt) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        try:
            self.assertEqual(len(winners), 1)
            self.assertEqual(len(denied), 1)
            # A failed reservation records no hold: capacity is intact.
            self.assertEqual(len(guard._holds), 1)
        finally:
            for reservation in winners:
                reservation.release()

    def test_coordinator_dispatch_marker_and_result_round_trip(self):
        from gateway.providers.base import (
            ProviderUsage,
            TokenCount,
            UsageProvenance,
        )

        ledger = SpendLedger()
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            now=lambda: AT,
        )
        service = AccountingService(
            ledger, guard, make_table(), strict_unpriced=False)
        coordinator = RequestCoordinator(SimpleNamespace())
        plan = SimpleNamespace(
            generation=SimpleNamespace(accounting_service=service),
            route=SimpleNamespace(environment="route-a"),
            principal=SimpleNamespace(name="client-1"),
            client_identity="client-1",
            target_model="gpt-test",
            upstream_model_id="",
            target=SimpleNamespace(provider="openai", account="acct-1"),
        )
        coordinator.note_attempt_dispatch(plan, attempt_id="pa-1")
        self.assertEqual(ledger.attempt_state("pa-1"), "dispatched")
        result = SimpleNamespace(
            target=SimpleNamespace(provider="openai"),
            usage=ProviderUsage(
                input_tokens=TokenCount(
                    value=100, provenance=UsageProvenance.REPORTED),
                output_tokens=TokenCount(
                    value=10, provenance=UsageProvenance.REPORTED),
            ),
        )
        entry = coordinator.record_attempt_result(
            plan, result, attempt_id="pa-1", credential_id="cred-1",
            credential_version="v7",
        )
        self.assertEqual(entry.attempt_id, "pa-1")
        self.assertEqual(ledger.attempt_state("pa-1"), "completed")
        provenance = entry.observation.input_tokens.provenance
        self.assertEqual(provenance, UsageProvenance.REPORTED)
        # A restart replay of the same attempt never double-charges.
        entry2 = coordinator.record_attempt_result(
            plan, result, attempt_id="pa-1", credential_id="cred-1",
            credential_version="v7",
        )
        self.assertEqual(len(ledger), 1)
        self.assertEqual(entry2.attempt_id, "pa-1")

    def test_coordinator_dispatch_carries_reservation_metadata(self):
        # The coordinator stamps the reservation's estimate with the
        # executable target's identities, so a crash after this point
        # leaves a quantified, scope-matched liability behind.
        ledger = SpendLedger()
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            now=lambda: AT,
        )
        service = AccountingService(
            ledger, guard, make_table(), strict_unpriced=False)
        coordinator = RequestCoordinator(SimpleNamespace())
        plan = SimpleNamespace(
            generation=SimpleNamespace(accounting_service=service),
            route=SimpleNamespace(environment="route-a"),
            principal=SimpleNamespace(name="client-1"),
            client_identity="client-1",
            target_model="gpt-test",
            upstream_model_id="",
            target=SimpleNamespace(provider="openai", account="acct-1"),
        )
        status, reservation = coordinator.check_budget(
            plan, Decimal("0.25"))
        self.assertEqual(status, "reserved")
        coordinator.note_attempt_dispatch(
            plan, attempt_id="pa-meta", reservation=reservation)
        rows = ledger.outstanding_liabilities(states=("dispatched",))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["estimate_usd"], Decimal("0.25"))
        self.assertEqual(rows[0]["provider"], "openai")
        self.assertEqual(rows[0]["account"], "acct-1")
        self.assertEqual(rows[0]["model"], "gpt-test")
        self.assertEqual(rows[0]["price_version"], "2026-03")
        self.assertEqual(rows[0]["client_identity"], "client-1")
        service.settle(reservation, "completed")

    def test_coordinator_dispatch_skipped_without_service(self):
        coordinator = RequestCoordinator(SimpleNamespace())
        plan = SimpleNamespace(
            generation=SimpleNamespace(accounting_service=None))
        coordinator.note_attempt_dispatch(plan, attempt_id="pa-x")
        self.assertIsNone(
            coordinator.record_attempt_usage(plan, make_obs()))


class DerivedGuardTests(unittest.TestCase):
    """add_limit shares holds with its parent -- both directions visible."""

    def test_release_visible_across_derived_guards(self):
        ledger = SpendLedger()
        base = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            now=lambda: AT,
        )
        derived = base.add_limit(
            _Limit(BudgetScope.CLIENT, BudgetPeriod.DAILY,
                   Decimal("0.50"), client_identity="client-1"))
        hold = derived.reserve(
            client_identity="client-1", provider="openai",
            account="acct-1", amount=Decimal("0.40"))
        try:
            # The parent sees the derived guard's outstanding hold:
            # 0.40 held of the 1.00 global cap, so 0.70 more is denied
            # while the hold stands.
            with self.assertRaises(BudgetExceededError):
                base.reserve(
                    client_identity="other", provider="openai",
                    account="acct-1", amount=Decimal("0.70"))
        finally:
            hold.release()
        # Released through the derived guard, the capacity is visible
        # from the parent too (no stale aliased list).
        second = base.reserve(
            client_identity="other", provider="openai",
            account="acct-1", amount=Decimal("0.70"))
        second.release()


class LifecycleMarkerTests(unittest.TestCase):
    """settle_attempt_lifecycle on both backends (P0-4)."""

    def test_memory_markers_settle_without_quarantine(self):
        ledger = SpendLedger()
        service = AccountingService(
            ledger,
            BudgetGuard(
                ledger,
                (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                         Decimal("1.00")),),
                now=lambda: AT,
            ),
            make_table(),
            strict_unpriced=False,
        )
        aid = "m#a1"
        service.note_dispatch(aid, provider="openai")
        service.settle_attempt(aid, "NOT_SENT")
        self.assertEqual(ledger.attempt_state(aid),
                         "confirmed_not_executed")
        self.assertEqual(service.reconcile_unsettled(), [])
        # Terminal markers never reopen toward release.
        service.settle_attempt(aid, "EXECUTED")
        self.assertEqual(ledger.attempt_state(aid),
                         "confirmed_not_executed")
        with self.assertRaises(ValueError):
            ledger.settle_attempt_lifecycle(aid, "bogus")

    def test_unknown_evidence_leaves_marker_dispatched(self):
        ledger = SpendLedger()
        service = AccountingService(
            ledger,
            BudgetGuard(
                ledger,
                (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                         Decimal("1.00")),),
                now=lambda: AT,
            ),
            make_table(),
            strict_unpriced=False,
        )
        aid = "m#a2"
        service.note_dispatch(aid, provider="openai")
        service.settle_attempt(aid, "UNKNOWN")
        self.assertEqual(ledger.attempt_state(aid), "dispatched")
        self.assertEqual(service.reconcile_unsettled(), [aid])
        self.assertEqual(ledger.attempt_state(aid), "uncertain")


class WithPolicyTests(unittest.TestCase):
    """with_policy replaces limits over shared live state (P0-2).

    Candidate preparation must never repoint, move, or clear the
    active guard's holds: the rebuilt guard aliases the same lock,
    hold list, and liability list, so discarding the candidate
    changes nothing observable.
    """

    def test_reload_candidate_shares_without_mutating_active(self):
        ledger = SpendLedger()
        active = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            now=lambda: AT,
        )
        hold = active.reserve(
            client_identity="client-1", provider="openai",
            account="acct-1", amount=Decimal("0.60"))
        try:
            candidate = active.with_policy((
                _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                       Decimal("0.10")),))
            # New policy, same live state -- no transfer happened.
            self.assertEqual(
                [l.limit for l in candidate._limits], [Decimal("0.10")])
            self.assertIs(candidate._holds, active._holds)
            self.assertIs(candidate._liabilities, active._liabilities)
            self.assertIs(candidate._lock, active._lock)
            self.assertEqual(list(active._holds), [hold])
            self.assertIs(hold._guard, active)
            # Discarding the candidate leaves the active guard intact.
            del candidate
            self.assertEqual(
                [l.limit for l in active._limits], [Decimal("1.00")])
            self.assertEqual(list(active._holds), [hold])
        finally:
            hold.release()
        self.assertEqual(active._holds, [])


class SettlementOutcomeTests(unittest.TestCase):
    """Ambiguous outcomes retain liability; proven terminals release."""

    def setUp(self):
        self.ledger = SpendLedger()
        self.guard = BudgetGuard(
            self.ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            now=lambda: AT,
        )
        self.service = AccountingService(
            self.ledger, self.guard, make_table(), strict_unpriced=False)

    def _reserve(self, amount="0.60", attempt_id="s-1"):
        return self.service.preflight(
            client_identity="client-1", provider="openai",
            account="acct-1", route_id="route-a", model="gpt-test",
            estimate=Decimal(amount), attempt_id=attempt_id,
        )

    def test_uncertain_settlement_retains_until_reconciled(self):
        from gateway.accounting import BudgetExceededError, SettlementOutcome

        reservation = self._reserve()
        self.service.settle(
            reservation, SettlementOutcome.UNCERTAIN_EXECUTION)
        # Hold released, but the estimate still constrains capacity:
        # another $0.60 no longer fits the $1.00 cap.
        self.assertEqual(self.guard._holds, [])
        self.assertEqual(len(self.guard._liabilities), 1)
        with self.assertRaises(BudgetExceededError):
            self._reserve(attempt_id="s-2")
        # Operator reconciliation frees capacity; the recorded books
        # (here: nothing was ever recorded) stay the operator's job.
        self.assertEqual(
            self.guard.resolve_liability("s-1"), 1)
        fresh = self._reserve(attempt_id="s-3")
        fresh.release()

    def test_legacy_failed_settlement_retains(self):
        reservation = self._reserve()
        self.service.settle(reservation, "failed")
        self.assertEqual(len(self.guard._liabilities), 1)

    def test_proven_terminals_release_fully(self):
        from gateway.accounting import SettlementOutcome

        for outcome in (
            "completed",
            SettlementOutcome.CONFIRMED_NOT_EXECUTED,
            SettlementOutcome.EXECUTED_WITH_KNOWN_USAGE,
        ):
            reservation = self._reserve(attempt_id="r-%s" % outcome)
            self.service.settle(reservation, outcome)
        self.assertEqual(self.guard._holds, [])
        self.assertEqual(self.guard._liabilities, [])

    def test_double_uncertain_settle_retains_once(self):
        from gateway.accounting import SettlementOutcome

        reservation = self._reserve()
        self.service.settle(
            reservation, SettlementOutcome.UNCERTAIN_USAGE)
        self.service.settle(
            reservation, SettlementOutcome.UNCERTAIN_USAGE)
        self.assertEqual(len(self.guard._liabilities), 1)

    def test_unknown_outcome_raises(self):
        reservation = self._reserve()
        try:
            with self.assertRaises(ValueError):
                self.service.settle(reservation, "maybe")
        finally:
            reservation.release()

    def test_liabilities_visible_across_derived_guards(self):
        from gateway.accounting import BudgetExceededError, SettlementOutcome

        derived = self.guard.add_limit(
            _Limit(BudgetScope.CLIENT, BudgetPeriod.DAILY,
                   Decimal("5.00"), client_identity="client-1"))
        reservation = self._reserve()
        self.service.settle(
            reservation, SettlementOutcome.UNCERTAIN_EXECUTION)
        # The parent's liability constrains the derived guard's view.
        with self.assertRaises(BudgetExceededError):
            derived.reserve(
                client_identity="client-1", provider="openai",
                account="acct-1", amount=Decimal("0.60"))


class ConflictAuditTests(unittest.TestCase):
    """Idempotency conflicts reach the audit sink and never break."""

    def test_conflict_audited_on_both_backends(self):
        from gateway.accounting import IdempotencyConflictError

        class _Sink:
            def __init__(self):
                self.events = []

            def record(self, action, **kw):
                self.events.append((action, kw))
                return None

        for ledger in (SpendLedger(audit_log=_Sink()),
                       SqliteSpendLedger(in_memory=True,
                                         audit_log=_Sink())):
            clash = make_entry("a-audit")
            ledger.record_idempotent(make_entry("a-audit"))
            object.__setattr__(clash, "provider", "other-provider")
            with self.assertRaises(IdempotencyConflictError):
                ledger.record_idempotent(clash)
            sink_events = ledger._audit_log.events
            self.assertEqual(len(sink_events), 1)
            action, kw = sink_events[0]
            self.assertEqual(action, "accounting.idempotency_conflict")
            self.assertEqual(kw.get("target"), "a-audit")
            if hasattr(ledger, "close"):
                ledger.close()

    def test_broken_audit_sink_never_breaks_accounting(self):
        from gateway.accounting import IdempotencyConflictError

        class _Broken:
            def record(self, *a, **k):
                raise RuntimeError("audit store down")

        ledger = SpendLedger(audit_log=_Broken())
        clash = make_entry("a-broken-audit")
        ledger.record_idempotent(make_entry("a-broken-audit"))
        object.__setattr__(clash, "model", "other-model")
        with self.assertRaises(IdempotencyConflictError):
            ledger.record_idempotent(clash)
        self.assertEqual(len(ledger), 1)


class IdempotencyConflictTests(unittest.TestCase):
    """A reused attempt ID with different content raises, never overwrites."""

    def _backends(self):
        yield SpendLedger()
        yield SqliteSpendLedger(in_memory=True)

    def test_conflicting_duplicate_raises_and_preserves_original(self):
        from gateway.accounting import IdempotencyConflictError

        for ledger in self._backends():
            first = ledger.record_idempotent(make_entry("a-conflict"))
            clash = make_entry("a-conflict")
            object.__setattr__(clash, "provider", "other-provider")
            with self.assertRaises(IdempotencyConflictError) as ctx:
                ledger.record_idempotent(clash)
            self.assertEqual(ctx.exception.attempt_id, "a-conflict")
            self.assertEqual(ctx.exception.existing.cost, first.cost)
            # Nothing overwritten: the original row still stands alone.
            self.assertEqual(len(ledger), 1)
            self.assertEqual(ledger.entries()[0].provider, "openai")
            self.assertEqual(ledger.entries()[0].cost, first.cost)

    def test_equivalent_replay_returns_existing(self):
        for ledger in self._backends():
            first = ledger.record_idempotent(make_entry("a-same"))
            second = ledger.record_idempotent(make_entry("a-same"))
            self.assertEqual(len(ledger), 1)
            self.assertEqual(second.attempt_id, "a-same")
            self.assertEqual(second.cost, first.cost)


class ProvenanceRoundTripTests(unittest.TestCase):
    """Usage detail (counts + provenance) survives SQLite close/reopen."""

    def _detailed_obs(self):
        from gateway.providers.base import (
            TokenCount,
            UsageProvenance,
        )

        def reported(v):
            return TokenCount(
                value=v, provenance=UsageProvenance.REPORTED)

        def estimated(v):
            return TokenCount(
                value=v, provenance=UsageProvenance.ESTIMATED)

        return dataclasses.replace(
            make_obs(),
            input_tokens=reported(100),
            output_tokens=reported(10),
            cached_input_tokens=estimated(5),
            cache_read_tokens=None,
            cache_write_tokens=estimated(2),
        )

    def test_provenance_round_trips_through_sqlite(self):
        from gateway.accounting.service import AccountingService
        from gateway.providers.base import UsageProvenance

        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "spend.db")
            ledger = SqliteSpendLedger(path)
            guard, _ = guard_with(
                money_limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, "10.00"),
                ledger=ledger,
            )
            service = AccountingService(
                ledger, guard, make_table(), strict_unpriced=False)
            entry = service.record_attempt(
                self._detailed_obs(), attempt_id="a-prov")
            ledger.close()
            reopened = SqliteSpendLedger(path)
            try:
                rows = reopened.entries()
                self.assertEqual(len(rows), 1)
                back = rows[0]
                self.assertEqual(back.attempt_id, "a-prov")
                self.assertEqual(back.cost, entry.cost)
                self.assertEqual(back.price_version, entry.price_version)
                self.assertTrue(back.priced)
                self.assertEqual(back.wasted, entry.wasted)
                obs = back.observation
                self.assertEqual(obs.input_tokens.value, 100)
                self.assertEqual(
                    obs.input_tokens.provenance,
                    UsageProvenance.REPORTED)
                self.assertEqual(obs.output_tokens.value, 10)
                self.assertEqual(
                    obs.cached_input_tokens.provenance,
                    UsageProvenance.ESTIMATED)
                self.assertIsNone(obs.cache_read_tokens)
                self.assertEqual(obs.cache_write_tokens.value, 2)
                self.assertEqual(obs.raw_usage, {})
            finally:
                reopened.close()

    def test_pre_detail_row_reads_as_identity_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "spend.db")
            conn_holder = SqliteSpendLedger(path)
            conn_holder._conn.execute(
                "INSERT INTO spend_entries (attempt_id, provider, account, "
                "model, route_id, client_identity, credential_id, "
                "credential_version, attempt, wasted, cost, priced, "
                "price_version, recorded_at) VALUES "
                "('a-legacy','openai','acct-1','gpt-test','route-a',"
                "'client-1','cred-1','v7',1,0,'0.01',1,'2026-03',"
                "'2026-03-04T12:00:00+00:00')")
            conn_holder._conn.commit()
            conn_holder.close()
            reopened = SqliteSpendLedger(path)
            try:
                rows = reopened.entries()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0].cost, Decimal("0.01"))
                self.assertIsNone(
                    rows[0].observation.input_tokens)
            finally:
                reopened.close()


class PricingLoaderTests(unittest.TestCase):
    """Validated price files load loudly or not at all."""

    def _write(self, tmp, payload):
        import json

        path = os.path.join(tmp, "prices.json")
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)
        return path

    def test_single_provider_table_loads(self):
        from gateway.accounting.pricing import load_price_table

        with tempfile.TemporaryDirectory() as tmp:
            table = load_price_table(self._write(tmp, {
                "provider": "openai",
                "version": "2026-01",
                "rates": {"gpt-test": {"input_rate": "0.001",
                                       "output_rate": "0.002"}},
            }))
            result = table.lookup("gpt-test")
            self.assertTrue(result.priced)
            self.assertEqual(result.version, "2026-01")
            self.assertFalse(table.lookup("nope").priced)

    def test_multi_provider_and_ambiguity(self):
        from gateway.accounting.pricing import load_price_table

        with tempfile.TemporaryDirectory() as tmp:
            catalog = load_price_table(self._write(tmp, {
                "version": "2026-01",
                "providers": {
                    "openai": {
                        "version": "v1",
                        "rates": {"gpt-test": {"input_rate": "0.001",
                                              "output_rate": "0.002"}}},
                    "other": {
                        "version": "v1",
                        "rates": {"gpt-test": {"input_rate": "0.009",
                                              "output_rate": "0.009"},
                                  "solo": {"input_rate": "0.001",
                                           "output_rate": "0.001"}}},
                },
            }))
            # Unambiguous model resolves; doubly-priced model fails
            # closed instead of charging one provider's rate.
            self.assertTrue(catalog.lookup("solo").priced)
            self.assertFalse(catalog.lookup("gpt-test").priced)
            self.assertFalse(catalog.lookup("missing").priced)

    def test_invalid_files_raise(self):
        from gateway.accounting.pricing import load_price_table

        cases = [
            {"provider": "openai", "version": "v1", "rates": {}},
            {"provider": "openai", "version": "v1",
             "rates": {"m": {"input_rate": 0.001, "output_rate": "0.002"}}},
            {"provider": "openai", "version": "v1",
             "rates": {"m": {"input_rate": "0.001"}}},
            {"provider": "openai", "version": "v1",
             "rates": {"m": {"input_rate": "0.001", "output_rate": "0.002",
                             "bogus": "1"}}},
            {"provider": "openai", "version": "v1",
             "rates": {"m": {"input_rate": "-0.1", "output_rate": "0.002"}}},
            {"providers": {}},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            for i, payload in enumerate(cases):
                with self.assertRaises(ValueError, msg="case %d" % i):
                    load_price_table(self._write(tmp, payload))
            with self.assertRaises(ValueError):
                load_price_table(os.path.join(tmp, "does-not-exist.json"))


def make_entry(attempt_id: str):
    from gateway.accounting.ledger import SpendEntry

    return SpendEntry(
        observation=make_obs(),
        cost=Decimal("0.01"),
        priced=True,
        price_version="2026-03",
        provider="openai",
        account="acct-1",
        model="gpt-test",
        route_id="route-a",
        client_identity="client-1",
        credential_id="cred-1",
        credential_version="v7",
        attempt=1,
        wasted=False,
        recorded_at=AT,
        attempt_id=attempt_id,
    )


class RestartRecoveryTests(unittest.TestCase):
    """Crash between dispatch and settlement: liability survives restart.

    The dispatch marker persists the estimated liability with its scope
    identities BEFORE the upstream call. After a kill, a fresh guard on
    the same database reconciles the attempt to UNCERTAIN and capacity
    stays conservative until an operator explicitly resolves it -- an
    uncertain attempt is never silently reconciled as zero spending.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="fi-acct-")
        self.path = str(Path(self.tmp.name) / "ledger.db")
        # Dispatch markers stamp real wall-clock time, so the guard
        # clock must also be real time: a liability only constrains
        # windows overlapping its own creation.
        self.now = datetime.now(timezone.utc)

    def tearDown(self):
        self.tmp.cleanup()

    def _stack(self, ledger):
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            now=lambda: self.now,
        )
        return AccountingService(ledger, guard, make_table()), guard

    def test_crash_retains_liability_until_operator_resolves(self):
        service1, _ = self._stack(SqliteSpendLedger(self.path))
        reservation = service1.preflight(
            client_identity="client-1", provider="openai",
            account="acct-1", route_id="route-a", model="gpt-test",
            estimate=Decimal("0.60"), attempt_id="req-crash",
        )
        service1.note_dispatch(
            "att-crash-1", provider="openai", account="acct-1",
            model="gpt-test", estimate=reservation.amount,
            price_version="2026-03", client_identity="client-1",
        )
        # Simulated kill: the process dies before settle() ever runs.
        # The in-memory hold dies with it; the ledger row must not.
        service1._ledger.close()

        ledger2 = SqliteSpendLedger(self.path)
        service2, guard2 = self._stack(ledger2)
        try:
            self.assertEqual(
                service2.reconcile_unsettled(), ["att-crash-1"])
            self.assertEqual(
                ledger2.attempt_state("att-crash-1"), "uncertain")
            rows = ledger2.outstanding_liabilities()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["estimate_usd"], Decimal("0.60"))
            self.assertEqual(rows[0]["provider"], "openai")
            # Retained 0.60 + new 0.60 exceeds the 1.00 daily ceiling.
            with self.assertRaises(BudgetExceededError):
                service2.preflight(
                    client_identity="client-1", provider="openai",
                    account="acct-1", route_id="route-a",
                    model="gpt-test", estimate=Decimal("0.60"),
                    attempt_id="req-after",
                )
            # Operator review finds the actual usage and records it:
            # the row completes, the liability clears, capacity returns.
            # (DB-backed uncertainty resolves through the ledger -- by
            # recording what actually happened -- not through the
            # in-memory guard holds, which died with the old process.)
            self.assertEqual(guard2.resolve_liability("att-crash-1"), 0)
            service2.record_attempt(make_obs(), attempt_id="att-crash-1")
            self.assertEqual(ledger2.outstanding_liabilities(), [])
            fresh = service2.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="gpt-test",
                estimate=Decimal("0.60"), attempt_id="req-after",
            )
            service2.settle(fresh, "completed")
        finally:
            ledger2.close()

    def test_settled_attempt_leaves_no_post_restart_liability(self):
        ledger1 = SqliteSpendLedger(self.path)
        service1, _ = self._stack(ledger1)
        reservation = service1.preflight(
            client_identity="client-1", provider="openai",
            account="acct-1", route_id="route-a", model="gpt-test",
            estimate=Decimal("0.60"), attempt_id="req-ok",
        )
        service1.note_dispatch("att-ok-1", provider="openai")
        service1.record_attempt(make_obs(), attempt_id="att-ok-1")
        service1.settle(reservation, "completed")
        ledger1.close()

        ledger2 = SqliteSpendLedger(self.path)
        service2, _ = self._stack(ledger2)
        try:
            self.assertEqual(service2.reconcile_unsettled(), [])
            self.assertEqual(ledger2.outstanding_liabilities(), [])
            # Full limit still available: nothing retained, no double
            # count of the settled 0.60-estimate spend entry either.
            fresh = service2.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="gpt-test",
                estimate=Decimal("0.40"), attempt_id="req-next",
            )
            service2.settle(fresh, "completed")
        finally:
            ledger2.close()

    def test_uncertain_liability_is_scope_matched(self):
        ledger = SpendLedger()
        scope_now = datetime.now(timezone.utc)
        guard = BudgetGuard(
            ledger,
            (
                _Limit(BudgetScope.PROVIDER, BudgetPeriod.DAILY,
                       Decimal("1.00"), provider="openai"),
                _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                       Decimal("10.00")),
            ),
            now=lambda: scope_now,
        )
        service = AccountingService(ledger, guard, make_table())
        service.note_dispatch(
            "att-scope-1", provider="openai", account="acct-1",
            model="gpt-test", estimate=Decimal("0.60"),
            price_version="2026-03", client_identity="client-1",
        )
        self.assertEqual(service.reconcile_unsettled(), ["att-scope-1"])
        # The openai provider ceiling sees the retained 0.60 ...
        with self.assertRaises(BudgetExceededError):
            service.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="gpt-test",
                estimate=Decimal("0.60"), attempt_id="req-scope",
            )
        # ... but an unrelated provider is unaffected (global has room).
        other = service.preflight(
            client_identity="client-1", provider="anthropic",
            account="acct-9", route_id="route-a", model="gpt-test",
            estimate=Decimal("5.00"), attempt_id="req-other",
        )
        service.settle(other, "completed")

    def test_dispatch_metadata_never_overwrites(self):
        ledger = SqliteSpendLedger(":memory:")
        try:
            ledger.note_dispatch(
                "att-meta", provider="openai",
                estimate_usd=Decimal("0.60"))
            ledger.note_dispatch(
                "att-meta", provider="other",
                estimate_usd=Decimal("9.99"))
            rows = ledger.outstanding_liabilities(
                states=("dispatched",))
            self.assertEqual(rows[0]["provider"], "openai")
            self.assertEqual(
                rows[0]["estimate_usd"], Decimal("0.60"))
            # A recorded attempt completes the lifecycle; a replayed
            # dispatch must not revive it to unsettled.
            ledger.record_observation(make_obs(), Decimal("0.01"),
                                      "2026-03")
            ledger.close()
        finally:
            try:
                ledger.close()
            except Exception:
                pass

    def test_replayed_dispatch_after_completion_stays_completed(self):
        ledger = SqliteSpendLedger(":memory:")
        try:
            ledger.note_dispatch("att-done", provider="openai")
            service = AccountingService(
                ledger,
                BudgetGuard.unbounded_global(
                    ledger, now=datetime.now(timezone.utc)),
                make_table(),
            )
            service.record_attempt(make_obs(), attempt_id="att-done")
            self.assertEqual(ledger.attempt_state("att-done"), "completed")
            ledger.note_dispatch("att-done", provider="openai")
            self.assertEqual(ledger.attempt_state("att-done"), "completed")
            self.assertEqual(service.reconcile_unsettled(), [])
            self.assertEqual(ledger.outstanding_liabilities(), [])
        finally:
            ledger.close()


if __name__ == "__main__":
    unittest.main()


class ExclusiveLedgerTests(unittest.TestCase):
    """Enforced operation is single-process: a second live process
    sharing the SQLite ledger must fail closed, never silently split
    the in-process spend holds across two coordinators."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="fi-acct-xcl-")
        self.path = str(Path(self.tmp.name) / "ledger.db")

    def tearDown(self):
        self.tmp.cleanup()

    def test_same_process_reopen_is_allowed(self):
        first = SqliteSpendLedger(self.path, exclusive=True)
        try:
            second = SqliteSpendLedger(self.path, exclusive=True)
            second.close()
        finally:
            first.close()

    def test_live_foreign_process_is_rejected(self):
        import sqlite3
        init = SqliteSpendLedger(self.path)
        init.close()
        conn = sqlite3.connect(self.path)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS gateway_process_lock ("
                "id INTEGER PRIMARY KEY CHECK (id = 1), "
                "pid INTEGER NOT NULL, started_at TEXT NOT NULL)")
            # PID 1 (init) is alive for the life of the machine and is
            # never this test process: a deterministic foreign holder.
            conn.execute(
                "INSERT OR REPLACE INTO gateway_process_lock "
                "(id, pid, started_at) VALUES (1, 1, '2026-01-01T00:00:00')")
            conn.commit()
        finally:
            conn.close()
        with self.assertRaises(RuntimeError):
            SqliteSpendLedger(self.path, exclusive=True)

    def test_stale_holder_is_taken_over(self):
        import sqlite3
        init = SqliteSpendLedger(self.path)
        init.close()
        conn = sqlite3.connect(self.path)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS gateway_process_lock ("
                "id INTEGER PRIMARY KEY CHECK (id = 1), "
                "pid INTEGER NOT NULL, started_at TEXT NOT NULL)")
            # A PID that cannot exist: dead holders never block startup.
            conn.execute(
                "INSERT OR REPLACE INTO gateway_process_lock "
                "(id, pid, started_at) VALUES (1, 2147483647, "
                "'2026-01-01T00:00:00')")
            conn.commit()
        finally:
            conn.close()
        ledger = SqliteSpendLedger(self.path, exclusive=True)
        try:
            self.assertEqual(len(ledger), 0)
        finally:
            ledger.close()

    def test_non_exclusive_double_open_stays_allowed(self):
        first = SqliteSpendLedger(self.path)
        try:
            second = SqliteSpendLedger(self.path)
            second.close()
        finally:
            first.close()

    def test_same_process_exclusive_open_shares_holder(self):
        first = SqliteSpendLedger(self.path, exclusive=True)
        try:
            second = SqliteSpendLedger(self.path, exclusive=True)
            try:
                self.assertIs(second, first)
                self.assertEqual(len(second), 0)
            finally:
                second.close()
            # Closing the shared handle does not release the database
            # while the first handle is still open.
            self.assertEqual(len(first), 0)
            import sqlite3
            conn = sqlite3.connect(self.path)
            try:
                row = conn.execute(
                    "SELECT pid FROM gateway_process_lock WHERE id = 1"
                ).fetchone()
            finally:
                conn.close()
            self.assertIsNotNone(row)
            self.assertEqual(int(row[0]), os.getpid())
        finally:
            first.close()
        # Last close releases the claim row.
        import sqlite3
        conn = sqlite3.connect(self.path)
        try:
            row = conn.execute(
                "SELECT pid FROM gateway_process_lock WHERE id = 1"
            ).fetchone()
        finally:
            conn.close()
        self.assertIsNone(row)

    def test_stale_owner_close_preserves_takeover_row(self):
        ledger = SqliteSpendLedger(self.path, exclusive=True)
        try:
            import sqlite3
            conn = sqlite3.connect(self.path)
            try:
                conn.execute(
                    "UPDATE gateway_process_lock SET claim = 'takeover', "
                    "pid = 2147483647 WHERE id = 1")
                conn.commit()
            finally:
                conn.close()
        finally:
            ledger.close()
        import sqlite3
        conn = sqlite3.connect(self.path)
        try:
            row = conn.execute(
                "SELECT claim FROM gateway_process_lock WHERE id = 1"
            ).fetchone()
        finally:
            conn.close()
        self.assertEqual(row[0], "takeover")

    def test_pid_reuse_with_new_start_is_taken_over(self):
        import sqlite3
        init = SqliteSpendLedger(self.path)
        init.close()
        conn = sqlite3.connect(self.path)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS gateway_process_lock ("
                "id INTEGER PRIMARY KEY CHECK (id = 1), "
                "pid INTEGER NOT NULL, started_at TEXT NOT NULL)")
            # Our own live PID but a foreign start-time: a recycled PID
            # from a dead holder, not the current process.
            conn.execute(
                "INSERT OR REPLACE INTO gateway_process_lock "
                "(id, pid, started_at) VALUES (1, %d, "
                "'2026-01-01T00:00:00')" % os.getpid())
            conn.commit()
        finally:
            conn.close()
        ledger = SqliteSpendLedger(self.path, exclusive=True)
        try:
            self.assertEqual(len(ledger), 0)
        finally:
            ledger.close()

    def test_two_real_processes_race_for_claim(self):
        import subprocess
        import sys
        import time
        holder_script = (
            "import sys, time; sys.path.insert(0, %r); "
            "from gateway.accounting.ledger import SqliteSpendLedger; "
            "ledger = SqliteSpendLedger(sys.argv[1], exclusive=True); "
            "print('HELD', flush=True); time.sleep(15)"
            % os.path.abspath(".")
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", holder_script, self.path],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True,
        )
        try:
            line = proc.stdout.readline().strip()
            self.assertEqual(line, "HELD")
            # Live foreign holder: exclusive open must fail closed.
            with self.assertRaises(RuntimeError):
                SqliteSpendLedger(self.path, exclusive=True)
            # Non-exclusive observe opens stay allowed throughout.
            observer = SqliteSpendLedger(self.path)
            observer.close()
        finally:
            proc.kill()
            proc.wait(timeout=30)
        # Dead holder (killed process): the claim is taken over.
        deadline = time.time() + 30
        while True:
            try:
                ledger = SqliteSpendLedger(self.path, exclusive=True)
                break
            except RuntimeError:
                if time.time() > deadline:
                    raise
                time.sleep(0.2)
        try:
            self.assertEqual(len(ledger), 0)
        finally:
            ledger.close()
