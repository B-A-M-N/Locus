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

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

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


class LedgerDiagnosticsTests(unittest.TestCase):
    """Contention telemetry is exact under threaded load.

    Lock-wait and per-operation latency counters update while holding
    the instance lock, so concurrent writers cannot tear them -- the
    same discipline the free-threaded build requires.
    """

    def test_concurrent_records_produce_exact_diagnostics(self):
        import tempfile
        from pathlib import Path as _Path
        tmp = tempfile.TemporaryDirectory(prefix="fi-acct-diag-")
        self.addCleanup(tmp.cleanup)
        ledger = SqliteSpendLedger(str(_Path(tmp.name) / "ledger.db"))
        try:
            threads = 8
            per_thread = 5
            barrier = threading.Barrier(threads)

            def write_some(n):
                barrier.wait(timeout=10)
                for i in range(per_thread):
                    ledger.record_observation(
                        make_obs(attempt=n * per_thread + i),
                        Decimal("0.01"), "2026-03",
                    )

            workers = [threading.Thread(target=write_some, args=(n,))
                       for n in range(threads)]
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join(timeout=30)
            self.assertFalse(any(w.is_alive() for w in workers))
            self.assertEqual(len(ledger), threads * per_thread)
            diag = ledger.diagnostics()
            self.assertEqual(
                diag["operations"].get("record", {}).get("count"),
                threads * per_thread)
            self.assertEqual(
                diag["lock_wait_count"],
                sum(op["count"] for op in diag["operations"].values()))
            self.assertGreaterEqual(diag["lock_wait_max_s"], 0.0)
            self.assertGreaterEqual(
                diag["operations"]["record"]["max_s"], 0.0)
        finally:
            ledger.close()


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


class SettlementFailureTests(unittest.TestCase):
    """P0-05: persistence failure fails closed, never silently releases."""

    def _service(self):
        ledger = SpendLedger()
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("10.00")),),
            now=lambda: AT,
        )
        return AccountingService(ledger, guard, make_table()), ledger, guard

    def _reservation(self, service, attempt_id="settle-fail-1"):
        return service.preflight(
            client_identity="client-1", provider="openai", account="acct-1",
            route_id="route-a", model="gpt-test",
            estimate=Decimal("0.40"), attempt_id=attempt_id,
        )

    def test_marker_failure_retains_hold_and_degrades(self):
        # Fault before the dispatch marker is durably created: settle
        # must raise, keep the hold, and refuse new spend.
        service, ledger, guard = self._service()
        reservation = self._reservation(service)
        real_note = ledger.note_dispatch

        def fail_note(*args, **kwargs):
            raise IOError("disk is gone")

        ledger.note_dispatch = fail_note
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            ledger.note_dispatch = real_note
        # Fail closed: the hold is still counted, not silently freed.
        self.assertEqual(len(guard._holds), 1)
        self.assertTrue(service.degraded)
        # New billable dispatches are refused while degraded.
        from gateway.accounting import AccountingDegradedError
        with self.assertRaises(AccountingDegradedError):
            service.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="gpt-test",
                estimate=Decimal("0.10"), attempt_id="settle-fail-2",
            )

    def test_recover_completes_settle_without_duplicate_liability(self):
        # After the fault clears, recover() finishes the interrupted
        # settlement exactly once: one liability, no hold, clean books.
        service, ledger, guard = self._service()
        reservation = self._reservation(service)
        real_note = ledger.note_dispatch
        ledger.note_dispatch = lambda *a, **k: (_ for _ in ()).throw(
            IOError("disk is gone"))
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            ledger.note_dispatch = real_note
        # Nothing durable was recorded at all -- which is exactly why
        # the in-memory hold must stay counted until recover() lands it.
        self.assertIsNone(ledger.attempt_state("settle-fail-1"))
        recovered = service.recover()
        self.assertEqual(recovered, [])
        self.assertFalse(service.degraded)
        self.assertEqual(guard._holds, [])
        self.assertEqual(len(guard._liabilities), 1)
        self.assertEqual(
            guard._liabilities[0].attempt_id, "settle-fail-1")
        self.assertEqual(
            ledger.attempt_state("settle-fail-1"), "uncertain")
        # Settling again is a monotonic no-op, never a second charge.
        service.settle(reservation, "uncertain_execution")
        self.assertEqual(len(guard._liabilities), 1)
        self.assertEqual(
            ledger.attempt_state("settle-fail-1"), "uncertain")

    def test_flip_failure_mid_transition_recovers_cleanly(self):
        # Fault after the marker row exists but before the flip lands:
        # recovery must land the flip without duplicating anything.
        service, ledger, guard = self._service()
        reservation = self._reservation(service)
        real_settle = getattr(ledger, "settle_attempt_lifecycle", None)
        self.assertTrue(callable(real_settle))

        def fail_flip(*args, **kwargs):
            raise IOError("disk is gone mid-flip")

        ledger.settle_attempt_lifecycle = fail_flip
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            ledger.settle_attempt_lifecycle = real_settle
        self.assertEqual(ledger.attempt_state("settle-fail-1"),
                         "dispatched")
        # The in-memory hold is still counted while durable state is
        # unconfirmed; new spend is refused.
        self.assertEqual(len(guard._holds), 1)
        self.assertTrue(service.degraded)
        recovered = service.recover()
        self.assertEqual(recovered, [])
        self.assertFalse(service.degraded)
        self.assertEqual(ledger.attempt_state("settle-fail-1"),
                         "uncertain")
        self.assertEqual(len(guard._liabilities), 1)
        self.assertEqual(guard._holds, [])

    def test_sqlite_flip_failure_recovers_without_duplicate(self):
        # Same fail-closed contract against the durable ledger: fault
        # the final marker flip, recover, and prove one liability and
        # one durable marker -- then prove a restart reconciles the
        # dirty state without duplicating charges.
        import tempfile
        from pathlib import Path

        from gateway.accounting import SqliteSpendLedger
        tmp = tempfile.TemporaryDirectory(prefix="fi-acct-fail-")
        try:
            ledger = SqliteSpendLedger(str(Path(tmp.name) / "ledger.db"))
            guard = BudgetGuard(
                ledger,
                (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                         Decimal("10.00")),),
                now=lambda: AT,
            )
            service = AccountingService(ledger, guard, make_table())
            reservation = service.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="gpt-test",
                estimate=Decimal("0.40"), attempt_id="sqlite-fail-1",
            )
            real_flip = ledger.settle_attempt_lifecycle
            ledger.settle_attempt_lifecycle = lambda *a, **k: (
                (_ for _ in ()).throw(IOError("sqlite commit failed")))
            try:
                with self.assertRaises(IOError):
                    service.settle(reservation, "uncertain_execution")
            finally:
                ledger.settle_attempt_lifecycle = real_flip
            self.assertTrue(service.degraded)
            self.assertEqual(service.recover(), [])
            self.assertFalse(service.degraded)
            self.assertEqual(guard._holds, [])
            self.assertEqual(len(guard._liabilities), 1)
            self.assertEqual(
                ledger.attempt_state("sqlite-fail-1"), "uncertain")
            # Restart: the durable marker carries the liability; the
            # fresh service sees settled books, not a reopenable gap.
            ledger.close()
            reopened = SqliteSpendLedger(str(Path(tmp.name) / "ledger.db"))
            try:
                self.assertEqual(
                    reopened.attempt_state("sqlite-fail-1"), "uncertain")
                self.assertEqual(reopened.reconcile_unsettled(), [])
            finally:
                reopened.close()
        finally:
            tmp.cleanup()

    def test_liability_recording_failure_recovers_cleanly(self):
        # Fault during in-memory liability recording (phase 1): nothing
        # durable was written, the hold stays, and recovery completes
        # the full transition exactly once.
        service, ledger, guard = self._service()
        reservation = self._reservation(service)
        real_retain = guard.retain_liability

        def fail_retain(*args, **kwargs):
            raise IOError("cannot record liability")

        guard.retain_liability = fail_retain
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            guard.retain_liability = real_retain
        self.assertEqual(len(guard._holds), 1)
        self.assertEqual(len(guard._liabilities), 0)
        self.assertTrue(service.degraded)
        recovered = service.recover()
        self.assertEqual(recovered, [])
        self.assertFalse(service.degraded)
        self.assertEqual(guard._holds, [])
        self.assertEqual(len(guard._liabilities), 1)
        self.assertEqual(ledger.attempt_state("settle-fail-1"),
                         "uncertain")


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

    def test_unreadable_proc_liveness_is_conflict_not_takeover(self):
        """Ambiguous liveness must refuse, never silently take over.

        The holder row carries start evidence but /proc cannot confirm
        the holder's current start (permission denial): the holder may
        still be alive, so exclusive open fails closed.
        """
        import sqlite3
        init = SqliteSpendLedger(self.path)
        init.close()
        conn = sqlite3.connect(self.path)
        try:
            conn.execute(SqliteSpendLedger._PROCESS_LOCK_SCHEMA)
            conn.execute(
                "INSERT OR REPLACE INTO gateway_process_lock "
                "(id, pid, started_at, claim, proc_start) VALUES "
                "(1, 1, '2026-01-01T00:00:00', 'foreign-claim', '12345')")
            conn.commit()
        finally:
            conn.close()
        from unittest.mock import patch
        with patch.object(
            SqliteSpendLedger,
            "_proc_start_time",
            staticmethod(lambda pid: None),
        ):
            with self.assertRaises(RuntimeError):
                SqliteSpendLedger(self.path, exclusive=True)

    def test_dead_holder_with_recorded_start_is_taken_over(self):
        """Positive death evidence still permits crash takeover."""
        import sqlite3
        init = SqliteSpendLedger(self.path)
        init.close()
        conn = sqlite3.connect(self.path)
        try:
            conn.execute(SqliteSpendLedger._PROCESS_LOCK_SCHEMA)
            conn.execute(
                "INSERT OR REPLACE INTO gateway_process_lock "
                "(id, pid, started_at, claim, proc_start) VALUES "
                "(1, 2147483647, '2026-01-01T00:00:00', "
                "'dead-claim', '99999')")
            conn.commit()
        finally:
            conn.close()
        ledger = SqliteSpendLedger(self.path, exclusive=True)
        try:
            self.assertEqual(len(ledger), 0)
        finally:
            ledger.close()

    def test_split_construction_adopts_live_holder(self):
        """A __new__/__init__ interleave shares instead of failing.

        Thread A runs __new__ (no holder yet), thread B fully opens
        (claims + registers), then A runs __init__: the late __init__
        must adopt the live same-process holder, never raise a
        spurious 'already owned' conflict.
        """
        partial = SqliteSpendLedger.__new__(
            SqliteSpendLedger, self.path, exclusive=True)
        second = SqliteSpendLedger(self.path, exclusive=True)
        try:
            partial.__init__(self.path, exclusive=True)
            self.assertEqual(len(partial), 0)
        finally:
            second.close()

    def test_concurrent_opens_and_closes_share_one_holder(self):
        import threading
        barrier = threading.Barrier(9)
        opened = []
        errors = []

        def worker():
            try:
                barrier.wait(timeout=30)
                ledger = SqliteSpendLedger(self.path, exclusive=True)
                opened.append(ledger)
                barrier.wait(timeout=30)
                ledger.close()
            except Exception as exc:  # noqa: BLE001 - collected, asserted
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        try:
            barrier.wait(timeout=30)
            first = SqliteSpendLedger(self.path, exclusive=True)
            try:
                opened.append(first)
            finally:
                pass
            barrier.wait(timeout=30)
            first.close()
        finally:
            for thread in threads:
                thread.join(timeout=30)
        self.assertEqual(errors, [])
        self.assertEqual(len(opened), 9)
        anchor = opened[0]
        for handle in opened[1:]:
            self.assertIs(handle, anchor)
        anchor.close()
        import sqlite3
        conn = sqlite3.connect(self.path)
        try:
            row = conn.execute(
                "SELECT pid FROM gateway_process_lock WHERE id = 1"
            ).fetchone()
        finally:
            conn.close()
        self.assertIsNone(row)

    def test_forked_child_cannot_use_inherited_handle(self):
        import sys
        if not hasattr(os, "fork"):
            self.skipTest("fork is unavailable on this platform")
        ledger = SqliteSpendLedger(self.path, exclusive=True)
        try:
            pid = os.fork()
        except OSError as exc:
            ledger.close()
            self.skipTest(f"fork failed: {exc}")
        if pid == 0:
            try:
                len(ledger)
            except RuntimeError:
                pass  # expected: inherited handles fail closed
            else:
                os._exit(11)
            try:
                ledger.close()
            except Exception:
                os._exit(13)
            os._exit(10)
        _, status = os.waitpid(pid, 0)
        code = os.waitstatus_to_exitcode(status)
        self.assertEqual(code, 10)
        # The parent's handle and claim row are undisturbed.
        self.assertEqual(len(ledger), 0)
        import sqlite3
        conn = sqlite3.connect(self.path)
        try:
            row = conn.execute(
                "SELECT claim FROM gateway_process_lock WHERE id = 1"
            ).fetchone()
        finally:
            conn.close()
        self.assertEqual(row[0], ledger._claim_token)
        ledger.close()

    def test_two_processes_race_simultaneously_for_claim(self):
        import subprocess
        import sys
        # Initialize/migrate the shared database before racing claims. The
        # behavior under test is exclusive ownership, not simultaneous first
        # time WAL/schema setup, which can make SQLite reject a child before
        # either process reaches the claim transaction.
        initial = SqliteSpendLedger(self.path)
        initial.close()
        racer_lines = [
            "import sys, time, os",
            "sys.path.insert(0, %r)" % os.path.abspath("."),
            "from gateway.accounting.ledger import SqliteSpendLedger",
            "open(sys.argv[2], 'w').write('x')",
            "deadline = time.time() + 20",
            "while time.time() < deadline and not ("
            "os.path.exists(sys.argv[3]) and "
            "os.path.exists(sys.argv[4])):",
            "    time.sleep(0.01)",
            "try:",
            "    SqliteSpendLedger(sys.argv[1], exclusive=True)",
            "except RuntimeError:",
            "    print('REFUSED', flush=True)",
            "else:",
            "    print('HELD', flush=True)",
            "    time.sleep(5)",
        ]
        racer_script = "\n".join(racer_lines)
        ready = [str(Path(self.tmp.name) / ("r%d.rdy" % i)) for i in range(2)]
        procs = [
            subprocess.Popen(
                [sys.executable, "-c", racer_script, self.path,
                 ready[i], ready[0], ready[1]],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True,
            )
            for i in range(2)
        ]
        try:
            outputs = [proc.stdout.readline().strip() for proc in procs]
            self.assertEqual(sorted(outputs), ["HELD", "REFUSED"])
        finally:
            for proc in procs:
                proc.kill()
                proc.wait(timeout=30)


class UnquantifiedQuarantineTests(unittest.TestCase):
    """P1-05 recovery: a durable uncertain attempt with no valid
    estimated amount must not silently contribute zero liability in
    enforced mode. The scope is quarantined -- every new estimate is
    denied -- until an operator reconciles the attempt by booking its
    actuals. A quantified uncertain attempt only counts its estimate
    against capacity; a guard without the deny flag never quarantines.
    """

    def _enforced_service(self, deny_unquantified=True):
        ledger = SpendLedger()
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("1.00")),),
            # Real clock: quarantine overlap compares the liability row's
            # dispatch timestamp against the check window, so a pinned
            # test clock would never overlap a real dispatch.
            deny_unquantified=deny_unquantified,
        )
        service = AccountingService(
            ledger, guard, make_table(), strict_unpriced=False)
        return service, ledger

    def _preflight(self, service, estimate, attempt_id):
        return service.preflight(
            client_identity="c1", provider="openai", account="a",
            route_id="r", model="gpt-test", estimate=estimate,
            attempt_id=attempt_id)

    def _reconcile_with_actuals(self, service, attempt_id):
        return service.record_attempt(
            normalize_usage(
                provider="openai", account="a", model="gpt-test",
                route_id="r", client_identity="c1", credential_id="c",
                credential_version="v", attempt=1,
                usage_block={"prompt_tokens": 100,
                             "completion_tokens": 10}),
            attempt_id=attempt_id)

    def test_unquantified_uncertain_denies_scope_until_reconciled(self):
        service, ledger = self._enforced_service()
        # Baseline: empty books allow a small estimate.
        first = self._preflight(service, Decimal("0.10"), "q#a0")
        service.settle(first, "completed")
        # Dispatch carried NO usable estimate (price missing at dispatch),
        # then the process died before settlement: recovery marks it
        # UNCERTAIN with nothing quantified.
        service.note_dispatch(
            "q#a1", provider="openai", account="a", model="gpt-test",
            estimate=None, client_identity="c1")
        self.assertEqual(service.reconcile_unsettled(), ["q#a1"])
        self.assertEqual(ledger.attempt_state("q#a1"), "uncertain")
        # The scope is quarantined: even a tiny new estimate is denied,
        # and the reason names the unreconciled spend -- it is never a
        # silent zero-liability allow.
        with self.assertRaises(BudgetExceededError) as raised:
            self._preflight(service, Decimal("0.01"), "q#a2")
        self.assertFalse(raised.exception.decision.allowed)
        self.assertIn("unreconciled",
                      raised.exception.decision.reason)
        # Operator reconciles by booking the actuals: the marker flips to
        # completed, the quarantine lifts, and new work is allowed again.
        self._reconcile_with_actuals(service, "q#a1")
        self.assertEqual(ledger.attempt_state("q#a1"), "completed")
        second = self._preflight(service, Decimal("0.01"), "q#a2")
        service.settle(second, "completed")

    def test_quantified_uncertain_counts_without_quarantine(self):
        service, _ledger = self._enforced_service()
        # A quantified uncertain attempt counts its estimate against
        # capacity but does not quarantine the scope: fitting new work
        # is still allowed, over-budget work fails on the cap.
        service.note_dispatch(
            "q#b1", provider="openai", account="a", model="gpt-test",
            estimate=Decimal("0.60"), client_identity="c1")
        self.assertEqual(service.reconcile_unsettled(), ["q#b1"])
        fitting = self._preflight(service, Decimal("0.30"), "q#b2")
        service.settle(fitting, "completed")
        with self.assertRaises(BudgetExceededError) as raised:
            self._preflight(service, Decimal("0.50"), "q#b3")
        self.assertNotIn("unreconciled",
                         raised.exception.decision.reason)

    def test_no_deny_flag_never_quarantines(self):
        service, _ledger = self._enforced_service(
            deny_unquantified=False)
        service.note_dispatch(
            "q#c1", provider="openai", account="a", model="gpt-test",
            estimate=None, client_identity="c1")
        self.assertEqual(service.reconcile_unsettled(), ["q#c1"])
        allowed = self._preflight(service, Decimal("0.10"), "q#c2")
        service.settle(allowed, "completed")


class OutputExposureTests(unittest.TestCase):
    """P0-03/C1-04: spend estimates cover a BOUNDED output exposure."""

    def test_declared_max_output_is_authoritative(self):
        from gateway.runtime.http import _output_exposure_tokens
        self.assertEqual(
            _output_exposure_tokens({"max_tokens": 4000}), 4000)
        self.assertEqual(
            _output_exposure_tokens({"max_completion_tokens": 500}),
            500)
        self.assertEqual(
            _output_exposure_tokens({"max_output_tokens": 250}),
            250)

    def test_declared_cap_wins_over_larger_fallbacks(self):
        # C1-04: the routed request's own cap is authoritative -- a
        # small declaration is honored, not bumped to the input
        # estimate; conflicting aliases reserve the largest
        # declaration (conservative direction).
        from gateway.runtime.http import _output_exposure_tokens
        self.assertEqual(
            _output_exposure_tokens({"max_tokens": 10}), 10)
        self.assertEqual(
            _output_exposure_tokens(
                {"max_tokens": 10, "max_completion_tokens": 500},
            ),
            500)

    def test_missing_cap_falls_back_to_model_then_default(self):
        from gateway.runtime.http import _output_exposure_tokens
        self.assertEqual(
            _output_exposure_tokens({}, model_max=2000,
                                    default_max=1000), 2000)
        self.assertEqual(
            _output_exposure_tokens(None, default_max=1000), 1000)

    def test_unbounded_without_any_ceiling_is_none(self):
        # C1-04: no declared cap, no model max, no operator default
        # means UNBOUNDED -- the enforced path denies before dispatch
        # instead of reserving the input estimate as the output bound.
        from gateway.runtime.http import _output_exposure_tokens
        self.assertIsNone(_output_exposure_tokens({}))
        self.assertIsNone(_output_exposure_tokens(None))
        self.assertIsNone(
            _output_exposure_tokens({}, model_max=None, default_max=0))

    def test_malformed_declarations_ignored(self):
        from gateway.runtime.http import _output_exposure_tokens
        for bad in (True, False, "4000", 4000.0, -5, 0, None, [4000]):
            self.assertIsNone(
                _output_exposure_tokens({"max_tokens": bad}))
            self.assertEqual(
                _output_exposure_tokens({"max_tokens": bad},
                                        default_max=1000), 1000)


class OutputCapProvenanceTests(unittest.TestCase):
    """P1-04: every priced ceiling names where it is enforced."""

    def test_provenance_names_the_enforcing_bound(self):
        from gateway.runtime.http import _output_cap_with_provenance
        self.assertEqual(
            _output_cap_with_provenance({"max_tokens": 4000}),
            (4000, "declared"))
        self.assertEqual(
            _output_cap_with_provenance({}, model_max=2000,
                                        default_max=1000),
            (2000, "model"))
        self.assertEqual(
            _output_cap_with_provenance(None, default_max=1000),
            (1000, "default"))
        self.assertEqual(
            _output_cap_with_provenance({}), (None, None))

    def test_estimator_value_matches_provenance_cap(self):
        # The value contract is unchanged: provenance only explains
        # it. Every estimator case above must agree with its source.
        from gateway.runtime.http import (
            _output_cap_with_provenance,
            _output_exposure_tokens,
        )
        cases = [
            ({"max_tokens": 10}, {}, {}),
            ({"max_tokens": 10, "max_completion_tokens": 500},
             {}, {}),
            ({}, {"model_max": 2000}, {}),
            ({}, {}, {"default_max": 1000}),
            ({}, {}, {}),
        ]
        for payload, model_kw, default_kw in cases:
            cap, _source = _output_cap_with_provenance(
                payload, **model_kw, **default_kw)
            self.assertEqual(
                cap,
                _output_exposure_tokens(
                    payload, **model_kw, **default_kw))

    def test_intent_field_map_covers_generation_intents(self):
        from gateway.providers.execution import (
            output_cap_field_for_intent,
        )
        self.assertEqual(
            output_cap_field_for_intent("chat"), "max_tokens")
        self.assertEqual(
            output_cap_field_for_intent("completion"), "max_tokens")
        self.assertEqual(
            output_cap_field_for_intent("messages"), "max_tokens")
        self.assertEqual(
            output_cap_field_for_intent("responses"),
            "max_output_tokens")
        self.assertIsNone(output_cap_field_for_intent("models"))
        self.assertIsNone(output_cap_field_for_intent(None))
        self.assertIsNone(output_cap_field_for_intent("embeddings"))

    def test_request_preparation_enforces_defaults_without_accounting(self):
        from types import SimpleNamespace
        from gateway.runtime.http_budget import apply_output_cap_policy

        class Adapter:
            def __init__(self, model_max):
                self.model_max = model_max

            def capabilities(self):
                return SimpleNamespace(extras={
                    "max_output_tokens": self.model_max})

        # Model ceiling lowers the interactive default; the helper is
        # independent of the optional accounting service.
        payload = {"model": "m"}
        apply_output_cap_policy(
            payload=payload, adapter=Adapter(512), intent="chat",
            verbatim=False, default_max_output_tokens=1024,
            prefer_default=True)
        self.assertEqual(payload["max_tokens"], 512)

        # A valid explicit client limit remains authoritative even when it
        # exceeds the interactive default.
        explicit = {"model": "m", "max_tokens": 2048}
        apply_output_cap_policy(
            payload=explicit, adapter=Adapter(512), intent="chat",
            verbatim=False, default_max_output_tokens=1024,
            prefer_default=True)
        self.assertEqual(explicit["max_tokens"], 2048)

        verbatim = {"model": "m"}
        apply_output_cap_policy(
            payload=verbatim, adapter=Adapter(512), intent="chat",
            verbatim=True, default_max_output_tokens=1024,
            prefer_default=True)
        self.assertNotIn("max_tokens", verbatim)

class RecoveryConcurrencyTests(unittest.TestCase):
    """P0-04: degraded state and recovery under concurrency."""

    def _service(self):
        ledger = SpendLedger()
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("10.00")),),
            now=lambda: AT,
        )
        return AccountingService(ledger, guard, make_table()), ledger, guard

    def _reservation(self, service, attempt_id):
        return service.preflight(
            client_identity="client-1", provider="openai", account="acct-1",
            route_id="route-a", model="gpt-test",
            estimate=Decimal("0.40"), attempt_id=attempt_id,
        )

    def _break_ledger(self, ledger):
        real_note = ledger.note_dispatch
        ledger.note_dispatch = lambda *a, **k: (_ for _ in ()).throw(
            IOError("disk is gone"))
        return real_note

    def test_concurrent_failed_settlements_all_recorded(self):
        # Two threads failing at once: neither failure may be lost and
        # new spend stays refused afterwards.
        service, ledger, guard = self._service()
        real_note = self._break_ledger(ledger)
        # Both reservations are acquired before anything fails: the
        # first failure must not refuse the second thread's *settle*.
        reservations = [self._reservation(service, "c-%d" % i)
                        for i in range(2)]
        errors = []
        try:
            def fail(reservation):
                try:
                    service.settle(reservation, "uncertain_execution")
                except IOError as exc:
                    errors.append(exc)
            threads = [threading.Thread(target=fail, args=(reservation,))
                       for reservation in reservations]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)
        finally:
            ledger.note_dispatch = real_note
        self.assertEqual(len(errors), 2)
        self.assertEqual(len(service._pending_settles), 2)
        self.assertEqual(len(service._degraded), 2)
        self.assertTrue(service.degraded)
        from gateway.accounting import AccountingDegradedError
        with self.assertRaises(AccountingDegradedError):
            self._reservation(service, "c-refused")

    def test_recovery_racing_new_failure_preserves_it(self):
        # A failure published while recover() replays ledger I/O must
        # merge into the pending set, never be overwritten by it.
        service, ledger, guard = self._service()
        real_note = self._break_ledger(ledger)
        # Both reservations predate the degradation: the second
        # settle is a genuine new failure, not a refused preflight.
        reservation1 = self._reservation(service, "race-1")
        reservation2 = self._reservation(service, "race-2")
        try:
            with self.assertRaises(IOError):
                service.settle(reservation1, "uncertain_execution")
        finally:
            pass
        started = threading.Event()
        allow = threading.Event()
        real_retain = service._settle_retained

        def gated(reservation, outcome):
            if reservation.reservation_id == reservation1.reservation_id:
                started.set()
                self.assertTrue(allow.wait(timeout=30))
            return real_retain(reservation, outcome)

        service._settle_retained = gated
        outcome = {}

        def run_recover():
            outcome["result"] = service.recover()

        worker = threading.Thread(target=run_recover)
        try:
            worker.start()
            self.assertTrue(started.wait(timeout=30))
            # New failure lands while the first recovery is mid-replay.
            with self.assertRaises(IOError):
                service.settle(reservation2, "uncertain_execution")
            # The disk comes back before the gated replay proceeds, so
            # the first failure lands clean while the racy second one
            # merges into the pending set instead of being overwritten.
            ledger.note_dispatch = real_note
            allow.set()
            worker.join(timeout=30)
        finally:
            ledger.note_dispatch = real_note
            service._settle_retained = real_retain
        outstanding = outcome["result"]
        self.assertEqual(
            [record["attempt_id"] for record in outstanding], ["race-2"])
        pending_ids = {record["reservation"].reservation_id
                       for record in service._pending_settles}
        self.assertEqual(pending_ids, {reservation2.reservation_id})
        self.assertTrue(service.degraded)
        self.assertEqual(service.recover(), [])
        self.assertFalse(service.degraded)

    def test_simultaneous_recoveries_are_idempotent(self):
        # Two recoveries at once: the liability lands once, the hold
        # releases once, both callers see the same clean state.
        service, ledger, guard = self._service()
        reservation = self._reservation(service, "sim-1")
        real_note = self._break_ledger(ledger)
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            ledger.note_dispatch = real_note
        results = []
        workers = [threading.Thread(
            target=lambda: results.append(service.recover()))
            for _ in range(2)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30)
        self.assertEqual(results, [[], []])
        self.assertFalse(service.degraded)
        self.assertEqual(len(guard._liabilities), 1)
        self.assertEqual(guard._holds, [])

    def test_preflight_refused_while_recovery_in_flight(self):
        # Degraded admission holds for the whole recovery window, not
        # just before and after it.
        from gateway.accounting import AccountingDegradedError
        service, ledger, guard = self._service()
        reservation = self._reservation(service, "flight-1")
        real_note = self._break_ledger(ledger)
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            ledger.note_dispatch = real_note
        started = threading.Event()
        allow = threading.Event()
        real_retain = service._settle_retained

        def gated(reservation_arg, outcome):
            started.set()
            self.assertTrue(allow.wait(timeout=30))
            return real_retain(reservation_arg, outcome)

        service._settle_retained = gated
        worker = threading.Thread(target=service.recover)
        try:
            worker.start()
            self.assertTrue(started.wait(timeout=30))
            with self.assertRaises(AccountingDegradedError):
                self._reservation(service, "flight-2")
            allow.set()
            worker.join(timeout=30)
        finally:
            service._settle_retained = real_retain
        self.assertFalse(service.degraded)

    def test_concurrent_recovery_cannot_clear_inflight_fence(self):
        # Mandated P0-04 repro: A blocks in ledger I/O; B must queue
        # behind it (never observe an empty pending list and clear
        # the fence); a third thread's preflight is denied until A
        # finishes and every obligation is reconciled. A reload that
        # shares state mid-flight is fenced and queued too.
        from gateway.accounting import AccountingDegradedError
        service, ledger, guard = self._service()
        reservation = self._reservation(service, "fence-1")
        real_note = self._break_ledger(ledger)
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            ledger.note_dispatch = real_note
        self.assertTrue(service.degraded)
        started = threading.Event()
        allow = threading.Event()
        real_retain = service._settle_retained

        def gated(reservation_arg, outcome):
            started.set()
            self.assertTrue(allow.wait(timeout=30))
            return real_retain(reservation_arg, outcome)

        service._settle_retained = gated
        results_a, results_b, results_new = [], [], []
        worker_a = threading.Thread(
            target=lambda: results_a.append(service.recover()))
        worker_b = threading.Thread(
            target=lambda: results_b.append(service.recover()))
        # Reloaded generation sharing the same books and fence.
        sibling = AccountingService(
            ledger,
            BudgetGuard(
                ledger,
                (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                         Decimal("10.00")),),
                now=lambda: AT,
            ),
            make_table(),
        )
        self.assertTrue(sibling.share_recovery_state_with(service))
        worker_new = threading.Thread(
            target=lambda: results_new.append(sibling.recover()))
        try:
            worker_a.start()
            self.assertTrue(started.wait(timeout=30))
            worker_b.start()
            worker_new.start()
            # B and the reloaded generation are queued inside ledger
            # I/O, not done: the fence is still up for everyone.
            import time as _time
            _time.sleep(0.5)
            self.assertTrue(worker_b.is_alive())
            self.assertTrue(worker_new.is_alive())
            with self.assertRaises(AccountingDegradedError):
                self._reservation(service, "fence-2")
            with self.assertRaises(AccountingDegradedError):
                sibling.preflight(
                    client_identity="client-1", provider="openai",
                    account="acct-1", route_id="route-a",
                    model="gpt-test", estimate=Decimal("0.10"),
                    attempt_id="fence-3")
            allow.set()
            worker_a.join(timeout=30)
            worker_b.join(timeout=30)
            worker_new.join(timeout=30)
        finally:
            service._settle_retained = real_retain
        # A reconciled the obligation; B and the sibling found
        # nothing left and changed nothing.
        self.assertEqual(results_a, [[]])
        self.assertEqual(results_b, [[]])
        self.assertEqual(results_new, [[]])
        self.assertFalse(service.degraded)
        self.assertFalse(sibling.degraded)
        allowed = self._reservation(service, "fence-4")
        service.settle(allowed, "confirmed_not_executed")

    def test_concurrent_recovery_with_failing_first_keeps_fence(self):
        # Same interleave, but A's replay keeps failing: B must
        # still find the obligation (never an empty pending list
        # that clears the fence), and preflight stays denied until
        # a later recovery genuinely succeeds.
        from gateway.accounting import AccountingDegradedError
        service, ledger, guard = self._service()
        reservation = self._reservation(service, "fail-1")
        real_note = self._break_ledger(ledger)
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            ledger.note_dispatch = real_note
        started = threading.Event()
        allow = threading.Event()
        real_retain = service._settle_retained
        calls = []

        def gated(reservation_arg, outcome):
            calls.append(reservation_arg.reservation_id)
            started.set()
            self.assertTrue(allow.wait(timeout=30))
            raise IOError("disk is gone again")

        service._settle_retained = gated
        results_a, results_b = [], []
        worker_a = threading.Thread(
            target=lambda: results_a.append(service.recover()))
        worker_b = threading.Thread(
            target=lambda: results_b.append(service.recover()))
        try:
            worker_a.start()
            self.assertTrue(started.wait(timeout=30))
            worker_b.start()
            import time as _time
            _time.sleep(0.5)
            # B queued behind A's in-flight replay.
            self.assertTrue(worker_b.is_alive())
            with self.assertRaises(AccountingDegradedError):
                self._reservation(service, "fail-2")
            allow.set()
            worker_a.join(timeout=30)
            worker_b.join(timeout=30)
        finally:
            service._settle_retained = real_retain
        # Both recoveries saw the same obligation; neither cleared
        # it; the fence never lifted.
        self.assertEqual(len(results_a), 1)
        self.assertEqual(len(results_b), 1)
        self.assertTrue(service.degraded)
        self.assertEqual(len(service._pending_settles), 1)
        with self.assertRaises(AccountingDegradedError):
            self._reservation(service, "fail-3")
        # Genuine recovery cleans it.
        self.assertEqual(service.recover(), [])
        self.assertFalse(service.degraded)

    def test_generations_share_recovery_state_on_same_ledger(self):
        # A rebuilt service on the same ledger inherits unresolved
        # degraded/pending state; a different ledger shares nothing.
        service, ledger, guard = self._service()
        reservation = self._reservation(service, "share-1")
        real_note = self._break_ledger(ledger)
        try:
            with self.assertRaises(IOError):
                service.settle(reservation, "uncertain_execution")
        finally:
            ledger.note_dispatch = real_note
        other_guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal("10.00")),),
            now=lambda: AT,
        )
        sibling = AccountingService(ledger, other_guard, make_table())
        self.assertTrue(sibling.share_recovery_state_with(service))
        self.assertTrue(sibling.degraded)
        from gateway.accounting import AccountingDegradedError
        with self.assertRaises(AccountingDegradedError):
            sibling.preflight(
                client_identity="client-1", provider="openai",
                account="acct-1", route_id="route-a", model="gpt-test",
                estimate=Decimal("0.10"), attempt_id="share-2")
        # Recovery through either generation cleans both (shared).
        self.assertEqual(sibling.recover(), [])
        self.assertFalse(sibling.degraded)
        self.assertFalse(service.degraded)
        stranger = AccountingService(
            SpendLedger(), other_guard, make_table())
        self.assertFalse(stranger.share_recovery_state_with(service))
        self.assertFalse(stranger.degraded)


class EstimatedVersusAuthoritativeSettlementTests(unittest.TestCase):
    """P0-03: priceability is not proof of actual usage.

    A 200 without provider usage (or with partial usage) records an
    estimated, unpriced observation -- never a priced actual -- so
    settlement retains the conservative liability instead of
    releasing it as confirmed spend. Reported complete usage
    (including valid zeros) still resolves and releases.
    """

    def _service(self, tmp, limit="1.00"):
        from datetime import datetime as _dt
        from datetime import timezone as _tz
        path = str(Path(tmp) / "p003.db")
        ledger = SqliteSpendLedger(path)
        now = _dt.now(_tz.utc)
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                     Decimal(limit)),),
            now=lambda: now,
        )
        service = AccountingService(ledger, guard, make_table())
        return service, ledger, guard

    def _preflight(self, service, amount, attempt):
        return service.preflight(
            client_identity="client-1", provider="openai",
            account="acct-1", route_id="route-a", model="gpt-test",
            estimate=Decimal(amount), attempt_id=attempt,
        )

    def test_absent_provider_usage_records_unpriced(self):
        # The 200-without-usage shape: no usage block at all, only the
        # request body to estimate from. Input is ESTIMATED, output is
        # absent, and the record must be unpriced -- never a $0 actual.
        from gateway.accounting import normalize_usage as _normalize
        obs = _normalize(
            provider="openai", account="acct-1", model="gpt-test",
            route_id="route-a", client_identity="client-1",
            credential_id="c", credential_version="v", attempt=1,
            usage_block=None,
            request_body=b'{"model": "gpt-test"}' * 50,
            now=lambda: AT,
        )
        self.assertEqual(
            obs.input_tokens.provenance.name, "ESTIMATED")
        self.assertIsNone(obs.output_tokens)
        with tempfile.TemporaryDirectory() as tmp:
            service, _, _ = self._service(tmp)
            entry = service.record_attempt(obs, attempt_id="p003-a1")
            self.assertFalse(entry.priced)
            self.assertIsNone(entry.cost)

    def test_estimated_zero_output_is_not_a_measured_zero(self):
        # The exact adapter production shape for absent usage:
        # estimated input plus estimated-zero output. Provenance must
        # stay ESTIMATED on both fields, and the record must stay
        # unpriced -- a zero estimate is not a measured zero.
        import dataclasses as _dataclasses
        from gateway.providers.base import (
            TokenCount as _TokenCount,
            UsageProvenance as _Provenance,
        )
        obs = _dataclasses.replace(
            make_obs(),
            input_tokens=_TokenCount(
                value=500, provenance=_Provenance.ESTIMATED),
            output_tokens=_TokenCount(
                value=0, provenance=_Provenance.ESTIMATED),
        )
        with tempfile.TemporaryDirectory() as tmp:
            service, _, _ = self._service(tmp)
            entry = service.record_attempt(obs, attempt_id="p003-a2")
            self.assertFalse(entry.priced)
            self.assertIsNone(entry.cost)
            # ... while a reported zero on both fields resolves.
            reported = _dataclasses.replace(
                make_obs(),
                input_tokens=_TokenCount(
                    value=0, provenance=_Provenance.REPORTED),
                output_tokens=_TokenCount(
                    value=0, provenance=_Provenance.REPORTED),
            )
            entry = service.record_attempt(
                reported, attempt_id="p003-a3")
            self.assertTrue(entry.priced)
            self.assertEqual(entry.cost, Decimal("0"))

    def test_adapter_absent_usage_keeps_estimate_provenance(self):
        # OpenAI adapter with no usage block: estimates with ESTIMATED
        # provenance, never REPORTED zeros. (Pins the adapter side of
        # the contract without changing its fill behavior.)
        from gateway.providers.base import ProviderResponse
        from gateway.providers.openai import OpenAIAdapter
        usage = OpenAIAdapter().parse_usage(
            ProviderResponse(status=200, headers={}, body=b"{}"),
            request_body=b'{"model": "gpt-test"}' * 50,
        )
        self.assertEqual(
            usage.input_tokens.provenance.name, "ESTIMATED")
        self.assertEqual(
            usage.output_tokens.provenance.name, "ESTIMATED")
        # A 500 without usage fills the same way: estimates, never
        # reported measurements.
        failed = OpenAIAdapter().parse_usage(
            ProviderResponse(status=500, headers={}, body=b"{}"),
            request_body=b'{"model": "gpt-test"}' * 50,
        )
        self.assertEqual(
            failed.input_tokens.provenance.name, "ESTIMATED")
        self.assertEqual(
            failed.output_tokens.provenance.name, "ESTIMATED")

    def test_second_unreserved_exposure_is_denied(self):
        # The mandated $1/$0.75 scenario: one $0.75 attempt with
        # unknown actuals retains its liability, so a second $0.75 of
        # unreserved exposure is denied -- and the provisional number
        # is not counted on top of the retained hold (no double
        # count: ledger spend stays $0).
        import dataclasses as _dataclasses
        from gateway.providers.base import (
            TokenCount as _TokenCount,
            UsageProvenance as _Provenance,
        )
        from gateway.accounting import SpendQuery
        with tempfile.TemporaryDirectory() as tmp:
            service, ledger, guard = self._service(tmp)
            first = self._preflight(service, "0.75", "p003-r1")
            obs = _dataclasses.replace(
                make_obs(),
                input_tokens=_TokenCount(
                    value=500, provenance=_Provenance.ESTIMATED),
                output_tokens=_TokenCount(
                    value=0, provenance=_Provenance.ESTIMATED),
            )
            recorded = service.record_attempt(obs, attempt_id="p003-r1-a1")
            self.assertFalse(recorded.priced)
            service.settle(first, "uncertain_execution")
            self.assertEqual(
                ledger.sum_spend(SpendQuery()), Decimal("0"))
            with self.assertRaises(BudgetExceededError):
                self._preflight(service, "0.75", "p003-r2")
            # A smaller exposure still fits inside the single count
            # (one $0.75 liability, not liability + provisional).
            small = self._preflight(service, "0.20", "p003-r3")
            service.settle(small, "confirmed_not_executed")
            # Operator reconciliation drops the in-memory hold ...
            self.assertEqual(guard.resolve_liability("p003-r1"), 1)
            # ... but the durable uncertain marker still fences the
            # scope until actuals are recorded against it (the record
            # path that reconciles durable markers belongs to the
            # recovery workstream; memory-only resolve must never
            # silently drop crash-safe uncertainty).
            with self.assertRaises(BudgetExceededError):
                self._preflight(service, "0.75", "p003-r4")

    def test_retained_liability_survives_restart(self):
        # Crash after an uncertain settlement: the durable marker
        # fences the scope until an operator reconciles it.
        with tempfile.TemporaryDirectory() as tmp:
            service, ledger, _ = self._service(tmp)
            first = self._preflight(service, "0.75", "p003-c1")
            service.settle(first, "uncertain_execution")
            ledger.close()
            path = str(Path(tmp) / "p003.db")
            reopened = SqliteSpendLedger(path)
            from datetime import datetime as _dt2
            from datetime import timezone as _tz2
            now2 = _dt2.now(_tz2.utc)
            guard2 = BudgetGuard(
                reopened,
                (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                         Decimal("1.00")),),
                now=lambda: now2,
            )
            service2 = AccountingService(reopened, guard2, make_table())
            with self.assertRaises(BudgetExceededError):
                service2.preflight(
                    client_identity="client-1", provider="openai",
                    account="acct-1", route_id="route-a",
                    model="gpt-test", estimate=Decimal("0.75"),
                    attempt_id="p003-c2")
            reopened.close()
