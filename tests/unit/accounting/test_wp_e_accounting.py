"""Work package E: accounting invariants — no negative/stranded accounting,
uncertain-liability recovery and quarantine, daily input-token quota,
price/cost correctness, durable multi-process ownership, attempt correlation.

Evidence-before-code: the NEGATIVE/AGREEMENT tests in this file fail on the
pre-fix tree (negative rates accepted, negative liabilities retained,
duplicate attempt_id double-charged in memory / raw IntegrityError on
SQLite). The VERIFY tests pin down behavior the ledger claims as FIXED;
they must pass both before and after the fix.
"""
from __future__ import annotations

import os
import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from gateway.accounting import (
    AccountingService,
    BudgetExceededError,
    BudgetGuard,
    BudgetPeriod,
    BudgetScope,
    IdempotencyConflictError,
    NoPrice,
    PriceTable,
    SettlementOutcome,
    SpendEntry,
    SpendLedger,
    SpendQuery,
    SqliteSpendLedger,
    UsageObservation,
    normalize_usage,
)
from gateway.accounting.budgets import _Limit
from gateway.accounting.pricing import (
    CompositePriceTable,
    ModelPrice,
    load_price_table,
    observation_cost,
)
from gateway.providers import TokenCount, UsageProvenance


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _obs(**kw) -> UsageObservation:
    base = dict(
        provider="p",
        account="a",
        model="m",
        route_id="env",
        client_identity="c",
        credential_id="",
        credential_version="",
        attempt=1,
        wasted=False,
        timestamp=_utcnow(),
    )
    base.update(kw)
    return UsageObservation(**base)


def _reported(n: int) -> TokenCount:
    return TokenCount(value=n, provenance=UsageProvenance.REPORTED)


def _entry(attempt_id: str = "", *, cost=Decimal("1.00"), attempt: int = 1,
           obs: UsageObservation | None = None) -> SpendEntry:
    o = obs or _obs(input_tokens=_reported(10),
                    output_tokens=_reported(5))
    return SpendEntry(
        observation=o, cost=cost, priced=cost is not None,
        price_version="v-test", provider="p", account="a", model="m",
        route_id="env", client_identity="c", credential_id="",
        credential_version="", attempt=attempt, wasted=False,
        recorded_at=o.timestamp, attempt_id=attempt_id,
    )


def _prices(version: str = "v-test") -> PriceTable:
    return PriceTable("p", version, {
        "m": ModelPrice(input_rate=Decimal("0.001"),
                        output_rate=Decimal("0.002")),
    })


def _guard(ledger, *, deny_unquantified: bool = False,
           limit: Decimal = Decimal("1000000"), now=None) -> BudgetGuard:
    return BudgetGuard(
        ledger, (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, limit),),
        now=now, deny_unquantified=deny_unquantified)


def _service(ledger, *, token_limits=None, guard=None,
             prices=None) -> AccountingService:
    return AccountingService(
        ledger, guard or _guard(ledger), prices or _prices(),
        input_token_limits=token_limits)


def _utc_day_bounds(now: datetime) -> tuple[datetime, datetime]:
    from gateway.accounting.service import _utc_day_bounds
    return _utc_day_bounds(now)


class NegativeAccountingTests(unittest.TestCase):
    """P0-1: money and counters can never go negative."""

    def test_negative_model_rate_rejected(self) -> None:
        with self.assertRaises(ValueError):
            ModelPrice(input_rate=Decimal("-0.1"),
                       output_rate=Decimal("0.2"))
        with self.assertRaises(ValueError):
            ModelPrice(input_rate=Decimal("0.1"),
                       output_rate=Decimal("-0.2"))
        with self.assertRaises(ValueError):
            ModelPrice(input_rate=Decimal("NaN"),
                       output_rate=Decimal("0.2"))
        with self.assertRaises(ValueError):
            ModelPrice(input_rate=Decimal("0.1"),
                       output_rate=Decimal("Infinity"))

    def test_negative_rate_never_prices_below_zero(self) -> None:
        table = PriceTable("p", "v1", {
            "m": ModelPrice(input_rate=Decimal("0.001"),
                            output_rate=Decimal("0.002")),
        })
        cost = observation_cost(
            _obs(input_tokens=_reported(100),
                 output_tokens=_reported(50)), table)
        self.assertIsNotNone(cost)
        self.assertGreaterEqual(cost, Decimal("0"))

    def test_negative_liability_rejected(self) -> None:
        guard = _guard(SpendLedger())
        with self.assertRaises(ValueError):
            guard.retain_liability(
                reservation_id="r", attempt_id="a",
                client_identity=None, provider=None, account=None,
                amount=Decimal("-50"))

    def test_negative_dispatch_estimate_rejected(self) -> None:
        for ledger in (SpendLedger(), SqliteSpendLedger(in_memory=True)):
            with self.assertRaises(ValueError, msg=type(ledger).__name__):
                ledger.note_dispatch("neg-1", estimate_usd=Decimal("-1"))

    def test_negative_cost_entry_rejected(self) -> None:
        for ledger in (SpendLedger(), SqliteSpendLedger(in_memory=True)):
            with self.assertRaises(ValueError, msg=type(ledger).__name__):
                ledger.record(_entry("neg-cost",
                                     cost=Decimal("-0.01")))
            with self.assertRaises(ValueError, msg=type(ledger).__name__):
                ledger.record_idempotent(_entry("neg-cost-2",
                                                cost=Decimal("-0.01")))


class LedgerAgreementTests(unittest.TestCase):
    """P0-1: in-memory and durable ledgers agree; no double charge."""

    def _backends(self):
        return (SpendLedger(), SqliteSpendLedger(in_memory=True))

    def test_duplicate_record_never_double_charges(self) -> None:
        for ledger in self._backends():
            first = ledger.record(_entry("dup-1"))
            second = ledger.record(_entry("dup-1"))
            self.assertEqual(len(ledger), 1,
                             msg=type(ledger).__name__)
            self.assertEqual(ledger.sum_spend(), Decimal("1.00"))
            self.assertEqual(second.attempt_id, first.attempt_id)

    def test_conflicting_duplicate_raises_typed_error(self) -> None:
        for ledger in self._backends():
            ledger.record(_entry("dup-2"))
            with self.assertRaises(IdempotencyConflictError,
                                   msg=type(ledger).__name__):
                ledger.record(_entry("dup-2", cost=Decimal("9.99")))

    def test_record_marks_lifecycle_completed(self) -> None:
        for ledger in self._backends():
            ledger.note_dispatch("lc-1")
            self.assertEqual(ledger.attempt_state("lc-1"), "dispatched")
            ledger.record(_entry("lc-1"))
            self.assertEqual(ledger.attempt_state("lc-1"), "completed")

    def test_reconcile_leaves_completed_alone(self) -> None:
        for ledger in self._backends():
            ledger.note_dispatch("lc-2")
            ledger.record(_entry("lc-2"))
            self.assertEqual(ledger.reconcile_unsettled(), [])
            self.assertEqual(ledger.attempt_state("lc-2"), "completed")

    def test_crash_between_dispatch_and_record_recovers_uncertain(
            self) -> None:
        for ledger in self._backends():
            ledger.note_dispatch(
                "crash-1", provider="p", account="a", model="m",
                estimate_usd=Decimal("0.05"), client_identity="c",
                estimated_input_tokens=20)
            self.assertEqual(ledger.reconcile_unsettled(), ["crash-1"])
            self.assertEqual(ledger.attempt_state("crash-1"), "uncertain")
            rows = ledger.outstanding_liabilities()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["estimate_usd"], Decimal("0.05"))
            self.assertEqual(rows[0]["estimated_input_tokens"], 20)
            # Live dispatched rows are never reported: no double fence.
            ledger.note_dispatch("live-1", estimate_usd=Decimal("1"))
            live = [r for r in ledger.outstanding_liabilities()
                    if r["attempt_id"] == "live-1"]
            self.assertEqual(live, [])

    def test_booking_actuals_flips_uncertain_to_completed(self) -> None:
        for ledger in self._backends():
            ledger.note_dispatch("u-1", estimate_usd=Decimal("0.05"),
                                 client_identity="c")
            ledger.reconcile_unsettled()
            self.assertEqual(ledger.attempt_state("u-1"), "uncertain")
            ledger.record(_entry("u-1"))
            self.assertEqual(ledger.attempt_state("u-1"), "completed")
            self.assertEqual(ledger.outstanding_liabilities(), [])


class QuarantineTests(unittest.TestCase):
    """P0-2: unquantified uncertain liability quarantines the scope."""

    def _quarantined(self, deny: bool):
        ledger = SpendLedger()
        guard = _guard(ledger, deny_unquantified=deny,
                       limit=Decimal("1000"))
        ledger.note_dispatch("q-1", provider="p", account="a", model="m",
                             estimate_usd=None, client_identity="c")
        ledger.reconcile_unsettled()
        return ledger, guard

    def test_unquantified_dispatch_denies_with_unreconciled_reason(
            self) -> None:
        _, guard = self._quarantined(deny=True)
        with self.assertRaises(BudgetExceededError) as ctx:
            guard.reserve(client_identity="c", provider="p", account="a",
                          amount=Decimal("1"))
        self.assertIn("unreconciled", str(ctx.exception))

    def test_deny_unquantified_false_never_quarantines(self) -> None:
        _, guard = self._quarantined(deny=False)
        hold = guard.reserve(client_identity="c", provider="p",
                             account="a", amount=Decimal("1"))
        hold.release()

    def test_quantified_uncertain_counts_without_quarantine(self) -> None:
        ledger = SpendLedger()
        guard = _guard(ledger, deny_unquantified=True,
                       limit=Decimal("10"))
        ledger.note_dispatch("q-2", provider="p", account="a", model="m",
                             estimate_usd=Decimal("9"), client_identity="c")
        ledger.reconcile_unsettled()
        hold = guard.reserve(client_identity="c", provider="p",
                             account="a", amount=Decimal("1"))
        hold.release()
        with self.assertRaises(BudgetExceededError):
            guard.reserve(client_identity="c", provider="p", account="a",
                          amount=Decimal("2"))

    def test_record_actuals_lifts_quarantine(self) -> None:
        ledger = SpendLedger()
        guard = _guard(ledger, deny_unquantified=True,
                       limit=Decimal("1000"))
        ledger.note_dispatch("q-3", provider="p", account="a", model="m",
                             estimate_usd=None, client_identity="c")
        ledger.reconcile_unsettled()
        with self.assertRaises(BudgetExceededError):
            guard.reserve(client_identity="c", provider="p", account="a",
                          amount=Decimal("1"))
        ledger.record(_entry("q-3"))
        hold = guard.reserve(client_identity="c", provider="p",
                             account="a", amount=Decimal("1"))
        hold.release()

    def test_pinned_clock_never_overlaps_real_dispatch(self) -> None:
        # Quarantine windows compare real dispatch timestamps against the
        # guard window: a guard pinned to another day does not overlap a
        # real dispatch, so enforcement must run on a REAL clock.
        ledger = SpendLedger()
        ledger.note_dispatch("q-4", provider="p", account="a", model="m",
                             estimate_usd=None, client_identity="c")
        ledger.reconcile_unsettled()
        far_past = datetime(2020, 6, 1, tzinfo=timezone.utc)
        pinned = _guard(ledger, deny_unquantified=True,
                        limit=Decimal("1000"),
                        now=lambda: far_past)
        hold = pinned.reserve(client_identity="c", provider="p",
                              account="a", amount=Decimal("1"))
        hold.release()
        real = _guard(ledger, deny_unquantified=True,
                      limit=Decimal("1000"))
        with self.assertRaises(BudgetExceededError):
            real.reserve(client_identity="c", provider="p", account="a",
                         amount=Decimal("1"))


class DailyQuotaTests(unittest.TestCase):
    """P1-3: atomic per-client holds, UTC dispatch-day charging."""

    def test_concurrent_preflight_cannot_oversubscribe(self) -> None:
        ledger = SpendLedger()
        svc = _service(ledger, token_limits={"c": 100})
        admitted: list = []
        lock = threading.Lock()

        def worker(i: int) -> None:
            try:
                res = svc.preflight(
                    client_identity="c", provider="p", account="a",
                    route_id="env", model="m", estimate=Decimal("0"),
                    attempt_id="cc-%d" % i, estimated_input_tokens=15)
            except BudgetExceededError:
                return
            with lock:
                admitted.append(res)

        threads = [threading.Thread(target=worker, args=(i,))
                   for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        # 6 x 15 = 90 admitted; a 7th (105) would breach 100.
        self.assertEqual(len(admitted), 6)
        for res in admitted:
            res.release()

    def test_concurrent_money_reserve_cannot_oversubscribe(self) -> None:
        guard = _guard(SpendLedger(), limit=Decimal("10"))
        won: list = []
        lock = threading.Lock()

        def worker() -> None:
            try:
                hold = guard.reserve(client_identity="c", provider="p",
                                     account="a", amount=Decimal("1"))
            except BudgetExceededError:
                return
            with lock:
                won.append(hold)

        threads = [threading.Thread(target=worker) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(won), 10)
        for hold in won:
            hold.release()

    def test_uncertain_dispatch_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "spend.sqlite")
            led1 = SqliteSpendLedger(path)
            svc1 = _service(led1, token_limits={"c": 50})
            res = svc1.preflight(
                client_identity="c", provider="p", account="a",
                route_id="env", model="m", estimate=Decimal("0.05"),
                attempt_id="r-1", estimated_input_tokens=30)
            svc1.note_dispatch(
                "r-1", provider="p", account="a", model="m",
                estimate=Decimal("0.05"), price_version="v-test",
                client_identity="c", estimated_input_tokens=30)
            led1.close()
            del res  # crash: hold and reservation die with the process.

            led2 = SqliteSpendLedger(path)
            self.assertEqual(led2.reconcile_unsettled(), ["r-1"])
            start, end = _utc_day_bounds(_utcnow())
            used, unknown = led2.input_token_usage("c", start=start,
                                                   end=end)
            self.assertFalse(unknown)
            self.assertEqual(used, 30)
            svc2 = _service(led2, token_limits={"c": 50})
            with self.assertRaises(BudgetExceededError):
                svc2.preflight(
                    client_identity="c", provider="p", account="a",
                    route_id="env", model="m", estimate=Decimal("0"),
                    attempt_id="r-2", estimated_input_tokens=30)
            ok = svc2.preflight(
                client_identity="c", provider="p", account="a",
                route_id="env", model="m", estimate=Decimal("0"),
                attempt_id="r-2", estimated_input_tokens=20)
            ok.release()
            led2.close()

    def test_unknown_same_day_usage_fails_closed(self) -> None:
        ledger = SpendLedger()
        svc = _service(ledger, token_limits={"c": 100})
        obs = normalize_usage(
            provider="p", account="a", model="m", route_id="env",
            client_identity="c", credential_id="", credential_version="",
            attempt=1, usage_block={}, request_body=None)
        self.assertIsNone(obs.input_tokens)
        svc.record_attempt(obs, attempt_id="unk-1")
        with self.assertRaises(BudgetExceededError) as ctx:
            svc.preflight(
                client_identity="c", provider="p", account="a",
                route_id="env", model="m", estimate=Decimal("0"),
                attempt_id="unk-2", estimated_input_tokens=10)
        self.assertIn("unresolved", str(ctx.exception))

    def test_live_dispatch_never_counted_twice(self) -> None:
        ledger = SpendLedger()
        svc = _service(ledger, token_limits={"c": 100})
        start, end = _utc_day_bounds(_utcnow())
        res = svc.preflight(
            client_identity="c", provider="p", account="a",
            route_id="env", model="m", estimate=Decimal("0.05"),
            attempt_id="d-1", estimated_input_tokens=30)
        svc.note_dispatch(
            "d-1", provider="p", account="a", model="m",
            estimate=Decimal("0.05"), client_identity="c",
            estimated_input_tokens=30)
        # Live dispatch: hold open, marker dispatched — usage excludes it
        # (the hold carries the exposure, not the books).
        used, unknown = ledger.input_token_usage("c", start=start,
                                                 end=end)
        self.assertFalse(unknown)
        self.assertEqual(used, 0)
        ledger.reconcile_unsettled()
        used, _ = ledger.input_token_usage("c", start=start, end=end)
        self.assertEqual(used, 30)
        res.release()
        # Hold released, durable uncertain liability remains: still 30,
        # never 60.
        used, _ = ledger.input_token_usage("c", start=start, end=end)
        self.assertEqual(used, 30)

    def test_charges_land_on_utc_dispatch_day(self) -> None:
        for ledger in (SpendLedger(), SqliteSpendLedger(in_memory=True)):
            ledger.note_dispatch(
                "mid-1", provider="p", account="a", model="m",
                estimate_usd=Decimal("0.01"), client_identity="c",
                estimated_input_tokens=40)
            today_start, today_end = _utc_day_bounds(_utcnow())
            yesterday = today_start - timedelta(seconds=1)
            y_start, _ = _utc_day_bounds(yesterday)
            if isinstance(ledger, SqliteSpendLedger):
                assert ledger._conn is not None
                ledger._conn.execute(
                    "UPDATE attempt_lifecycle SET created_at = ? "
                    "WHERE attempt_id = ?",
                    (yesterday.isoformat(), "mid-1"))
                ledger._conn.commit()
            else:
                with ledger._lock:
                    ledger._lifecycle_meta["mid-1"]["created_at"] = (
                        yesterday)
            ledger.record(_entry(
                "mid-1",
                obs=_obs(input_tokens=_reported(25),
                         output_tokens=_reported(5))))
            used_today, _ = ledger.input_token_usage(
                "c", start=today_start, end=today_end)
            self.assertEqual(used_today, 0)
            used_yd, unknown = ledger.input_token_usage(
                "c", start=y_start, end=today_start)
            self.assertFalse(unknown)
            self.assertEqual(used_yd, 40)  # max(observed 25, estimate 40)

    def test_max_request_estimate_or_observed_input(self) -> None:
        ledger = SpendLedger()
        svc = _service(ledger, token_limits={"c": 1000})
        res = svc.preflight(
            client_identity="c", provider="p", account="a",
            route_id="env", model="m", estimate=Decimal("0.05"),
            attempt_id="mx-1", estimated_input_tokens=40)
        svc.note_dispatch(
            "mx-1", provider="p", account="a", model="m",
            estimate=Decimal("0.05"), client_identity="c",
            estimated_input_tokens=40)
        svc.record_attempt(
            _obs(input_tokens=_reported(25),
                 output_tokens=_reported(5),
                 client_identity="c"),
            attempt_id="mx-1")
        res.release()
        start, end = _utc_day_bounds(_utcnow())
        used, unknown = ledger.input_token_usage("c", start=start,
                                                 end=end)
        self.assertFalse(unknown)
        self.assertEqual(used, 40)  # max(estimate 40, observed 25)


class PriceCostTests(unittest.TestCase):
    """P1-4: per-provider prices, version stamps, estimate honesty."""

    def test_unknown_model_never_inherits_price(self) -> None:
        table = _prices()
        result = table.lookup("no-such-model")
        self.assertFalse(result.priced)
        self.assertIsInstance(result, NoPrice)
        self.assertIsNone(observation_cost(
            _obs(model="no-such-model", input_tokens=_reported(10),
                 output_tokens=_reported(5)), table))

    def test_shared_model_name_charges_per_provider(self) -> None:
        catalog = CompositePriceTable({
            "openai": PriceTable("openai", "v1", {
                "gpt-x": ModelPrice(input_rate=Decimal("0.001"),
                                    output_rate=Decimal("0.002")),
                "solo": ModelPrice(input_rate=Decimal("0.001"),
                                   output_rate=Decimal("0.001")),
            }),
            "other": PriceTable("other", "v7", {
                "gpt-x": ModelPrice(input_rate=Decimal("0.009"),
                                    output_rate=Decimal("0.009")),
            }),
        })
        self.assertTrue(catalog.lookup("solo").priced)
        ambiguous = catalog.lookup("gpt-x")
        self.assertFalse(ambiguous.priced)  # never guess the rate.
        on_openai = catalog.lookup_for_provider("openai", "gpt-x")
        on_other = catalog.lookup_for_provider("other", "gpt-x")
        self.assertTrue(on_openai.priced)
        self.assertTrue(on_other.priced)
        cost_openai = observation_cost(
            _obs(provider="openai", model="gpt-x",
                 input_tokens=_reported(1000),
                 output_tokens=_reported(0)), catalog)
        cost_other = observation_cost(
            _obs(provider="other", model="gpt-x",
                 input_tokens=_reported(1000),
                 output_tokens=_reported(0)), catalog)
        self.assertEqual(cost_openai, Decimal("1.000"))
        self.assertEqual(cost_other, Decimal("9.000"))
        self.assertFalse(
            catalog.lookup_for_provider("ghost", "gpt-x").priced)

    def test_price_version_is_stamped(self) -> None:
        ledger = SpendLedger()
        svc = _service(ledger, prices=_prices("2026-05"))
        recorded = svc.record_attempt(
            _obs(input_tokens=_reported(10),
                 output_tokens=_reported(5)),
            attempt_id="pv-1")
        self.assertTrue(recorded.priced)
        self.assertEqual(recorded.price_version, "2026-05")
        self.assertEqual(svc.price_version, "2026-05")

    def test_actual_and_estimated_cost_stay_distinguishable(self) -> None:
        ledger = SpendLedger()
        svc = _service(ledger)
        actual = svc.record_attempt(
            _obs(input_tokens=_reported(10),
                 output_tokens=_reported(5)),
            attempt_id="est-1")
        self.assertTrue(actual.priced)
        estimated = svc.record_attempt(
            _obs(input_tokens=TokenCount(
                value=10, provenance=UsageProvenance.ESTIMATED),
                output_tokens=_reported(5)),
            attempt_id="est-2")
        # An estimated fill is provisional, never an authoritative
        # actual: it must not price into the durable books.
        self.assertFalse(estimated.priced)
        self.assertIsNone(estimated.cost)
        self.assertEqual(ledger.sum_spend(), actual.cost)

    def test_estimate_for_never_mislabeled(self) -> None:
        svc = _service(SpendLedger())
        est = svc.estimate_for(_obs(input_tokens=_reported(10),
                                    output_tokens=_reported(5)))
        self.assertIsNotNone(est)
        self.assertIsNone(svc.estimate_for(
            _obs(model="missing", input_tokens=_reported(10),
                 output_tokens=_reported(5))))

    def test_price_parse_failure_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad = os.path.join(tmp, "prices.json")
            with open(bad, "w", encoding="utf-8") as fh:
                fh.write('{"provider": "p", "version": "v1", "rates": {}}')
            with self.assertRaises(ValueError):
                load_price_table(bad)
            neg = os.path.join(tmp, "neg.json")
            with open(neg, "w", encoding="utf-8") as fh:
                fh.write('{"provider": "p", "version": "v1", "rates": '
                         '{"m": {"input_rate": "-0.1", '
                         '"output_rate": "0.002"}}}')
            with self.assertRaises(ValueError):
                load_price_table(neg)


class MultiprocessOwnershipTests(unittest.TestCase):
    """P1-5: exclusive claim, dead-takeover, owner-only release."""

    def test_second_live_holder_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "spend.sqlite")
            first = SqliteSpendLedger(path, exclusive=True)
            try:
                pid = os.fork()
                if pid == 0:  # child: a second LIVE process.
                    try:
                        try:
                            SqliteSpendLedger(path, exclusive=True)
                        except RuntimeError:
                            os._exit(0)
                        os._exit(1)
                    except Exception:
                        os._exit(2)
                _, status = os.waitpid(pid, 0)
                self.assertEqual(os.waitstatus_to_exitcode(status), 0)
            finally:
                first.close()
            second = SqliteSpendLedger(path, exclusive=True)
            second.close()

    def test_same_process_shares_holder(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "spend.sqlite")
            first = SqliteSpendLedger(path, exclusive=True)
            try:
                second = SqliteSpendLedger(path, exclusive=True)
                self.assertIs(second, first)
                second.record(_entry("shared-1"))
                self.assertEqual(len(first), 1)
            finally:
                first.close()
                second.close()

    def test_close_releases_only_own_claim(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "spend.sqlite")
            first = SqliteSpendLedger(path, exclusive=True)
            try:
                assert first._conn is not None
                dead_pid = 1 << 30
                first._conn.execute(
                    "UPDATE gateway_process_lock SET pid = ?, claim = ?, "
                    "proc_start = NULL WHERE id = 1",
                    (dead_pid, "intruder-claim"))
                first._conn.commit()
                first.close()  # must not delete the foreign row.
                row = sqlite3.connect(path).execute(
                    "SELECT pid, claim FROM gateway_process_lock "
                    "WHERE id = 1").fetchone()
                self.assertIsNotNone(row)
                self.assertEqual(tuple(row), (dead_pid, "intruder-claim"))
                # Dead holder: takeover succeeds, no double release.
                taker = SqliteSpendLedger(path, exclusive=True)
                taker.close()
            finally:
                try:
                    first.close()
                except Exception:
                    pass


class AttemptCorrelationTests(unittest.TestCase):
    """P2-6: attempt rows carry logical id and the physical index."""

    def test_attempt_rows_carry_logical_id_and_index(self) -> None:
        for ledger in (SpendLedger(),
                       SqliteSpendLedger(in_memory=True)):
            ledger.note_dispatch("corr-1", provider="p", account="a",
                                 model="m", estimate_usd=Decimal("0.01"),
                                 client_identity="c", logical_id="req-7",
                                 estimated_input_tokens=10)
            rows = ledger.outstanding_liabilities(
                states=("dispatched",))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["logical_id"], "req-7")
            entry = ledger.record(_entry(
                "corr-1", attempt=3,
                obs=_obs(attempt=3, input_tokens=_reported(10),
                         output_tokens=_reported(5))))
            self.assertEqual(entry.attempt, 3)
            stored = ledger.entries(SpendQuery())[0]
            self.assertEqual(stored.attempt, 3)
            self.assertEqual(stored.attempt_id, "corr-1")

    def test_coordinator_marks_dispatch_before_upstream(self) -> None:
        # Owned-side contract the coordinator relies on: note_dispatch
        # never overwrites terminal state, so a replayed dispatch after
        # completion stays completed (no resurrection to uncertain).
        ledger = SpendLedger()
        ledger.note_dispatch("corr-2")
        ledger.record(_entry("corr-2"))
        ledger.note_dispatch("corr-2")
        self.assertEqual(ledger.attempt_state("corr-2"), "completed")


class SettlementOutcomeTests(unittest.TestCase):
    """Settlement keeps uncertain money fenced, releases the proven."""

    def test_unknown_outcome_retains_release_known(self) -> None:
        ledger = SpendLedger()
        svc = _service(ledger)
        res = svc.preflight(
            client_identity="c", provider="p", account="a",
            route_id="env", model="m", estimate=Decimal("1"),
            attempt_id="s-1", estimated_input_tokens=5)
        svc.note_dispatch("s-1", provider="p", account="a", model="m",
                          estimate=Decimal("1"), client_identity="c",
                          estimated_input_tokens=5)
        svc.settle(res, SettlementOutcome.UNCERTAIN_EXECUTION)
        self.assertEqual(ledger.attempt_state("s-1"), "uncertain")
        # The retained $1 liability still constrains capacity: against a
        # $1 limit, reserving $1 more must deny (0 + 1 + 1 > 1).
        tight = _guard(ledger, deny_unquantified=True,
                       limit=Decimal("1"))
        with self.assertRaises(BudgetExceededError):
            tight.reserve(client_identity="c", provider="p", account="a",
                          amount=Decimal("1"))
        # ...while a limit that fits both allows.
        roomy = _guard(ledger, deny_unquantified=True,
                       limit=Decimal("2"))
        hold = roomy.reserve(client_identity="c", provider="p",
                             account="a", amount=Decimal("1"))
        hold.release()
        res2 = svc.preflight(
            client_identity="c", provider="p", account="a",
            route_id="env", model="m", estimate=Decimal("1"),
            attempt_id="s-2", estimated_input_tokens=5)
        svc.note_dispatch("s-2", provider="p", account="a", model="m",
                          estimate=Decimal("1"), client_identity="c",
                          estimated_input_tokens=5)
        svc.settle(res2, SettlementOutcome.CONFIRMED_NOT_EXECUTED)
        self.assertEqual(ledger.attempt_state("s-2"),
                         "confirmed_not_executed")

    def test_legacy_failed_normalizes_to_uncertain(self) -> None:
        self.assertEqual(SettlementOutcome.normalize("failed"),
                         SettlementOutcome.UNCERTAIN_EXECUTION)
        with self.assertRaises(ValueError):
            SettlementOutcome.normalize("bogus-outcome")


if __name__ == "__main__":
    unittest.main()
