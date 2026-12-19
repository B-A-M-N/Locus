"""Focused unit tests for gateway.accounting (Work Package H: cost/usage accounting).

Covers: per-field usage provenance (OpenAI/Anthropic shapes), explicit no-price
for unrecognized models, versioned price tables, exact Decimal money math,
daily/monthly budgets with UTC period rollover, wasted-retry attribution,
credential-secret hygiene in the ledger, and ledger thread safety.
"""

from __future__ import annotations

import threading
import unittest
from datetime import datetime, timezone
from decimal import Decimal

from gateway.accounting import (
    BudgetGuard,
    BudgetPeriod,
    NoPrice,
    PriceTable,
    PriceVersion,
    SpendEntry,
    SpendLedger,
    SpendQuery,
    UsageObservation,
    UsageProvenance,
    normalize_usage,
)
from gateway.accounting.budgets import _Limit, BudgetScope, period_bounds
from gateway.accounting.pricing import ModelPrice, compute_cost, observation_cost

UTC = timezone.utc

OPENAI_TABLE = PriceTable(
    provider="openai",
    version="2026-01",
    rates={
        "gpt-test": ModelPrice(
            input_rate=Decimal("0.000001"),
            output_rate=Decimal("0.000002"),
            cached_input_rate=Decimal("0.0000005"),
        ),
        "other-model": ModelPrice(
            input_rate=Decimal("99"),
            output_rate=Decimal("99"),
        ),
    },
)

ANTHROPIC_TABLE = PriceTable(
    provider="anthropic",
    version="2026-01",
    rates={
        "claude-test": ModelPrice(
            input_rate=Decimal("0.000003"),
            output_rate=Decimal("0.000015"),
            cached_input_rate=Decimal("0.0000003"),
            cache_write_rate=Decimal("0.00000375"),
        ),
    },
)


def _ts(day: int, hour: int = 12, month: int = 1) -> datetime:
    return datetime(2026, month, day, hour, 0, 0, tzinfo=UTC)


def _obs(**overrides):
    kwargs = dict(
        provider="openai",
        account="acct-1",
        model="gpt-test",
        route_id="route-a",
        client_identity="client-1",
        credential_id="cred-1",
        credential_version="v2",
        attempt=1,
        wasted=False,
        usage_block=None,
        request_body=None,
        now=lambda: datetime(2026, 3, 15, 12, 0, 0, tzinfo=UTC),
    )
    kwargs.update(kwargs.pop("_overrides", {}))
    kwargs.update(kwargs)  # no-op keeps explicit kwargs authoritative
    return normalize_usage(**kwargs)


class TestUsageProvenance(unittest.TestCase):
    def test_openai_shape_marks_reported_fields_and_leaves_others_absent(self):
        obs = normalize_usage(
            provider="openai",
            account="a",
            model="gpt-test",
            route_id="r",
            client_identity="c",
            credential_id="cred",
            credential_version="v1",
            attempt=1,
            usage_block={
                "prompt_tokens": 100,
                "completion_tokens": 40,
                "prompt_tokens_details": {"cached_tokens": 30},
            },
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        self.assertEqual(obs.input_tokens.value, 100)
        self.assertEqual(obs.output_tokens.value, 40)
        self.assertEqual(obs.cached_input_tokens.value, 30)
        self.assertEqual(obs.cache_read_tokens.value, 30)
        self.assertEqual(obs.reported_fields(),
                         ("input_tokens", "output_tokens",
                          "cached_input_tokens", "cache_read_tokens"))
        # Provider did NOT report a cache-write category: absent, not zero.
        self.assertIsNone(obs.cache_write_tokens)

    def test_anthropic_shape_including_cache_read_and_write(self):
        obs = normalize_usage(
            provider="anthropic",
            account="a",
            model="claude-test",
            route_id="r",
            client_identity="c",
            credential_id="cred",
            credential_version="v1",
            attempt=1,
            usage_block={
                "input_tokens": 500,
                "output_tokens": 120,
                "cache_read_input_tokens": 200,
                "cache_creation_input_tokens": 80,
            },
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        self.assertEqual(obs.input_tokens.value, 500)
        self.assertEqual(obs.output_tokens.value, 120)
        self.assertEqual(obs.cache_read_tokens.value, 200)
        self.assertEqual(obs.cache_write_tokens.value, 80)
        self.assertEqual(obs.reported_fields(),
                         ("input_tokens", "output_tokens",
                          "cache_read_tokens", "cache_write_tokens"))
        # OpenAI's flat "cached input" category is not part of Anthropic's shape.
        self.assertIsNone(obs.cached_input_tokens)

    def test_unreported_input_becomes_estimated_via_fi_estimator(self):
        body = b'{"messages": [{"role": "user", "content": "hello world"}]}'
        obs = normalize_usage(
            provider="openai",
            account="a",
            model="gpt-test",
            route_id="r",
            client_identity="c",
            credential_id="cred",
            credential_version="v1",
            attempt=1,
            usage_block={"completion_tokens": 5},
            request_body=body,
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        self.assertIsNotNone(obs.input_tokens)
        self.assertEqual(obs.input_tokens.provenance, UsageProvenance.ESTIMATED)
        self.assertGreater(obs.input_tokens.value, 0)
        self.assertEqual(obs.output_tokens.provenance, UsageProvenance.REPORTED)

    def test_unreported_field_with_no_estimator_is_absent_not_zero(self):
        obs = normalize_usage(
            provider="openai",
            account="a",
            model="gpt-test",
            route_id="r",
            client_identity="c",
            credential_id="cred",
            credential_version="v1",
            attempt=1,
            usage_block={"prompt_tokens": 10},
            request_body=None,
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        self.assertIsNone(obs.output_tokens)
        self.assertIsNone(obs.cache_read_tokens)

    def test_observation_carries_identity_and_attempt_metadata(self):
        obs = normalize_usage(
            provider="openai",
            account="acct",
            model="gpt-test",
            route_id="route",
            client_identity="alice",
            credential_id="cred-9",
            credential_version="v3",
            attempt=2,
            wasted=True,
            usage_block={"prompt_tokens": 1},
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        self.assertEqual(obs.provider, "openai")
        self.assertEqual(obs.account, "acct")
        self.assertEqual(obs.route_id, "route")
        self.assertEqual(obs.client_identity, "alice")
        self.assertEqual(obs.credential_id, "cred-9")
        self.assertEqual(obs.credential_version, "v3")
        self.assertEqual(obs.attempt, 2)
        self.assertTrue(obs.wasted)
        self.assertEqual(obs.timestamp.tzinfo, UTC)


class TestPricing(unittest.TestCase):
    def test_unrecognized_model_yields_explicit_no_price(self):
        result = OPENAI_TABLE.lookup("never-seen-model")
        self.assertIsInstance(result, NoPrice)
        self.assertFalse(result.priced)
        self.assertIn("unrecognized", result.reason)

    def test_unrecognized_model_does_not_inherit_another_models_rate(self):
        # "other-model" costs 99/99; an unknown model must NOT get that rate.
        result = OPENAI_TABLE.lookup("gpt-test-unknown-variant")
        self.assertIsInstance(result, NoPrice)
        self.assertFalse(result.priced)
        # And pricing an observation for the unknown model yields None cost.
        obs = normalize_usage(
            provider="openai", account="a", model="gpt-test-unknown-variant",
            route_id="r", client_identity="c", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={"prompt_tokens": 10, "completion_tokens": 5},
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        self.assertIsNone(observation_cost(obs, OPENAI_TABLE))

    def test_missing_usage_is_unknown_not_zero(self):
        # P0-04: a 200 with no usage block is NOT a proven $0 call.
        # Missing fields must not zero-fill the cost computation.
        for block in (None, {}, {"prompt_tokens": 100},
                      {"completion_tokens": 40}):
            obs = normalize_usage(
                provider="openai", account="a", model="gpt-test",
                route_id="r", client_identity="c", credential_id="cred",
                credential_version="v1", attempt=1,
                usage_block=block,
                now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
            )
            self.assertIsNone(
                observation_cost(obs, OPENAI_TABLE),
                "block %r must be unpriced, never $0" % (block,))

    def test_reported_zero_is_a_real_zero(self):
        # P0-04 guard rail: an explicitly reported zero IS billable
        # evidence of a free call -- only ABSENT values are unknown.
        obs = normalize_usage(
            provider="openai", account="a", model="gpt-test",
            route_id="r", client_identity="c", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={"prompt_tokens": 0, "completion_tokens": 0},
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        self.assertEqual(observation_cost(obs, OPENAI_TABLE), Decimal("0"))

    def test_partial_cache_fields_still_price(self):
        # Cache counters are optional evidence: input+output reported
        # with only a cache read still prices (absent cache-write is
        # no write, not unknown spend).
        obs = normalize_usage(
            provider="anthropic", account="a", model="claude-test",
            route_id="r", client_identity="c", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={"input_tokens": 500, "output_tokens": 120,
                         "cache_read_input_tokens": 200},
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        cost = observation_cost(obs, ANTHROPIC_TABLE)
        self.assertEqual(
            cost,
            Decimal(500) * Decimal("0.000003")
            + Decimal(120) * Decimal("0.000015")
            + Decimal(200) * Decimal("0.0000003"))

    def test_malformed_token_counts_are_unknown(self):
        # P0-04: negative (or non-integer) counts are corrupt usage
        # evidence, never negative spend. They poison the observation
        # to unknown instead of minting money.
        from gateway.providers.base import TokenCount
        bad = normalize_usage(
            provider="openai", account="a", model="gpt-test",
            route_id="r", client_identity="c", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={"prompt_tokens": 100, "completion_tokens": 40},
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        object.__setattr__(
            bad, "input_tokens",
            TokenCount(value=-100, provenance=UsageProvenance.REPORTED))
        self.assertIsNone(observation_cost(bad, OPENAI_TABLE))

    def test_incomplete_stream_usage_records_unpriced(self):
        # P0-04 end to end: a truncated stream's partial usage (input
        # observed, output never arrived) records an unpriced entry --
        # retained in the ledger, contributing no authoritative spend.
        from gateway.accounting import AccountingService, BudgetGuard
        ledger = SpendLedger()
        guard = BudgetGuard(
            ledger, (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                            Decimal("10.00")),))
        service = AccountingService(ledger, guard, OPENAI_TABLE)
        obs = normalize_usage(
            provider="openai", account="a", model="gpt-test",
            route_id="r", client_identity="c", credential_id="cred",
            credential_version="v1", attempt=1, wasted=True,
            usage_block={"prompt_tokens": 100},
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        entry = service.record_attempt(obs, attempt_id="s-1")
        self.assertIsNone(entry.cost)
        self.assertFalse(entry.priced)
        self.assertEqual(len(ledger), 1)
        self.assertEqual(ledger.sum_spend(SpendQuery()), Decimal("0"))

    def test_known_model_prices_with_exact_decimal(self):
        obs = normalize_usage(
            provider="openai", account="a", model="gpt-test",
            route_id="r", client_identity="c", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={
                "prompt_tokens": 1_000_000,
                "completion_tokens": 1_000_000,
                "prompt_tokens_details": {"cached_tokens": 500_000},
            },
            now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        )
        cost = observation_cost(obs, OPENAI_TABLE)
        expected = (
            Decimal("1.00")      # input: 1e6 * 1e-6 (input_tokens counts all prompt tokens)
            + Decimal("2.00")    # output
            + Decimal("0.25")    # cached read: 5e5 * 5e-7
        )
        self.assertEqual(cost, expected)

    def test_version_update_creates_new_table_and_keeps_old_readings(self):
        v1 = ANTHROPIC_TABLE
        v2 = v1.updated(
            "2026-02",
            set_rates={
                "claude-test": ModelPrice(
                    input_rate=Decimal("0.000009"),
                    output_rate=Decimal("0.000015"),
                )
            },
        )
        self.assertEqual(v1.version, "2026-01")
        self.assertEqual(v2.version, "2026-02")
        self.assertIsNot(v1, v2)
        # Old table still returns the old rate; new table the new rate.
        self.assertEqual(
            v1.lookup("claude-test").price.input_rate, Decimal("0.000003")
        )
        self.assertEqual(
            v2.lookup("claude-test").price.input_rate, Decimal("0.000009")
        )
        # Version identity is exposed for ledger pinning.
        self.assertEqual(v1.lookup("claude-test").version, "2026-01")
        self.assertEqual(v2.lookup("claude-test").version, "2026-02")
        self.assertEqual(PriceVersion("anthropic", "2026-02").version, "2026-02")

    def test_removing_a_rate_also_yields_no_price(self):
        t2 = OPENAI_TABLE.updated("2026-03", remove_rates=("other-model",))
        self.assertIsInstance(t2.lookup("other-model"), NoPrice)
        # original table untouched
        self.assertTrue(OPENAI_TABLE.lookup("other-model").priced)

    def test_shared_model_name_resolves_per_provider(self):
        # Two providers price the SAME model name differently: the
        # observation's own provider selects the rate. Model-only
        # lookup stays fail-closed ambiguous; provider-aware lookup
        # charges each provider's exact rate, and an unknown provider
        # stays unpriced with no cross-provider fallback.
        from gateway.accounting.pricing import CompositePriceTable
        cheap = PriceTable(
            provider="cheap-ai", version="2026-01", rates={
                "same-model": ModelPrice(
                    input_rate=Decimal("0.000001"),
                    output_rate=Decimal("0.000002")),
            })
        pricey = PriceTable(
            provider="pricey-ai", version="2026-01", rates={
                "same-model": ModelPrice(
                    input_rate=Decimal("0.000100"),
                    output_rate=Decimal("0.000200")),
            })
        catalog = CompositePriceTable(
            {"cheap-ai": cheap, "pricey-ai": pricey})
        self.assertFalse(catalog.lookup("same-model").priced)

        def obs_for(provider):
            return normalize_usage(
                provider=provider, account="a", model="same-model",
                route_id="r", client_identity="c", credential_id="cred",
                credential_version="v1", attempt=1,
                usage_block={"prompt_tokens": 1000,
                             "completion_tokens": 500},
                now=lambda: datetime(2026, 1, 1, tzinfo=UTC),
            )

        cheap_cost = observation_cost(obs_for("cheap-ai"), catalog)
        pricey_cost = observation_cost(obs_for("pricey-ai"), catalog)
        self.assertEqual(cheap_cost, Decimal("0.002"))
        self.assertEqual(pricey_cost, Decimal("0.200"))
        self.assertIsNone(observation_cost(obs_for("ghost-ai"), catalog))

    def test_cache_write_rate_used_for_anthropic_cache_creation(self):
        price = ANTHROPIC_TABLE.lookup("claude-test").price
        cost = compute_cost(
            price,
            input_tokens=0,
            output_tokens=0,
            cache_read_tokens=0,
            cache_write_tokens=1000,
        )
        # 1000 * 0.00000375 = 0.00375 exactly.
        self.assertEqual(cost, Decimal("0.00375"))


class TestDecimalExactness(unittest.TestCase):
    def test_many_fractional_costs_sum_to_exact_total(self):
        # 0.01 x 1000 must be exactly 10.00, not 9.999999... (float would drift).
        entries = []
        ledger = SpendLedger()
        base = datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC)
        for i in range(1000):
            entry = SpendEntry(
                observation=None,
                cost=Decimal("0.01"),
                priced=True,
                price_version="2026-01",
                provider="openai",
                account="a",
                model="gpt-test",
                route_id="r",
                client_identity="client-exact",
                credential_id="cred",
                credential_version="v1",
                attempt=1,
                wasted=False,
                recorded_at=base,
            )
            entries.append(entry)
            ledger.record(entry)
        total = ledger.sum_spend(SpendQuery(client_identity="client-exact"))
        self.assertEqual(total, Decimal("10.00"))

    def test_compute_cost_is_exact_with_awkward_rates(self):
        price = ModelPrice(
            input_rate=Decimal("0.0000015"),
            output_rate=Decimal("0.0000185"),
        )
        cost = compute_cost(price, input_tokens=7, output_tokens=11)
        self.assertEqual(cost, Decimal(7) * Decimal("0.0000015")
                         + Decimal(11) * Decimal("0.0000185"))


class TestBudgetHoldRecovery(unittest.TestCase):
    def test_restore_hold_is_idempotent_and_recreates_released_hold(self):
        guard = BudgetGuard.client_daily(
            SpendLedger(), "client-1", Decimal("10.00"),
            now=lambda: datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC),
        )
        created_at = datetime(2026, 1, 4, 8, 30, 0, tzinfo=UTC)
        values = dict(
            reservation_id="durable-1",
            amount=Decimal("0.75"),
            client_identity="client-1",
            provider="openai",
            account="acct-1",
            is_batch=True,
            at=created_at,
        )

        first = guard.restore_hold(**values)
        again = guard.restore_hold(**values)
        self.assertIs(again, first)
        self.assertEqual(len(guard._holds), 1)
        with self.assertRaisesRegex(ValueError, "conflicts with durable hold"):
            guard.restore_hold(**{**values, "amount": Decimal("0.76")})
        self.assertEqual(len(guard._holds), 1)

        first.release()
        restored = guard.restore_hold(**values)
        self.assertIsNot(restored, first)
        self.assertEqual(restored.reservation_id, "durable-1")
        self.assertEqual(restored.amount, Decimal("0.75"))
        self.assertEqual(restored.at, created_at)
        self.assertEqual(len(guard._holds), 1)


class TestBudgets(unittest.TestCase):
    def _ledger_with(self, cost: Decimal, *, client="client-1",
                     provider="openai", at=None, wasted=False):
        ledger = SpendLedger()
        obs = normalize_usage(
            provider=provider, account="acct-1", model="gpt-test",
            route_id="r", client_identity=client, credential_id="cred",
            credential_version="v1", attempt=1, wasted=wasted,
            usage_block={"prompt_tokens": 1},
            now=lambda: at or datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC),
        )
        ledger.record_observation(obs, cost, "2026-01")
        return ledger

    def test_per_client_daily_allows_then_denies(self):
        ledger = self._ledger_with(Decimal("0.60"))
        fixed_now = lambda: datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC)
        guard = BudgetGuard.client_daily(
            ledger, "client-1", Decimal("1.00"), now=fixed_now)
        # Under limit: allow.
        ok = guard.check(client_identity="client-1", provider="openai",
                         projected_cost=Decimal("0.30"))
        self.assertTrue(ok.allowed)
        self.assertEqual(ok.projected_spend, Decimal("0.90"))
        # Over limit: explicit typed DENY with context, not an exception.
        denied = guard.check(client_identity="client-1", provider="openai",
                             projected_cost=Decimal("0.50"))
        self.assertFalse(denied.allowed)
        self.assertEqual(denied.period, BudgetPeriod.DAILY)
        self.assertEqual(denied.scope, BudgetScope.CLIENT)
        self.assertEqual(denied.limit, Decimal("1.00"))
        self.assertEqual(denied.spend_so_far, Decimal("0.60"))
        self.assertEqual(denied.projected_spend, Decimal("1.10"))

    def test_daily_budget_resets_at_utc_midnight(self):
        ledger = self._ledger_with(Decimal("0.90"))
        guard = BudgetGuard.client_daily(ledger, "client-1", Decimal("1.00"))
        denied = guard.check(
            client_identity="client-1", projected_cost=Decimal("0.20"),
            at=datetime(2026, 1, 5, 23, 59, 59, tzinfo=UTC),
        )
        self.assertFalse(denied.allowed)
        allowed = guard.check(
            client_identity="client-1", projected_cost=Decimal("0.20"),
            at=datetime(2026, 1, 6, 0, 0, 0, tzinfo=UTC),
        )
        self.assertTrue(allowed.allowed)

    def test_monthly_budget_spans_month_boundary(self):
        ledger = SpendLedger()
        guard_limit = Decimal("5.00")
        # January: 4.50 spent on the 31st.
        jan_obs = normalize_usage(
            provider="openai", account="acct-1", model="gpt-test",
            route_id="r", client_identity="client-1", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={"prompt_tokens": 1},
            now=lambda: datetime(2026, 1, 31, 23, 0, 0, tzinfo=UTC),
        )
        ledger.record_observation(jan_obs, Decimal("4.50"), "2026-01")
        guard = BudgetGuard.client_monthly(ledger, "client-1", guard_limit)
        # End of January: 4.50 + 0.60 > 5.00 -> deny.
        end_jan = guard.check(
            client_identity="client-1", projected_cost=Decimal("0.60"),
            at=datetime(2026, 1, 31, 23, 59, 59, tzinfo=UTC),
        )
        self.assertFalse(end_jan.allowed)
        self.assertEqual(end_jan.spend_so_far, Decimal("4.50"))
        # February 1: fresh monthly window -> the January spend no longer counts.
        feb = guard.check(
            client_identity="client-1", projected_cost=Decimal("0.60"),
            at=datetime(2026, 2, 1, 0, 0, 0, tzinfo=UTC),
        )
        self.assertTrue(feb.allowed)
        self.assertEqual(feb.spend_so_far, Decimal("0.00"))
        # Period bounds sanity around the boundary.
        s, e = period_bounds(BudgetPeriod.MONTHLY,
                             datetime(2026, 1, 31, 23, 0, tzinfo=UTC))
        self.assertEqual(s.day, 1)
        self.assertEqual(e, datetime(2026, 2, 1, 0, 0, 0, tzinfo=UTC))

    def test_provider_scope_limit_applies_across_clients(self):
        ledger = SpendLedger()
        obs = normalize_usage(
            provider="openai", account="acct-1", model="gpt-test",
            route_id="r", client_identity="client-A", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={"prompt_tokens": 1},
            now=lambda: datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC),
        )
        ledger.record_observation(obs, Decimal("9.00"), "2026-01")
        guard = BudgetGuard(ledger, (
            _Limit(BudgetScope.PROVIDER, BudgetPeriod.DAILY, Decimal("10.00"),
                   provider="openai"),
        ))
        # A different client still hits the shared provider limit.
        denied = guard.check(
            client_identity="client-B", provider="openai",
            projected_cost=Decimal("2.00"),
            at=datetime(2026, 1, 5, 13, 0, 0, tzinfo=UTC),
        )
        self.assertFalse(denied.allowed)
        self.assertEqual(denied.scope, BudgetScope.PROVIDER)

    def test_preflight_observation_check(self):
        ledger = SpendLedger()
        guard = BudgetGuard.client_daily(ledger, "client-1", Decimal("1.00"))
        obs = normalize_usage(
            provider="openai", account="acct-1", model="gpt-test",
            route_id="r", client_identity="client-1", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={"prompt_tokens": 400_000, "completion_tokens": 100_000},
            now=lambda: datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC),
        )
        # projected: 400k*1e-6 + 100k*2e-6 = 0.40 + 0.20 = 0.60 -> allowed
        decision = guard.check_observation(obs, OPENAI_TABLE)
        self.assertTrue(decision.allowed)
        self.assertEqual(decision.projected_spend, Decimal("0.60"))

    def test_unquantified_observation_check_denies_fail_closed(self):
        # P0-04: an observation with no quantifiable cost must deny,
        # never project $0 and allow. Missing usage is unknown spend.
        ledger = SpendLedger()
        guard = BudgetGuard.client_daily(ledger, "client-1", Decimal("1.00"))
        obs = normalize_usage(
            provider="openai", account="acct-1", model="gpt-test",
            route_id="r", client_identity="client-1", credential_id="cred",
            credential_version="v1", attempt=1,
            usage_block={"prompt_tokens": 400_000},
            now=lambda: datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC),
        )
        decision = guard.check_observation(obs, OPENAI_TABLE)
        self.assertFalse(decision.allowed)
        self.assertIn("unquantified", decision.reason)

    def test_naive_timestamps_treated_as_utc(self):
        ledger = self._ledger_with(Decimal("0.99"))
        guard = BudgetGuard.client_daily(ledger, "client-1", Decimal("1.00"))
        # naive "2026-01-05 23:30" same UTC day -> still over with 0.05.
        denied = guard.check(
            client_identity="client-1", projected_cost=Decimal("0.05"),
            at=datetime(2026, 1, 5, 23, 30),
        )
        self.assertFalse(denied.allowed)


class TestLedgerAndWastedAttempts(unittest.TestCase):
    def _obs(self, *, attempt=1, wasted=False, client="client-1",
             at=None, model="gpt-test", provider="openai", route="route-a"):
        return normalize_usage(
            provider=provider, account="acct-1", model=model,
            route_id=route, client_identity=client,
            credential_id="cred-1", credential_version="v7",
            attempt=attempt, wasted=wasted,
            usage_block={"prompt_tokens": 10, "completion_tokens": 5},
            now=lambda: at or datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC),
        )

    def test_wasted_retry_recorded_and_attributable_separately(self):
        ledger = SpendLedger()
        cost = Decimal("0.01")
        ledger.record_observation(self._obs(attempt=1, wasted=True), cost, "2026-01")
        ledger.record_observation(self._obs(attempt=2, wasted=False), cost, "2026-01")
        wasted_only = ledger.entries(
            SpendQuery(client_identity="client-1", exclude_wasted=False)
        )
        self.assertEqual(len(wasted_only), 2)
        wasted_flagged = [e for e in wasted_only if e.wasted]
        self.assertEqual(len(wasted_flagged), 1)
        self.assertEqual(wasted_flagged[0].attempt, 1)
        clean_only = ledger.entries(
            SpendQuery(client_identity="client-1", exclude_wasted=True)
        )
        self.assertEqual(len(clean_only), 1)
        self.assertEqual(clean_only[0].attempt, 2)

    def test_aggregation_filters_by_provider_account_route_model(self):
        ledger = SpendLedger()
        ledger.record_observation(
            self._obs(provider="openai", route="route-a"), Decimal("1.00"), "2026-01")
        ledger.record_observation(
            self._obs(provider="anthropic", route="route-a"), Decimal("2.00"), "2026-01")
        ledger.record_observation(
            self._obs(provider="openai", route="route-b"), Decimal("4.00"), "2026-01")
        self.assertEqual(
            ledger.sum_spend(SpendQuery(provider="openai")), Decimal("5.00"))
        self.assertEqual(
            ledger.sum_spend(SpendQuery(provider="openai", route_id="route-b")),
            Decimal("4.00"))
        self.assertEqual(
            ledger.sum_spend(SpendQuery(provider="anthropic")), Decimal("2.00"))

    def test_unpriced_entries_contribute_zero_but_are_retained(self):
        ledger = SpendLedger()
        obs = self._obs(model="mystery-model")
        ledger.record_observation(obs, None, "")  # NoPrice -> cost None
        self.assertEqual(len(ledger), 1)
        self.assertEqual(ledger.sum_spend(SpendQuery()), Decimal("0.00"))
        self.assertFalse(ledger.entries()[0].priced)

    def test_ledger_never_stores_credential_value(self):
        SECRET = "sk-super-secret-key-value-123"
        ledger = SpendLedger()
        obs = normalize_usage(
            provider="openai", account="acct-1", model="gpt-test",
            route_id="route-a", client_identity="client-1",
            credential_id="cred-1", credential_version="v7",
            attempt=1, wasted=False,
            usage_block={"prompt_tokens": 10, "completion_tokens": 5},
            now=lambda: datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC),
        )
        # Try to smuggle the secret through raw_usage; it must not appear in
        # the ledger's serialized form. (Ledger serializes identity fields only.)
        smuggled = normalize_usage(
            provider="openai", account="acct-1", model="gpt-test",
            route_id="route-a", client_identity="client-1",
            credential_id="cred-1", credential_version="v7",
            attempt=1, wasted=False,
            usage_block={"prompt_tokens": 10, "completion_tokens": 5,
                         "raw_payload_note": SECRET},
            now=lambda: datetime(2026, 1, 5, 12, 0, 0, tzinfo=UTC),
        )
        ledger.record_observation(obs, Decimal("0.01"), "2026-01")
        ledger.record_observation(smuggled, Decimal("0.02"), "2026-01")
        serialized = "\n".join(e.to_json() for e in ledger.entries())
        self.assertNotIn(SECRET, serialized)
        # But the identity references ARE present.
        self.assertIn('"credential_id": "cred-1"', serialized)
        self.assertIn('"credential_version": "v7"', serialized)

    def test_concurrent_writes_are_safe(self):
        ledger = SpendLedger()
        errors = []
        threads = []
        N_THREADS, N_WRITES = 8, 50

        def worker(tid: int) -> None:
            try:
                for i in range(N_WRITES):
                    obs = self._obs(
                        client=f"client-{tid}", attempt=i,
                        at=datetime(2026, 1, 5, 12, i % 60, 0, tzinfo=UTC),
                    )
                    ledger.record_observation(obs, Decimal("0.01"), "2026-01")
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        for t in range(N_THREADS):
            threads.append(threading.Thread(target=worker, args=(t,)))
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        self.assertEqual(errors, [])
        self.assertEqual(len(ledger), N_THREADS * N_WRITES)
        # Exact total across concurrent writers: 400 * 0.01 = 4.00.
        self.assertEqual(ledger.sum_spend(SpendQuery()), Decimal("4.00"))

    def test_sum_respects_period_bounds(self):
        ledger = SpendLedger()
        ledger.record_observation(
            self._obs(at=datetime(2026, 1, 5, 23, 0, tzinfo=UTC)),
            Decimal("1.00"), "2026-01")
        ledger.record_observation(
            self._obs(at=datetime(2026, 1, 6, 1, 0, tzinfo=UTC)),
            Decimal("2.00"), "2026-01")
        total = ledger.sum_spend(
            SpendQuery(),
            start=datetime(2026, 1, 6, 0, 0, tzinfo=UTC),
            end=datetime(2026, 1, 7, 0, 0, tzinfo=UTC),
        )
        self.assertEqual(total, Decimal("2.00"))


# Import placed last to keep test module load order stable; needed above.
from gateway.accounting.budgets import _Limit  # noqa: E402


if __name__ == "__main__":
    unittest.main()
