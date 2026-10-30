#!/usr/bin/env python3
"""Phase 4b: hierarchical admission control with a SHARED gateway-wide budget.

Defect under test (audit work package E): each environment previously owned an
``AdmissionController`` with its own ``max_concurrent_global`` counter, so two
environments configured for eight requests could collectively admit more than
eight upstream requests. These tests prove the shared budget fixes exactly
that, and that the pre-existing standalone behaviour is preserved.
"""

from __future__ import annotations

import threading
import time
import unittest

from gateway.admission import (
    MAX_BUDGET_CLIENT_KEY_LENGTH,
    MAX_BUDGET_TRACKED_ACCOUNTS,
    MAX_BUDGET_TRACKED_CLIENTS,
    MAX_BUDGET_TRACKED_MODELS,
    AdmissionController,
    SharedAdmissionBudget,
)
from gateway.config import GatewayConfig


def make_config(**overrides) -> GatewayConfig:
    defaults = dict(
        max_concurrent_global=8,
        max_concurrent_per_client=4,
        max_concurrent_per_model=8,
        max_queue_size=256,
        max_queued_per_client=256,
        max_client_history=64,
    )
    defaults.update(overrides)
    return GatewayConfig(**defaults)


class SharedBudgetTestBase(unittest.TestCase):
    def budget(self, config=None) -> SharedAdmissionBudget:
        return SharedAdmissionBudget.from_config(config or make_config())

    def controller(self, config=None, budget=None) -> AdmissionController:
        return AdmissionController(
            config or make_config(), shared_budget=budget
        )


class TestGatewayWideSharedBudget(SharedBudgetTestBase):
    def test_two_controllers_cannot_collectively_exceed_shared_limit(self):
        """THE HEADLINE CASE: two controllers, each configured for 8, sharing
        one budget cannot collectively admit more than 8."""
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget)
        b = self.controller(config, budget)
        tickets_a = []
        for i in range(8):
            ticket = a.acquire(client=f"c{i}", model="m")
            self.assertIsNotNone(ticket)
            tickets_a.append(ticket)
        # Controller A holds 8. B's own local limit is also 8, but the shared
        # gateway-wide budget is full: B's next admission must be refused.
        self.assertIsNone(b.acquire(client="d0", model="m", timeout=0))
        self.assertEqual(budget.gateway_active, 8)
        self.assertEqual(a._active_count, 8)
        self.assertEqual(b._active_count, 0)

    def test_no_shared_budget_preserves_independent_limits(self):
        """Without a shared budget, two controllers each admit to their own
        limit (pre-existing behaviour preserved)."""
        config = make_config()
        a = self.controller(config)
        b = self.controller(config)
        for i in range(8):
            self.assertIsNotNone(a.acquire(client=f"a{i}", model="m"))
        for i in range(8):
            self.assertIsNotNone(b.acquire(client=f"b{i}", model="m"))
        self.assertEqual(a._active_count, 8)
        self.assertEqual(b._active_count, 8)

    def test_release_frees_shared_slot_for_other_controller(self):
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget)
        b = self.controller(config, budget)
        tickets = [a.acquire(client=f"c{i}", model="m") for i in range(8)]
        self.assertIsNone(b.acquire(client="d0", model="m", timeout=0))
        a.release(client="c0", model="m", ticket=tickets[0])
        self.assertIsNotNone(b.acquire(client="d0", model="m"))
        self.assertEqual(budget.gateway_active, 8)

    def test_double_release_does_not_free_slot_twice(self):
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget)
        b = self.controller(config, budget)
        ticket = a.acquire(client="c0", model="m")
        self.assertIsNotNone(ticket)
        # Fill the shared budget to its limit.
        others = [
            a.acquire(client=f"c{i}", model="m") for i in range(1, 8)
        ]
        self.assertEqual(budget.gateway_active, 8)
        # Release the same ticket TWICE. The second is caught by the
        # controller's once-only guard (it returns before delegating to the
        # budget), so the slot stays consumed and the budget's own anomaly
        # counter stays clean; the controller records the anomaly.
        a.release(client="c0", model="m", ticket=ticket)
        a.release(client="c0", model="m", ticket=ticket)
        self.assertEqual(budget.gateway_active, 7)
        self.assertEqual(a._accounting_anomalies, 1)
        self.assertEqual(budget.accounting_anomalies, 0)
        # Only one slot free, so exactly one of B's requests gets through.
        admitted = [b.acquire(client=f"d{i}", model="m", timeout=0) for i in range(2)]
        self.assertEqual(budget.gateway_active, 8)
        self.assertEqual(sum(1 for t in admitted if t is not None), 1)
        # Clean up: the second release anomaly did not corrupt accounting.
        for i, t in enumerate(others):
            a.release(client=f"c{i + 1}", model="m", ticket=t)

    def test_direct_budget_double_release_recorded(self):
        budget = self.budget()
        reservation = budget.reserve("c0", "prov", "m")
        self.assertIsNotNone(reservation)
        budget.release(reservation)
        budget.release(reservation)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(budget.accounting_anomalies, 1)

    def test_status_payload_exposes_shared_gateway_wide_figure(self):
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget)
        ticket = a.acquire(client="c0", model="m")
        status = a.get_status()
        self.assertIsNotNone(status["shared_budget"])
        self.assertEqual(
            status["shared_budget"]["gateway_wide"]["active"], 1
        )
        self.assertEqual(
            status["shared_budget"]["gateway_wide"]["active"],
            budget.gateway_active,
        )
        self.assertEqual(status["gateway_wide_active"], 1)
        self.assertEqual(status["active_upstream"], 1)
        a.release(client="c0", model="m", ticket=ticket)
        self.assertEqual(a.get_status()["gateway_wide_active"], 0)

    def test_status_without_budget_has_none(self):
        controller = self.controller()
        status = controller.get_status()
        self.assertIsNone(status["shared_budget"])
        self.assertEqual(status["gateway_wide_active"], 0)


class TestPerClientSharedDimension(SharedBudgetTestBase):
    def test_same_client_across_controllers_consumes_one_client_slot(self):
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget)
        b = self.controller(config, budget)
        # max_concurrent_per_client = 4. Client "alice" admitted 3 times
        # through A; B must see the SAME client-wide counter.
        for i in range(3):
            self.assertIsNotNone(a.acquire(client="alice", model="m"))
        self.assertEqual(
            budget.snapshot()["active_by_client"].get(
                "alice"[:MAX_BUDGET_CLIENT_KEY_LENGTH] if len("alice") <=
                MAX_BUDGET_CLIENT_KEY_LENGTH else "alice"
            ),
            3,
        )
        # The 4th slot for alice comes through B — still one shared counter.
        self.assertIsNotNone(b.acquire(client="alice", model="m"))
        # The 5th is refused wherever it arrives.
        self.assertIsNone(a.acquire(client="alice", model="m", timeout=0))
        self.assertIsNone(b.acquire(client="alice", model="m", timeout=0))
        # A DIFFERENT client is unaffected by alice's usage.
        self.assertIsNotNone(b.acquire(client="bob", model="m"))

    def test_per_client_limit_enforced_across_controllers(self):
        config = make_config(max_concurrent_global=16, max_concurrent_per_client=2)
        budget = self.budget(config)
        a = self.controller(config, budget)
        b = self.controller(config, budget)
        self.assertIsNotNone(a.acquire(client="alice", model="m"))
        self.assertIsNotNone(b.acquire(client="alice", model="m"))
        self.assertIsNone(a.acquire(client="alice", model="m", timeout=0))
        self.assertIsNone(b.acquire(client="alice", model="m", timeout=0))

    def test_shared_capacity_uses_bounded_queue_then_admits_after_release(self):
        budget_config = make_config(
            max_concurrent_global=4, max_concurrent_per_client=1,
            max_queue_size=4, max_queued_per_client=2,
        )
        budget = self.budget(budget_config)
        local_config = make_config(
            max_concurrent_global=4, max_concurrent_per_client=4,
            max_queue_size=4, max_queued_per_client=2,
        )
        first = self.controller(local_config, budget)
        second = self.controller(local_config, budget)
        active = first.acquire(client="muse-code", model="m")
        self.assertIsNotNone(active)

        diagnostic = {}
        waiting = second.request_admission(
            client="muse-code", model="m", timeout=2.0,
            result_diagnostic=diagnostic,
        )
        self.assertIsNotNone(waiting)
        self.assertFalse(waiting.is_set())
        self.assertEqual(waiting._admission_state, "queued")
        self.assertEqual(len(second._queue), 1)
        self.assertEqual(budget.gateway_active, 1)

        result = {}
        waiter = threading.Thread(
            target=lambda: result.setdefault(
                "admitted", second.wait_for_admission(
                    waiting, timeout=2.0, result_diagnostic=diagnostic
                )
            )
        )
        waiter.start()
        first.release(client="muse-code", model="m", ticket=active)
        waiter.join(timeout=3.0)
        self.assertFalse(waiter.is_alive(), "queued admission should resolve")
        self.assertTrue(result.get("admitted"))
        self.assertEqual(budget.gateway_active, 1)
        self.assertEqual(len(second._queue), 0)
        second.release(client="muse-code", model="m", ticket=waiting)
        self.assertEqual(budget.gateway_active, 0)

    def test_twenty_muse_and_four_hermes_burst_obeys_global_budget_and_drains(self):
        """Synthetic in-memory upstream slots model short complete requests."""
        shared_config = make_config(
            max_concurrent_global=6, max_concurrent_per_client=16,
            max_queue_size=32, max_queued_per_client=24,
        )
        budget = self.budget(shared_config)
        muse = self.controller(make_config(
            max_concurrent_global=24, max_concurrent_per_client=16,
            max_concurrent_per_model=4, max_queue_size=32,
            max_queued_per_client=24,
        ), budget)
        hermes = self.controller(make_config(
            max_concurrent_global=24, max_concurrent_per_client=4,
            max_concurrent_per_model=4, max_queue_size=32,
            max_queued_per_client=8,
        ), budget)
        start = threading.Barrier(25)
        lock = threading.Lock()
        completed = {"muse": 0, "hermes": 0}
        peak_global = 0
        errors = []

        def request(controller, client, model, group):
            nonlocal peak_global
            start.wait(timeout=3)
            ticket = controller.acquire(
                client=client, model=model, priority=1, timeout=5.0
            )
            if ticket is None:
                with lock:
                    errors.append((group, "not admitted", controller._last_rejection_reason))
                return
            with lock:
                peak_global = max(peak_global, budget.gateway_active)
            # Deterministic mock-upstream service interval.
            time.sleep(0.01)
            controller.release(client=client, model=model, ticket=ticket)
            with lock:
                completed[group] += 1

        workers = [
            threading.Thread(target=request, args=(muse, "muse-code", "muse-model", "muse"))
            for _ in range(20)
        ] + [
            threading.Thread(target=request, args=(hermes, "hermes-c", "hermes-model", "hermes"))
            for _ in range(4)
        ]
        for worker in workers:
            worker.start()
        start.wait(timeout=3)
        for worker in workers:
            worker.join(timeout=7)
        self.assertFalse(any(worker.is_alive() for worker in workers),
                         "bounded burst should drain before request deadlines")
        self.assertEqual(errors, [])
        self.assertEqual(completed, {"muse": 20, "hermes": 4})
        self.assertLessEqual(peak_global, 6)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(muse._active_count, 0)
        self.assertEqual(hermes._active_count, 0)


class TestReservationAtomicity(SharedBudgetTestBase):
    def test_refused_admission_leaves_no_dangling_slots(self):
        """When the gateway-wide slot is unavailable, no per-client or
        per-model slot may be left reserved."""
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget)
        tickets = [a.acquire(client=f"c{i}", model="m") for i in range(8)]
        self.assertEqual(budget.gateway_active, 8)
        # Everything is full. A new client's admission must be refused
        # atomically: zero per-client and per-model residue. The model "m"
        # keeps exactly its 8 live reservations — no extra slot was taken.
        self.assertIsNone(a.acquire(client="newcomer", model="m", timeout=0))
        snapshot = budget.snapshot()
        self.assertNotIn("newcomer", snapshot["active_by_client"])
        self.assertEqual(snapshot["active_by_model"], {"m": 8})
        self.assertEqual(snapshot["gateway_wide"]["active"], 8)
        for i, t in enumerate(tickets):
            a.release(client=f"c{i}", model="m", ticket=t)

    def test_budget_reserve_refusal_is_all_or_nothing(self):
        """Direct budget API: a refused reservation reserves nothing."""
        config = make_config()
        budget = self.budget(config)
        tickets = [
            budget.reserve(f"c{i}", "prov", "m") for i in range(8)
        ]
        self.assertEqual(budget.gateway_active, 8)
        refused = budget.reserve("newcomer", "prov", "m")
        self.assertIsNone(refused)
        self.assertEqual(budget.last_rejection_reason, "gateway_capacity")
        snapshot = budget.snapshot()
        self.assertNotIn("newcomer", snapshot["active_by_client"])
        self.assertEqual(snapshot["active_by_model"], {"m": 8})
        for t in tickets:
            budget.release(t)


class TestBoundedState(SharedBudgetTestBase):
    def test_client_cardinality_is_bounded(self):
        budget = self.budget(make_config(max_concurrent_global=1000))
        # Push many distinct client identities through the shared budget.
        for i in range(MAX_BUDGET_TRACKED_CLIENTS + 200):
            reservation = budget.reserve(f"client-{i}", "prov", "m")
            self.assertIsNotNone(reservation)
            budget.release(reservation)
        snapshot = budget.snapshot()
        self.assertLessEqual(snapshot["tracked_clients"], MAX_BUDGET_TRACKED_CLIENTS)

    def test_client_key_length_is_capped(self):
        budget = self.budget()
        long_identity = "x" * 5000
        reservation = budget.reserve(long_identity, "prov", "m")
        self.assertIsNotNone(reservation)
        self.assertLessEqual(
            len(reservation.client_key), MAX_BUDGET_CLIENT_KEY_LENGTH
        )
        # The bounded key must be derived from the FULL id (hash suffix), so
        # distinct long identities map to distinct bounded keys.
        other = budget.reserve("y" * 5000, "prov", "m")
        self.assertIsNotNone(other)
        self.assertNotEqual(other.client_key, reservation.client_key)
        budget.release(reservation)
        budget.release(other)

    def test_model_key_length_is_capped_in_budget(self):
        budget = self.budget()
        reservation = budget.reserve("c0", "prov", "m" * 5000)
        self.assertIsNotNone(reservation)
        self.assertLessEqual(len(reservation.model_key), 128)
        budget.release(reservation)
        snapshot = budget.snapshot()
        self.assertLessEqual(snapshot["tracked_models"], MAX_BUDGET_TRACKED_MODELS)

    def test_eviction_never_discards_a_live_reservation(self):
        config = make_config()
        budget = self.budget(config)
        # Hold a live reservation under one identity...
        live = budget.reserve("live-client", "prov", "m")
        self.assertIsNotNone(live)
        # ...then flood with enough distinct idle identities to trigger
        # eviction many times over.
        for i in range(MAX_BUDGET_TRACKED_CLIENTS + 300):
            reservation = budget.reserve(f"flood-{i}", "prov", "m")
            budget.release(reservation)
        # The live reservation's slot must still be accounted.
        self.assertEqual(budget.gateway_active, 1)
        snapshot = budget.snapshot()
        self.assertEqual(snapshot["active_by_client"].get("live-client"), 1)
        self.assertEqual(snapshot["accounting_anomalies"], 0)
        budget.release(live)
        self.assertEqual(budget.gateway_active, 0)


class TestLogicalVsPhysicalAccounting(SharedBudgetTestBase):
    def test_logical_request_counts_once_across_physical_attempts(self):
        budget = self.budget()
        logical = budget.begin_logical_request("alice", "prov", "m")
        self.assertIsNotNone(logical)
        for _ in range(5):
            attempt = budget.record_physical_attempt(logical)
        self.assertEqual(attempt, 5)
        budget.complete_logical_request(logical)
        snapshot = budget.snapshot()
        self.assertEqual(snapshot["logical_requests_total"], 0)
        self.assertEqual(snapshot["physical_attempts_total"], 5)

    def test_logical_ticket_counts_quota_once_via_rpm(self):
        """A logical request consumes ONE rpm unit even with several attempts."""
        config = make_config()
        config = type(config)(**{
            **{f.name: getattr(config, f.name) for f in config.__dataclass_fields__.values()},
            "client_quotas": {"alice": {"max_requests_per_minute": 2}},
        })
        budget = self.budget(config)
        first = budget.begin_logical_request("alice", "prov", "m")
        self.assertIsNotNone(first)
        budget.record_physical_attempt(first)
        budget.record_physical_attempt(first)
        budget.record_physical_attempt(first)
        second = budget.begin_logical_request("alice", "prov", "m")
        self.assertIsNotNone(second)
        budget.record_physical_attempt(second)
        budget.record_physical_attempt(second)
        # The third logical request is refused: only two rpm units, retries
        # did not consume them.
        self.assertIsNone(budget.begin_logical_request("alice", "prov", "m"))
        self.assertEqual(
            budget.last_rejection_reason, "client_rate_limit"
        )

    def test_spend_accrues_per_logical_request_not_per_attempt(self):
        config = make_config()
        config = type(config)(**{
            **{f.name: getattr(config, f.name) for f in config.__dataclass_fields__.values()},
            "client_quotas": {"alice": {"max_daily_spend_usd": 1.0}},
        })
        budget = self.budget(config)
        logical = budget.begin_logical_request("alice", "prov", "m")
        self.assertIsNotNone(logical)
        budget.record_physical_attempt(logical)
        budget.record_usage(logical, estimated_input_tokens=100,
                            output_tokens=50, estimated_cost_usd=0.90)
        # 0.90 accrued; still under the 1.0 limit.
        self.assertIsNotNone(budget.begin_logical_request("alice", "prov", "m"))
        budget.record_usage(logical, estimated_input_tokens=10,
                            output_tokens=5, estimated_cost_usd=0.20)
        # Now over the limit: refused.
        self.assertIsNone(budget.begin_logical_request("alice", "prov", "m"))
        self.assertEqual(
            budget.last_rejection_reason, "client_spend_limit"
        )


class TestPerAccountDimension(SharedBudgetTestBase):
    """The per-ACCOUNT hierarchy level (between provider and model)."""

    def budget(self, config=None) -> SharedAdmissionBudget:
        return SharedAdmissionBudget.from_config(config or make_config())

    def controller(self, config=None, budget=None, account="") -> AdmissionController:
        return AdmissionController(
            config or make_config(), shared_budget=budget, account=account
        )

    def test_same_account_across_controllers_counts_together(self):
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget, account="billing-acct-1")
        b = self.controller(config, budget, account="billing-acct-1")
        ta = a.acquire(client="c0", model="m")
        tb = b.acquire(client="c1", model="m")
        self.assertIsNotNone(ta)
        self.assertIsNotNone(tb)
        snapshot = budget.snapshot()
        # The account level is REPRESENTED and both controllers' requests
        # count together under one account key.
        self.assertEqual(snapshot["active_by_account"].get("billing-acct-1"), 2)
        self.assertIn("account", snapshot["hierarchy_levels"])
        self.assertNotIn(
            "not represented", snapshot["hierarchy_levels"]["account"]
        )
        a.release(client="c0", model="m", ticket=ta)
        b.release(client="c1", model="m", ticket=tb)
        self.assertEqual(budget.snapshot()["active_by_account"], {})

    def test_account_limit_enforced_when_configured_atomically(self):
        config = make_config()
        config = type(config)(**{
            **{f.name: getattr(config, f.name)
               for f in config.__dataclass_fields__.values()},
            "client_quotas": {"billing-acct-1": {"max_concurrent_requests": 1}},
        })
        budget = self.budget(config)
        a = self.controller(config, budget, account="billing-acct-1")
        first = budget.reserve("c0", "prov", "m", account="billing-acct-1")
        self.assertIsNotNone(first)
        # Second request for the SAME account is refused...
        refused = budget.reserve("c1", "prov", "m", account="billing-acct-1")
        self.assertIsNone(refused)
        self.assertEqual(budget.last_rejection_reason, "account_capacity")
        # ...leaving NO dangling reservation at any other level.
        snapshot = budget.snapshot()
        self.assertEqual(snapshot["gateway_wide"]["active"], 1)
        self.assertEqual(snapshot["active_by_client"], {"c0": 1})
        self.assertEqual(snapshot["active_by_provider"], {"prov": 1})
        self.assertEqual(snapshot["active_by_model"], {"m": 1})
        self.assertEqual(snapshot["active_by_account"], {"billing-acct-1": 1})
        budget.release(first)

    def test_account_refusal_through_controllers_is_atomic(self):
        config = make_config()
        config = type(config)(**{
            **{f.name: getattr(config, f.name)
               for f in config.__dataclass_fields__.values()},
            "client_quotas": {"acct-x": {"max_concurrent_requests": 1}},
        })
        budget = self.budget(config)
        a = self.controller(config, budget, account="acct-x")
        first = a.acquire(client="c0", model="m")
        self.assertIsNotNone(first)
        second = a.acquire(client="c1", model="m", timeout=0)
        self.assertIsNone(second)
        snapshot = budget.snapshot()
        self.assertEqual(snapshot["gateway_wide"]["active"], 1)
        self.assertEqual(snapshot["active_by_model"], {"m": 1})
        self.assertNotIn("c1", snapshot["active_by_client"])
        a.release(client="c0", model="m", ticket=first)

    def test_account_release_exactly_once(self):
        config = make_config()
        config = type(config)(**{
            **{f.name: getattr(config, f.name)
               for f in config.__dataclass_fields__.values()},
            "client_quotas": {"acct-y": {"max_concurrent_requests": 1}},
        })
        budget = self.budget(config)
        reservation = budget.reserve("c0", "prov", "m", account="acct-y")
        self.assertIsNotNone(reservation)
        self.assertIsNone(
            budget.reserve("c1", "prov", "m", account="acct-y")
        )
        budget.release(reservation)
        # Slot freed: the next request for that account is admitted.
        second = budget.reserve("c1", "prov", "m", account="acct-y")
        self.assertIsNotNone(second)
        self.assertEqual(budget.gateway_active, 1)
        # Double release changes no capacity and records an anomaly.
        budget.release(reservation)
        self.assertEqual(budget.gateway_active, 1)
        self.assertEqual(budget.accounting_anomalies, 1)
        budget.release(second)

    def test_distinct_accounts_do_not_block_each_other(self):
        config = make_config()
        config = type(config)(**{
            **{f.name: getattr(config, f.name)
               for f in config.__dataclass_fields__.values()},
            "client_quotas": {"acct-x": {"max_concurrent_requests": 1}},
        })
        budget = self.budget(config)
        a = self.controller(config, budget, account="acct-x")
        b = self.controller(config, budget, account="acct-y")
        first = a.acquire(client="c0", model="m")
        self.assertIsNotNone(first)
        # Client B on a DIFFERENT account is not blocked by acct-x's full slot.
        second = b.acquire(client="c1", model="m")
        self.assertIsNotNone(second)
        self.assertEqual(budget.gateway_active, 2)
        snapshot = budget.snapshot()
        self.assertEqual(snapshot["active_by_account"],
                         {"acct-x": 1, "acct-y": 1})
        a.release(client="c0", model="m", ticket=first)
        b.release(client="c1", model="m", ticket=second)

    def test_account_state_is_bounded_and_eviction_pins_live(self):
        budget = self.budget(make_config(max_concurrent_global=2000))
        live = budget.reserve("c-live", "prov", "m", account="live-acct")
        self.assertIsNotNone(live)
        for i in range(MAX_BUDGET_TRACKED_ACCOUNTS + 150):
            reservation = budget.reserve(f"c{i}", "prov", "m",
                                         account=f"acct-{i}")
            self.assertIsNotNone(reservation)
            budget.release(reservation)
        snapshot = budget.snapshot()
        self.assertLessEqual(
            snapshot["tracked_accounts"], MAX_BUDGET_TRACKED_ACCOUNTS
        )
        # The live account reservation survived eviction and is still counted.
        self.assertEqual(snapshot["active_by_account"].get("live-acct"), 1)
        self.assertEqual(budget.gateway_active, 1)
        self.assertEqual(snapshot["accounting_anomalies"], 0)
        budget.release(live)
        self.assertEqual(budget.gateway_active, 0)

    def test_account_key_length_is_capped(self):
        budget = self.budget()
        reservation = budget.reserve("c0", "prov", "m", account="z" * 5000)
        self.assertIsNotNone(reservation)
        self.assertLessEqual(len(reservation.account_key),
                             MAX_BUDGET_CLIENT_KEY_LENGTH)
        budget.release(reservation)

    def test_controller_without_account_unchanged(self):
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget)  # no account keyword
        ticket = a.acquire(client="c0", model="m")
        self.assertIsNotNone(ticket)
        snapshot = budget.snapshot()
        self.assertEqual(snapshot["active_by_account"],
                         {"__no_account__": 1})
        a.release(client="c0", model="m", ticket=ticket)


class TestProbeRecordsRefusalReason(SharedBudgetTestBase):
    def test_probe_refusal_records_reason_and_success_resets(self):
        config = make_config()
        budget = self.budget(config)
        tickets = [
            budget.reserve(f"c{i}", "prov", "m") for i in range(8)
        ]
        self.assertEqual(budget.gateway_active, 8)
        # Refuse via probe (the controller's pre-check path): the budget must
        # now RECORD the reason, not silently return it.
        reason = budget.probe("newcomer", "prov", "m")
        self.assertEqual(reason, "gateway_capacity")
        self.assertEqual(budget.last_rejection_reason, "gateway_capacity")
        self.assertEqual(
            budget.snapshot()["last_rejection_reason"], "gateway_capacity"
        )
        # Free a slot, then a successful probe resets the diagnostic to "".
        budget.release(tickets[0])
        ok = budget.probe("blocked-out", "other-prov", "other")
        self.assertEqual(ok, "")
        self.assertEqual(budget.last_rejection_reason, "")
        # A successful reserve also resets it.
        reservation = budget.reserve("fresh", "prov", "m")
        self.assertIsNotNone(reservation)
        self.assertEqual(budget.last_rejection_reason, "")
        budget.release(reservation)
        for i, t in enumerate(tickets[1:], start=1):
            budget.release(t)

    def test_controller_refusal_records_shared_reason(self):
        config = make_config()
        budget = self.budget(config)
        a = self.controller(config, budget)
        tickets = [a.acquire(client=f"c{i}", model="m") for i in range(8)]
        self.assertIsNone(a.acquire(client="newcomer", model="m", timeout=0))
        self.assertEqual(budget.last_rejection_reason, "gateway_capacity")
        for i, t in enumerate(tickets):
            a.release(client=f"c{i}", model="m", ticket=t)


class TestConcurrentSharedBudget(SharedBudgetTestBase):
    def test_threads_never_exceed_shared_limit(self):
        limit = 4
        config = make_config(max_concurrent_global=limit)
        budget = self.budget(config)
        controller = self.controller(config, budget)
        threads_count = 32
        barrier = threading.Barrier(threads_count)
        peak = 0
        peak_lock = threading.Lock()
        results = []

        def worker(index: int):
            nonlocal peak
            barrier.wait()
            ticket = controller.acquire(client=f"c{index}", model="m", timeout=5.0)
            if ticket is None:
                results.append((index, None))
                return
            with peak_lock:
                current = budget.gateway_active
                if current > peak:
                    peak = current
            results.append((index, ticket))

        threads = [
            threading.Thread(target=worker, args=(i,)) for i in range(threads_count)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertLessEqual(peak, limit)
        # With limit 4 and 32 racers, the peak actually reached the limit
        # (a test that never contended would be worthless).
        self.assertEqual(peak, limit)
        admitted = [(index, ticket) for index, ticket in results if ticket is not None]
        # Every admitted ticket is accounted exactly once; after releasing
        # them all, the budget is empty.
        for index, ticket in admitted:
            controller.release(client=f"c{index}", model="m", ticket=ticket)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(budget.accounting_anomalies, 0)


if __name__ == "__main__":
    unittest.main()
