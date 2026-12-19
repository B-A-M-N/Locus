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
from dataclasses import FrozenInstanceError, replace

from gateway.admission_policy import (
    AdmissionPolicySnapshot,
    evaluate_admission_policy,
)
from gateway.admission import (
    MAX_BUDGET_CLIENT_KEY_LENGTH,
    MAX_BUDGET_TRACKED_ACCOUNTS,
    MAX_BUDGET_TRACKED_CLIENTS,
    MAX_BUDGET_TRACKED_MODELS,
    AdmissionController,
    AdmissionCoordinator,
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


class TestAdmissionPolicySnapshot(unittest.TestCase):
    def test_first_rejection_preserves_hierarchical_order(self):
        snapshot = AdmissionPolicySnapshot(
            gateway_active=0, gateway_limit=1,
            provider_active=0, provider_limit=1,
            client_active=0, client_limit=1,
            client_rpm_count=0, client_rpm_limit=0,
            client_spend=0.0, client_spend_limit=0.0,
            account_active=0, account_limit=0,
            credential_active=0, credential_limit=0,
            has_credential=False,
        )
        self.assertEqual(
            evaluate_admission_policy(replace(snapshot, gateway_active=1)),
            "gateway_capacity",
        )
        self.assertEqual(
            evaluate_admission_policy(replace(
                snapshot, provider_active=1)),
            "provider_capacity",
        )
        self.assertEqual(
            evaluate_admission_policy(replace(snapshot, client_active=1)),
            "client_capacity",
        )
        self.assertEqual(
            evaluate_admission_policy(replace(
                snapshot, client_rpm_count=1, client_rpm_limit=1)),
            "client_rate_limit",
        )
        self.assertEqual(
            evaluate_admission_policy(replace(
                snapshot, client_spend=1.0, client_spend_limit=1.0)),
            "client_spend_limit",
        )
        self.assertEqual(
            evaluate_admission_policy(replace(
                snapshot, account_active=1, account_limit=1)),
            "account_capacity",
        )
        self.assertEqual(
            evaluate_admission_policy(replace(
                snapshot, has_credential=True,
                credential_active=1, credential_limit=1)),
            "credential_capacity",
        )

    def test_snapshot_is_immutable_and_logical_retries_skip_rpm(self):
        snapshot = AdmissionPolicySnapshot(
            gateway_active=0, gateway_limit=1,
            provider_active=0, provider_limit=0,
            client_active=0, client_limit=1,
            client_rpm_count=8, client_rpm_limit=1,
            client_spend=0.0, client_spend_limit=0.0,
            account_active=0, account_limit=0,
            credential_active=0, credential_limit=0,
            has_credential=False, skip_rpm_count=True,
        )
        self.assertEqual(evaluate_admission_policy(snapshot), "")
        with self.assertRaises(FrozenInstanceError):
            snapshot.client_limit = 10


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


class TestSharedReleaseFailureConsistency(SharedBudgetTestBase):
    """A failed shared release must leave a retryable ownership state."""

    def _admitted(self):
        config = make_config(max_concurrent_global=1,
                             max_concurrent_per_client=1,
                             max_concurrent_per_model=1)
        budget = self.budget(config)
        controller = self.controller(config, budget)
        ticket = controller.acquire(client="release-fixture", model="m")
        self.assertIsNotNone(ticket)
        return controller, budget, ticket

    def test_shared_release_failure_before_commit_can_be_retried(self):
        controller, budget, ticket = self._admitted()
        original_release = budget.release

        def fail_before_commit(_reservation):
            raise RuntimeError("injected failure before shared release")

        budget.release = fail_before_commit
        try:
            with self.assertRaisesRegex(RuntimeError, "before shared release"):
                controller.release(client="release-fixture", model="m",
                                   ticket=ticket)
        finally:
            budget.release = original_release

        self.assertFalse(getattr(ticket, "_released", False))
        self.assertFalse(ticket._shared_reservation._released)
        self.assertEqual(controller._active_count, 1)
        self.assertEqual(budget.gateway_active, 1)

        controller.release(client="release-fixture", model="m", ticket=ticket)
        self.assertTrue(ticket._released)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(controller._accounting_anomalies, 0)
        self.assertEqual(budget.accounting_anomalies, 0)

    def test_peer_wakeup_exception_does_not_suppress_other_waiters(self):
        config = make_config(max_concurrent_global=1,
                             max_concurrent_per_client=4,
                             max_queue_size=4)
        budget = self.budget(config)
        owner = self.controller(config, budget)
        broken_peer = self.controller(config, budget)
        healthy_peer = self.controller(config, budget)
        active = owner.acquire(client="owner", model="m")
        broken_wait = broken_peer.request_admission(
            client="broken", model="m", timeout=5)
        healthy_wait = healthy_peer.request_admission(
            client="healthy", model="m", timeout=5)
        self.assertFalse(broken_wait.is_set())
        self.assertFalse(healthy_wait.is_set())

        original_wake = broken_peer._wake_from_shared_release
        broken_peer._wake_from_shared_release = lambda: (_ for _ in ()).throw(
            RuntimeError("injected peer notification failure"))
        try:
            owner.release(client="owner", model="m", ticket=active)
        finally:
            broken_peer._wake_from_shared_release = original_wake

        # The faulting peer does not abort the fanout; a healthy peer still
        # receives and claims the one newly freed shared slot.
        self.assertTrue(healthy_wait.is_set())
        self.assertFalse(broken_wait.is_set())
        self.assertEqual(budget.gateway_active, 1)
        self.assertEqual(budget.snapshot()["wake_failures"], 1)

        healthy_peer.release(
            client="healthy", model="m", ticket=healthy_wait)
        self.assertTrue(broken_wait.is_set())
        broken_peer.release(client="broken", model="m", ticket=broken_wait)
        self.assertEqual(budget.gateway_active, 0)

    def test_dispatcher_exception_still_wakes_releasing_controller_queue(self):
        config = make_config(max_concurrent_global=1,
                             max_concurrent_per_client=4,
                             max_queue_size=4)
        budget = self.budget(config)
        owner = self.controller(config, budget)
        peer = self.controller(config, budget)
        active = owner.acquire(client="owner", model="m")
        own_wait = owner.request_admission(
            client="own-wait", model="m", timeout=5)
        peer_wait = peer.request_admission(
            client="peer-wait", model="m", timeout=5)
        original_dispatch = budget.wake_waiters

        def fail_dispatcher(*, exclude=None):
            raise RuntimeError("injected shared wake dispatcher failure")

        budget.wake_waiters = fail_dispatcher
        try:
            # Release is committed, so notification failure is not reported
            # as a failed release and cannot suppress this controller's wake.
            owner.release(client="owner", model="m", ticket=active)
        finally:
            budget.wake_waiters = original_dispatch

        self.assertTrue(own_wait.is_set())
        self.assertFalse(peer_wait.is_set())
        self.assertEqual(budget.gateway_active, 1)
        self.assertEqual(budget.snapshot()["wake_failures"], 1)
        owner.release(client="own-wait", model="m", ticket=own_wait)
        self.assertTrue(peer_wait.is_set())
        peer.release(client="peer-wait", model="m", ticket=peer_wait)
        self.assertEqual(budget.gateway_active, 0)

    def test_shared_release_post_commit_error_finishes_local_release(self):
        controller, budget, ticket = self._admitted()
        original_release = budget.release

        def fail_after_commit(reservation):
            original_release(reservation)
            raise RuntimeError("injected notification failure after commit")

        budget.release = fail_after_commit
        try:
            controller.release(client="release-fixture", model="m",
                               ticket=ticket)
        finally:
            budget.release = original_release

        self.assertTrue(ticket._released)
        self.assertIsNone(ticket._shared_reservation)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(controller._accounting_anomalies, 0)
        self.assertEqual(budget.accounting_anomalies, 0)

    def test_partial_counter_update_rolls_back_before_retry(self):
        config = make_config(max_concurrent_global=2,
                             max_concurrent_per_client=2,
                             max_concurrent_per_model=2)
        budget = self.budget(config)
        controller = self.controller(config, budget)
        first = controller.acquire(client="release-fixture", model="m")
        second = controller.acquire(client="release-fixture", model="m")
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        before = budget.snapshot()

        class FailOneModelDecrement(dict):
            failed = False

            def __setitem__(self, key, value):
                if not self.failed:
                    self.failed = True
                    raise RuntimeError("injected mid-release counter failure")
                return super().__setitem__(key, value)

        original_models = budget._active_by_model
        budget._active_by_model = FailOneModelDecrement(original_models)
        with self.assertRaisesRegex(RuntimeError, "mid-release"):
            controller.release(client="release-fixture", model="m",
                               ticket=first)

        after_fault = budget.snapshot()
        self.assertEqual(after_fault["gateway_wide"], before["gateway_wide"])
        self.assertEqual(after_fault["active_by_model"], before["active_by_model"])
        self.assertFalse(getattr(first, "_released", False))
        self.assertEqual(controller._active_count, 2)

        controller.release(client="release-fixture", model="m", ticket=first)
        controller.release(client="release-fixture", model="m", ticket=second)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(budget.accounting_anomalies, 0)

    def test_a_rollback_that_itself_fails_still_holds_the_gateway_slot(self):
        """A release whose ROLLBACK fails must not free the gateway slot.

        The release rollback restores the counters the release had
        already decremented. If that restore itself raises, the
        hierarchy is left PARTIALLY released: the gateway-wide slot
        freed while the dimension counters stay held. The gateway-wide
        ceiling then under-counts by one, so the next request is
        admitted past the configured limit -- and the divergence is
        silent.
        """
        config = make_config(max_concurrent_global=2,
                             max_concurrent_per_client=2,
                             max_concurrent_per_model=2)
        budget = self.budget(config)
        controller = self.controller(config, budget)
        ticket = controller.acquire(client="release-fixture", model="m")
        self.assertIsNotNone(ticket)
        before = budget.snapshot()

        class AlwaysFailModelTable(dict):
            def __setitem__(self, key, value):
                raise RuntimeError("injected persistent counter failure")

            def pop(self, key, *args):
                raise RuntimeError("injected persistent counter failure")

        budget._active_by_model = AlwaysFailModelTable(
            budget._active_by_model)
        with self.assertRaisesRegex(RuntimeError, "persistent counter"):
            controller.release(client="release-fixture", model="m",
                               ticket=ticket)

        after = budget.snapshot()
        # The gateway-wide slot is NOT freed by a release that failed:
        # freeing it while the dimension counters stay held admits one
        # request more than the ceiling allows.
        self.assertEqual(after["gateway_wide"], before["gateway_wide"])
        self.assertEqual(after["active_by_model"], before["active_by_model"])
        self.assertEqual(after["active_by_client"], before["active_by_client"])
        # The divergence is reported, not silent.
        self.assertGreaterEqual(budget.accounting_anomalies, 1)
        # The reservation was not committed, so it is still releasable.
        self.assertFalse(getattr(ticket, "_released", False))

    def test_failed_release_restores_half_open_probe_ownership(self):
        config = make_config(max_concurrent_global=2,
                             max_concurrent_per_client=2,
                             max_concurrent_per_model=2)
        budget = self.budget(config)
        controller = self.controller(config, budget)
        route = controller._route("m")
        route.state = "HALF_OPEN"
        route.half_open_probes = 0
        ticket = controller.acquire(client="probe", model="m", timeout=0)
        self.assertIsNotNone(ticket)
        self.assertTrue(ticket._recovery_probe)
        self.assertEqual(route.half_open_probes, 1)

        class FailOnce(dict):
            failed = False

            def __setitem__(self, key, value):
                if not self.failed:
                    self.failed = True
                    raise RuntimeError("injected release update failure")
                return super().__setitem__(key, value)

        controller._active_by_priority = FailOnce(
            controller._active_by_priority)
        with self.assertRaisesRegex(RuntimeError, "release update failure"):
            controller.release(client="probe", model="m", ticket=ticket)

        self.assertFalse(getattr(ticket, "_released", False))
        self.assertTrue(ticket._recovery_probe)
        self.assertEqual(route.half_open_probes, 1)
        self.assertEqual(controller._active_count, 1)
        self.assertEqual(budget.gateway_active, 1)

        controller.release(client="probe", model="m", ticket=ticket)
        self.assertTrue(getattr(ticket, "_released", False))
        self.assertFalse(ticket._recovery_probe)
        self.assertEqual(route.half_open_probes, 0)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(budget.gateway_active, 0)

    def test_local_counter_failure_rolls_back_before_shared_release(self):
        config = make_config(max_concurrent_global=2,
                             max_concurrent_per_client=2,
                             max_concurrent_per_model=2)
        budget = self.budget(config)
        controller = self.controller(config, budget)
        first = controller.acquire(client="local-fixture", model="m")
        second = controller.acquire(client="local-fixture", model="m")

        class FailOneLocalModelDecrement(dict):
            failed = False

            def __setitem__(self, key, value):
                if not self.failed:
                    self.failed = True
                    raise RuntimeError("injected local counter failure")
                return super().__setitem__(key, value)

        controller._active_by_model = FailOneLocalModelDecrement(
            controller._active_by_model)
        with self.assertRaisesRegex(RuntimeError, "local counter failure"):
            controller.release(client="local-fixture", model="m", ticket=first)

        self.assertEqual(controller._active_count, 2)
        self.assertEqual(budget.gateway_active, 2)
        self.assertFalse(getattr(first, "_released", False))
        self.assertFalse(first._shared_reservation._released)

        controller.release(client="local-fixture", model="m", ticket=first)
        controller.release(client="local-fixture", model="m", ticket=second)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(controller._accounting_anomalies, 0)
        self.assertEqual(budget.accounting_anomalies, 0)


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
                budget._scoped_client_key(
                    a._provider_id, a.account, "alice")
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
        self.assertFalse(any(
            key.endswith(budget._SCOPE_SEP + "newcomer")
            for key in snapshot["active_by_client"]))
        self.assertEqual(snapshot["active_by_model"], {
            budget._scoped_model_key(a._provider_id, a.account, "m"): 8})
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
        self.assertFalse(any(
            key.endswith(budget._SCOPE_SEP + "newcomer")
            for key in snapshot["active_by_client"]))
        self.assertEqual(snapshot["active_by_model"], {
            budget._scoped_model_key("prov", "", "m"): 8})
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
        self.assertEqual(snapshot["active_by_client"].get(
            budget._scoped_client_key("prov", "", "live-client")), 1)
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

    def test_ticketed_attempts_consume_one_rpm_unit(self):
        """Three physical attempts on one logical ticket: 1 RPM unit.

        ``begin_logical_request`` consumes the quota unit; each
        ticketed ``decide`` records a physical observation without
        consuming another, so retries never amplify the rate quota --
        while remaining fully visible in attempt accounting.
        """
        config = make_config()
        config = type(config)(**{
            **{f.name: getattr(config, f.name)
               for f in config.__dataclass_fields__.values()},
            "client_quotas": {"alice": {"max_requests_per_minute": 2}},
        })
        budget = self.budget(config)
        before_physical = budget.snapshot()["physical_attempts_total"]
        logical = budget.begin_logical_request("alice", "prov", "m")
        self.assertIsNotNone(logical)
        tickets = []
        for _ in range(3):
            decision = budget.decide(
                "alice", "prov", "m", logical=logical)
            self.assertIsNotNone(decision.reservation)
            self.assertEqual(decision.rejection_reason, "")
            tickets.append(decision.reservation)
        self.assertEqual(logical.attempts, 3)
        self.assertEqual(
            budget.snapshot()["physical_attempts_total"] - before_physical,
            3)
        for ticket in tickets:
            budget.release(ticket)
        # Only one RPM unit was consumed: a second logical request is
        # allowed, the third is refused.
        self.assertIsNotNone(budget.begin_logical_request("alice", "prov", "m"))
        self.assertIsNone(budget.begin_logical_request("alice", "prov", "m"))
        self.assertEqual(
            budget.last_rejection_reason, "client_rate_limit")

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
        self.assertEqual(snapshot["active_by_account"].get(
            budget._account_key(config.provider_id, "billing-acct-1")), 2)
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
        self.assertEqual(snapshot["active_by_client"], {
            budget._scoped_client_key("prov", "billing-acct-1", "c0"): 1})
        self.assertEqual(snapshot["active_by_provider"], {"prov": 1})
        self.assertEqual(snapshot["active_by_model"], {
            budget._scoped_model_key("prov", "billing-acct-1", "m"): 1})
        self.assertEqual(snapshot["active_by_account"], {
            budget._account_key("prov", "billing-acct-1"): 1})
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
        self.assertEqual(snapshot["active_by_model"], {
            budget._scoped_model_key(a._provider_id, a.account, "m"): 1})
        self.assertFalse(any(
            key.endswith(budget._SCOPE_SEP + "c1")
            for key in snapshot["active_by_client"]))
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
                         {budget._account_key(config.provider_id, "acct-x"): 1,
                          budget._account_key(config.provider_id, "acct-y"): 1})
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
        self.assertEqual(snapshot["active_by_account"].get(
            budget._account_key("prov", "live-acct")), 1)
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
                         {budget._account_key(config.provider_id, ""): 1})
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


class TestAdmissionDecisionAtomicity(SharedBudgetTestBase):
    """Decisions carry their own reason; anomaly counts are exact.

    Guards the free-threading requirement: no request-specific reason
    may be reconstructed from the shared last-error diagnostic, and no
    read-modify-write anomaly increment may be lost when threads
    collide without the GIL.
    """

    def test_decide_success_shape(self):
        budget = self.budget()
        decision = budget.decide("c0", "prov", "m")
        self.assertIsNotNone(decision.reservation)
        self.assertEqual(decision.rejection_reason, "")
        self.assertEqual(decision.rejection_scope, "")
        budget.release(decision.reservation)

    def test_contended_decide_returns_own_reason(self):
        budget = self.budget(make_config(max_concurrent_global=1))
        barrier = threading.Barrier(2)
        decisions = []

        def attempt(client):
            barrier.wait(timeout=5)
            decisions.append((client, budget.decide(client, "prov", "m")))

        threads = [threading.Thread(target=attempt, args=(c,))
                   for c in ("a", "b")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        winners = [c for c, d in decisions if d.reservation is not None]
        losers = [d for _c, d in decisions if d.reservation is None]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(losers), 1)
        # The loser's reason traveled with its own decision object --
        # no post-hoc read of a shared field another thread could have
        # overwritten.
        self.assertEqual(losers[0].rejection_reason, "gateway_capacity")
        self.assertEqual(losers[0].rejection_scope, "gateway")
        budget.release(
            next(d.reservation for _c, d in decisions
                 if d.reservation is not None))

    def test_concurrent_double_release_counts_exactly(self):
        budget = self.budget()
        before = budget.accounting_anomalies
        ticket = budget.decide("c0", "prov", "m").reservation
        self.assertIsNotNone(ticket)
        threads_count = 16
        barrier = threading.Barrier(threads_count)

        def release_all():
            barrier.wait(timeout=5)
            budget.release(ticket)

        threads = [threading.Thread(target=release_all)
                   for _ in range(threads_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        # Exactly one effective release; every redundant release is
        # counted, none lost to a torn read-modify-write.
        self.assertEqual(
            budget.accounting_anomalies - before, threads_count - 1)
        self.assertEqual(
            budget.snapshot()["gateway_wide"]["active"], 0)

    def test_same_model_name_on_two_providers_is_isolated(self):
        budget = self.budget(make_config(max_concurrent_global=8))
        first = budget.decide("c0", "prov-a", "m")
        second = budget.decide("c1", "prov-b", "m")
        self.assertIsNotNone(first.reservation)
        self.assertIsNotNone(second.reservation)
        snapshot = budget.snapshot()
        self.assertEqual(
            snapshot["active_by_model"].get(
                budget._scoped_model_key("prov-a", "", "m")), 1)
        self.assertEqual(
            snapshot["active_by_model"].get(
                budget._scoped_model_key("prov-b", "", "m")), 1)
        budget.release(first.reservation)
        budget.release(second.reservation)

    def test_same_client_allowance_is_gateway_wide(self):
        budget = self.budget(make_config(max_concurrent_per_client=1))
        on_meta = budget.decide("muse-code", "meta", "muse-spark")
        self.assertIsNotNone(on_meta.reservation)
        # A second route cannot multiply the same principal's allowance.
        on_jev = budget.decide("muse-code", "openrouter", "jev")
        self.assertIsNone(on_jev.reservation)
        self.assertEqual(on_jev.rejection_reason, "client_capacity")
        denied = budget.decide("muse-code", "meta", "muse-spark")
        self.assertIsNone(denied.reservation)
        self.assertEqual(denied.rejection_reason, "client_capacity")
        self.assertEqual(denied.rejection_scope, "client")
        budget.release(on_meta.reservation)

    def test_provider_limit_enforced_per_provider(self):
        config = make_config(max_concurrent_global=8)
        config = type(config)(**{
            **{f.name: getattr(config, f.name)
               for f in config.__dataclass_fields__.values()},
            "provider_limits": {"prov-a": 2},
        })
        budget = self.budget(config)
        first = budget.decide("c0", "prov-a", "m")
        second = budget.decide("c1", "prov-a", "m")
        self.assertIsNotNone(first.reservation)
        self.assertIsNotNone(second.reservation)
        # Third concurrent dispatch on prov-a is refused with its own
        # scope and reason -- while prov-b is unaffected.
        denied = budget.decide("c2", "prov-a", "m")
        self.assertIsNone(denied.reservation)
        self.assertEqual(denied.rejection_reason, "provider_capacity")
        self.assertEqual(denied.rejection_scope, "provider")
        other = budget.decide("c3", "prov-b", "m")
        self.assertIsNotNone(other.reservation)
        for ticket in (first.reservation, second.reservation,
                       other.reservation):
            budget.release(ticket)

    def test_unconfigured_provider_stays_tracked_only(self):
        budget = self.budget(make_config(max_concurrent_global=8))
        tickets = [budget.decide(f"c{i}", "prov", "m") for i in range(8)]
        self.assertTrue(all(t.reservation is not None for t in tickets))
        for ticket in tickets:
            budget.release(ticket.reservation)

    def test_concurrent_release_none_counts_exactly(self):
        budget = self.budget()
        before = budget.accounting_anomalies
        threads_count = 16
        barrier = threading.Barrier(threads_count)

        def release_none():
            barrier.wait(timeout=5)
            budget.release(None)

        threads = [threading.Thread(target=release_none)
                   for _ in range(threads_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(
            budget.accounting_anomalies - before, threads_count)


class _CoordinatorHost(AdmissionCoordinator):
    """Minimal AdmissionCoordinator host: real controller mechanics."""

    def __init__(self, controller):
        self._controller = controller
        self.config = controller.config
        self.log_file_handle = None
        self.log_lock = threading.Lock()

    def _ctl(self):
        return self._controller

    def _client_is_disconnected(self):
        return False

    def _report_log_failure(self, exc):
        pass


def _rpm_config(**overrides):
    from gateway.config import GatewayConfig
    base = dict(
        max_concurrent_global=64,
        max_concurrent_per_client=64,
        max_concurrent_per_model=64,
        max_queue_size=256,
        max_queued_per_client=256,
        max_client_history=64,
    )
    base.update(overrides)
    return GatewayConfig(**base)


class TestProductionLogicalRPMWiring(SharedBudgetTestBase):
    """P1-10: the production admission path consumes one RPM unit per
    logical request, not per physical attempt."""

    def _wired(self, quotas):
        from gateway.admission import AdmissionController
        config = _rpm_config(client_quotas=quotas)
        budget = SharedAdmissionBudget.from_config(config)
        controller = AdmissionController(config, shared_budget=budget)
        return budget, controller, _CoordinatorHost(controller)

    def _admit_release(self, host, client, model, logical, priority=1):
        import unittest.mock
        from gateway.observability.logentry import RequestLogEntry
        ticket = host._admit_request(
            RequestLogEntry(), client, priority, model, 5.0,
            result_diagnostic={}, logical=logical)
        self.assertIsNotNone(ticket)
        host._ctl().release(
            client, priority, model, ticket=ticket)
        return ticket

    def test_wait_hook_failure_withdraws_ticket_and_releases_waiter_permit(self):
        from gateway.admission import AdmissionController
        from gateway.observability.logentry import RequestLogEntry

        controller = AdmissionController(_rpm_config(max_concurrent_global=1))
        host = _CoordinatorHost(controller)
        held = controller.acquire("holder", model="m", timeout=1)
        self.assertIsNotNone(held)
        permit = {"held": False, "finished": False}

        def failing_hook(*, controller, ticket):
            permit["held"] = True
            raise RuntimeError("injected waiter accounting failure")

        def finished_hook():
            permit["held"] = False
            permit["finished"] = True

        host._on_admission_wait = failing_hook
        host._on_admission_wait_finished = finished_hook
        errors = []

        def wait_request():
            try:
                host._admit_request(
                    RequestLogEntry(), "waiter", 1, "m", 1.0,
                    result_diagnostic={})
            except Exception as exc:
                errors.append(exc)

        waiter = threading.Thread(target=wait_request)
        waiter.start()
        deadline = time.monotonic() + 1
        while not controller._queue and time.monotonic() < deadline:
            time.sleep(0.001)
        waiter.join(timeout=1)
        self.assertFalse(waiter.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertFalse(controller._queue)
        self.assertEqual(controller.get_status()["queued"], 0)
        self.assertEqual(controller.get_status()["active_upstream"], 1)
        self.assertFalse(permit["held"])
        self.assertTrue(permit["finished"])
        controller.release("holder", 1, "m", ticket=held)
        self.assertEqual(controller.get_status()["active_upstream"], 0)

    def test_three_attempts_one_rpm_unit(self):
        budget, controller, host = self._wired(
            {"alice": {"max_requests_per_minute": 2}})
        logical = budget.begin_logical_request(
            "alice", provider=controller._provider_id,
            model="m", account=controller.account)
        self.assertIsNotNone(logical)
        for _ in range(3):
            self._admit_release(host, "alice", "m", logical)
        self.assertEqual(logical.attempts, 3)
        # Only one RPM unit consumed: a second logical request is
        # allowed, the third is refused.
        second = budget.begin_logical_request(
            "alice", provider=controller._provider_id,
            model="m", account=controller.account)
        self.assertIsNotNone(second)
        third = budget.begin_logical_request(
            "alice", provider=controller._provider_id,
            model="m", account=controller.account)
        self.assertIsNone(third)
        self.assertEqual(
            budget.last_rejection_reason, "client_rate_limit")

    def test_unticketed_attempts_count_each(self):
        """Legacy path preserved: no ticket means per-attempt RPM."""
        budget, controller, host = self._wired(
            {"alice": {"max_requests_per_minute": 2}})
        self._admit_release(host, "alice", "m", None)
        self._admit_release(host, "alice", "m", None)
        import unittest.mock
        from gateway.observability.logentry import RequestLogEntry
        entry = RequestLogEntry()
        diagnostic = {}
        refused = host._admit_request(
            entry, "alice", 1, "m", 5.0,
            result_diagnostic=diagnostic, logical=None)
        self.assertIsNone(refused)
        self.assertFalse(entry.entered_queue)
        self.assertTrue(entry.admission_denied)
        self.assertEqual(entry.queue_wait_ms, 0.0)
        self.assertEqual(entry.queue_rejection_reason, "client_rate_limit")

    def test_queue_wait_never_exceeds_admission_wait(self):
        """Queue exposure is a SUBSET of admission acquisition, so the
        reported queue wait can never exceed the reported admission wait.

        Both figures are wall-clock measurements taken after the admission
        completes. Reading the two clocks in the wrong order let a
        scheduling gap between the reads inflate ``queue_wait_ms`` past
        ``admission_wait_ms`` -- an impossible ordering that intermittently
        failed the evidence assertions above.
        """
        from gateway.admission import AdmissionController
        from gateway.observability.logentry import RequestLogEntry

        controller = AdmissionController(_rpm_config(max_concurrent_global=1))
        host = _CoordinatorHost(controller)
        held = controller.acquire("holder", model="m", timeout=1)
        self.assertIsNotNone(held)
        entry = RequestLogEntry()
        result = []
        waiter = threading.Thread(target=lambda: result.append(
            host._admit_request(entry, "waiter", 1, "m", 2.0,
                                result_diagnostic={})))
        waiter.start()
        deadline = time.monotonic() + 1
        while not getattr(controller, "_queue", ()) and time.monotonic() < deadline:
            time.sleep(0.001)
        self.assertTrue(controller._queue)
        time.sleep(0.02)
        controller.release("holder", 1, "m", ticket=held)
        waiter.join(timeout=2)

        self.assertFalse(waiter.is_alive())
        self.assertEqual(len(result), 1)
        self.assertIsNotNone(result[0])
        self.assertTrue(entry.entered_queue)
        queue_wait_ms = float(entry.queue_wait_ms or 0.0)
        self.assertGreaterEqual(
            float(entry.admission_wait_ms), queue_wait_ms,
            "queue exposure exceeded the admission wait that contains it")
        controller.release("waiter", 1, "m", ticket=result[0])

    def test_queue_wait_never_exceeds_admission_wait_under_injected_clock(self):
        """The subset invariant must survive an INJECTED controller clock.

        ``AdmissionController`` accepts an injectable ``clock`` so admission
        deadlines, cooldowns and queue timing are deterministic under test.
        The controller records the queue-entry instant with THAT clock, so
        the queue wait can only be measured against it. If the admission
        wait is measured against a different clock (``time.monotonic()``),
        the two figures are not comparable and the queue wait can exceed
        the admission wait that contains it -- an impossible ordering, and
        one that a deterministic harness (which advances its own clock)
        produces immediately.

        Both figures must therefore be taken in ONE clock domain.
        """
        from gateway.admission import AdmissionController
        from gateway.observability.logentry import RequestLogEntry

        # A deterministic harness clock with its own epoch, advanced by the
        # test to simulate time spent waiting in the queue.
        now = [100.0]
        controller = AdmissionController(
            _rpm_config(max_concurrent_global=1), clock=lambda: now[0])
        host = _CoordinatorHost(controller)
        held = controller.acquire("holder", model="m", timeout=1)
        self.assertIsNotNone(held)
        entry = RequestLogEntry()
        result = []
        waiter = threading.Thread(target=lambda: result.append(
            host._admit_request(entry, "waiter", 1, "m", 10.0,
                                result_diagnostic={})))
        waiter.start()
        deadline = time.monotonic() + 1
        while not getattr(controller, "_queue", ()) and time.monotonic() < deadline:
            time.sleep(0.001)
        self.assertTrue(controller._queue)
        # Three seconds of queue exposure on the injected clock. The real
        # elapsed wall time here is a few milliseconds.
        now[0] += 3.0
        controller.release("holder", 1, "m", ticket=held)
        waiter.join(timeout=2)

        self.assertFalse(waiter.is_alive())
        self.assertEqual(len(result), 1)
        self.assertIsNotNone(result[0])
        self.assertTrue(entry.entered_queue)
        queue_wait_ms = float(entry.queue_wait_ms or 0.0)
        self.assertGreater(
            queue_wait_ms, 1000.0,
            "the injected clock did not drive the queue wait measurement")
        self.assertGreaterEqual(
            float(entry.admission_wait_ms), queue_wait_ms,
            "queue exposure exceeded the admission wait that contains it")
        controller.release("waiter", 1, "m", ticket=result[0])

    def test_queue_evidence_starts_only_after_actual_queue_insertion(self):
        from gateway.admission import AdmissionController
        from gateway.observability.logentry import RequestLogEntry

        controller = AdmissionController(_rpm_config(max_concurrent_global=1))
        host = _CoordinatorHost(controller)
        held = controller.acquire("holder", model="m", timeout=1)
        self.assertIsNotNone(held)
        entry = RequestLogEntry()
        result = []
        waiter = threading.Thread(target=lambda: result.append(
            host._admit_request(entry, "waiter", 1, "m", 2.0,
                                result_diagnostic={})))
        waiter.start()
        deadline = time.monotonic() + 1
        while not getattr(controller, "_queue", ()) and time.monotonic() < deadline:
            time.sleep(0.001)
        self.assertTrue(controller._queue)
        time.sleep(0.02)
        controller.release("holder", 1, "m", ticket=held)
        waiter.join(timeout=2)

        self.assertFalse(waiter.is_alive())
        self.assertEqual(len(result), 1)
        self.assertIsNotNone(result[0])
        self.assertTrue(entry.entered_queue)
        self.assertFalse(entry.admission_denied)
        self.assertGreaterEqual(entry.queue_wait_ms, 15)
        self.assertGreaterEqual(entry.admission_wait_ms, entry.queue_wait_ms)
        controller.release("waiter", 1, "m", ticket=result[0])

    def test_client_rpm_is_global_across_providers(self):
        budget = self.budget(_rpm_config(
            client_quotas={"alice": {"max_requests_per_minute": 1}}))
        first = budget.begin_logical_request(
            "alice", provider="prov-a", model="m", account="")
        self.assertIsNotNone(first)
        # One configured client quota applies across provider routes.
        other = budget.begin_logical_request(
            "alice", provider="prov-b", model="m", account="")
        self.assertIsNone(other)
        again = budget.begin_logical_request(
            "alice", provider="prov-a", model="m", account="")
        self.assertIsNone(again)

    def test_begin_refusal_reasons_preserved(self):
        budget = self.budget(_rpm_config(
            client_quotas={"alice": {"max_requests_per_minute": 1}}))
        self.assertIsNotNone(
            budget.begin_logical_request("alice", "prov", "m", ""))
        self.assertIsNone(
            budget.begin_logical_request("alice", "prov", "m", ""))
        self.assertEqual(
            budget.last_rejection_reason, "client_rate_limit")


if __name__ == "__main__":
    unittest.main()
