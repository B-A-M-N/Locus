"""WP-B admission fairness and isolation regression tests.

Scope: admission admission fairness and isolation -- a saturated provider must
not indefinitely block an independently eligible provider, capacity must be
conserved across exceptional paths, and model/provider names must never grant
or suppress priority.

Coverage note (evidence, not speculation): five of the six mandated scenarios
were already satisfied by the integrated base commit (Worker A's ingress /
execution pool separation in gateway/runtime/server.py, and the shared-budget
rotating wake cursor). Those are pinned here as *deterministic*, barrier-based
confirmatory tests with an explicit documented bound. The genuine gap found on
the current code -- a mid-``_admit`` local-bookkeeping exception leaking the
committed shared reservation and local counters -- is the failing-first test
in :class:`TestAdmitExceptionConservation` and is fixed in
``gateway/admission_reservation.py``.

All tests are synthetic / mock-provider; no live provider traffic.
"""
from __future__ import annotations

import os
import sys
import threading
import time
import unittest
from types import SimpleNamespace

_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from gateway.admission import (
    AdmissionController, SharedAdmissionBudget, set_gateway_draining,
)
from gateway.config import GatewayConfig, RouteContext


def _config(**overrides) -> GatewayConfig:
    base = dict(
        upstream="http://127.0.0.1:1",
        max_concurrent_global=4,
        max_concurrent_per_client=16,
        max_concurrent_per_model=16,
        max_queue_size=256,
        max_queued_per_client=32,
        max_queue_wait_seconds=9.0,
        provider_limits={"A": 1, "B": 1, "C": 1},
        environment_providers={"A": "A", "B": "B", "C": "C"},
        log_enabled=False,
    )
    base.update(overrides)
    return GatewayConfig(**base)


class _FakeClock:
    """Deterministic monotonic clock so admission tests need no wall-time."""

    def __init__(self, start: float = 1000.0):
        self._t = start

    def __call__(self) -> float:
        return self._t

    def advance(self, delta: float) -> None:
        self._t += delta


class _SharedFleet:
    """Builds a shared budget plus one controller per named provider."""

    PROVIDERS = ("A", "B", "C")

    def __init__(self, config: GatewayConfig, clock=None):
        self.config = config
        self.clock = clock
        self.budget = SharedAdmissionBudget.from_config(config, clock=clock)
        self.controllers = {}
        for p in self.PROVIDERS:
            self.controllers[p] = AdmissionController(
                config,
                route=RouteContext(p, config.upstream, "/"),
                shared_budget=self.budget,
                account=p,
                clock=clock,
            )

    def close(self) -> None:
        for c in self.controllers.values():
            c.close()


def setUpModule():
    set_gateway_draining(False)


def tearDownModule():
    set_gateway_draining(False)


# ===========================================================================
# Genuine defect (failing-first) locality note.
# ===========================================================================
# The one gap found on the current code was a mid-``_admit`` local-bookkeeping
# exception (inside ``AdmissionReservationMixin._admit``) that stranded the
# already-committed shared reservation and partially-applied local counters:
# ``entry._shared_reservation`` was only bound AFTER the local-mutation block,
# so nothing could ever release the slot and the controller was left
# permanently at capacity. Reproduced failing-first on the pre-fix code:
#
#   injected fault in _record_client_total -> gateway_active=1, active_count=1
#   (both leaked permanently; a fresh acquire was poisoned)
#
# The fix lands in ``gateway/admission_reservation.py``: the shared reservation
# is bound to the ticket BEFORE any local bookkeeping and the post-reservation
# window is transactional -- a failure rolls back all local counters/state and
# releases the shared slot exactly once, so an admission that fails holds
# neither a shared reservation nor a local slot. These conservation tests
# verify the fix and fail deterministically against the pre-fix file.
# ===========================================================================
class TestAdmitExceptionConservation(unittest.TestCase):
    """Fault during ``_admit``'s local bookkeeping must conserve capacity.

    A failure inside ``AdmissionReservationMixin._admit``'s local-mutation
    block must strand neither the already-committed shared reservation nor the
    partially-applied local counters (``entry._shared_reservation`` is bound
    BEFORE the block so the failure path can release it exactly once), leaving
    the controller usable and at zero capacity.
    """

    def _fresh(self, shared: bool = True):
        config = _config(max_concurrent_global=2)
        budget = SharedAdmissionBudget.from_config(config, clock=_FakeClock())
        ctl = AdmissionController(
            config,
            route=RouteContext("A", config.upstream, "/"),
            shared_budget=budget if shared else None,
            account="A",
        )
        return budget, ctl

    @staticmethod
    def _inject_fault(ctl):
        recover = ctl._record_client_total

        class FailOnce:
            def __init__(self):
                self.calls = 0

            def __call__(self, *a, **k):
                self.calls += 1
                if self.calls == 1:
                    raise RuntimeError("injected mid-admission failure")
                return recover(*a, **k)

        ctl._record_client_total = FailOnce()

    def test_shared_admit_exception_does_not_leak(self):
        budget, ctl = self._fresh(shared=True)
        try:
            self._inject_fault(ctl)
            with self.assertRaisesRegex(RuntimeError, "mid-admission"):
                ctl.acquire(client="x", model="m", timeout=1.0)
            self.assertEqual(budget.gateway_active, 0)
            self.assertEqual(ctl._active_count, 0)
            self.assertEqual(ctl._client_inflight.get("x", 0), 0)
            # Controller remains usable after the fault.
            t2 = ctl.acquire(client="y", model="m", timeout=1.0)
            self.assertIsNotNone(t2)
            ctl.release(client="y", model="m", ticket=t2)
            self.assertEqual(budget.gateway_active, 0)
            self.assertEqual(ctl._accounting_anomalies, 0)
        finally:
            ctl.close()

    def test_no_shared_controller_exception_clamps_to_zero(self):
        budget, ctl = self._fresh(shared=False)
        try:
            self._inject_fault(ctl)
            with self.assertRaisesRegex(RuntimeError, "mid-admission"):
                ctl.acquire(client="x", model="m", timeout=1.0)
            self.assertEqual(ctl._active_count, 0)
            self.assertEqual(ctl._client_inflight.get("x", 0), 0)
            t = ctl.acquire(client="y", model="m", timeout=1.0)
            self.assertIsNotNone(t)
            ctl.release(client="y", model="m", ticket=t)
            self.assertEqual(ctl._active_count, 0)
        finally:
            ctl.close()

    def test_rollback_preserves_evicted_client_total_victim(self):
        # F1: a fault AFTER _record_client_total (here in route.begin_attempt)
        # with max_client_history small must not lose the evicted LRU victim:
        # _record_client_total() folds the victim into the OTHER_CLIENT
        # aggregate, and a two-key rollback drops that folded total forever.
        config = _config(max_concurrent_global=4, max_client_history=3)
        budget = SharedAdmissionBudget.from_config(config, clock=_FakeClock())
        ctl = AdmissionController(
            config,
            route=RouteContext("A", config.upstream, "/"),
            shared_budget=budget,
            account="A",
        )
        try:
            for c in ("v1", "v2", "v3"):
                ctl._record_client_total(c)
            before = dict(ctl._client_total)
            self.assertEqual(
                before, {"v1": 1, "v2": 1, "v3": 1},
            )
            route = ctl._route("m")
            original_begin = route.begin_attempt

            def _boom(now):
                raise RuntimeError("route-boom")

            route.begin_attempt = _boom
            try:
                with self.assertRaisesRegex(RuntimeError, "route-boom"):
                    ctl.acquire(client="clientx", model="m", timeout=1.0)
            finally:
                route.begin_attempt = original_begin
            after = dict(ctl._client_total)
            # Every pre-fault entry is still present and the totals reconcile.
            self.assertEqual(after, before)
            self.assertEqual(sum(after.values()), sum(before.values()))
            self.assertEqual(budget.gateway_active, 0)
            self.assertEqual(ctl._active_count, 0)
        finally:
            ctl.close()

    def test_rollback_shared_release_fault_stays_reclaimable(self):
        # F2: a shared_budget.release() fault during rollback must be visible
        # (raised, chained to the admission fault) and must keep the ticket's
        # handle attached so a later release can free the slot -- never
        # swallowed with the handle cleared (which strands the shared slot).
        config = _config(max_concurrent_global=4)
        budget = SharedAdmissionBudget.from_config(config, clock=_FakeClock())
        ctl = AdmissionController(
            config,
            route=RouteContext("A", config.upstream, "/"),
            shared_budget=budget,
            account="A",
        )
        try:
            route = ctl._route("m")
            original_begin = route.begin_attempt

            def _boom(now):
                raise RuntimeError("route-boom")

            route.begin_attempt = _boom
            original_release = budget.release

            def _release_boom(reservation):
                raise RuntimeError("release-boom")

            budget.release = _release_boom
            entry = SimpleNamespace(_shared_reservation=None)
            try:
                with self.assertRaisesRegex(RuntimeError, "release-boom") as cm:
                    ctl._admit("clientx", 1, "m", entry=entry)
            finally:
                route.begin_attempt = original_begin
                budget.release = original_release
            # The admission fault is preserved as the cause, not masked.
            self.assertIsNotNone(cm.exception.__cause__)
            self.assertIn("route-boom", str(cm.exception.__cause__))
            # The slot is still charged, but the handle is retained ...
            self.assertEqual(budget.gateway_active, 1)
            reservation = entry._shared_reservation
            self.assertIsNotNone(reservation)
            self.assertFalse(getattr(reservation, "_released", False))
            # ... so a later release reclaims it.
            budget.release(reservation)
            self.assertTrue(getattr(reservation, "_released", False))
            self.assertEqual(budget.gateway_active, 0)
            # Local state was still rolled back.
            self.assertEqual(ctl._active_count, 0)
            self.assertEqual(ctl._client_inflight.get("clientx", 0), 0)
        finally:
            ctl.close()


# ===========================================================================
# Confirmatory (already-fixed) mandated scenarios, deterministic.
# ===========================================================================
class TestCrossProviderIsolationBound(unittest.TestCase):
    """A saturated provider's allocation must not block an independent peer.

    Documented bound: provider A holds its single slot and has an eligible
    waiter queued; provider B is admitted and transitioned to a held slot
    within ONE capacity release of B's submission -- there is no starvation.
    """

    def test_B_progresses_within_bounded_releases_while_A_saturated(self):
        fleet = _SharedFleet(_config())
        try:
            a1 = fleet.controllers["A"].acquire(
                client="a1", model="m", timeout=1.0)
            self.assertIsNotNone(a1)
            # A is now SATURATED (its provider allocation is fully held) and
            # keeps an eligible backlog queued so it stays contending.
            a2 = fleet.controllers["A"].request_admission(
                client="a2", model="m", timeout=5.0)
            a3 = fleet.controllers["A"].request_admission(
                client="a3", model="m", timeout=5.0)
            self.assertFalse(a2.is_set())
            self.assertFalse(a3.is_set())

            # B is independently eligible: accepted on submission.
            b = fleet.controllers["B"].acquire(
                client="b1", model="m", timeout=1.0)
            self.assertIsNotNone(b, "B must be admitted while A is saturated")
            fleet.controllers["B"].release(client="b1", model="m", ticket=b)

            # A's saturating backlog consumed no global slot: only A1 (1).
            self.assertEqual(fleet.budget.gateway_active, 1)
            fleet.controllers["A"].release(client="a1", model="m", ticket=a1)
            # Bounded drain: A2 admitted on the next release, A3 after A2.
            self.assertTrue(a2.is_set(), "A2 admitted after A1 releases")
            fleet.controllers["A"].release(client="a2", model="m", ticket=a2)
            self.assertTrue(a3.is_set(), "A3 admitted after A2 releases")
            fleet.controllers["A"].release(client="a3", model="m", ticket=a3)
            self.assertEqual(fleet.budget.gateway_active, 0)
        finally:
            fleet.close()

    def test_saturated_provider_queue_consumes_no_global_capacity(self):
        """Queued (never-admitted) saturated-provider work holds no global slot."""
        fleet = _SharedFleet(_config(max_concurrent_global=2))
        try:
            a1 = fleet.controllers["A"].acquire(
                client="a1", model="m", timeout=1.0)
            self.assertIsNotNone(a1)
            a2 = fleet.controllers["A"].request_admission(
                client="a2", model="m", timeout=5.0)
            self.assertFalse(a2.is_set())
            # A1's running slot is the only global consumer.
            self.assertEqual(fleet.budget.gateway_active, 1)
            b = fleet.controllers["B"].acquire(
                client="b1", model="m", timeout=1.0)
            self.assertIsNotNone(b)
            fleet.controllers["B"].release(client="b1", model="m", ticket=b)
            fleet.controllers["A"].release(client="a1", model="m", ticket=a1)
            self.assertTrue(a2.is_set())
            fleet.controllers["A"].release(client="a2", model="m", ticket=a2)
            self.assertEqual(fleet.budget.gateway_active, 0)
        finally:
            fleet.close()


class TestProviderMonopolizationRotation(unittest.TestCase):
    """One provider's continuous queue must not monopolize the shared slot.

    With 3 providers each limited to 1 and a single global slot (maximum
    contention), the shared-budget rotating wake cursor yields an even
    distribution over a bounded deterministic workload. Documented bound:
    over 90 cycles each provider wins exactly 30; max/min ratio <= 1.0.
    """

    def test_three_providers_share_one_slot_fairly(self):
        config = _config(max_concurrent_global=1)
        clock = _FakeClock()
        fleet = _SharedFleet(config, clock=clock)
        providers = ("A", "B", "C")
        try:
            cid = [0]

            def _new(p):
                cid[0] += 1
                return "w_%s_%d" % (p, cid[0])

            running = {"A": ("A_start", fleet.controllers["A"].acquire(
                client="A_start", model="m", timeout=100000.0))}
            pending = {p: fleet.controllers[p].request_admission(
                client=_new(p), model="m", timeout=100000.0) for p in providers}
            wins = {p: 0 for p in providers}
            cycles = 90

            for _ in range(cycles):
                clock.advance(0.001)
                prov, (cl, tkt) = list(running.items())[0]
                fleet.controllers[prov].release(client=cl, model="m", ticket=tkt)
                del running[prov]
                winner = next((p for p in providers if pending[p].is_set()), None)
                self.assertIsNotNone(winner, "freed slot must be granted, not leaked")
                wins[winner] += 1
                running[winner] = (_new(winner), pending[winner])
                pending[winner] = fleet.controllers[winner].request_admission(
                    client=_new(winner), model="m", timeout=100000.0)

            self.assertEqual(wins, {"A": 30, "B": 30, "C": 30},
                             "providers must rotate fairly; got %r" % wins)
            self.assertEqual(fleet.budget.gateway_active, 1)
        finally:
            fleet.close()


class TestWithinControllerClientRotation(unittest.TestCase):
    """Equal effective-priority waiters rotate by client in linear selection."""

    def test_equal_priority_clients_rotate_without_changing_queue_order(self):
        config = _config(
            max_concurrent_global=1,
            max_concurrent_per_client=16,
            max_queue_size=10,
        )
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            holder = ctl.acquire(client="holder", priority=0, model="m")
            self.assertIsNotNone(holder)
            first_a = ctl.request_admission(
                client="client-a", priority=1, timeout=100.0, model="m")
            first_b = ctl.request_admission(
                client="client-b", priority=1, timeout=100.0, model="m")
            second_a = ctl.request_admission(
                client="client-a", priority=1, timeout=100.0, model="m")
            self.assertFalse(first_a.is_set())
            self.assertFalse(first_b.is_set())
            self.assertFalse(second_a.is_set())

            # After a prior turn by A, the first A ticket is skipped in favor
            # of B; subsequent capacity returns to A's oldest queued ticket.
            ctl._fair_cursor[1] = "client-a"
            ctl.release("holder", priority=0, model="m", ticket=holder)
            self.assertTrue(first_b.is_set())
            self.assertFalse(first_a.is_set())
            self.assertFalse(second_a.is_set())

            ctl.release("client-b", priority=1, model="m", ticket=first_b)
            self.assertTrue(first_a.is_set())
            self.assertFalse(second_a.is_set())
            ctl.release("client-a", priority=1, model="m", ticket=first_a)
            self.assertTrue(second_a.is_set())
            ctl.release("client-a", priority=1, model="m", ticket=second_a)
            self.assertEqual(ctl._active_count, 0)
        finally:
            ctl.close()


class TestExpiredQueueEntryReleasesPlace(unittest.TestCase):
    """An expired / cancelled queue entry must not block a later request."""

    def test_expired_head_does_not_block_later_eligible_request(self):
        config = _config(max_concurrent_global=1)
        clock = _FakeClock()
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"), clock=clock)
        try:
            holder = ctl.acquire(client="holder", model="m", timeout=1.0)
            self.assertIsNotNone(holder)
            # A waiter that will expire before capacity frees.
            expiring = ctl.request_admission(client="exp", model="m", timeout=0.2)
            clock.advance(0.5)  # 'exp' deadline passes
            # A later eligible request arrives while 'exp' still sits queued.
            late = ctl.request_admission(client="late", model="m", timeout=0.5)
            self.assertFalse(late.is_set())
            ctl.release(client="holder", model="m", ticket=holder)
            # 'exp' is withdrawn; 'late' is admitted promptly.
            self.assertTrue(late.is_set(), "expired head must not block 'late'")
            ctl.release(client="late", model="m", ticket=late)
            self.assertEqual(ctl._active_count, 0)
        finally:
            ctl.close()

    def test_cancelled_head_does_not_block_later_eligible_request(self):
        config = _config(max_concurrent_global=1)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            holder = ctl.acquire(client="holder", model="m", timeout=1.0)
            self.assertIsNotNone(holder)
            cancel = threading.Event()
            doomed = ctl.request_admission(client="doomed", model="m", timeout=5.0)
            late = ctl.request_admission(client="late", model="m", timeout=5.0)
            cancel.set()
            # Withdraw the head by letting its waiter observe the cancellation.
            result = ctl.wait_for_admission(doomed, timeout=1.0,
                                            cancel_check=lambda: cancel.is_set())
            self.assertFalse(result)
            self.assertEqual(doomed._admission_state, "client_disconnected")
            # 'late' is still queued and now first.
            ctl.release(client="holder", model="m", ticket=holder)
            self.assertTrue(late.is_set(), "cancelled head must not block 'late'")
            ctl.release(client="late", model="m", ticket=late)
            self.assertEqual(ctl._accounting_anomalies, 0)
        finally:
            ctl.close()


class TestRetryAdmissionAccounting(unittest.TestCase):
    """A retry re-entering admission is accounted and cannot bypass limits."""

    def test_retry_readmission_accounted_distinct_ticket(self):
        config = _config(max_concurrent_global=1)
        fleet = _SharedFleet(config, clock=_FakeClock())
        try:
            ctl = fleet.controllers["A"]
            phys_start = fleet.budget._physical_attempts_total
            t1 = ctl.acquire(client="retry", model="m", timeout=1.0)
            self.assertIsNotNone(t1)
            ctl.release(client="retry", model="m", ticket=t1)
            self.assertTrue(t1._released)
            self.assertEqual(fleet.budget.gateway_active, 0)

            t2 = ctl.acquire(client="retry", model="m", timeout=1.0)
            self.assertIsNotNone(t2)
            self.assertIsNot(t2, t1)
            # Each physical attempt is accounted; no bypass.
            self.assertGreaterEqual(
                fleet.budget._physical_attempts_total, phys_start + 2)
            self.assertFalse(getattr(t2, "_released", False))
            ctl.release(client="retry", model="m", ticket=t2)
            self.assertEqual(fleet.budget.gateway_active, 0)
        finally:
            fleet.close()

    def test_retry_cannot_exceed_per_client_limit(self):
        config = _config(max_concurrent_global=4, max_concurrent_per_client=1)
        fleet = _SharedFleet(config)
        try:
            ctl = fleet.controllers["A"]
            t1 = ctl.acquire(client="c1", model="m", timeout=1.0)
            self.assertIsNotNone(t1)
            # The same client's retry cannot take a second slot while one is
            # held: gateway budget client ceiling = 1.
            t2 = ctl.acquire(client="c1", model="m", timeout=0.2)
            self.assertIsNone(t2, "client at its concurrency ceiling")
            ctl.release(client="c1", model="m", ticket=t1)
            self.assertEqual(fleet.budget.gateway_active, 0)
        finally:
            fleet.close()


class TestFairnessAuthorizationPreserved(unittest.TestCase):
    """Foreground priority is an authorization decision; names grant nothing."""

    def test_model_and_provider_name_never_grant_priority(self):
        config = _config(max_concurrent_global=1)
        fleet = _SharedFleet(config, clock=_FakeClock())
        try:
            x = fleet.controllers["A"].acquire(
                client="holder", model="m", timeout=1.0)
            self.assertIsNotNone(x)
            # A background (P2) request for a 'fast-spectacular' model on a
            # 'premium' provider must NOT be granted priority over a queued
            # foreground (P0) request for a plain model.
            foreground = fleet.controllers["A"].request_admission(
                client="fg", priority=0, model="plain-model", timeout=5.0)
            banner = fleet.controllers["A"].request_admission(
                client="bg", priority=2, model="fast-spectacular", timeout=5.0)
            fleet.controllers["A"].release(client="holder", model="m", ticket=x)
            self.assertTrue(foreground.is_set(),
                            "authorized foreground (priority 0) wins")
            self.assertFalse(banner.is_set(),
                             "model/provider name must not grant priority")
            fleet.controllers["A"].release(
                client="fg", priority=0, model="plain-model", ticket=foreground)
            self.assertTrue(banner.is_set())
            fleet.controllers["A"].release(
                client="bg", priority=2, model="fast-spectacular", ticket=banner)
        finally:
            fleet.close()


if __name__ == "__main__":
    unittest.main()
