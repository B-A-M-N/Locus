"""Conv-B: terminal settlement must not strand a charged shared slot.

A pre-commit ``shared_budget.release()`` fault during final settlement
rolls the local counters back but leaves the gateway-wide slot charged.
The ticket handle lives only on the settling holder, which the caller
drops after the (propagating) failure -- so without a reachable owner
the slot leaks permanently: no later ``_admit`` drain and no
``reconcile_shared_reservations()`` can reclaim what they cannot see.

Regression: fault the shared release at settle time, then prove the
slot is stashed (reachable) and reclaimed exactly once, while the
fail-closed contract still holds (fault propagates, holder stays held,
log still completes, a healthy retry still frees the slot).
"""
import unittest

from gateway.accounting import SpendLedger  # noqa: F401 (import surface guard)
from gateway.admission_controller import AdmissionController
from gateway.admission_shared import SharedAdmissionBudget
from gateway.config import GatewayConfig
from gateway.runtime.context import RequestResources
from gateway.runtime.coordinator_admission import AdmissionHolder
from gateway.runtime.coordinator_settlement import CoordinatorSettlementMixin


class _Handler:
    def __init__(self, ctl):
        self._ctl_obj = ctl
        self.completed = []

    def _ctl(self):
        return self._ctl_obj

    def _complete_request_log(self, entry):
        self.completed.append(entry)


class _Coord(CoordinatorSettlementMixin):
    def __init__(self, handler):
        self.handler = handler


def _live():
    cfg = GatewayConfig(provider_id="p", upstream="http://127.0.0.1:9")
    budget = SharedAdmissionBudget(cfg)
    ctl = AdmissionController(cfg, shared_budget=budget)
    return ctl, budget


class SettlementStrandedSharedTest(unittest.TestCase):
    def test_settle_release_fault_keeps_slot_reclaimable(self):
        ctl, budget = _live()
        ticket = ctl.request_admission("c1", 1, model="m1", timeout=5.0)
        self.assertIsNotNone(ticket)
        self.assertTrue(ticket.is_set())

        handler = _Handler(ctl)
        holder = AdmissionHolder(
            handler, client="c1", route_model="m1", priority=1)
        holder.attach(ticket)

        real_release = budget.release

        def pre_commit_fault(reservation):
            raise RuntimeError("injected pre-commit release fault")

        budget.release = pre_commit_fault
        resources = RequestResources()
        log_entry = {"id": "conv-b-settle"}
        coord = _Coord(handler)
        try:
            with self.assertRaises(RuntimeError):
                coord.settle_delegation(holder, resources, log_entry)
        finally:
            budget.release = real_release

        # Fail-closed contract is unchanged: the fault propagates, the
        # holder still owns its ticket, scope closed, log completed.
        self.assertTrue(holder.held)
        self.assertIsNotNone(holder.release_error)
        self.assertTrue(resources._closed)
        self.assertEqual(handler.completed, [log_entry])

        # The slot is still charged (pre-commit fault) ...
        self.assertEqual(budget.gateway_active, 1)
        # ... but reachable: stashed on the controller, not orphaned.
        self.assertEqual(ctl.stranded_shared_reservations, 1)

        # Reclaim is exactly once through the budget's own release path.
        report = ctl.reconcile_shared_reservations()
        self.assertEqual(report, {"reclaimed": 1, "remaining": 0})
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(ctl.stranded_shared_reservations, 0)

        # A repeat reconcile (or retry) cannot free it twice.
        report = ctl.reconcile_shared_reservations()
        self.assertEqual(report, {"reclaimed": 0, "remaining": 0})
        self.assertEqual(budget.gateway_active, 0)

    def test_settle_release_fault_without_shared_budget_is_noop(self):
        # Legacy path (no shared budget): nothing to stash, contract
        # unchanged -- fault propagates and a healthy retry frees it.
        cfg = GatewayConfig(provider_id="p", upstream="http://127.0.0.1:9")
        ctl = AdmissionController(cfg)
        ticket = ctl.request_admission("c1", 1, model="m1", timeout=5.0)
        self.assertIsNotNone(ticket)
        handler = _Handler(ctl)
        holder = AdmissionHolder(
            handler, client="c1", route_model="m1", priority=1)
        holder.attach(ticket)
        coord = _Coord(handler)
        orig_release = ctl.release

        def always_fails(*args, **kwargs):
            raise RuntimeError("release fault (settle)")

        ctl.release = always_fails
        try:
            with self.assertRaises(RuntimeError):
                coord.settle_delegation(
                    holder, RequestResources(), {"id": "legacy"})
        finally:
            ctl.release = orig_release
        self.assertTrue(holder.held)
        coord.settle_delegation(holder, RequestResources(), {"id": "legacy"})
        self.assertFalse(holder.held)
        self.assertEqual(ctl._active_count, 0)


if __name__ == "__main__":
    unittest.main()
