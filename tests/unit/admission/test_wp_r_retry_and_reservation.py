"""WP-R: retry ingress park cancellation/deadline + stranded shared-slot reclaim.

R1: the retry worker transition's ingress park
(``BoundedThreadingHTTPServer._acquire_ingress_bounded``) observed only
server shutdown -- not client cancellation or the request's retry
deadline. A disconnected client's retry thread stayed parked until an
ingress slot freed. The park must abort promptly on disconnect and past
the retry deadline, degrade observably, and never half-hold a slot.

R2: a pre-commit fault of ``shared_budget.release()`` during the
``_admit`` rollback left the shared gateway-wide slot charged with no
reachable owner (the retained handle lived on an unreachable local).
The slot must stay reachable on the controller and be reclaimable
through the budget's own release path.

Each test FAILS against the pre-fix files and PASSES after:
  * R1-cancel: thread stays parked despite disconnect (pre-fix).
  * R1-deadline: the hook takes no deadline signal (TypeError pre-fix).
  * R2-reconcile: no reclaim path exists (AttributeError pre-fix).
  * R2-opportunistic: the next admission never reclaims the orphan, so
    the gateway-wide count stays elevated (pre-fix).
"""
from __future__ import annotations

import os
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler

# Ensure repo root is importable when run from the worktree.
_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from gateway.admission import AdmissionController, SharedAdmissionBudget
from gateway.config import GatewayConfig, RouteContext
from gateway.runtime.server import BoundedThreadingHTTPServer


def _wait(predicate, timeout=5.0, msg="condition not met"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def _make_server(handler_class, max_workers=1):
    return BoundedThreadingHTTPServer(
        ("127.0.0.1", 0), handler_class, max_workers=max_workers,
        header_timeout=5.0)


class _DisconnectableHandler(BaseHTTPRequestHandler):
    """Handler whose disconnect probe is driven by the test, not a socket."""

    def _client_is_disconnected(self):
        event = getattr(self, "_disconnected", None)
        return bool(event is not None and event.is_set())

    def log_message(self, *args):  # pragma: no cover - test harness
        pass


def _hold_execution(server):
    """Establish this thread's admitted pre-state: execution slot held."""
    server._execution_slots.acquire()
    server._slot_state.execution_held = True
    with server._active_lock:
        server._executing_requests += 1


def _config(**overrides):
    base = dict(
        upstream="http://127.0.0.1:1",
        max_concurrent_global=2,
        max_concurrent_per_client=4,
        max_concurrent_per_model=4,
        max_queue_size=64,
        max_queued_per_client=16,
        max_queue_wait_seconds=3.0,
        log_enabled=False,
    )
    base.update(overrides)
    return GatewayConfig(**base)


def _stranding_setup():
    """Controller + budget wired so the _admit rollback's release faults."""
    cfg = _config()
    budget = SharedAdmissionBudget.from_config(cfg)
    controller = AdmissionController(
        cfg, route=RouteContext("A", cfg.upstream, "/"),
        shared_budget=budget, account="A")
    real_route = controller._route("m")

    class _BoomRoute:
        def __init__(self, wrapped):
            self._wrapped = wrapped

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def begin_attempt(self, *args, **kwargs):
            raise RuntimeError("route-boom")

    controller._route = lambda model, **_kwargs: _BoomRoute(real_route)

    def _bad_release(reservation):
        raise RuntimeError("release-boom")

    budget.release = _bad_release
    return cfg, budget, controller, real_route


class RetryIngressParkTest(unittest.TestCase):
    # -- R1: the park must observe client cancellation ---------------

    def test_park_aborts_when_client_disconnects(self):
        """A parked retry whose client is gone must stop promptly.

        Pre-fix: the park observes only ``_stopping``, so the thread
        stays parked (alive, holding no slot) until an ingress slot
        frees or the server stops.
        """
        server = _make_server(_DisconnectableHandler)
        try:
            server._ingress_slots.acquire()  # saturate the only slot
            handler = server.RequestHandlerClass.__new__(
                server.RequestHandlerClass)
            handler._disconnected = threading.Event()
            completed = {}

            def transition(**kwargs):
                _hold_execution(server)
                try:
                    handler._on_admission_released(**kwargs)
                    completed["ok"] = True
                    with server._active_lock:
                        completed["executing"] = server._executing_requests
                        completed["ingress"] = server._active_requests
                    completed["exec_held"] = (
                        server._slot_state.execution_held)
                    completed["ingress_held"] = (
                        server._slot_state.ingress_held)
                except Exception as exc:  # pragma: no cover - harness
                    completed["error"] = exc

            worker = threading.Thread(target=transition, daemon=True)
            worker.start()
            self.assertTrue(
                _wait(lambda: server._ingress_waiting >= 1,
                      msg="retry should park waiting for an ingress slot"))
            self.assertTrue(worker.is_alive(), "park ended before disconnect")
            self.assertNotIn("ok", completed)
            # The client goes away while no ingress slot is free.
            handler._disconnected.set()
            worker.join(timeout=3.0)
            self.assertFalse(
                worker.is_alive(),
                "retry park ignored client disconnect and stayed parked")
            self.assertTrue(completed.get("ok"), completed)
            # Exactly-once execution release, no phantom ingress slot.
            self.assertEqual(completed.get("executing"), 0)
            self.assertFalse(completed.get("exec_held"))
            self.assertFalse(completed.get("ingress_held"))
            self.assertEqual(completed.get("ingress"), 0)
            self.assertEqual(server.active_requests, 0)
            self.assertTrue(
                server._execution_slots.acquire(blocking=False),
                "execution slot was not released exactly once")
            server._execution_slots.release()
            # Observable degradation, attributed to cancellation -- NOT to
            # the shutdown bucket, whose meaning must not change.
            self.assertEqual(server._retry_ingress_cancelled, 1)
            self.assertEqual(server._retry_ingress_unparked, 0)
        finally:
            server._ingress_slots.release()
            server.server_close()

    # -- R1: the park must observe the retry deadline -----------------

    def test_park_aborts_past_retry_deadline(self):
        """A park past the request's retry deadline must end, observably.

        Pre-fix: the transition hook accepts no deadline signal at all,
        so this call raises ``TypeError`` -- the mechanism is absent.
        """
        server = _make_server(_DisconnectableHandler)
        try:
            server._ingress_slots.acquire()  # saturate the only slot
            handler = server.RequestHandlerClass.__new__(
                server.RequestHandlerClass)
            handler._disconnected = threading.Event()  # stays connected
            completed = {}

            def transition(**kwargs):
                _hold_execution(server)
                try:
                    handler._on_admission_released(**kwargs)
                    completed["ok"] = True
                    with server._active_lock:
                        completed["executing"] = server._executing_requests
                    completed["exec_held"] = (
                        server._slot_state.execution_held)
                    completed["ingress_held"] = (
                        server._slot_state.ingress_held)
                except Exception as exc:  # pragma: no cover - harness
                    completed["error"] = exc

            # An already-expired retry budget: the park must not wait.
            worker = threading.Thread(
                target=transition,
                kwargs={"retry_deadline_s": time.monotonic() - 5.0},
                daemon=True)
            worker.start()
            worker.join(timeout=3.0)
            self.assertFalse(
                worker.is_alive(),
                "retry park ignored the expired retry deadline")
            self.assertTrue(completed.get("ok"), completed)
            self.assertEqual(completed.get("executing"), 0)
            self.assertFalse(completed.get("exec_held"))
            self.assertFalse(completed.get("ingress_held"))
            self.assertEqual(server._retry_ingress_deadline_exceeded, 1)
            self.assertEqual(server._retry_ingress_unparked, 0)
            self.assertEqual(server._retry_ingress_cancelled, 0)
            # A live client inside its budget still parks and acquires.
            live = {}

            def park_live():
                _hold_execution(server)
                try:
                    handler._on_admission_released(
                        retry_deadline_s=time.monotonic() + 30.0)
                    live["ok"] = True
                    live["ingress_held"] = (
                        server._slot_state.ingress_held)
                except Exception as exc:  # pragma: no cover - harness
                    live["error"] = exc

            worker2 = threading.Thread(target=park_live, daemon=True)
            worker2.start()
            self.assertTrue(
                _wait(lambda: server._ingress_waiting >= 1,
                      msg="live retry should park for the freed slot"))
            server._ingress_slots.release()  # free the saturated slot
            worker2.join(timeout=3.0)
            self.assertFalse(worker2.is_alive(), live)
            self.assertTrue(live.get("ok"), live)
            self.assertTrue(live.get("ingress_held"), live)
            self.assertEqual(server.active_requests, 1)
            # Test-only terminal balancing (mirrors _process_request_thread).
            with server._active_lock:
                server._active_requests -= 1
            server._ingress_slots.acquire(blocking=False)
        finally:
            server.server_close()


class StrandedSharedSlotTest(unittest.TestCase):
    # -- R2: the orphan must stay reachable and be reclaimable --------

    def test_failed_admission_release_fault_is_reclaimable(self):
        """A pre-commit release fault must not strand the shared slot.

        Pre-fix: ``reconcile_shared_reservations`` does not exist, so
        the charged slot (``gateway_active == 1``) has no reachable
        owner and no reclaim path (AttributeError).
        """
        _cfg, budget, controller, _real = _stranding_setup()
        try:
            with self.assertRaisesRegex(RuntimeError, "release-boom"):
                controller.acquire(client="c1", model="m", timeout=1.0)
        except AttributeError:
            raise
        # The slot is still charged, but it has a reachable owner now.
        self.assertEqual(budget.gateway_active, 1)
        self.assertEqual(controller.stranded_shared_reservations, 1)
        # The budget's own release path reclaims it exactly once.
        del budget.release  # restore the real release
        report = controller.reconcile_shared_reservations()
        self.assertEqual(report, {"reclaimed": 1, "remaining": 0})
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(controller.stranded_shared_reservations, 0)
        self.assertEqual(budget.accounting_anomalies, 0)
        # A second reconcile is a no-op: no double release, no anomaly.
        report = controller.reconcile_shared_reservations()
        self.assertEqual(report, {"reclaimed": 0, "remaining": 0})
        self.assertEqual(budget.accounting_anomalies, 0)
        del controller._route  # drop the fault-injecting proxy

    def test_next_admission_reclaims_stranded_slot(self):
        """A later admission must drain the orphan through the budget.

        Pre-fix: nothing ever re-releases the orphan, so after a full
        acquire/release cycle the gateway-wide count stays elevated.
        """
        _cfg, budget, controller, _real = _stranding_setup()
        with self.assertRaisesRegex(RuntimeError, "release-boom"):
            controller.acquire(client="c1", model="m", timeout=1.0)
        self.assertEqual(budget.gateway_active, 1)
        # Heal both faults: route works, the budget release works.
        del controller._route
        del budget.release
        entry = controller.acquire(client="c2", model="m", timeout=1.0)
        self.assertIsNotNone(entry)
        controller.release("c2", 1, "m", ticket=entry)
        self.assertEqual(
            budget.gateway_active, 0,
            "stranded shared slot was not reclaimed by the next admission")
        self.assertEqual(controller.stranded_shared_reservations, 0)
        report = controller.reconcile_shared_reservations()
        self.assertEqual(report, {"reclaimed": 0, "remaining": 0})
        self.assertEqual(budget.accounting_anomalies, 0)


if __name__ == "__main__":
    unittest.main()
