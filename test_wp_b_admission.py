"""Failing-first regression tests for Locus admission control audit (WP-B).

Each test reproduces a defect on the CURRENT code, confirmed to fail for
the stated reason, then passes after the minimal root-cause fix in the
owning module.  All evidence is synthetic/loopback — no live provider
traffic.
"""
from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
import unittest
from dataclasses import replace
from http.server import BaseHTTPRequestHandler
from types import SimpleNamespace
from typing import Any, Dict, Optional

# Ensure repo root is importable when run from the worktree.
_REPO = os.path.dirname(os.path.abspath(__file__))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

import http.client

from gateway.admission import AdmissionController, SharedAdmissionBudget
from gateway.admission_coordinator import AdmissionCoordinator
from gateway.admission_shared import set_gateway_draining, is_gateway_draining
from gateway.config import GatewayConfig, RouteContext


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _config(**overrides) -> GatewayConfig:
    """A GatewayConfig with small bounds suitable for fast unit tests."""
    base = dict(
        upstream="http://127.0.0.1:1",
        max_concurrent_global=3,
        max_concurrent_per_client=4,
        max_concurrent_per_model=4,
        max_queue_size=64,
        max_queued_per_client=16,
        max_queue_wait_seconds=3.0,
        provider_limits={"A": 1, "B": 1},
        environment_providers={"A": "A", "B": "B"},
        log_enabled=False,
    )
    base.update(overrides)
    return GatewayConfig(**base)


def _shared_budget(config: GatewayConfig, clock=None) -> SharedAdmissionBudget:
    return SharedAdmissionBudget.from_config(config, clock=clock)


def _controllers(config: GatewayConfig, budget: SharedAdmissionBudget):
    """Two controllers (A, B) sharing one budget, provider-limited to 1 each."""
    cA = AdmissionController(
        config, route=RouteContext("A", config.upstream, "/"),
        shared_budget=budget, account="A")
    cB = AdmissionController(
        config, route=RouteContext("B", config.upstream, "/"),
        shared_budget=budget, account="B")
    return {"A": cA, "B": cB}


def _mock_entry(client: str = "test", model: str = "m") -> SimpleNamespace:
    """A minimal entry object compatible with AdmissionCoordinator._admit_request."""
    return SimpleNamespace(
        entered_queue=False, queue_wait_ms=0.0,
        admission_denied=False, queue_rejection_reason="",
        admission_state="", queue_depth=0,
        admission_wait_ms=0.0, retry_admission_reason="",
        request_id="test", logical_request_id="test",
        incoming_request_id="test", client=client,
        endpoint="", resolved_model=model,
        provider_id="", endpoint_id="",
        request_kind="", request_priority=0,
        request_size_bucket="", stream_requested=False,
    )


# ---------------------------------------------------------------------------
# Defect 1: Cross-provider worker starvation
# ---------------------------------------------------------------------------

class _StarvationHandler(AdmissionCoordinator, BaseHTTPRequestHandler):
    """Minimal handler that exercises the admission path through _admit_request.

    The server wraps this class with execution-slot transition hooks.
    On the CURRENT (unfixed) code the server acquires a scarce worker
    slot *before* the handler runs, so an admission-waiting request on
    provider A blocks an eligible request on provider B.
    """
    log_file_handle = None
    log_degraded = False
    config: Optional[GatewayConfig] = None  # set per-test on the class

    def __init__(self, *args, **kwargs):
        self.log_lock = threading.Lock()
        self._route_name = "A"
        super().__init__(*args, **kwargs)

    # -- AdmissionCoordinator interface ---------------------------------

    def _ctl(self) -> AdmissionController:
        return self.server.admission_controllers[self._route_name]

    def _client_is_disconnected(self) -> bool:
        return False

    def _report_log_failure(self, exc: Exception) -> None:
        pass

    # -- request handling -----------------------------------------------

    def log_message(self, *args, **kwargs):
        pass

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length) if length else b"{}"
        payload = json.loads(body)
        self._route_name = payload.get("route", "A")
        model = payload.get("model", "m")
        client = payload.get("client", "test")
        hold = payload.get("hold", False)
        timeout = float(payload.get("timeout", 3.0))

        entry = _mock_entry(client=client, model=model)
        ticket = self._admit_request(
            entry, client, 0, model, timeout=timeout)
        if ticket is None:
            self.send_response(503)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"error":"admission_denied"}')
            return

        if hold:
            self.server.release_event.wait(timeout=15)

        ctl = self.server.admission_controllers[self._route_name]
        ctl.release(client, 0, model, ticket=ticket)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"ok":true}')


def _start_server(controllers, *, max_workers: int):
    """Create and start a BoundedThreadingHTTPServer with the test handler."""
    from gateway.runtime.server import BoundedThreadingHTTPServer
    handler_cls = _StarvationHandler
    server = BoundedThreadingHTTPServer(
        ("127.0.0.1", 0), handler_cls, max_workers=max_workers,
        header_timeout=5.0)
    server.admission_controllers = controllers
    server.release_event = threading.Event()
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.02},
        daemon=True)
    thread.start()
    return server, thread


def _stop_server(server, thread):
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


def _post(port: int, payload: dict, timeout: float = 5.0) -> http.client.HTTPResponse:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    conn.request("POST", "/", body=json.dumps(payload).encode(),
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    resp.read()
    conn.close()
    return resp


class TestCrossProviderWorkerStarvation(unittest.TestCase):
    """P1: An admission WAIT must not consume a scarce execution worker.

    With 2 execution workers, request A1 holds provider A's only slot,
    A2 waits for A's slot.  Request B on provider B (free capacity) must
    reach admission and complete while A1 is still held and A2 is still
    queued.
    """

    def setUp(self):
        set_gateway_draining(False)
        self.config = _config()
        self.budget = _shared_budget(self.config)
        self.controllers = _controllers(self.config, self.budget)

    def tearDown(self):
        for ctl in self.controllers.values():
            ctl.close()
        set_gateway_draining(False)

    def test_provider_B_proceeds_while_A_held_and_A2_queued(self):
        """B reaches admission and completes while A1 holds and A2 queues.

        FAILS on current code: both worker slots are consumed by A1
        (executing) and A2 (admission-waiting), so B's socket never
        reaches the handler.  PASSES after the fix: A2 holds only an
        ingress slot, leaving an execution slot for B.
        """
        server, thread = _start_server(self.controllers, max_workers=2)
        port = server.server_address[1]
        try:
            # A1: acquire provider A's only slot and hold.
            results: Dict[str, Any] = {}
            a1_done = threading.Event()
            a2_done = threading.Event()
            b_done = threading.Event()

            def do_a1():
                r = _post(port, {"route": "A", "client": "a1", "model": "m",
                                 "hold": True, "timeout": 10.0}, timeout=15.0)
                results["a1"] = r.status
                a1_done.set()

            def do_a2():
                r = _post(port, {"route": "A", "client": "a2", "model": "m",
                                 "timeout": 8.0}, timeout=10.0)
                results["a2"] = r.status
                a2_done.set()

            def do_b():
                r = _post(port, {"route": "B", "client": "b1", "model": "m",
                                 "timeout": 5.0}, timeout=5.0)
                results["b"] = r.status
                b_done.set()

            t_a1 = threading.Thread(target=do_a1, daemon=True)
            t_a2 = threading.Thread(target=do_a2, daemon=True)
            t_b = threading.Thread(target=do_b, daemon=True)

            t_a1.start()
            # Wait for A1 to be admitted and holding.
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if self.budget.snapshot()["active_by_provider"].get("A", 0) >= 1:
                    break
                time.sleep(0.01)
            self.assertGreaterEqual(
                self.budget.snapshot()["active_by_provider"].get("A", 0), 1,
                "A1 should be admitted and holding provider A's slot")

            t_a2.start()
            # Wait for A2 to be queued.
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if self.controllers["A"].get_status()["queued"] >= 1:
                    break
                time.sleep(0.01)
            self.assertGreaterEqual(
                self.controllers["A"].get_status()["queued"], 1,
                "A2 should be queued for provider A's capacity")

            # B: submit and expect it to complete quickly.
            t_b.start()
            self.assertTrue(
                b_done.wait(timeout=5.0),
                "B must complete while A1 is held and A2 is queued — "
                "an admission wait must not consume a scarce execution worker")
            self.assertEqual(results.get("b"), 200)

            # Release A1; A2 should then be admitted and complete.
            server.release_event.set()
            self.assertTrue(a1_done.wait(timeout=5.0))
            self.assertTrue(a2_done.wait(timeout=5.0))
            self.assertEqual(results.get("a1"), 200)
            self.assertEqual(results.get("a2"), 200)

            # All capacity returned to zero.
            time.sleep(0.1)
            self.assertEqual(self.budget.gateway_active, 0)
            for ctl in self.controllers.values():
                self.assertEqual(ctl.get_status()["active_upstream"], 0)
        finally:
            _stop_server(server, thread)

    def test_delayed_request_receives_correct_terminal_outcome(self):
        """A request delayed by admission wait still gets a typed outcome.

        After the fix, A2 (queued) is not silently dropped: when A1
        releases, A2 is admitted and completes with 200.  If A2's
        admission budget elapses first, it receives a 503 with a typed
        rejection reason rather than a silent timeout.
        """
        server, thread = _start_server(self.controllers, max_workers=2)
        port = server.server_address[1]
        try:
            results: Dict[str, Any] = {}
            a2_done = threading.Event()

            def do_a1():
                r = _post(port, {"route": "A", "client": "a1", "model": "m",
                                 "hold": True, "timeout": 10.0}, timeout=15.0)
                results["a1"] = r.status

            def do_a2():
                # Very short queue timeout: A2 should be rejected with 503
                # because A1 holds A's only slot and the timeout elapses.
                r = _post(port, {"route": "A", "client": "a2", "model": "m",
                                 "timeout": 0.5}, timeout=5.0)
                results["a2"] = r.status
                a2_done.set()

            t_a1 = threading.Thread(target=do_a1, daemon=True)
            t_a2 = threading.Thread(target=do_a2, daemon=True)
            t_a1.start()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if self.budget.snapshot()["active_by_provider"].get("A", 0) >= 1:
                    break
                time.sleep(0.01)

            t_a2.start()
            self.assertTrue(a2_done.wait(timeout=5.0),
                            "A2 must receive a terminal outcome, not hang")
            self.assertEqual(results.get("a2"), 503,
                             "A2 must be rejected with 503 when its provider "
                             "is at capacity and the queue budget elapses")

            server.release_event.set()
            t_a1.join(timeout=5.0)
            time.sleep(0.1)
            self.assertEqual(self.budget.gateway_active, 0)
        finally:
            _stop_server(server, thread)

    def test_worker_pool_snapshot_truthful_after_fix(self):
        """worker_pool_snapshot.active counts execution slots, not ingress.

        After the fix, with A1 executing and A2 admission-waiting:
        - active_requests (ingress slots) = 1 -- A1 was admitted and
          released its ingress slot when it took an execution slot, so
          only A2 still holds one.
        - worker_pool_snapshot.active = 1 (only A1 holds an execution slot)
        """
        server, thread = _start_server(self.controllers, max_workers=2)
        port = server.server_address[1]
        try:
            def do_a1():
                _post(port, {"route": "A", "client": "a1", "model": "m",
                             "hold": True, "timeout": 10.0}, timeout=15.0)

            def do_a2():
                _post(port, {"route": "A", "client": "a2", "model": "m",
                             "timeout": 8.0}, timeout=10.0)

            t_a1 = threading.Thread(target=do_a1, daemon=True)
            t_a2 = threading.Thread(target=do_a2, daemon=True)
            t_a1.start()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if self.budget.snapshot()["active_by_provider"].get("A", 0) >= 1:
                    break
                time.sleep(0.01)

            t_a2.start()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if self.controllers["A"].get_status()["queued"] >= 1:
                    break
                time.sleep(0.01)
            self.assertGreaterEqual(
                self.controllers["A"].get_status()["queued"], 1)

            # After the fix, the execution pool has one slot held by A1.
            # A2 is in admission wait and does NOT hold an execution slot.
            snap = server.worker_pool_snapshot
            self.assertEqual(snap["limit"], 2)
            self.assertEqual(snap["active"], 1,
                             "Only A1 should hold an execution slot; A2 is "
                             "admission-waiting and must not consume one")
            self.assertFalse(snap["saturated"])
            # The ingress counter is the other half of the contract: A1 was
            # admitted and released its ingress slot when it took an
            # execution slot, so only A2 still holds one. Asserting it here
            # keeps the two counters from drifting apart again.
            self.assertEqual(
                server.active_requests, 1,
                "active_requests counts INGRESS slots: A1 released its "
                "ingress slot on admission, so only A2 should still hold one")

            server.release_event.set()
            t_a1.join(timeout=5.0)
            t_a2.join(timeout=5.0)
        finally:
            _stop_server(server, thread)


# ---------------------------------------------------------------------------
# Defect 2: Admission release under fault — genuine gaps
# ---------------------------------------------------------------------------

class TestReleaseUnderFaultGaps(unittest.TestCase):
    """Verify conservation across faults not already covered by existing tests.

    Existing TestSharedReleaseFailureConsistency covers:
      (a) pre-commit shared-release failure
      (b) post-commit wrapper error
      (c) local counter mutation failure mid-update
      (d) shared counter mutation failure mid-update
      (e) duplicate release refused as anomaly

    AdmissionHolderReleaseFailureTests covers:
      holder release failure before/after counter, already-released no-op,
      settle-delegation completion despite release failure.

    This class covers genuine gaps: (f) cancellation while queued with
    shared budget, (g) retry re-admission holding at most one physical
    ticket, (h) controller close with queued waiters + shared budget.
    """

    def setUp(self):
        set_gateway_draining(False)
        self.config = _config(max_concurrent_global=1,
                              max_concurrent_per_client=4,
                              max_queue_size=4)
        self.budget = _shared_budget(self.config)
        self.ctl = AdmissionController(
            self.config, route=RouteContext("A", self.config.upstream, "/"),
            shared_budget=self.budget, account="A")

    def tearDown(self):
        self.ctl.close()
        set_gateway_draining(False)

    def test_cancellation_while_queued_releases_no_capacity(self):
        """(f) A cancelled queued ticket leaves counters at zero.

        The ticket is enqueued but never admitted.  Cancelling it
        removes it from the queue and releases its per-client queue
        slot, but must not decrement any capacity counter (none was
        acquired).
        """
        # Fill the single global slot.
        holder = self.ctl.acquire(client="holder", model="m", timeout=1.0)
        self.assertIsNotNone(holder)
        self.assertEqual(self.budget.gateway_active, 1)

        # Queue a second request.
        queued = self.ctl.request_admission(
            client="victim", priority=1, model="m", timeout=5.0)
        self.assertIsNotNone(queued)
        self.assertFalse(queued.is_set())
        self.assertEqual(self.ctl.get_status()["queued"], 1)

        # Cancel it.
        cancelled = threading.Event()
        cancel_check = lambda: cancelled.is_set()
        cancelled.set()

        result = self.ctl.wait_for_admission(
            queued, timeout=1.0, cancel_check=cancel_check)
        self.assertFalse(result)
        self.assertEqual(queued._admission_state, "client_disconnected")
        self.assertEqual(self.ctl.get_status()["queued"], 0)

        # Capacity unchanged: only the holder's slot.
        self.assertEqual(self.budget.gateway_active, 1)
        self.assertEqual(self.ctl._active_count, 1)
        self.assertEqual(self.ctl._accounting_anomalies, 0)
        self.assertEqual(self.budget.accounting_anomalies, 0)

        self.ctl.release(client="holder", model="m", ticket=holder)
        self.assertEqual(self.budget.gateway_active, 0)

    def test_retry_readmission_holds_at_most_one_physical_ticket(self):
        """(g) Release-then-wait-then-re-admit holds at most one ticket.

        A request acquires admission, releases it, then re-acquires.
        At no point are two physical tickets held simultaneously, and
        the final release brings all counters to zero.
        """
        ticket1 = self.ctl.acquire(client="retry", model="m", timeout=1.0)
        self.assertIsNotNone(ticket1)
        self.assertEqual(self.budget.gateway_active, 1)
        self.assertEqual(self.ctl._active_count, 1)

        # Release before retry.
        self.ctl.release(client="retry", model="m", ticket=ticket1)
        self.assertTrue(ticket1._released)
        self.assertEqual(self.budget.gateway_active, 0)
        self.assertEqual(self.ctl._active_count, 0)

        # Re-admit at retry priority.
        ticket2 = self.ctl.acquire(client="retry", priority=1, model="m",
                                   timeout=1.0)
        self.assertIsNotNone(ticket2)
        self.assertIsNot(ticket2, ticket1)
        self.assertEqual(self.budget.gateway_active, 1)
        self.assertEqual(self.ctl._active_count, 1)

        # Only one physical ticket is held.
        self.assertFalse(getattr(ticket2, '_released', False))
        self.assertTrue(ticket1._released)

        # Final release.
        self.ctl.release(client="retry", model="m", ticket=ticket2)
        self.assertEqual(self.budget.gateway_active, 0)
        self.assertEqual(self.ctl._active_count, 0)
        self.assertEqual(self.ctl._accounting_anomalies, 0)
        self.assertEqual(self.budget.accounting_anomalies, 0)

    def test_controller_close_with_queued_waiters_releases_slots(self):
        """(h) Closing a controller with queued waiters frees queue slots.

        Each queued waiter's per-client queue slot is returned, and
        the waiter observes a controller_shutdown rejection rather
        than a stale admission.
        """
        # Fill the single slot.
        holder = self.ctl.acquire(client="holder", model="m", timeout=1.0)
        self.assertIsNotNone(holder)

        # Queue two waiters.
        w1 = self.ctl.request_admission(
            client="w1", priority=1, model="m", timeout=10.0)
        w2 = self.ctl.request_admission(
            client="w2", priority=1, model="m", timeout=10.0)
        self.assertFalse(w1.is_set())
        self.assertFalse(w2.is_set())
        self.assertEqual(self.ctl.get_status()["queued"], 2)

        # Close the controller.
        self.ctl.close()

        # Queue is drained.
        self.assertEqual(self.ctl.get_status()["queued"], 0)
        # Waiters are NOT set (set means admitted).
        self.assertFalse(w1.is_set())
        self.assertFalse(w2.is_set())
        # Per-client queue slots are released.
        self.assertEqual(len(self.ctl._client_queued), 0)
        # Anomalies remain zero — no capacity was leaked.
        self.assertEqual(self.ctl._accounting_anomalies, 0)

    def test_duplicate_release_counted_as_anomaly_no_capacity_touched(self):
        """(e) Releasing the same ticket twice is refused and counted.

        The second release increments accounting_anomalies but does
        NOT decrement any capacity counter.
        """
        ticket = self.ctl.acquire(client="dup", model="m", timeout=1.0)
        self.assertIsNotNone(ticket)
        self.assertEqual(self.ctl._active_count, 1)

        self.ctl.release(client="dup", model="m", ticket=ticket)
        self.assertEqual(self.ctl._active_count, 0)
        self.assertEqual(self.ctl._accounting_anomalies, 0)

        # Second release: anomaly, no double decrement.
        self.ctl.release(client="dup", model="m", ticket=ticket)
        self.assertEqual(self.ctl._active_count, 0)
        self.assertEqual(self.ctl._accounting_anomalies, 1)
        self.assertEqual(self.budget.accounting_anomalies, 0)


# ---------------------------------------------------------------------------
# Defect 3: Fairness and starvation
# ---------------------------------------------------------------------------

class TestFairnessAuthorization(unittest.TestCase):
    """Verify foreground priority is an authorization decision.

    Model/provider names must NEVER grant or suppress priority.
    Clients are rotated within a priority class.
    """

    def setUp(self):
        set_gateway_draining(False)

    def tearDown(self):
        set_gateway_draining(False)

    def test_model_name_does_not_grant_foreground_priority(self):
        """A request with a 'fast' model name gets no priority boost.

        Priority is determined by the ``priority`` argument, not by
        the model/provider name.  A P2 request for 'gpt-4-turbo' must
        not jump ahead of a queued P1 request for 'slow-model'.
        """
        config = _config(max_concurrent_global=1, max_concurrent_per_client=4,
                         max_queue_size=8)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            holder = ctl.acquire(client="holder", priority=1, model="m",
                                  timeout=1.0)
            self.assertIsNotNone(holder)

            # P1 (foreground) queued.
            p1 = ctl.request_admission(
                client="p1", priority=0, model="slow-model", timeout=10.0)
            # P2 (background) queued with a fancy model name.
            p2 = ctl.request_admission(
                client="p2", priority=2, model="gpt-4-turbo", timeout=10.0)

            self.assertFalse(p1.is_set())
            self.assertFalse(p2.is_set())

            ctl.release(client="holder", model="m", ticket=holder)

            # P1 (lower priority number = higher priority) wins.
            self.assertTrue(p1.is_set())
            self.assertFalse(p2.is_set())

            ctl.release(client="p1", priority=0, model="slow-model", ticket=p1)
            self.assertTrue(p2.is_set())
            ctl.release(client="p2", priority=2, model="gpt-4-turbo", ticket=p2)
        finally:
            ctl.close()

    def test_client_rotation_within_priority_class(self):
        """Two clients in the same priority class are round-robin rotated.

        With one slot and two queued clients (A, B) at the same
        priority, releasing the holder admits A first; the next
        release admits B, not A again.
        """
        config = _config(max_concurrent_global=1, max_concurrent_per_client=4,
                         max_queue_size=8)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            holder = ctl.acquire(client="holder", priority=1, model="m",
                                  timeout=1.0)
            self.assertIsNotNone(holder)

            # Queue two clients at the same priority.
            ca = ctl.request_admission(
                client="client-a", priority=1, model="m", timeout=10.0)
            cb = ctl.request_admission(
                client="client-b", priority=1, model="m", timeout=10.0)
            self.assertFalse(ca.is_set())
            self.assertFalse(cb.is_set())

            # First release: one of them is admitted.
            ctl.release(client="holder", model="m", ticket=holder)
            admitted_first = "a" if ca.is_set() else "b"
            other = cb if ca.is_set() else ca
            self.assertFalse(other.is_set())

            # Release the first admitted; the other should now be admitted.
            first_ticket = ca if ca.is_set() else cb
            ctl.release(
                client=f"client-{admitted_first}", model="m",
                ticket=first_ticket)
            self.assertTrue(other.is_set())

            other_ticket = cb if other is cb else ca
            ctl.release(
                client=f"client-{'b' if admitted_first == 'a' else 'a'}",
                model="m", ticket=other_ticket)
        finally:
            ctl.close()

    def test_slow_provider_queue_does_not_starve_another_provider(self):
        """A queued request on provider A does not block provider B.

        This is the admission-controller level of the starvation fix:
        the shared budget admits B because B's provider capacity is
        free, even while A is at capacity with a queued waiter.
        """
        config = _config()
        budget = _shared_budget(config)
        controllers = _controllers(config, budget)
        try:
            # A1 holds A's only slot.
            a1 = controllers["A"].acquire(
                client="a1", model="m", timeout=1.0)
            self.assertIsNotNone(a1)
            self.assertEqual(budget.snapshot()["active_by_provider"],
                             {"A": 1})

            # A2 queues for A.
            a2 = controllers["A"].request_admission(
                client="a2", model="m", timeout=5.0)
            self.assertFalse(a2.is_set())
            self.assertEqual(controllers["A"].get_status()["queued"], 1)

            # B should be admitted immediately (B's provider capacity is free).
            b = controllers["B"].acquire(
                client="b1", model="m", timeout=1.0)
            self.assertIsNotNone(b, "B must be admitted while A is at "
                                 "capacity with a queued waiter")
            self.assertEqual(budget.snapshot()["active_by_provider"],
                             {"A": 1, "B": 1})

            # Cleanup.
            controllers["B"].release(client="b1", model="m", ticket=b)
            controllers["A"].release(client="a1", model="m", ticket=a1)
            # A2 should now be admitted.
            self.assertTrue(a2.is_set())
            controllers["A"].release(client="a2", model="m", ticket=a2)
            self.assertEqual(budget.gateway_active, 0)
        finally:
            for ctl in controllers.values():
                ctl.close()


# ---------------------------------------------------------------------------
# Defect 4: Circuit-breaker recovery without probe storms
# ---------------------------------------------------------------------------

class TestCircuitBreakerProbeOwnership(unittest.TestCase):
    """Verify the half-open probe slot is owned exactly once per ticket.

    A second concurrent request during HALF_OPEN must NOT consume a
    second probe slot; it must be rejected or queued, not admitted as
    a probe.
    """

    def setUp(self):
        set_gateway_draining(False)

    def tearDown(self):
        set_gateway_draining(False)

    def test_half_open_admits_one_probe_not_a_storm(self):
        """Only one probe slot is consumed during HALF_OPEN recovery.

        With ``circuit_breaker_probe_max = 1`` and a HALF_OPEN circuit,
        the first eligible request acquires the probe.  A second
        concurrent request must NOT acquire another probe slot.
        """
        config = _config(max_concurrent_global=4,
                         max_concurrent_per_client=4)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            route = ctl._route("m")
            route.state = "HALF_OPEN"
            route.half_open_probes = 0
            self.assertEqual(route.config.circuit_breaker_probe_max, 1)

            # First request: admitted as a recovery probe.
            t1 = ctl.acquire(client="probe1", model="m", timeout=0.5)
            self.assertIsNotNone(t1)
            self.assertTrue(t1._recovery_probe)
            self.assertEqual(route.half_open_probes, 1)

            # Second request: must NOT get a second probe slot.
            t2 = ctl.acquire(client="probe2", model="m", timeout=0.5)
            # Either rejected (None) or admitted WITHOUT a probe flag.
            if t2 is not None:
                self.assertFalse(
                    getattr(t2, "_recovery_probe", False),
                    "Second concurrent request must not acquire a "
                    "second probe slot")
            self.assertEqual(route.half_open_probes, 1)

            # Release the first probe: slot is restored.
            ctl.release(client="probe1", model="m", ticket=t1)
            self.assertEqual(route.half_open_probes, 0)

            # Now a third request CAN get a probe slot.
            t3 = ctl.acquire(client="probe3", model="m", timeout=0.5)
            self.assertIsNotNone(t3)
            self.assertTrue(t3._recovery_probe)
            self.assertEqual(route.half_open_probes, 1)
            ctl.release(client="probe3", model="m", ticket=t3)
        finally:
            ctl.close()

    def test_failed_release_restores_probe_slot(self):
        """A release that fails mid-update restores the probe ownership.

        If the local counter mutation raises after the probe slot is
        released, the rollback must re-assert the probe ownership so
        the slot is not lost.
        """
        config = _config(max_concurrent_global=2,
                         max_concurrent_per_client=2)
        budget = _shared_budget(config)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"),
            shared_budget=budget, account="A")
        try:
            route = ctl._route("m")
            route.state = "HALF_OPEN"
            route.half_open_probes = 0
            ticket = ctl.acquire(client="probe", model="m", timeout=0)
            self.assertIsNotNone(ticket)
            self.assertTrue(ticket._recovery_probe)
            self.assertEqual(route.half_open_probes, 1)

            # Inject a failure in the local counter mutation.
            # _active_by_priority always uses __setitem__ (max(0, x-1)),
            # so FailOnce raises reliably, unlike _active_by_model which
            # may .pop() for the last entry.
            class FailOnce(dict):
                failed = False
                def __setitem__(self, key, value):
                    if not self.failed:
                        self.failed = True
                        raise RuntimeError("injected mid-release failure")
                    return super().__setitem__(key, value)

            original_priority = ctl._active_by_priority
            ctl._active_by_priority = FailOnce(dict(original_priority))
            with self.assertRaisesRegex(RuntimeError, "mid-release"):
                ctl.release(client="probe", model="m", ticket=ticket)

            # Probe slot must be restored by rollback.
            self.assertTrue(ticket._recovery_probe)
            self.assertEqual(route.half_open_probes, 1)

            # Retry the release: succeeds normally.
            ctl._active_by_priority = original_priority
            ctl.release(client="probe", model="m", ticket=ticket)
            self.assertFalse(ticket._recovery_probe)
            self.assertEqual(route.half_open_probes, 0)
        finally:
            ctl.close()


# ---------------------------------------------------------------------------
# Defect 5: Bounded admission state
# ---------------------------------------------------------------------------

class TestBoundedAdmissionState(unittest.TestCase):
    """Verify model-keyed and client-keyed state is LRU-bounded.

    - Model state: MAX_TRACKED_MODELS (512) entries, key length ≤ 128.
    - Client state: MAX_TRACKED_CLIENTS (1024) entries.
    - Live reservations, active cooldowns, non-CLOSED circuits are pinned.
    - Evicted client history rolls into an aggregate bucket.
    """

    def setUp(self):
        set_gateway_draining(False)

    def tearDown(self):
        set_gateway_draining(False)

    def test_model_state_lru_bounded(self):
        """Per-model state dicts do not exceed MAX_TRACKED_MODELS."""
        from gateway.admission_route_state import MAX_TRACKED_MODELS
        config = _config(max_concurrent_global=512)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            # Touch MAX_TRACKED_MODELS + 50 distinct models.
            for i in range(MAX_TRACKED_MODELS + 50):
                ctl._route(f"model-{i:04d}")
            self.assertLessEqual(
                len(ctl._model_lru), MAX_TRACKED_MODELS,
                "model LRU index must not exceed MAX_TRACKED_MODELS")
            self.assertLessEqual(
                len(ctl._circuits), MAX_TRACKED_MODELS + 10,
                "circuit table must stay bounded")
        finally:
            ctl.close()

    def test_model_key_length_bounded(self):
        """Model keys longer than 128 chars are truncated/hashed."""
        from gateway.admission_route_state import (
            MAX_MODEL_KEY_LENGTH, _bounded_model_state_key)
        long_model = "x" * 500
        key = _bounded_model_state_key(long_model)
        self.assertLessEqual(
            len(key), MAX_MODEL_KEY_LENGTH,
            "bounded model key must not exceed MAX_MODEL_KEY_LENGTH")

    def test_live_reservation_not_evicted(self):
        """A model with an active reservation is pinned by LRU eviction."""
        from gateway.admission_route_state import MAX_TRACKED_MODELS
        config = _config(max_concurrent_global=512, max_concurrent_per_client=512)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            # Admit a request on 'live-model' to create a live reservation.
            ticket = ctl.acquire(client="c", model="live-model",
                                  timeout=0.5)
            self.assertIsNotNone(ticket)
            live_key = ctl._model_key("live-model")
            self.assertEqual(ctl._active_by_model.get(live_key, 0), 1)

            # Touch enough other models to trigger eviction.
            for i in range(MAX_TRACKED_MODELS + 10):
                ctl._route(f"filler-{i:04d}")

            # The live model must still be in the LRU and active maps.
            self.assertIn(live_key, ctl._model_lru)
            self.assertEqual(ctl._active_by_model.get(live_key, 0), 1)

            ctl.release(client="c", model="live-model", ticket=ticket)
        finally:
            ctl.close()

    def test_open_circuit_not_evicted(self):
        """A model with an OPEN circuit is pinned by LRU eviction."""
        from gateway.admission_route_state import MAX_TRACKED_MODELS
        config = _config(max_concurrent_global=512)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            # Open a circuit on 'open-model'.
            route = ctl._route("open-model")
            route.state = "OPEN"
            route.next_probe_at = ctl._clock() + 60.0
            open_key = ctl._model_key("open-model")

            # Touch enough other models to trigger eviction.
            for i in range(MAX_TRACKED_MODELS + 10):
                ctl._route(f"filler-{i:04d}")

            # The open-circuit model must still be present.
            self.assertIn(open_key, ctl._model_lru)
            circuit_id = __import__("gateway.routing", fromlist=[
                "build_circuit_id"]).build_circuit_id(
                open_key, ctl._provider_id, ctl._endpoint_id,
                ctl._account_id)
            self.assertIn(circuit_id, ctl._circuits)
            self.assertEqual(ctl._circuits[circuit_id].state, "OPEN")
        finally:
            ctl.close()

    def test_client_history_eviction_rolls_into_aggregate(self):
        """Evicted client totals fold into OTHER_CLIENT, not lost.

        When ``_client_total`` exceeds ``max_client_history``, the
        oldest client's total is moved to the OTHER_CLIENT aggregate
        bucket rather than being silently dropped.
        """
        config = _config(max_concurrent_global=4)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"))
        try:
            history_limit = config.max_client_history
            # Record history for more clients than the limit.
            for i in range(history_limit + 5):
                ctl._record_client_total(f"client-{i:03d}")

            # The OTHER_CLIENT bucket must have absorbed the evicted totals.
            self.assertIn(ctl.OTHER_CLIENT, ctl._client_total)
            self.assertGreater(ctl._client_total[ctl.OTHER_CLIENT], 0)
            # The history dict must not exceed the limit (plus the aggregate).
            self.assertLessEqual(
                len(ctl._client_total), history_limit + 1)
        finally:
            ctl.close()

    def test_shared_budget_client_lru_bounded(self):
        """Shared budget client tracking is LRU-bounded."""
        from gateway.admission_shared_index import MAX_BUDGET_TRACKED_CLIENTS
        config = _config(max_concurrent_global=512, max_concurrent_per_client=512)
        budget = _shared_budget(config)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"),
            shared_budget=budget, account="A")
        try:
            # Touch more clients than the budget limit.
            for i in range(MAX_BUDGET_TRACKED_CLIENTS + 10):
                budget._touch_client(budget._client_key(f"client-{i:04d}"))
            self.assertLessEqual(
                len(budget._client_lru), MAX_BUDGET_TRACKED_CLIENTS,
                "shared budget client LRU must not exceed "
                "MAX_BUDGET_TRACKED_CLIENTS")
        finally:
            ctl.close()


# ---------------------------------------------------------------------------
# Defect 2 supplement: generation replacement (with_policy) conservation
# ---------------------------------------------------------------------------

class TestGenerationReplacementConservation(unittest.TestCase):
    """(i) Generation replacement (with_policy) preserves live counters.

    A with_policy view shares the same live counters as the original.
    Admitting through the view and releasing through the original (or
    vice versa) must conserve all counters.
    """

    def setUp(self):
        set_gateway_draining(False)

    def tearDown(self):
        set_gateway_draining(False)

    def test_cross_generation_admit_release_conserved(self):
        """Admit through original, release through with_policy view."""
        config = _config(max_concurrent_global=2, max_concurrent_per_client=2)
        budget = _shared_budget(config)
        ctl = AdmissionController(
            config, route=RouteContext("A", config.upstream, "/"),
            shared_budget=budget, account="A")
        try:
            # Create a new policy view (simulates generation replacement).
            new_config = replace(config, max_concurrent_global=4)
            new_budget = budget.with_policy(new_config)

            # Admit through the original controller/budget.
            ticket = ctl.acquire(client="gen", model="m", timeout=0.5)
            self.assertIsNotNone(ticket)
            self.assertEqual(budget.gateway_active, 1)
            self.assertEqual(new_budget.gateway_active, 1)

            # Release through the original — counters must be shared.
            ctl.release(client="gen", model="m", ticket=ticket)
            self.assertEqual(budget.gateway_active, 0)
            self.assertEqual(new_budget.gateway_active, 0)
            self.assertEqual(budget.accounting_anomalies, 0)
            self.assertEqual(new_budget.accounting_anomalies, 0)
        finally:
            ctl.close()


if __name__ == "__main__":
    unittest.main()