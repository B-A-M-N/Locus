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
_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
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

        A2 releases ingress after it enters A's admission queue, so B can
        reach its route controller and use the second execution slot.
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
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                if self.budget.snapshot()["active_by_provider"].get("A", 0) >= 1:
                    break
                time.sleep(0.01)
            self.assertGreaterEqual(
                self.budget.snapshot()["active_by_provider"].get("A", 0), 1,
                "A1 should be admitted and holding provider A's slot")

            t_a2.start()
            # Wait for A2 to be queued.
            deadline = time.monotonic() + 8.0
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
        - active_requests (ingress slots) = 0 -- A1 released its ingress
          slot when admitted, and queued A2 released its slot while waiting.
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
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                if self.budget.snapshot()["active_by_provider"].get("A", 0) >= 1:
                    break
                time.sleep(0.01)

            t_a2.start()
            deadline = time.monotonic() + 8.0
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
            # Both A1 and queued A2 have released their ingress slots.
            # Asserting this keeps the independent queue and execution
            # counters from drifting back into a shared bottleneck. The
            # queued counter is set before the handler thread releases its
            # ingress slot; under load the release lags, so wait for it
            # (bounded) before the hard equality assert.
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                if server.active_requests == 0:
                    break
                time.sleep(0.01)
            self.assertEqual(
                server.active_requests, 0,
                "active_requests counts INGRESS slots: admitted A1 and "
                "queued A2 must not hold ingress")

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


# ---------------------------------------------------------------------------
# Admission conservation qualification: shared-budget lifecycle transitions
# ---------------------------------------------------------------------------

class TestSharedBudgetLifecycleConservation(unittest.TestCase):
    """Qualify every lifecycle transition of the SHARED budget with two
    controllers: queue-drain wakeup across controllers, cancellation
    racing a cross-controller wake, retry re-admission slots, duplicate
    release at both layers, controller close with a peer waiter, and
    generation replacement. Conservation invariant throughout: for every
    transition, gateway_active equals the number of live reservations,
    and accounting_anomalies stays zero unless a defect is being shown.
    """

    def setUp(self):
        set_gateway_draining(False)
        # The SHARED gateway level is the scarce one (2 slots); provider
        # and local limits stay wide so refusals name gateway_capacity.
        self.config = _config(
            max_concurrent_global=2, max_concurrent_per_client=8,
            max_concurrent_per_model=8, provider_limits={"A": 2, "B": 2})
        self.budget = _shared_budget(self.config)
        self.cA = AdmissionController(
            self.config, route=RouteContext("A", self.config.upstream, "/"),
            shared_budget=self.budget, account="A")
        self.cB = AdmissionController(
            self.config, route=RouteContext("B", self.config.upstream, "/"),
            shared_budget=self.budget, account="B")
        self._controllers = (self.cA, self.cB)

    def tearDown(self):
        for ctl in self._controllers:
            try:
                ctl.close()
            except Exception:
                pass
        set_gateway_draining(False)

    def _assert_conserved(self, expected_active, expected_anomalies=0):
        self.assertEqual(self.budget.gateway_active, expected_active)
        self.assertEqual(self.budget.accounting_anomalies, expected_anomalies)
        for ctl in self._controllers:
            self.assertEqual(ctl._accounting_anomalies, expected_anomalies)

    def test_cross_controller_shared_release_wakes_peer_queue(self):
        """A queued waiter on A is admitted when B releases a shared slot.

        The wake is prompt (B's release wakes peer A synchronously via
        wake_waiters(exclude=self)), not left to the 1s timed-wait
        backstop, and the shared counters conserve exactly.
        """
        holder_a = self.cA.acquire(client="a1", model="m", timeout=1.0)
        holder_b = self.cB.acquire(client="b1", model="m", timeout=1.0)
        self.assertIsNotNone(holder_a)
        self.assertIsNotNone(holder_b)
        self._assert_conserved(2)

        waiter = self.cA.request_admission(
            client="a2", priority=1, model="m", timeout=5.0)
        self.assertIsNotNone(waiter)
        self.assertFalse(waiter.is_set())

        # B releases its shared slot: peer A's queue must be reconsidered.
        self.cB.release(client="b1", model="m", ticket=holder_b)
        self.assertTrue(waiter.is_set(),
                        "peer queue must be woken by a cross-controller "
                        "shared release, not left to the timed backstop")
        self._assert_conserved(2)

        self.cA.release(client="a1", model="m", ticket=holder_a)
        self.cA.release(client="a2", model="m", ticket=waiter)
        self._assert_conserved(0)

    def test_cancelled_peer_waiter_is_discarded_on_shared_wake(self):
        """A cancelled queued waiter is withdrawn when the wake arrives.

        The shared release wakes A's queue; the discard path removes the
        cancelled entry instead of reserving capacity for dead work. No
        reservation, no anomaly, and the freed slot stays free.
        """
        holder_a = self.cA.acquire(client="a1", model="m", timeout=1.0)
        holder_b = self.cB.acquire(client="b1", model="m", timeout=1.0)
        self._assert_conserved(2)

        cancelled = threading.Event()
        cancelled.set()
        waiter = self.cA.request_admission(
            client="a2", priority=1, model="m", timeout=5.0)
        self.assertIsNotNone(waiter)

        # Cancel BEFORE the wake: _discard_inactive_queued must withdraw it.
        result_holder = {}

        def wait_thread():
            result_holder["result"] = self.cA.wait_for_admission(
                waiter, timeout=5.0, cancel_check=cancelled.is_set)

        thread = threading.Thread(target=wait_thread, daemon=True)
        thread.start()
        thread.join(timeout=2.0)
        self.assertFalse(result_holder.get("result", True))
        self.assertEqual(waiter._admission_state, "client_disconnected")

        # The wake after B's release finds the queue empty (or discards
        # the cancelled entry): the slot stays free for the next arrival.
        self.cB.release(client="b1", model="m", ticket=holder_b)
        self.assertEqual(self.cA.get_status()["queued"], 0)
        self._assert_conserved(1)

        # A fresh arrival can now take the freed shared slot.
        fresh = self.cA.acquire(client="a3", model="m", timeout=1.0)
        self.assertIsNotNone(fresh)
        self._assert_conserved(2)
        self.cA.release(client="a3", model="m", ticket=fresh)
        self.cA.release(client="a1", model="m", ticket=holder_a)
        self._assert_conserved(0)

    def test_close_one_controller_wakes_peer_waiter_on_final_release(self):
        """Closing A does not strand B's shared-capacity waiter.

        A holds a shared slot and is closed; its held ticket is released
        afterwards. B's queued waiter must be admitted by the wake from
        that release even though A is shut down (A's own _try_admit_next
        refuses to reserve, but the shared slot still goes to B).
        """
        holder_a = self.cA.acquire(client="a1", model="m", timeout=1.0)
        holder_b = self.cB.acquire(client="b1", model="m", timeout=1.0)
        self._assert_conserved(2)
        waiter = self.cB.request_admission(
            client="b2", priority=1, model="m", timeout=5.0)
        self.assertFalse(waiter.is_set())

        self.cA.close()
        self.cA.release(client="a1", model="m", ticket=holder_a)
        self.assertTrue(waiter.is_set(),
                        "a closed controller's release must still wake the "
                        "peer queue holding the freed shared slot")
        self._assert_conserved(2)
        self.cB.release(client="b1", model="m", ticket=holder_b)
        self.cB.release(client="b2", model="m", ticket=waiter)
        self._assert_conserved(0)

    def test_wake_cursor_rotates_and_survives_a_dead_registration(self):
        """wake_waiters rotates the wake cursor and never retains or breaks
        on a garbage-collected controller registration."""
        import gc
        import weakref

        # A FRESH budget: setUp's controllers register themselves on the
        # class budget, and the cursor rotates across EVERY registered
        # controller -- this test needs a registry containing only stubs.
        budget = _shared_budget(self.config)
        woken = []

        class _StubController:
            def __init__(self, name):
                self.name = name

            def _wake_from_shared_release(self):
                woken.append(self.name)

        stub_a = _StubController("A")
        stub_b = _StubController("B")
        budget.register_controller(stub_a)
        budget.register_controller(stub_b)
        try:
            budget.wake_waiters()
            self.assertEqual(sorted(woken), ["A", "B"])
            # The cursor rotates the start position: across three wakes
            # every peer is woken each time and the FIRST-WOKEN is not
            # always the same controller (order-independent rotation).
            starts = []
            for _ in range(3):
                woken.clear()
                budget.wake_waiters()
                self.assertEqual(sorted(woken), ["A", "B"])
                starts.append(woken[0])
            self.assertEqual(len(set(starts)), 2,
                             "wake cursor must rotate, not pin one peer: "
                             "starts=%r" % (starts,))

            # A garbage-collected registration must neither break the
            # wake nor accumulate in the registry.
            woken.clear()
            stub_a = None
            gc.collect()
            budget.wake_waiters()
            self.assertEqual(woken, ["B"])
            self.assertEqual(
                budget.snapshot()["wake_failures"], 0)
        finally:
            stub_a = stub_b = None
            gc.collect()

    def test_retry_slots_are_exactly_once_and_capped(self):
        """Concurrent-retry budget: slots are capped, released exactly
        once, and an unmatched release is an anomaly, never underflow."""
        config = _config(max_concurrent_global=8)
        # Read via getattr() by retry_budget_limits(); set as attributes so
        # the test does not depend on GatewayConfig's constructor surface.
        config.retry_budget_percent = 0
        config.retry_budget_min_concurrency = 2
        budget = _shared_budget(config)
        try:
            # Two slots from the minimum; the third is refused by scope.
            self.assertTrue(budget.acquire_retry_slot("A"))
            self.assertTrue(budget.acquire_retry_slot("A"))
            self.assertFalse(budget.acquire_retry_slot("A"))
            self.assertEqual(
                budget.last_rejection_reason, "retry_budget_exhausted")
            # An unrelated scope is independent.
            self.assertTrue(budget.acquire_retry_slot("B"))

            budget.release_retry_slot("A")
            self.assertTrue(budget.acquire_retry_slot("A"))

            # Empty the scope (releases are legitimate to zero), then a
            # DUPLICATE release of the same scope: an anomaly counted,
            # never underflow.
            budget.release_retry_slot("A")
            budget.release_retry_slot("A")
            anomalies_before = budget.accounting_anomalies
            budget.release_retry_slot("A")
            self.assertEqual(
                budget.accounting_anomalies, anomalies_before + 1)
            self.assertEqual(
                budget.snapshot()["gateway_wide"]["active"], 0)
            self.assertEqual(budget._active_retries, 1)  # only B's slot
            budget.release_retry_slot("B")
            self.assertEqual(budget._active_retries, 0)
            self.assertEqual(budget._active_retries_by_provider, {})
        finally:
            pass

    def test_successive_shared_releases_drain_two_peer_queues(self):
        """One waiter queued per peer; successive releases drain both
        queues with every counter conserving exactly at each step."""
        holder_a = self.cA.acquire(client="a1", model="m", timeout=1.0)
        holder_b = self.cB.acquire(client="b1", model="m", timeout=1.0)
        self._assert_conserved(2)
        waiter_a = self.cA.request_admission(
            client="a2", priority=1, model="m", timeout=5.0)
        waiter_b = self.cB.request_admission(
            client="b2", priority=1, model="m", timeout=5.0)
        self.assertFalse(waiter_a.is_set())
        self.assertFalse(waiter_b.is_set())

        self.cA.release(client="a1", model="m", ticket=holder_a)
        # A's own release must also (eventually) serve its own queue even
        # though peers got the first chance at the slot.
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and not (waiter_a.is_set()
                                                   or waiter_b.is_set()):
            time.sleep(0.005)
        first = waiter_a.is_set() + waiter_b.is_set()
        self.assertEqual(first, 1, "exactly one shared slot was freed")
        self._assert_conserved(2)

        # Release the other holder: the remaining waiter is served.
        self.cB.release(client="b1", model="m", ticket=holder_b)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and not (waiter_a.is_set()
                                                   and waiter_b.is_set()):
            time.sleep(0.005)
        self.assertTrue(waiter_a.is_set() and waiter_b.is_set())
        self._assert_conserved(2)

        self.cA.release(client="a2", model="m", ticket=waiter_a)
        self.cB.release(client="b2", model="m", ticket=waiter_b)
        self._assert_conserved(0)

    def test_shared_budget_layer_duplicate_release_is_anomaly(self):
        """(j) The BUDGET's own exactly-once guard, qualified end to end.

        The controller already refuses a second ticket release before
        the budget is reached; this drives the budget's own guard by
        releasing the settled shared reservation directly. The anomaly
        is counted at the budget and no counter moves.
        """
        holder_a = self.cA.acquire(client="a1", model="m", timeout=1.0)
        holder_b = self.cB.acquire(client="b1", model="m", timeout=1.0)
        self._assert_conserved(2)

        shared = holder_a._shared_reservation
        self.assertIsNotNone(shared)
        self.cA.release(client="a1", model="m", ticket=holder_a)
        self._assert_conserved(1)

        # The settled reservation is released AGAIN, straight at the
        # budget layer: counted once at the budget, no capacity touched,
        # and the controller-local anomaly count stays clean (the
        # controller never saw this release).
        anomalies_before = self.budget.accounting_anomalies
        self.budget.release(shared)
        self.assertEqual(
            self.budget.accounting_anomalies, anomalies_before + 1)
        self.assertEqual(self.budget.gateway_active, 1)
        self.assertEqual(self.cA._accounting_anomalies, 0)
        self.assertEqual(self.cB._accounting_anomalies, 0)

        self.cB.release(client="b1", model="m", ticket=holder_b)
        self.assertEqual(self.budget.gateway_active, 0)
        self.assertEqual(self.budget.accounting_anomalies, anomalies_before + 1)

    def test_cancel_racing_cross_controller_wake_keeps_invariants(self):
        """(k) Cancellation set AROUND the wake: either outcome conserves.

        Each round, the cancel flag is set at a shifting offset relative
        to the cross-controller release. Whether the waiter is admitted
        first or withdrawn, the invariants must hold exactly: no lost
        reservation, no stuck admission, no anomaly, and the freed slot
        is reusable.
        """
        for round_index in range(30):
            holder_a = self.cA.acquire(
                client=f"a1-r{round_index}", model="m", timeout=2.0)
            holder_b = self.cB.acquire(
                client=f"b1-r{round_index}", model="m", timeout=2.0)
            self._assert_conserved(2)

            cancelled = threading.Event()
            waiter = self.cA.request_admission(
                client=f"a2-r{round_index}", priority=1, model="m",
                timeout=5.0)
            self.assertIsNotNone(waiter)

            # The race: the cancel lands at a shifting offset around the
            # wake (before it, up to just after it).
            def cancel_check():
                return cancelled.is_set()

            result_holder = {}

            def wait_thread():
                result_holder["result"] = self.cA.wait_for_admission(
                    waiter, timeout=5.0, cancel_check=cancel_check)

            thread = threading.Thread(target=wait_thread, daemon=True)
            thread.start()
            time.sleep(0.0002 * (round_index % 10))
            cancelled.set()
            self.cB.release(
                client=f"b1-r{round_index}", model="m", ticket=holder_b)
            thread.join(timeout=5.0)
            self.assertFalse(thread.is_alive(),
                             "round %d: the waiter thread must terminate" %
                             round_index)

            admitted = waiter.is_set()
            self.assertEqual(result_holder.get("result", admitted), admitted)
            if admitted:
                # Admitted before the cancel: a live reservation the
                # caller must settle; counters reflect it exactly.
                self._assert_conserved(2)
                self.cA.release(
                    client=f"a2-r{round_index}", model="m", ticket=waiter)
            else:
                # Cancelled before admission: the slot stays free.
                self._assert_conserved(1)
                self.assertEqual(self.cA.get_status()["queued"], 0)

            self.cA.release(
                client=f"a1-r{round_index}", model="m", ticket=holder_a)
            self._assert_conserved(0)

        # The sustained race left no residue.
        self.assertEqual(self.budget.snapshot()["wake_failures"], 0)


# ---------------------------------------------------------------------------
# Stress: sustained cross-controller shared releases, wake rotation
# ---------------------------------------------------------------------------

class TestSharedWakeRotationUnderLoad(unittest.TestCase):
    """Sustained release pressure across three controllers sharing a
    capacity-2 budget. Every round frees one slot contested by two peer
    queues. Proves, under sustained load: (a) no lost wakeup (every
    round admits within a deadline), (b) exact conservation (one
    admission per freed slot, zero anomalies, zero wake failures),
    (c) the peer wake order follows the rotating-cursor contract --
    identity-sorted registry, releaser excluded, cursor advancing to
    the first woken controller -- so wake order cannot pin one peer,
    and (d) no controller loses every race (starvation verdict).
    """

    ROUNDS = 60
    ROUND_DEADLINE_S = 5.0

    def setUp(self):
        set_gateway_draining(False)
        self.config = _config(
            max_concurrent_global=2, max_concurrent_per_client=8,
            max_concurrent_per_model=8,
            provider_limits={"A": 3, "B": 3, "C": 3},
            environment_providers={"A": "A", "B": "B", "C": "C"})
        self.budget = _shared_budget(self.config)
        self.controllers = {
            name: AdmissionController(
                self.config, route=RouteContext(name, self.config.upstream, "/"),
                shared_budget=self.budget, account=name)
            for name in ("A", "B", "C")}

    def tearDown(self):
        for ctl in self.controllers.values():
            try:
                ctl.close()
            except Exception:
                pass
        set_gateway_draining(False)

    def test_sustained_cross_controller_releases_starve_no_peer(self):
        import collections
        import weakref

        # Instrument the controllers to record the OBSERVED peer wake
        # order of every release burst.
        burst = []
        originals = {}
        for name, ctl in self.controllers.items():
            originals[name] = ctl._wake_from_shared_release

            def make_recorder(name, orig):
                def recorder():
                    burst.append(name)
                    return orig()
                return recorder

            ctl._wake_from_shared_release = make_recorder(
                name, originals[name])

        held = collections.deque()
        wins = collections.Counter()
        slowest_round_s = 0.0
        # Two holders fill the shared budget; the third controller
        # is the first idle contestant.
        for name in ("A", "B"):
            ticket = self.controllers[name].acquire(
                client=f"{name}-seed", model="m", timeout=2.0)
            self.assertIsNotNone(ticket)
            held.append((name, f"{name}-seed", ticket))
        self.assertEqual(self.budget.gateway_active, 2)

        # Replay state of the documented rotation contract: identity
        # order is stable for live objects; the cursor is the first
        # woken controller of the previous release.
        registry = sorted(self.controllers.values(), key=id)
        cursor = None

        for round_index in range(self.ROUNDS):
            started = time.monotonic()
            releaser_name, releaser_client, releaser_ticket = held.popleft()
            releaser_ctl = self.controllers[releaser_name]
            others = [name for name in ("A", "B", "C")
                      if name != releaser_name]
            # Two contestants for the one freed slot.
            entries = {}
            for name in others:
                client = f"{name}-r{round_index}"
                entry = self.controllers[name].request_admission(
                    client=client, priority=1, model="m",
                    timeout=self.ROUND_DEADLINE_S)
                self.assertIsNotNone(entry)
                entries[name] = (client, entry)

            burst.clear()
            self.controllers[releaser_name].release(
                client=releaser_client, model="m", ticket=releaser_ticket)

            # The release burst wakes BOTH non-releasing peers first
            # (the releasing controller is woken last, after peers have
            # had their first chance), and the FIRST-WOKEN must follow
            # the rotation contract exactly.
            peer_wake = [name for name in burst if name != releaser_name]
            self.assertEqual(sorted(peer_wake), sorted(others),
                             "round %d: both peers must be woken, got %r"
                             % (round_index, burst))
            self.assertTrue(burst and burst[-1] == releaser_name,
                            "round %d: the releaser must be woken last, "
                            "got %r" % (round_index, burst))
            burst = [name for name in burst if name != releaser_name]
            if cursor is not None and cursor in registry:
                index = registry.index(cursor)
                registry = registry[index + 1:] + registry[:index + 1]
            # NOTE: cursor is a controller OBJECT (from the observed
            # burst), not a name -- the registry holds objects.
            ordered = [ctl for ctl in registry
                       if ctl.account != releaser_name]
            expected_first = ordered[0].account
            self.assertEqual(burst[0], expected_first,
                             "round %d: wake order must rotate per the "
                             "contract (expected first-woken %r, got %r)"
                             % (round_index, expected_first, burst[0]))
            cursor = self.controllers[burst[0]]

            # EXACTLY one admission for the exactly-one freed slot,
            # within the deadline (a lost wakeup surfaces here).
            deadline = started + self.ROUND_DEADLINE_S
            admitted = []
            while time.monotonic() < deadline:
                admitted = [name for name, (_, entry) in entries.items()
                            if entry.is_set()]
                if admitted:
                    break
                time.sleep(0.002)
            self.assertEqual(len(admitted), 1,
                             "round %d: exactly one freed slot must "
                             "produce exactly one admission, got %r"
                             % (round_index, admitted))
            winner = admitted[0]
            wins[winner] += 1
            loser = [name for name in others if name != winner][0]
            # Prune the losing contestant: bounded queue, sustained load.
            loser_client, loser_entry = entries[loser]
            self.assertTrue(self.controllers[loser].reject_queued(
                loser_entry, "stress_round_robin_loss"))
            held.append((winner, entries[winner][0], entries[winner][1]))

            # Conservation at every step of the sustained load.
            self.assertEqual(self.budget.gateway_active, 2)
            self.assertEqual(self.budget.accounting_anomalies, 0)
            self.assertEqual(
                self.budget.snapshot()["wake_failures"], 0)
            slowest_round_s = max(slowest_round_s,
                                  time.monotonic() - started)

        # The starvation verdict: with the wake order rotating, no
        # controller may lose every race across the sustained load.
        self.assertTrue(
            all(wins[name] >= 1 for name in ("A", "B", "C")),
            "wake rotation failed to prevent starvation: wins=%r "
            "after %d rounds (slowest round %.3fs)"
            % (dict(wins), self.ROUNDS, slowest_round_s))

        # Full drain conserves everything.
        while held:
            name, client, ticket = held.popleft()
            self.controllers[name].release(
                client=client, model="m", ticket=ticket)
        self.assertEqual(self.budget.gateway_active, 0)
        self.assertEqual(self.budget.accounting_anomalies, 0)
        for ctl in self.controllers.values():
            self.assertEqual(ctl.get_status()["queued"], 0)


if __name__ == "__main__":
    unittest.main()
