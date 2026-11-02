"""Deterministic contract tests for the ingress/execution worker-pool split.

WP-B (cross-provider worker starvation) split the single bounded worker pool
in ``gateway/runtime/server.py`` into two bounded pools:

* INGRESS pool - ``active_requests`` (threads holding an ingress slot,
  admitted OR waiting for admission) and ``_ingress_waiting``.
* EXECUTION pool - ``worker_pool_snapshot["active"]`` (threads past
  admission, dispatching to a provider) and ``waiting_for_worker``.

A request holds an ingress slot while it waits for admission; once admission
is granted it releases the ingress slot and acquires an execution slot.  A
retry release reverses that transition (execution slot released, ingress
slot re-acquired).  Because an admission WAIT holds only an ingress slot,
an eligible request on a provider with free capacity can proceed while
another request waits on its own provider.

These tests assert on the server's own accounting (slot counts, snapshots,
and the operator ``runtime_capacity_snapshot`` projection) rather than wall
clock, so they cannot flake.  They FAIL against the pre-WP-B single-pool
``server.py`` (which had no separate ingress/execution pools) and PASS
against the corrected two-pool code, so each is a genuine regression guard
that would catch a change re-coupling ingress to execution.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

# Ensure repo root is importable when run from the worktree.
_REPO = os.path.dirname(os.path.abspath(__file__))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

import http.client

from gateway.admission import AdmissionController, SharedAdmissionBudget
from gateway.admission_coordinator import AdmissionCoordinator
from gateway.admission_shared import set_gateway_draining
from gateway.config import GatewayConfig, RouteContext
from gateway.runtime.server import BoundedThreadingHTTPServer
from gateway.runtime.server import runtime_capacity_snapshot


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _config(**overrides) -> GatewayConfig:
    """A GatewayConfig with small bounds suited to fast unit tests."""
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


def _shared_budget(config: GatewayConfig) -> SharedAdmissionBudget:
    return SharedAdmissionBudget.from_config(config)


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


def _wait(predicate, timeout: float = 8.0, msg: str = "condition not met"):
    """Poll a predicate until true; return bool. Never asserts."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


# ---------------------------------------------------------------------------
# Server fixture with a step-controllable handler
# ---------------------------------------------------------------------------

class _ContractControl:
    """Shared synchronization between the driven handler and the test."""

    def __init__(self):
        self.ready = threading.Event()
        self.go = threading.Event()
        self.last_report: Optional[Tuple[str, Dict[str, Any]]] = None
        self.release_event = threading.Event()
        self.lock = threading.Lock()


class _ContractHandler(AdmissionCoordinator, BaseHTTPRequestHandler):
    """Handler driven by a step spec so the test controls the exact order.

    The server wraps this class with the execution-slot transition hooks
    (``_on_admission_granted`` / ``_on_admission_released``).  A request body
    selects a route and an ordered list of ops:

    * ``inspect``      - report server slot counters (no state change).
    * ``grant``        - ``_admit_request`` (triggers the granted hook).
    * ``release``      - release the admission ticket and call
                         ``_on_admission_released`` (retry-reversal).
    * ``hold``         - block until the test's ``release_event`` is set.

    In auto mode (``"auto": true``) ops run without pausing.  Otherwise each
    op is followed by a report and the handler waits for ``control.go``,
    which lets the test assert counters deterministically at each step.
    """
    protocol_version = "HTTP/1.0"
    log_file_handle = None
    log_degraded = False
    config: Optional[GatewayConfig] = None

    def __init__(self, *args, **kwargs):
        self.log_lock = threading.Lock()
        self._route_name = "A"
        self._ticket = None
        super().__init__(*args, **kwargs)

    # -- AdmissionCoordinator interface ---------------------------------
    def _ctl(self) -> AdmissionController:
        return self.server.admission_controllers[self._route_name]

    def _client_is_disconnected(self) -> bool:
        return False

    def _report_log_failure(self, exc: Exception) -> None:
        pass

    def log_message(self, *args, **kwargs):
        pass

    # -- slot observer --------------------------------------------------
    def _snap(self) -> Dict[str, Any]:
        ws = dict(self.server.worker_pool_snapshot)
        return {"active_requests": self.server.active_requests,
                "worker_pool": ws}

    def _report(self, label: str) -> None:
        ctrl = self.server.control
        with ctrl.lock:
            ctrl.last_report = (label, self._snap())
        ctrl.ready.set()
        ctrl.go.wait(timeout=20)
        ctrl.go.clear()

    # -- request handling ------------------------------------------------
    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length) if length else b"{}"
        spec = json.loads(body)
        self._route_name = spec.get("route", "A")
        client = spec.get("client", "test")
        model = spec.get("model", "m")
        steps = spec.get("steps", [])
        auto = spec.get("auto", False)
        ctl = self._ctl()
        status = 200
        try:
            for op in steps:
                if op == "inspect":
                    if not auto:
                        self._report("inspect")
                elif op == "grant":
                    entry = _mock_entry(client=client, model=model)
                    ticket = self._admit_request(
                        entry, client, 0, model, timeout=5.0)
                    if ticket is None:
                        status = 503
                    else:
                        self._ticket = ticket
                    if not auto:
                        self._report("grant")
                elif op == "release":
                    if self._ticket is not None:
                        try:
                            ctl.release(client, 0, model, ticket=self._ticket)
                        finally:
                            self._ticket = None
                    self._on_admission_released()
                    if not auto:
                        self._report("release")
                elif op == "hold":
                    self.server.control.release_event.wait(timeout=25)
                else:
                    raise ValueError(f"unknown op {op!r}")
        finally:
            # Balance any admission ticket still held when the handler exits.
            if self._ticket is not None:
                try:
                    ctl.release(client, 0, model, ticket=self._ticket)
                except Exception:
                    pass
                self._ticket = None
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")


def _start_server(controllers, *, max_workers: int):
    """Start a BoundedThreadingHTTPServer with the step-driven handler."""
    server = BoundedThreadingHTTPServer(
        ("127.0.0.1", 0), _ContractHandler, max_workers=max_workers,
        header_timeout=5.0)
    server.admission_controllers = controllers
    server.control = _ContractControl()
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.02},
        daemon=True)
    thread.start()
    return server, thread


def _stop_server(server, thread):
    server.control.release_event.set()
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


def _post(port: int, spec: dict, timeout: float = 5.0) -> http.client.HTTPResponse:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    conn.request("POST", "/", body=json.dumps(spec).encode(),
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    resp.read()
    conn.close()
    return resp


def _post_in_thread(port: int, spec: dict, results: Dict, key: str,
                    done: threading.Event, timeout: float = 12.0):
    def run():
        try:
            results[key] = _post(port, spec, timeout=timeout).status
        except Exception:
            results[key] = None
        finally:
            done.set()
    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t


def _drive(server, port, spec, expected):
    """Run a step-driven request and assert the counter sequence.

    ``expected`` is a list of ``(label, callable(snapshot)->None)`` applied in
    the exact order the handler emits reports.  Each report is checked and
    then the handler is released to continue.
    """
    worker = threading.Thread(
        target=lambda: _post(port, spec, timeout=20), daemon=True)
    worker.start()
    for label, check in expected:
        if not server.control.ready.wait(timeout=15):
            raise AssertionError(
                f"handler never reached step {label!r}; "
                f"last report={server.control.last_report!r}")
        server.control.ready.clear()
        got_label, snap = server.control.last_report
        assert got_label == label, f"expected step {label!r}, got {got_label!r}"
        check(snap)
        server.control.go.set()
    worker.join(timeout=25)
    return worker


def _active(reqs_snapshot: Dict[str, Any]) -> int:
    return reqs_snapshot["worker_pool"]["active"]


# ---------------------------------------------------------------------------
# Contract tests
# ---------------------------------------------------------------------------

class TestWorkerPoolContract(unittest.TestCase):
    """Deterministic regression guards for the two-pool worker contract."""

    def setUp(self):
        set_gateway_draining(False)
        self.config = _config()
        self.budget = _shared_budget(self.config)
        self.controllers = _controllers(self.config, self.budget)

    def tearDown(self):
        for ctl in self.controllers.values():
            ctl.close()
        set_gateway_draining(False)

    # -- Isolation: an admission WAIT holds only an ingress slot. --------
    def test_admission_wait_holds_ingress_not_execution_and_B_proceeds(self):
        """A queued A waiter consumes no execution slot; B proceeds.

        FAILS pre-WP-B (single pool): the A waiter consumes a worker, so B
        cannot reach admission and starves.  PASSES on the two-pool fix.
        """
        server, thread = _start_server(self.controllers, max_workers=2)
        port = server.server_address[1]
        try:
            results: Dict[str, Any] = {}
            a1_done, a2_done, b_done = (
                threading.Event(), threading.Event(), threading.Event())

            _post_in_thread(port, {"client": "a1", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant", "hold"]},
                            results, "a1", a1_done, timeout=20)
            self.assertTrue(_wait(
                lambda: self.budget.snapshot()["active_by_provider"].get(
                    "A", 0) >= 1,
                msg="A1 should be admitted and holding provider A's slot"))
            self.assertGreaterEqual(
                self.budget.snapshot()["active_by_provider"].get("A", 0), 1)

            _post_in_thread(port, {"client": "a2", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "a2", a2_done, timeout=12)
            self.assertTrue(_wait(
                lambda: self.controllers["A"].get_status()["queued"] >= 1,
                msg="A2 should be queued for provider A's capacity"))

            # Snapshots while A1 is admitted and A2 admission-waiting.
            self.assertTrue(_wait(
                lambda: (server.active_requests == 1
                         and server.worker_pool_snapshot["active"] == 1)),
                "A1 (exec) + A2 (ingress only) should be the only slots held")
            self.assertEqual(server.active_requests, 1)  # only A2 on ingress
            self.assertEqual(server.worker_pool_snapshot["active"], 1)
            self.assertFalse(server.worker_pool_snapshot["saturated"])
            self.assertEqual(server.worker_pool_snapshot["waiting_for_worker"], 0)

            s = runtime_capacity_snapshot(server, self.controllers)
            self.assertEqual(s["worker_pool"]["active"], 1)
            self.assertEqual(s["workers_waiting_for_admission"], 1)
            self.assertEqual(s["admitted_inflight_streams"], 1)
            self.assertEqual(s["admission_queue_depth"], 1)

            # B (free capacity) proceeds while A is held.
            _post_in_thread(port, {"client": "b1", "route": "B", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "b", b_done, timeout=10)
            self.assertTrue(b_done.wait(timeout=8),
                            "B must complete while A is held")
            self.assertEqual(results.get("b"), 200)
            self.assertFalse(a1_done.is_set(), "A1 must still be held")
            self.assertEqual(self.controllers["A"].get_status()["queued"], 1)

            # After B drained, A is still the only active slot-holder.
            self.assertTrue(_wait(
                lambda: (server.worker_pool_snapshot["active"] == 1
                         and server.active_requests == 1)))
            self.assertEqual(server.active_requests, 1)
            self.assertEqual(server.worker_pool_snapshot["active"], 1)

            # Release A; the queued follower is admitted and completes.
            server.control.release_event.set()
            self.assertTrue(a1_done.wait(timeout=10))
            self.assertTrue(a2_done.wait(timeout=10))
            self.assertEqual(results.get("a1"), 200)
            self.assertEqual(results.get("a2"), 200)

            # All capacity returns to zero.
            self.assertTrue(_wait(
                lambda: (server.active_requests == 0
                         and server.worker_pool_snapshot["active"] == 0)))
            self.assertEqual(server.active_requests, 0)
            self.assertEqual(server.worker_pool_snapshot["active"], 0)
            self.assertEqual(self.budget.gateway_active, 0)
        finally:
            _stop_server(server, thread)

    # -- Ingress pool is bounded; overflow waits at the gate. ------------
    def test_ingress_pool_bounded_overflow_waits_at_gate(self):
        """The ingress pool is bounded at max_workers and no more enter.

        With max_workers=2, once A1 (execution) plus A2 and A3 (both
        admission-waiting on A) hold the two ingress slots, a fourth request
        (A4) blocks at the ingress gate WITHOUT consuming an execution slot or
        reaching admission.  Pre-WP-B there was no distinct ingress gate.
        """
        server, thread = _start_server(self.controllers, max_workers=2)
        port = server.server_address[1]
        try:
            results: Dict[str, Any] = {}
            a1_done, a2_done, a3_done, a4_done = (
                threading.Event(), threading.Event(), threading.Event(),
                threading.Event())

            _post_in_thread(port, {"client": "a1", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant", "hold"]},
                            results, "a1", a1_done, timeout=20)
            self.assertTrue(_wait(
                lambda: self.budget.snapshot()["active_by_provider"].get(
                    "A", 0) >= 1))
            for key, client in (("a2", "a2"), ("a3", "a3")):
                _post_in_thread(port, {"client": client, "route": "A",
                                       "model": "m", "auto": True,
                                       "steps": ["grant"]},
                                results, key, {"a2": a2_done, "a3": a3_done}[key],
                                timeout=12)

            # Both ingress slots are now held by A2 and A3 (A1 released its
            # ingress slot when granted). queued==2 means both reached A's
            # admission wait without ever taking an execution slot.
            self.assertTrue(_wait(
                lambda: self.controllers["A"].get_status()["queued"] >= 2))
            self.assertEqual(self.controllers["A"].get_status()["queued"], 2)
            self.assertEqual(server.active_requests, 2)   # A2 + A3 on ingress
            self.assertEqual(server.worker_pool_snapshot["active"], 1)  # A1 only
            self.assertFalse(server.worker_pool_snapshot["saturated"])
            s = runtime_capacity_snapshot(server, self.controllers)
            self.assertEqual(s["worker_pool"]["active"], 1)
            self.assertEqual(s["workers_waiting_for_admission"], 2)
            self.assertEqual(s["admission_queue_depth"], 2)

            # A4 cannot enter: the ingress gate is full. It neither reaches
            # admission nor consumes an execution slot.
            _post_in_thread(port, {"client": "a4", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "a4", a4_done, timeout=20)
            self.assertTrue(_wait(
                lambda: server._ingress_waiting >= 1,
                msg="A4 should be waiting at the bounded ingress gate"))
            self.assertFalse(a4_done.is_set())
            self.assertEqual(server.active_requests, 2)
            self.assertEqual(server.worker_pool_snapshot["active"], 1)
            self.assertEqual(self.controllers["A"].get_status()["queued"], 2)

            # Release A1; A2 is admitted, then A3, and A4 eventually enters
            # and completes. All four requests finish with 200.
            server.control.release_event.set()
            for ev in (a1_done, a2_done, a3_done, a4_done):
                self.assertTrue(ev.wait(timeout=12))
            for key in ("a1", "a2", "a3", "a4"):
                self.assertEqual(results.get(key), 200, f"{key} should be 200")

            self.assertTrue(_wait(
                lambda: (server.active_requests == 0
                         and server.worker_pool_snapshot["active"] == 0)))
            self.assertEqual(self.budget.gateway_active, 0)
        finally:
            _stop_server(server, thread)

    # -- Admission granted: release ingress, acquire execution. ----------
    def test_admission_granted_releases_ingress_acquires_execution(self):
        """The granted hook moves a thread from ingress to execution.

        Driven single request: before grant the thread holds only an ingress
        slot (active_requests=1, execution active=0); after grant it holds
        only an execution slot (active_requests=0, execution active=1).
        """
        server, thread = _start_server(self.controllers, max_workers=2)
        port = server.server_address[1]
        try:
            checks = []

            def before(snap):
                checks.append(("before", snap))
                self.assertEqual(snap["active_requests"], 1)
                self.assertEqual(_active(snap), 0)

            def granted(snap):
                checks.append(("granted", snap))
                self.assertEqual(snap["active_requests"], 0)
                self.assertEqual(_active(snap), 1)

            spec = {"client": "t1", "route": "A", "model": "m",
                    "steps": ["inspect", "grant", "inspect"]}
            _drive(server, port, spec, [("inspect", before),
                                       ("grant", granted),
                                       ("inspect", granted)])
            self.assertEqual([c[0] for c in checks],
                             ["before", "granted", "granted"])
        finally:
            _stop_server(server, thread)

    # -- Retry release reverses execution -> ingress; re-admit re-grants. -
    def test_retry_release_reverses_execution_to_ingress(self):
        """A retry release returns the thread from execution to ingress.

        After grant: execution=1. After the release hook (modelling the
        cooperating coordinator retry path): execution=0 AND ingress is
        re-acquired (active_requests=1).  A second grant moves it back.
        """
        server, thread = _start_server(self.controllers, max_workers=2)
        port = server.server_address[1]
        try:
            sequence = []

            def granted(snap):
                sequence.append(("granted", snap))
                self.assertEqual(snap["active_requests"], 0)
                self.assertEqual(_active(snap), 1)

            def released(snap):
                sequence.append(("released", snap))
                self.assertEqual(snap["active_requests"], 1)
                self.assertEqual(_active(snap), 0)

            def granted_again(snap):
                sequence.append(("granted_again", snap))
                self.assertEqual(snap["active_requests"], 0)
                self.assertEqual(_active(snap), 1)

            spec = {"client": "t2", "route": "A", "model": "m",
                    "steps": ["grant", "inspect", "release", "inspect",
                              "grant", "inspect"]}
            _drive(server, port, spec,
                   [("grant", granted),
                    ("inspect", granted),
                    ("release", released),
                    ("inspect", released),
                    ("grant", granted_again),
                    ("inspect", granted_again)])
            self.assertEqual(
                [c[0] for c in sequence],
                ["granted", "granted", "released", "released",
                 "granted_again", "granted_again"])
        finally:
            _stop_server(server, thread)


if __name__ == "__main__":
    unittest.main(verbosity=2)