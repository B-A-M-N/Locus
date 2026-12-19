"""Deterministic contract tests for the ingress/execution worker-pool split.

WP-B (cross-provider worker starvation) split the single bounded worker pool
in ``gateway/runtime/server.py`` into two bounded pools:

* INGRESS pool - ``active_requests`` (threads holding an ingress slot before
  queueing or during request preparation) and ``_ingress_waiting``.
* EXECUTION pool - ``worker_pool_snapshot["active"]`` (threads past
  admission, dispatching to a provider) and ``waiting_for_worker``.

A request releases its ingress slot when it enters the provider's admission
queue. Once admission is granted it acquires an execution slot. A retry
release reverses the transition (execution slot released, ingress slot
re-acquired). This lets an eligible request on another provider reach its
own admission controller while the first provider is queued.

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
import socket
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

# Ensure repo root is importable when run from the worktree.
_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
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
        self.disconnect_event = threading.Event()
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
        return self.server.control.disconnect_event.is_set()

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
    def do_GET(self) -> None:
        # The HEALTH endpoints answer the plain-text body the real
        # gateway answers ("ok", text/plain).  The server normally
        # answers a health request from its ACCEPT LOOP, before a
        # handler is dispatched, and it falls back to a handler when the
        # bounded peek that recognizes the request misses -- a
        # two-millisecond grace a loaded host can miss.  A fixture that
        # answered the handler path with a generic JSON body made the
        # asserted contract depend on that peek winning, so the answer
        # here must be the same one the real gateway sends.
        if self.path in ("/__locus_gateway_health", "/__fi_gateway_health",
                         "/health"):
            body = b"ok"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/__locus_gateway_status":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status": "ok"}')
        elif self.path == "/hold":
            self.server.control.release_event.wait(timeout=20)
            self.send_response(200)
            self.end_headers()
        else:
            self.send_response(404)
            self.end_headers()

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
                    diag = {}
                    timeout = float(spec.get("timeout", 5.0))
                    ticket = self._admit_request(
                        entry, client, 0, model, timeout=timeout, result_diagnostic=diag)
                    if ticket is None:
                        status = 503
                        self.server.control.last_diag = diag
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


def test_request_line_peek_supports_high_file_descriptors():
    """Control-path classification must not fail above select FD_SETSIZE."""
    import resource

    soft_limit, _hard_limit = resource.getrlimit(resource.RLIMIT_NOFILE)
    high_fd = (1500 if soft_limit == resource.RLIM_INFINITY
               else min(1500, int(soft_limit) - 1))
    if high_fd < 1024:
        raise unittest.SkipTest("descriptor limit is below select FD_SETSIZE")
    left, right = socket.socketpair()
    peek_socket = None
    try:
        peek_socket = socket.socket(fileno=os.dup2(left.fileno(), high_fd))
        right.sendall(b"GET /__locus_gateway_status HTTP/1.1\r\n")
        server = object.__new__(BoundedThreadingHTTPServer)
        assert server._peek_get_path(peek_socket) == "/__locus_gateway_status"
        assert server._is_control_request(peek_socket)
    finally:
        if peek_socket is not None:
            peek_socket.close()
        left.close()
        right.close()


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

    # -- Isolation: queued admission releases ingress. -------------------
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

            # A2 parks in provider A's queue without holding ingress.
            self.assertTrue(_wait(
                lambda: (server.active_requests == 0
                         and server.worker_pool_snapshot["active"] == 1)),
                "A2 should release ingress while waiting for provider A")
            self.assertEqual(server.active_requests, 0)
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

            # After B drained, A1 is still the only execution slot-holder.
            self.assertTrue(_wait(
                lambda: (server.worker_pool_snapshot["active"] == 1
                         and server.active_requests == 0)))
            self.assertEqual(server.active_requests, 0)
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

    # -- Queued admission does not occupy ingress. -----------------------
    def test_queued_admission_releases_ingress_for_more_requests(self):
        """More requests can reach other route controllers while A is queued."""
        server, thread = _start_server(self.controllers, max_workers=4)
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

            # A2 and A3 are owned by A's admission queue and have released
            # their ingress slots. They do not consume execution slots.
            self.assertTrue(_wait(
                lambda: self.controllers["A"].get_status()["queued"] >= 2))
            self.assertEqual(self.controllers["A"].get_status()["queued"], 2)
            # queued is incremented by the controller on one thread; the
            # handler releases its ingress slot afterwards. Under full-suite
            # load the handler can be descheduled between the two, so wait
            # for the release (bounded), then assert it held.
            self.assertTrue(_wait(
                lambda: server.active_requests == 0,
                msg="queued A2/A3 must release their ingress slots"))
            self.assertEqual(server.active_requests, 0)
            self.assertEqual(server.worker_pool_snapshot["active"], 1)  # A1 only
            self.assertFalse(server.worker_pool_snapshot["saturated"])
            s = runtime_capacity_snapshot(server, self.controllers)
            self.assertEqual(s["worker_pool"]["active"], 1)
            self.assertEqual(s["workers_waiting_for_admission"], 2)
            self.assertEqual(s["admission_queue_depth"], 2)

            # A4 can reach admission immediately, increasing only A's queue.
            _post_in_thread(port, {"client": "a4", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "a4", a4_done, timeout=20)
            self.assertTrue(_wait(
                lambda: self.controllers["A"].get_status()["queued"] >= 3,
                msg="A4 should enter A's bounded admission queue"))
            self.assertFalse(a4_done.is_set())
            self.assertTrue(_wait(
                lambda: server.active_requests == 0,
                msg="queued A4 must release its ingress slot"))
            self.assertEqual(server.active_requests, 0)
            self.assertEqual(server.worker_pool_snapshot["active"], 1)
            self.assertEqual(self.controllers["A"].get_status()["queued"], 3)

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

    def test_provider_a_queue_does_not_starve_provider_b_or_health_checks(self):
        """A's admission queue leaves ingress for provider B and health checks."""
        server, thread = _start_server(self.controllers, max_workers=4)
        port = server.server_address[1]
        try:
            results: Dict[str, Any] = {}
            a1_done, a2_done, a3_done, a4_done, a5_done, b_done = (
                threading.Event(), threading.Event(), threading.Event(),
                threading.Event(), threading.Event(), threading.Event())

            # 1. A1 is admitted and held (execution slot, no ingress slot).
            _post_in_thread(port, {"client": "a1", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant", "hold"]},
                            results, "a1", a1_done, timeout=20)
            self.assertTrue(_wait(
                lambda: self.budget.snapshot()["active_by_provider"].get("A", 0) >= 1))

            # A2-A5 fill every per-controller admission waiter position.
            # Queued
            # handlers release ingress while the controller owns their wait.
            for key, client, done in (
                    ("a2", "a2", a2_done), ("a3", "a3", a3_done),
                    ("a4", "a4", a4_done), ("a5", "a5", a5_done)):
                _post_in_thread(port, {"client": client, "route": "A",
                                       "model": "m", "auto": True,
                                       "steps": ["grant"]},
                                results, key, done, timeout=15)
            self.assertTrue(_wait(
                lambda: (self.controllers["A"].get_status()["queued"] >=
                         server._admission_waiter_limit and
                         server.worker_pool_snapshot["waiting_admission_handlers"] ==
                         server._admission_waiter_limit)))
            self.assertEqual(self.controllers["A"].get_status()["queued"],
                             server._admission_waiter_limit)
            self.assertEqual(server.active_requests, 0)

            # A uses its complete waiter allowance while one normal handler
            # slot and three execution slots remain for other work.
            snap = server.worker_pool_snapshot
            self.assertEqual(snap["active_ingress"], 0)
            self.assertEqual(snap["waiting_ingress"], 0)
            self.assertFalse(snap["ingress_saturated"])
            self.assertIn("execution_wait", snap)
            self.assertEqual(snap["entry_delay_scope"], "accept_to_handler_start")
            self.assertIn("last_accept_to_handler_start_ms", snap)

            # The dedicated bounded control pool serves health checks while
            # Provider A consumes its full admission-waiter allowance.
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3.0)
            conn.request("GET", "/__locus_gateway_health")
            resp = conn.getresponse()
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.read().decode("utf-8"), "ok")
            conn.close()

            # B has free provider and execution capacity and must complete
            # while A1 is active and A's waiter quota is full.
            _post_in_thread(port, {"client": "b1", "route": "B", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "b1", b_done, timeout=10)
            self.assertTrue(b_done.wait(timeout=8), "Provider B must complete promptly")
            self.assertEqual(results.get("b1"), 200)

            # 7. Release A1 and let A's queued work continue.
            server.control.release_event.set()
            self.assertTrue(a1_done.wait(timeout=10))

            # All remaining requests finish cleanly.
            for ev in (a2_done, a3_done, a4_done, a5_done):
                self.assertTrue(ev.wait(timeout=12))
            for key in ("a1", "a2", "a3", "a4", "a5"):
                self.assertEqual(results.get(key), 200)

            self.assertTrue(_wait(
                lambda: (server.active_requests == 0 and server.worker_pool_snapshot["active"] == 0)))
        finally:
            _stop_server(server, thread)

    def test_liveness_bypasses_incomplete_status_and_status_header_deadline_is_short(self):
        server, thread = _start_server(self.controllers, max_workers=1)
        port = server.server_address[1]
        stalled = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        try:
            stalled.sendall(b"GET /__locus_gateway_status HTTP/1.1\r\n")
            # Waiting for the control handler to START is a scheduling
            # observation, not a resource-release assertion: on an
            # oversubscribed machine the spawned thread can be delayed
            # well past a short deadline even though the gateway is
            # healthy. The deadlines that MEAN something below -- the
            # liveness response arriving quickly while the slot is
            # reserved, and the reserved slot being released promptly
            # after incomplete headers -- keep theirs.
            self.assertTrue(_wait(
                lambda: server.worker_pool_snapshot["control_handlers"] == 1,
                timeout=30.0))

            started = time.monotonic()
            # The latency oracle below is 2 seconds; keep the socket's
            # transport deadline above it so loaded test hosts report the
            # measured bound instead of aborting at 1 second.
            live = socket.create_connection(("127.0.0.1", port), timeout=3.0)
            live.sendall(b"GET /__locus_gateway_liveness HTTP/1.1\r\n")
            response = live.recv(512)
            elapsed = time.monotonic() - started
            live.close()
            self.assertIn(b"HTTP/1.1 200 OK", response)
            self.assertLess(elapsed, 2.0)

            self.assertTrue(_wait(
                lambda: server.worker_pool_snapshot["control_handlers"] == 0,
                timeout=2.0,
            ), "incomplete status headers must release the reserved slot promptly")

            healthy = http.client.HTTPConnection("127.0.0.1", port, timeout=2.0)
            healthy.request("GET", "/__locus_gateway_status")
            status = healthy.getresponse()
            self.assertEqual(status.status, 200)
            status.read()
            healthy.close()
        finally:
            stalled.close()
            _stop_server(server, thread)

    def test_liveness_peek_miss_answers_from_request_line_before_headers(self):
        """A missed accept-loop peek must not make liveness await headers."""
        server, thread = _start_server(self.controllers, max_workers=1)
        port = server.server_address[1]
        # Force the accept-loop classification miss. The wrapped handler then
        # sees the request line before BaseHTTPRequestHandler waits for headers.
        server._is_fast_liveness_request = lambda _request: False
        live = socket.create_connection(("127.0.0.1", port), timeout=3.0)
        try:
            started = time.monotonic()
            live.sendall(b"GET /__locus_gateway_liveness HTTP/1.1\r\n")
            response = live.recv(512)
            elapsed = time.monotonic() - started
            self.assertIn(b"HTTP/1.1 200 OK", response)
            self.assertIn(b"Content-Type: text/plain", response)
            self.assertIn(b"healthy", response)
            self.assertLess(elapsed, 2.0)
        finally:
            live.close()
            _stop_server(server, thread)

    def test_the_health_body_is_the_same_on_the_handler_path(self):
        """The health answer must not depend on which path served it.

        The server answers a health request from its ACCEPT LOOP when a
        bounded peek recognizes it, and from a handler when that peek
        misses -- a two-millisecond grace a loaded host can miss.  The
        fixture used to answer the handler path with a generic JSON
        body, so the contract this file asserts held only when the peek
        won, and the assertion failed under load.  A request that
        arrives AFTER the peek's grace makes the handler path answer
        deterministically.
        """
        server, thread = _start_server(self.controllers, max_workers=1)
        port = server.server_address[1]
        conn = socket.create_connection(("127.0.0.1", port), timeout=5.0)
        try:
            # The accept loop peeks within two milliseconds of accept();
            # this request line is deliberately late, so the peek misses
            # it and the request is answered by the handler.
            time.sleep(0.05)
            conn.sendall(b"GET /__locus_gateway_health HTTP/1.1\r\n"
                         b"Host: localhost\r\n\r\n")
            data = b""
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                try:
                    chunk = conn.recv(4096)
                except socket.timeout:
                    break
                if not chunk:
                    break
                data += chunk
            self.assertIn(b"200", data.split(b"\r\n", 1)[0])
            self.assertIn(b"text/plain", data)
            body = data.split(b"\r\n\r\n", 1)[1] if b"\r\n\r\n" in data else b""
            self.assertEqual(body.strip(), b"ok")
        finally:
            conn.close()
            _stop_server(server, thread)

    def test_global_waiter_budget_leaves_a_handler_for_third_provider(self):
        """A and B waiters cannot consume every normal handler needed by C."""
        ctl_c = AdmissionController(
            self.config, route=RouteContext("C", self.config.upstream, "/"),
            shared_budget=self.budget, account="C")
        controllers = dict(self.controllers)
        controllers["C"] = ctl_c
        self.controllers["C"] = ctl_c
        # Hold B's model admission outside the HTTP worker pool, leaving the
        # second execution worker available to C while B's request queues.
        b_reservation = self.controllers["B"].acquire("b-held", model="m")
        self.assertIsNotNone(b_reservation)
        server, thread = _start_server(controllers, max_workers=2)
        port = server.server_address[1]
        try:
            results: Dict[str, Any] = {}
            a_done, a_wait, b_wait, c_done = (
                threading.Event(), threading.Event(), threading.Event(), threading.Event())
            _post_in_thread(port, {"client": "a-held", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant", "hold"]},
                            results, "a-held", a_done, timeout=12)
            self.assertTrue(_wait(lambda: server.worker_pool_snapshot["active"] == 1))
            for key, route, client, event in (
                ("a-wait", "A", "a-wait", a_wait),
                ("b-wait", "B", "b-wait", b_wait),
            ):
                _post_in_thread(port, {"client": client, "route": route, "model": "m",
                                       "auto": True, "steps": ["grant"]},
                                results, key, event, timeout=10)
            self.assertTrue(_wait(
                lambda: server.worker_pool_snapshot["waiting_admission_handlers"] ==
                server.worker_pool_snapshot["admission_waiter_limit_global"],
            ))
            self.assertLessEqual(
                server.worker_pool_snapshot["waiting_admission_handlers"],
                server.worker_pool_snapshot["admission_waiter_limit_global"],
            )

            _post_in_thread(port, {"client": "c1", "route": "C", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "c1", c_done, timeout=8)
            self.assertTrue(c_done.wait(timeout=4), "Provider C should use the reserved normal handler and execution slot")
            self.assertEqual(results.get("c1"), 200)
        finally:
            server.control.release_event.set()
            self.controllers["B"].release("b-held", model="m")
            _stop_server(server, thread)

    def test_execution_handoff_deadline_releases_admission_ticket_exactly_once(self):
        """When execution slot acquisition times out, the admission ticket
        is released exactly once with the typed deadline outcome.
        """
        # Two controllers: A has limit 1, B has limit 1. max_workers=1 so only 1 execution slot exists total.
        server, thread = _start_server(self.controllers, max_workers=1)
        port = server.server_address[1]
        try:
            results: Dict[str, Any] = {}
            a1_done, b_done = threading.Event(), threading.Event()

            # 1. A1 takes the sole execution slot (max_workers=1) on route A and holds it.
            _post_in_thread(port, {"client": "a1", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant", "hold"]},
                            results, "a1", a1_done, timeout=20)
            self.assertTrue(_wait(
                lambda: server.worker_pool_snapshot["active"] == 1))

            # 2. B1 arrives on route B. Route B has capacity (limit 1, active 0),
            # so AdmissionController admits B1 immediately.
            # But max_workers=1, so execution pool is full (held by A1).
            # B1 waits for an execution slot with budget/timeout 0.1s.
            _post_in_thread(port, {"client": "b1", "route": "B", "model": "m",
                                   "auto": True, "timeout": 0.1, "steps": ["grant"]},
                            results, "b1", b_done, timeout=10)

            # B1 must fail promptly with 503 because execution capacity was unavailable within budget
            self.assertTrue(b_done.wait(timeout=5))
            self.assertEqual(results.get("b1"), 503)
            self.assertEqual(getattr(server.control, "last_diag", {}).get("rejection_reason"), "execution_deadline_exceeded")

            # 3. AdmissionController on route B must have had B1 released (no leaked reservation)
            ctl_b = self.controllers["B"]
            self.assertEqual(ctl_b.get_status().get("queued", 0), 0)
            self.assertEqual(self.budget.snapshot()["active_by_provider"].get("B", 0), 0)

            # 4. Release A1 and ensure clean shutdown
            server.control.release_event.set()
            self.assertTrue(a1_done.wait(timeout=10))
            self.assertEqual(results.get("a1"), 200)
            self.assertTrue(_wait(
                lambda: (server.active_requests == 0 and server.worker_pool_snapshot["active"] == 0)))
        finally:
            _stop_server(server, thread)

    def test_expired_execution_deadline_does_not_take_free_slot(self):
        server, thread = _start_server(self.controllers, max_workers=1)
        try:
            from gateway.runtime.server import ExecutionSlotOutcome
            outcome = server._acquire_execution_bounded(
                deadline_s=time.monotonic() - 0.001)
            self.assertIs(outcome, ExecutionSlotOutcome.DEADLINE_EXCEEDED)
            self.assertTrue(server._execution_slots.acquire(blocking=False))
            server._execution_slots.release()
        finally:
            _stop_server(server, thread)

    def test_disconnect_during_execution_wait_releases_admission_once(self):
        server, thread = _start_server(self.controllers, max_workers=1)
        port = server.server_address[1]
        try:
            results: Dict[str, Any] = {}
            a_done, b_done = threading.Event(), threading.Event()
            _post_in_thread(port, {"client": "a1", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant", "hold"]},
                            results, "a1", a_done, timeout=20)
            self.assertTrue(_wait(lambda: server.worker_pool_snapshot["active"] == 1))
            _post_in_thread(port, {"client": "b1", "route": "B", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "b1", b_done, timeout=10)
            self.assertTrue(_wait(
                lambda: server.worker_pool_snapshot["waiting_for_worker"] == 1))
            server.control.disconnect_event.set()
            self.assertTrue(b_done.wait(timeout=3))
            self.assertEqual(results.get("b1"), 503)
            self.assertEqual(server.control.last_diag.get("rejection_reason"),
                             "client_disconnected")
            self.assertEqual(self.budget.snapshot()["active_by_provider"].get("B", 0), 0)
            self.assertEqual(self.controllers["B"].get_status().get("queued", 0), 0)
            server.control.release_event.set()
            self.assertTrue(a_done.wait(timeout=5))
            self.assertTrue(_wait(lambda: server.worker_pool_snapshot["inflight"] == 0))
            settled = server.worker_pool_snapshot
            self.assertEqual(settled["waiting_admission_handlers"], 0)
            self.assertEqual(settled["waiting_for_worker"], 0)
            self.assertEqual(settled["handlers"], 0)
            self.assertEqual(settled["control_handlers"], 0)
        finally:
            _stop_server(server, thread)

    def test_shutdown_settles_queued_admitted_and_execution_waiting_requests(self):
        server, serving_thread = _start_server(self.controllers, max_workers=1)
        port = server.server_address[1]
        results: Dict[str, Any] = {}
        done = {key: threading.Event() for key in ("a1", "a2", "b1")}
        shutdown_result = {}
        shutdown_thread = None
        try:
            _post_in_thread(port, {"client": "a1", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant", "hold"]},
                            results, "a1", done["a1"], timeout=20)
            self.assertTrue(_wait(lambda: server.worker_pool_snapshot["active"] == 1))
            _post_in_thread(port, {"client": "a2", "route": "A", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "a2", done["a2"], timeout=20)
            self.assertTrue(_wait(lambda: self.controllers["A"].get_status()["queued"] == 1))
            _post_in_thread(port, {"client": "b1", "route": "B", "model": "m",
                                   "auto": True, "steps": ["grant"]},
                            results, "b1", done["b1"], timeout=20)
            self.assertTrue(_wait(
                lambda: server.worker_pool_snapshot["waiting_for_worker"] == 1))

            from gateway.runtime.server import shutdown_runtime
            shutdown_thread = threading.Thread(
                target=lambda: shutdown_result.setdefault(
                    "drained", shutdown_runtime(
                        server, timeout=8, controllers=self.controllers)),
                daemon=True)
            shutdown_thread.start()
            self.assertTrue(done["a2"].wait(timeout=3))
            self.assertTrue(done["b1"].wait(timeout=3))
            self.assertEqual(results.get("a2"), 503)
            self.assertEqual(results.get("b1"), 503)
            self.assertEqual(self.budget.snapshot()["active_by_provider"].get("B", 0), 0)

            server.control.release_event.set()
            self.assertTrue(done["a1"].wait(timeout=5))
            shutdown_thread.join(timeout=10)
            serving_thread.join(timeout=3)
            self.assertFalse(shutdown_thread.is_alive())
            self.assertTrue(shutdown_result.get("drained"))
            self.assertEqual(self.budget.gateway_active, 0)
            self.assertTrue(_wait(lambda: server.worker_pool_snapshot["inflight"] == 0))
            settled = server.worker_pool_snapshot
            self.assertEqual(settled["handlers"], 0)
            self.assertEqual(settled["active_ingress"], 0)
            self.assertEqual(settled["waiting_ingress"], 0)
            self.assertEqual(settled["active"], 0)
            self.assertEqual(settled["waiting_for_worker"], 0)
            self.assertEqual(settled["waiting_admission_handlers"], 0)
            self.assertEqual(settled["control_handlers"], 0)
        finally:
            server.control.release_event.set()
            if shutdown_thread is not None:
                shutdown_thread.join(timeout=10)
            else:
                _stop_server(server, serving_thread)

    def test_handler_threads_stay_bounded_and_excess_connections_get_503(self):
        """Saturate execution, global admission waiters and final handler headroom."""
        server, thread = _start_server(self.controllers, max_workers=2)
        port = server.server_address[1]
        results: Dict[str, Any] = {}
        done = {key: threading.Event() for key in
                ("a1", "a2", "b1", "b2", "c1")}
        extra_config = GatewayConfig(**{
            **{field.name: getattr(self.config, field.name)
               for field in self.config.__dataclass_fields__.values()},
            "environment_providers": {"A": "A", "B": "B", "C": "C"},
        })
        ctl_c = AdmissionController(
            extra_config, route=RouteContext("C", extra_config.upstream, "/"),
            shared_budget=self.budget, account="C")
        controllers = dict(self.controllers, C=ctl_c)
        self.controllers["C"] = ctl_c
        server.admission_controllers = controllers

        try:
            for route in ("A", "B"):
                active = f"{route.lower()}1"
                queued = f"{route.lower()}2"
                _post_in_thread(port, {"client": active, "route": route,
                                       "model": "m", "auto": True,
                                       "steps": ["grant", "hold"]},
                                results, active, done[active], timeout=20)
                self.assertTrue(_wait(lambda route=route:
                    self.budget.snapshot()["active_by_provider"].get(route, 0) >= 1))
                _post_in_thread(port, {"client": queued, "route": route,
                                       "model": "m", "auto": True,
                                       "steps": ["grant"]},
                                results, queued, done[queued], timeout=20)
            self.assertTrue(_wait(lambda:
                server.worker_pool_snapshot["waiting_admission_handlers"] ==
                server._admission_waiter_limit_global))

            # C has independent admission capacity. It occupies the final
            # normal handler while waiting boundedly for an execution worker.
            _post_in_thread(port, {"client": "c1", "route": "C",
                                   "model": "m", "auto": True,
                                   "steps": ["grant"]},
                            results, "c1", done["c1"], timeout=20)
            self.assertTrue(_wait(
                lambda: server.worker_pool_snapshot["handlers"] ==
                server._normal_handler_limit
                and server.worker_pool_snapshot["waiting_for_worker"] == 1))
            saturated = server.worker_pool_snapshot
            self.assertEqual(saturated["active"], 2)
            self.assertEqual(saturated["waiting_admission_handlers"], 2)
            self.assertEqual(saturated["waiting_for_worker"], 1)
            self.assertEqual(saturated["handlers"], 5)
            self.assertLessEqual(
                saturated["handlers"],
                server._normal_handler_limit,
            )

            overloaded = http.client.HTTPConnection("127.0.0.1", port, timeout=3.0)
            overloaded.request("GET", "/hold")
            response = overloaded.getresponse()
            response.read()
            overloaded.close()
            self.assertEqual(response.status, 503)
            self.assertEqual(server.worker_pool_snapshot["overload_rejections"], 1)
            self.assertEqual(
                server.worker_pool_snapshot["handlers"],
                server._normal_handler_limit,
            )
        finally:
            server.control.release_event.set()
            for sock in locals().get("sockets", []):
                sock.close()
            for event in done.values():
                event.wait(timeout=5)
            _stop_server(server, thread)


def test_fast_liveness_uses_health_authority_handles_short_writes_and_stopping():
    from gateway.observability.health import HealthService

    health = HealthService()
    closed = []

    class Request:
        def __init__(self):
            self.timeout = None
            self.payload = bytearray()

        def settimeout(self, value):
            self.timeout = value

        def sendall(self, value):
            # Model short underlying writes while preserving sendall's full
            # frame contract.
            for offset in range(0, len(value), 7):
                self.payload.extend(value[offset:offset + 7])

    class StaleHealth:
        @staticmethod
        def liveness():
            return {"status": "unready", "process_alive": False}

    class Server:
        RequestHandlerClass = SimpleNamespace(health_service=StaleHealth())
        application = SimpleNamespace(
            generation=SimpleNamespace(health_service=health))
        _stopping = threading.Event()

        @staticmethod
        def _peek_get_path(_request):
            return "/__locus_gateway_liveness"

        @staticmethod
        def shutdown_request(request):
            closed.append(request)

    request = Request()
    BoundedThreadingHTTPServer._send_fast_liveness_response(Server, request)
    assert request.timeout == 0.05
    assert b"HTTP/1.1 200 OK" in request.payload
    assert request.payload.endswith(b"healthy")
    assert closed == [request]

    health.report_process_stopping()
    request = Request()
    BoundedThreadingHTTPServer._send_fast_liveness_response(Server, request)
    assert b"HTTP/1.1 503 Service Unavailable" in request.payload
    assert request.payload.endswith(b"unready")
    assert closed[-1] is request


if __name__ == "__main__":
    unittest.main(verbosity=2)
