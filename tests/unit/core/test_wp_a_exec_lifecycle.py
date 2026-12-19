"""WP-A: execution-lifecycle and shutdown correctness (P0).

Regression guards for the authoritative request-inflight counter, the
separation of admission-ticket release / retry worker transition /
terminal execution cleanup, bounded + cancellation-aware retry ingress
re-acquisition, observable (never-swallowed) transition faults, and
exactly-once semaphore release.  Each test is written against the
corrected contract and FAILS on the pre-fix code (the observed failure
for every mandated scenario is recorded alongside the test).
"""
from __future__ import annotations

import os
import sqlite3
import tempfile
import threading
import time
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from types import SimpleNamespace

from gateway.runtime.server import BoundedThreadingHTTPServer
from gateway.runtime.lifecycle_shutdown import (
    shutdown_runtime,
    _is_live_exclusive_holder,
)
from gateway.runtime.coordinator_admission import AdmissionHolder
from gateway.runtime.coordinator_settlement import CoordinatorSettlementMixin


def _make_server(handler_class, max_workers=2):
    server = BoundedThreadingHTTPServer(
        ("127.0.0.1", 0), handler_class, max_workers=max_workers,
        header_timeout=5.0)
    threading.Thread(target=server.serve_forever,
                     kwargs={"poll_interval": 0.02}, daemon=True).start()
    return server


def _get(port):
    with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/", timeout=10) as response:
        return response.status, response.read()


def _wait(predicate, timeout=8.0, msg="condition not met"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def _hold_execution(server):
    """Physically acquire an execution slot and mark the thread's slot-state
    as holding it -- the real pre-state of an admitted request that has
    not yet terminally cleaned up."""
    server._execution_slots.acquire()
    server._slot_state.execution_held = True
    with server._active_lock:
        server._executing_requests += 1


class _AdmittedSlowHandler(BaseHTTPRequestHandler):
    """GET that simulates an admitted execution.

    Calls the granted hook (releases the ingress slot, takes an
    execution slot) then parks until released -- exactly the shape of a
    request that has passed admission and is doing upstream work but no
    longer holds an ingress slot.
    """
    prepared = threading.Event()
    release = threading.Event()

    def log_message(self, *args):
        pass

    def do_GET(self):
        self._on_admission_granted()
        type(self).prepared.set()
        type(self).release.wait(10.0)
        body = b"ok"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


class ExecLifecycleTests(unittest.TestCase):
    def setUp(self):
        _AdmittedSlowHandler.prepared = threading.Event()
        _AdmittedSlowHandler.release = threading.Event()

    # -- 1. shutdown waits on total inflight, not ingress occupancy ---
    def test_shutdown_waits_for_admitted_execution_despite_empty_ingress(self):
        """An admitted request holds NO ingress slot; shutdown must still
        wait out its upstream execution (defects 1+2)."""
        server = _make_server(_AdmittedSlowHandler, max_workers=2)
        port = server.server_address[1]
        ledger = SimpleNamespace(close=lambda: None)
        worker = threading.Thread(target=_get, args=(port,), daemon=True)
        worker.start()
        # Request is admitted: ingress released on grant, execution held.
        self.assertTrue(_AdmittedSlowHandler.prepared.wait(5.0))
        self.assertTrue(_wait(
            lambda: (server.active_requests == 0
                     and server.worker_pool_snapshot["active"] == 1),
            msg="request should be execution-active with empty ingress"))
        rc = {}

        def _shutdown():
            try:
                rc["result"] = shutdown_runtime(
                    server, timeout=5.0, ledger=ledger)
            except Exception as exc:  # pragma: no cover - harness
                rc["error"] = exc

        stopper = threading.Thread(target=_shutdown, daemon=True)
        stopper.start()
        # Before the handler is released the drain must NOT complete.
        # Sleep is the practical detector of premature completion: on the
        # fix the drain waits (thread stays alive); on the defect it dies
        # immediately because active_requests (ingress) is already 0.
        time.sleep(0.5)
        self.assertTrue(
            stopper.is_alive(),
            "shutdown must WAIT for the admitted execution despite empty "
            "ingress; it returned before the executing handler finished")
        _AdmittedSlowHandler.release.set()
        stopper.join(6.0)
        self.assertFalse(stopper.is_alive())
        self.assertTrue(rc.get("result"),
                        "drain should complete once the execution finishes")
        worker.join(5.0)
        server.server_close()

    # -- 3. retry transition during shutdown is bounded --------------
    def test_retry_ingress_reacquire_is_bounded_no_deadlock_on_shutdown(self):
        """The retry worker transition must never block forever on an
        ingress acquire during shutdown (defect 4); no slot leaks."""
        server = _make_server(BaseHTTPRequestHandler, max_workers=1)
        try:
            server._ingress_slots.acquire()      # saturate the only ingress slot
            server._stopping.set()               # server is shutting down
            handler = server.RequestHandlerClass.__new__(
                server.RequestHandlerClass)
            done = {}

            def transition():
                # The transition hooks read the per-thread slot state, so
                # the admitted pre-state must be established in THIS thread.
                server._execution_slots.acquire()
                server._slot_state.execution_held = True
                with server._active_lock:
                    server._executing_requests += 1
                try:
                    handler._on_admission_released()
                    done["ok"] = True
                    with server._active_lock:
                        done["executing"] = server._executing_requests
                        done["ingress"] = server._active_requests
                    done["exec_held"] = server._slot_state.execution_held
                    done["ingress_held"] = server._slot_state.ingress_held
                except Exception as exc:  # pragma: no cover - harness
                    done["error"] = exc

            t = threading.Thread(target=transition, daemon=True)
            t.start()
            # Fixed: bounded loop sees `_stopping` and returns; the old code
            # blocks forever on the unbounded ingress acquire.
            t.join(timeout=2.0)
            self.assertFalse(
                t.is_alive(),
                "retry worker transition deadlocked on unbounded ingress "
                "acquire during shutdown")
            self.assertTrue(done.get("ok"), done)
            # Exactly-once execution release: no execution slot leaked.
            self.assertEqual(done.get("executing"), 0)
            self.assertFalse(done.get("exec_held"))
            # Ingress was NOT re-acquired (still held by the test).
            self.assertEqual(done.get("ingress"), 0)
            self.assertFalse(done.get("ingress_held"))
            server._ingress_slots.release()
        finally:
            server.server_close()

    # -- 4. cancellation while waiting for ingress is interruptible ---
    def test_cancellation_interrupts_retry_ingress_wait_no_leak(self):
        """A retry parked waiting for an ingress slot must wake on shutdown
        (cancellation-aware) and must not leak a slot."""
        server = _make_server(BaseHTTPRequestHandler, max_workers=1)
        try:
            server._ingress_slots.acquire()      # retry will wait on this
            handler = server.RequestHandlerClass.__new__(
                server.RequestHandlerClass)
            completed = {}

            def transition():
                server._execution_slots.acquire()
                server._slot_state.execution_held = True
                with server._active_lock:
                    server._executing_requests += 1
                try:
                    handler._on_admission_released()
                    completed["ok"] = True
                    with server._active_lock:
                        completed["executing"] = server._executing_requests
                    completed["exec_held"] = server._slot_state.execution_held
                    completed["ingress_held"] = server._slot_state.ingress_held
                except Exception as exc:  # pragma: no cover - harness
                    completed["error"] = exc

            t = threading.Thread(target=transition, daemon=True)
            t.start()
            self.assertTrue(_wait(
                lambda: server._ingress_waiting >= 1,
                msg="retry should be parked waiting for an ingress slot"))
            # Cancellation: the server begins stopping. The bounded waiter
            # must observe it and return instead of blocking forever.
            server._stopping.set()
            t.join(timeout=2.0)
            self.assertFalse(
                t.is_alive(),
                "retry ingress wait was not interruptible by shutdown")
            self.assertTrue(completed.get("ok"), completed)
            # No leak: execution released; ingress NOT acquired (still held
            # by the test's own acquire).
            self.assertEqual(completed.get("executing"), 0)
            self.assertFalse(completed.get("exec_held"))
            self.assertFalse(completed.get("ingress_held"))
            server._ingress_slots.release()
        finally:
            server.server_close()


class SettlementSeparationTests(unittest.TestCase):
    """Admission-ticket release vs retry worker transition separation."""

    def _wrapped_handler(self, server, fake_ctl, raising_hook=False):
        handler = server.RequestHandlerClass.__new__(
            server.RequestHandlerClass)
        handler._ctl = lambda: fake_ctl
        handler._effective_queue_wait_seconds = lambda: 5.0
        if raising_hook:
            def _boom():
                raise RuntimeError("slot transition fault")

            handler._on_admission_released = _boom
        return handler

    @staticmethod
    def _fake_ticket():
        return SimpleNamespace(
            _logical_ticket=None, _budget_provider="p",
            _budget_account="a", _budget_credential="c")

    @staticmethod
    def _recording_ctl():
        ctl = SimpleNamespace(calls=[])
        ctl.release = lambda *a, **k: ctl.calls.append(("release", k))
        return ctl

    # -- 2. final settlement must not re-acquire ingress -------------
    def test_final_settlement_completes_with_saturated_ingress(self):
        """Final settlement (transition=False) must finish without needing
        an ingress slot, even when every ingress slot is taken (defect 3)."""
        server = _make_server(BaseHTTPRequestHandler, max_workers=1)
        try:
            ctl = self._recording_ctl()
            handler = self._wrapped_handler(server, ctl)
            server._ingress_slots.acquire()      # an ingress re-acquire would block
            holder = AdmissionHolder(
                handler, client="c1", route_model="m", priority=0)
            holder.attach(self._fake_ticket())
            outcome = {}

            def settle():
                try:
                    # Final settlement release: MUST NOT re-acquire ingress.
                    holder.release(cancelled=False, transition=False)
                    outcome["ok"] = True
                except Exception as exc:  # pragma: no cover - harness
                    outcome["error"] = exc

            t = threading.Thread(target=settle, daemon=True)
            t.start()
            t.join(timeout=2.0)
            self.assertFalse(
                t.is_alive(),
                "final settlement blocked on ingress re-acquisition")
            self.assertTrue(outcome.get("ok"),
                            "final settlement must finish without an "
                            "ingress slot")
            # Ticket released exactly once; no retry transition ran.
            self.assertFalse(holder.held)
            self.assertEqual(len(ctl.calls), 1)
            self.assertEqual(server.active_requests, 0)
            server._ingress_slots.release()
        finally:
            server.server_close()

    # -- settlement path uses transition=False -----------------------
    def test_settle_delegation_does_not_invoke_retry_transition(self):
        """settle_delegation must not (re)acquire ingress for the retry
        wait: the durable ticket release is decoupled from the worker
        transition.  With ingress saturated this would BLOCK on the
        pre-fix code (defect 3)."""
        server = _make_server(BaseHTTPRequestHandler, max_workers=1)
        try:
            ctl = self._recording_ctl()
            handler = self._wrapped_handler(server, ctl)
            server._ingress_slots.acquire()
            # A request NOT holding an execution slot (already released /
            # never admitted) being terminally settled: the retry transition
            # would still try to re-acquire an ingress slot on the old code.
            holder = AdmissionHolder(
                handler, client="c1", route_model="m", priority=0)
            holder.attach(self._fake_ticket())
            mixin = CoordinatorSettlementMixin()
            mixin.handler = handler
            handler._complete_request_log = lambda log_entry, **_kwargs: None
            resources = SimpleNamespace(close=lambda: None)
            log_entry = SimpleNamespace(cancellation_cause="")
            done = {}

            def settle():
                try:
                    mixin.settle_delegation(holder, resources, log_entry)
                    done["ok"] = True
                except Exception as exc:  # pragma: no cover - harness
                    done["error"] = exc

            t = threading.Thread(target=settle, daemon=True)
            t.start()
            t.join(timeout=2.0)
            self.assertFalse(
                t.is_alive(),
                "settle_delegation blocked on ingress re-acquisition")
            self.assertTrue(done.get("ok"), done)
            self.assertFalse(holder.held)
            self.assertEqual(server.active_requests, 0)
            self.assertEqual(len(ctl.calls), 1)
            self.assertEqual(ctl.calls[0][0], "release")
            self.assertIs(ctl.calls[0][1].get("cancelled"), False)
            server._ingress_slots.release()
        finally:
            server.server_close()

    # -- 5. transition faults are observable, release stays exactly-once --
    def test_transition_fault_is_observable_after_ticket_release(self):
        """A slot-transition fault after the ticket is released must
        propagate (defect 5) -- never be swallowed -- and the ticket
        release stays exactly-once."""
        server = _make_server(BaseHTTPRequestHandler, max_workers=1)
        try:
            ctl = self._recording_ctl()
            handler = self._wrapped_handler(server, ctl, raising_hook=True)
            holder = AdmissionHolder(
                handler, client="c1", route_model="m", priority=0)
            holder.attach(self._fake_ticket())
            with self.assertRaisesRegex(RuntimeError, "slot transition fault"):
                holder.release(cancelled=False, transition=True)
            # Ticket was released exactly once AND the fault is observable.
            self.assertFalse(holder.held)
            self.assertTrue(holder.released)
            self.assertEqual(len(ctl.calls), 1)
        finally:
            server.server_close()

    def test_execution_slot_released_exactly_once_when_transition_raises(self):
        """Fault injection: even when acquiring ingress for the retry wait
        raises, the execution-slot semaphore is released exactly once and
        the error is observable (never swallowed)."""
        server = _make_server(BaseHTTPRequestHandler, max_workers=1)
        try:
            releases = {"n": 0}
            orig = server._execution_slots.release

            def counting_release(*a, **k):
                releases["n"] += 1
                return orig(*a, **k)

            server._execution_slots.release = counting_release
            _hold_execution(server)

            def faulty_acquire(*a, **k):
                raise RuntimeError("ingress acquire fault")

            server._ingress_slots.acquire = faulty_acquire
            handler = server.RequestHandlerClass.__new__(
                server.RequestHandlerClass)
            with self.assertRaisesRegex(RuntimeError, "ingress acquire fault"):
                handler._on_admission_released()
            # Exactly once, despite the transition raising.
            self.assertEqual(releases["n"], 1)
            self.assertEqual(server._executing_requests, 0)
            self.assertFalse(server._slot_state.execution_held)
        finally:
            server.server_close()


class LedgerExclusivityTests(unittest.TestCase):
    def setUp(self):
        _AdmittedSlowHandler.prepared = threading.Event()
        _AdmittedSlowHandler.release = threading.Event()

    # -- 6. ledger ownership retained under undrained execution ------
    def test_exclusive_ledger_retained_while_admitted_worker_undrained(self):
        """An admitted (execution-active, ingress-empty) worker must keep
        the exclusive ledger claim on a bounded-drain timeout -- not lose
        shutdown's drain counter while still doing upstream work (defects
        2 + ledger exclusivity / P1-05)."""
        tmp = tempfile.TemporaryDirectory(prefix="fi-wp-a-xcl-")
        try:
            path = str(Path(tmp.name) / "ledger.db")
            from gateway.accounting.ledger import SqliteSpendLedger
            ledger = SqliteSpendLedger(path, exclusive=True)
            ledger.note_dispatch(
                "wp-a#a1", provider="openai", account="acct-1",
                model="gpt-test")
            server = _make_server(_AdmittedSlowHandler, max_workers=2)
            port = server.server_address[1]
            worker = threading.Thread(target=_get, args=(port,), daemon=True)
            worker.start()
            self.assertTrue(_AdmittedSlowHandler.prepared.wait(5.0))
            self.assertTrue(_wait(
                lambda: (server.active_requests == 0
                         and server.worker_pool_snapshot["active"] == 1)))
            try:
                rc = shutdown_runtime(server, timeout=0.3, ledger=ledger)
            finally:
                _AdmittedSlowHandler.release.set()
                worker.join(5.0)
            # The admitted worker was still executing when the drain
            # expired: shutdown must report failure AND retain the claim.
            self.assertFalse(rc, "drain must fail while an admitted "
                                 "execution is still in flight")
            self.assertTrue(
                _is_live_exclusive_holder(ledger),
                "exclusive ledger claim must be retained while the admitted "
                "worker is still in flight")
            row = sqlite3.connect(path).execute(
                "SELECT pid FROM gateway_process_lock WHERE id=1").fetchone()
            self.assertIsNotNone(row)
            self.assertEqual(int(row[0]), os.getpid())
            ledger.close()
            server.server_close()
        finally:
            tmp.cleanup()


class TelemetryTests(unittest.TestCase):
    """The two independent capacity counters stay distinct and a new
    authoritative inflight counter is exposed alongside them."""
    def test_separate_counters_and_authoritative_inflight_exposed(self):
        server = _make_server(_AdmittedSlowHandler, max_workers=2)
        try:
            self.assertEqual(server.active_requests, 0)
            self.assertEqual(server.inflight_requests, 0)
            self.assertEqual(server.worker_pool_snapshot["inflight"], 0)
            self.assertEqual(server._executing_requests, 0)
            port = server.server_address[1]
            _AdmittedSlowHandler.release.clear()
            worker = threading.Thread(target=_get, args=(port,), daemon=True)
            worker.start()
            self.assertTrue(_AdmittedSlowHandler.prepared.wait(5.0))
            self.assertTrue(_wait(
                lambda: (server.worker_pool_snapshot["active"] == 1
                         and server.inflight_requests == 1)))
            # Ingress empty (admitted released it) while execution active.
            self.assertEqual(server.active_requests, 0)
            self.assertEqual(server.inflight_requests, 1)
            self.assertEqual(server.worker_pool_snapshot["active"], 1)
            self.assertEqual(server.worker_pool_snapshot["inflight"], 1)
            _AdmittedSlowHandler.release.set()
            worker.join(5.0)
            _wait(lambda: server.inflight_requests == 0)
            self.assertEqual(server.inflight_requests, 0)
            self.assertEqual(server.inflight_requests,
                             server.worker_pool_snapshot["inflight"])
        finally:
            _AdmittedSlowHandler.release.set()
            server.server_close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
