"""Shutdown transaction: stop accepting, bounded drain, close ledger."""

import os
import sqlite3
import tempfile
import threading
import time
import unittest
import unittest.mock
import urllib.request
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from types import SimpleNamespace

from gateway.accounting.ledger import SpendLedger, SqliteSpendLedger
from gateway.runtime.server import (
    BoundedThreadingHTTPServer,
    shutdown_runtime,
)


class _SlowHandler(BaseHTTPRequestHandler):
    hold = threading.Event()
    started = threading.Event()

    def log_message(self, *args):
        pass

    def do_GET(self):
        type(self).started.set()
        type(self).hold.wait(10.0)
        body = b"ok"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


def _serve(server):
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.02},
        daemon=True)
    thread.start()
    return thread


def _get(port):
    with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/", timeout=10) as response:
        return response.status, response.read()


class ShutdownTests(unittest.TestCase):
    def setUp(self):
        _SlowHandler.hold = threading.Event()
        _SlowHandler.started = threading.Event()

    def _server(self):
        server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), _SlowHandler, max_workers=2,
            header_timeout=5.0)
        _serve(server)
        return server

    def test_shutdown_stops_runtime_owned_batch_supervisor(self):
        class Owner:
            def __init__(self):
                self.timeout = None

            def shutdown(self, *, timeout):
                self.timeout = timeout

        class Server:
            inflight_requests = 0

            def shutdown(self):
                pass

            def server_close(self):
                pass

        owner = Owner()
        runtime = SimpleNamespace(
            batch_runtime_owner=owner, generation=None)

        self.assertTrue(shutdown_runtime(Server(), timeout=3.0, runtime=runtime))
        self.assertGreater(owner.timeout, 0)
        self.assertLessEqual(owner.timeout, 3.0)

    def test_explicit_supervisor_overrides_runtime_owner(self):
        class Owner:
            called = False

            def shutdown(self, *, timeout):
                self.called = True

        class Supervisor:
            timeout = None

            def stop(self, *, timeout):
                self.timeout = timeout

        class Server:
            inflight_requests = 0

            def shutdown(self):
                pass

            def server_close(self):
                pass

        owner = Owner()
        supervisor = Supervisor()
        runtime = SimpleNamespace(
            batch_runtime_owner=owner, generation=None)

        self.assertTrue(shutdown_runtime(
            Server(), timeout=3.0, runtime=runtime, supervisor=supervisor))
        self.assertFalse(owner.called)
        self.assertGreater(supervisor.timeout, 0)

    def test_worker_saturation_queues_bounded_connections_without_reset(self):
        _SlowHandler.hold.clear()
        server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), _SlowHandler, max_workers=1,
            header_timeout=5.0)
        _serve(server)
        self.assertGreaterEqual(server.request_queue_size, 128)
        outcomes = []

        def client():
            try:
                outcomes.append(("ok", _get(server.server_port)))
            except Exception as exc:  # noqa: BLE001 -- recorded, asserted
                outcomes.append(("error", type(exc).__name__))

        first = threading.Thread(target=client, daemon=True)
        second = threading.Thread(target=client, daemon=True)
        first.start()
        self.assertTrue(_SlowHandler.started.wait(5.0))
        second.start()
        # The second TCP connection waits in the bounded listener backlog;
        # it must not be reset just because the sole request worker is busy.
        time.sleep(0.05)
        self.assertEqual(server.active_requests, 1)
        _SlowHandler.hold.set()
        first.join(5.0)
        second.join(5.0)
        try:
            self.assertFalse(first.is_alive())
            self.assertFalse(second.is_alive())
            self.assertCountEqual(
                outcomes,
                [("ok", (200, b"ok")), ("error", "HTTPError")],
            )
        finally:
            server.shutdown()
            server.server_close()

    def test_shutdown_drains_inflight_then_closes_ledger(self):
        server = self._server()
        port = server.server_address[1]
        ledger = SqliteSpendLedger(":memory:")
        outcome = {}

        def client():
            try:
                outcome["result"] = _get(port)
            except Exception as exc:  # noqa: BLE001 -- recorded, asserted
                outcome["error"] = exc

        worker = threading.Thread(target=client, daemon=True)
        worker.start()
        self.assertTrue(_SlowHandler.started.wait(5.0))
        self.assertEqual(server.active_requests, 1)
        # Release mid-shutdown: the drain must wait out the admitted
        # request (not return early) and only then close the ledger.
        releaser = threading.Timer(0.3, _SlowHandler.hold.set)
        releaser.start()
        started_waiting = time.monotonic()
        try:
            self.assertTrue(
                shutdown_runtime(server, timeout=10.0, ledger=ledger))
        finally:
            releaser.cancel()
        self.assertGreaterEqual(time.monotonic() - started_waiting, 0.3)
        worker.join(5.0)
        self.assertEqual(outcome.get("result"), (200, b"ok"))
        with self.assertRaises(RuntimeError):
            ledger.attempt_state("anything")
        self.assertEqual(server.active_requests, 0)

    def test_shutdown_timeout_still_closes_ledger(self):
        server = self._server()
        port = server.server_address[1]
        ledger = SqliteSpendLedger(":memory:")
        worker = threading.Thread(
            target=_get, args=(port,), daemon=True)
        worker.start()
        self.assertTrue(_SlowHandler.started.wait(5.0))
        try:
            # The handler never releases: the bounded wait expires, the
            # socket still closes, and the ledger still closes -- a stuck
            # request cannot leak the database handle.
            self.assertFalse(
                shutdown_runtime(server, timeout=0.3, ledger=ledger))
            with self.assertRaises(RuntimeError):
                ledger.attempt_state("anything")
        finally:
            _SlowHandler.hold.set()
            worker.join(5.0)

    def test_shutdown_without_ledger(self):
        server = self._server()
        self.assertTrue(shutdown_runtime(server, timeout=2.0))

    def test_shutdown_marks_liveness_stopping_via_explicit_health_service(self):
        from gateway.observability.health import HealthService, HEALTHY, UNREADY
        server = self._server()
        health = HealthService()
        self.assertEqual(health.liveness()["status"], HEALTHY)
        try:
            self.assertTrue(shutdown_runtime(
                server, timeout=2.0, health_service=health))
        finally:
            server.server_close()
        self.assertEqual(health.liveness()["status"], UNREADY)

    def test_shutdown_marks_liveness_stopping_via_runtime_generation(self):
        from gateway.observability.health import HealthService, UNREADY
        server = self._server()
        health = HealthService()
        generation = unittest.mock.Mock()
        generation.controllers = []
        generation.accounting_service = None
        generation.health_service = health
        runtime = unittest.mock.Mock()
        runtime.generation = generation
        try:
            self.assertTrue(shutdown_runtime(
                server, timeout=2.0, runtime=runtime))
        finally:
            server.server_close()
        self.assertEqual(health.liveness()["status"], UNREADY)

    def test_shutdown_without_health_service_still_drains(self):
        server = self._server()
        try:
            self.assertTrue(shutdown_runtime(server, timeout=2.0))
        finally:
            server.server_close()


class _RecordingController:
    """Minimal admission-controller stand-in recording close order."""

    def __init__(self):
        self.closed = False
        self.close_count = 0

    def close(self):
        self.closed = True
        self.close_count += 1


class ShutdownAccountingOwnershipTests(unittest.TestCase):
    """P1-05: shutdown preserves accounting ownership.

    (1) new admission stops first; (2) remaining work is asked to
    cancel; (3) uncertain outstanding dispatches are durably marked;
    (4) exclusive ledger ownership is never relinquished while
    uncontrolled workers can still execute; (5) the return value
    stays honest when the drain fails.
    """

    def setUp(self):
        _SlowHandler.hold = threading.Event()
        _SlowHandler.started = threading.Event()

    def _server(self):
        server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), _SlowHandler, max_workers=2,
            header_timeout=5.0)
        _serve(server)
        return server

    def test_shutdown_stops_admission_first_and_requests_cancel(self):
        server = self._server()
        controller = _RecordingController()
        cancel = threading.Event()
        self.assertTrue(shutdown_runtime(
            server, timeout=2.0, controllers=[controller],
            cancel_event=cancel))
        self.assertTrue(controller.closed)
        self.assertEqual(controller.close_count, 1)
        self.assertTrue(cancel.is_set())

    def test_shutdown_during_provider_execution_marks_dispatch_uncertain(
            self):
        # A dispatch whose provider call never settled (crash/shutdown
        # between dispatch and settlement) must be durably UNCERTAIN,
        # never silently released as unspent -- and the False return
        # must say the drain failed.
        tmp = tempfile.TemporaryDirectory(prefix="fi-shutdown-exec-")
        try:
            path = str(Path(tmp.name) / "ledger.db")
            ledger = SqliteSpendLedger(path)
            ledger.note_dispatch(
                "req#a1", provider="openai", account="acct-1",
                model="gpt-test")
            server = self._server()
            port = server.server_address[1]
            worker = threading.Thread(
                target=_get, args=(port,), daemon=True)
            worker.start()
            self.assertTrue(_SlowHandler.started.wait(5.0))
            try:
                self.assertFalse(
                    shutdown_runtime(server, timeout=0.3, ledger=ledger))
            finally:
                _SlowHandler.hold.set()
                worker.join(5.0)
            # Non-exclusive handle closed on timeout (legacy behavior):
            # durability is proven by reopening the file.
            ledger.close()
            reopened = SqliteSpendLedger(path)
            try:
                self.assertEqual(
                    reopened.attempt_state("req#a1"), "uncertain")
                self.assertEqual(
                    reopened.reconcile_unsettled(), [])
            finally:
                reopened.close()
        finally:
            tmp.cleanup()

    def test_shutdown_cancels_retry_cooldown_wait(self):
        # A worker parked in cancel-aware retry backoff (the shape the
        # coordinator's _reenter_for_retry uses: sliced sleep polling a
        # cancel flag) must observe shutdown's cancellation promptly
        # instead of sleeping out the whole cooldown.
        server = self._server()
        cancel = threading.Event()
        observed = {}

        def retry_waiter():
            end = time.monotonic() + 30.0
            while True:
                if cancel.is_set():
                    observed["cancelled"] = True
                    return
                if time.monotonic() >= end:
                    observed["cancelled"] = False
                    return
                time.sleep(0.02)

        worker = threading.Thread(target=retry_waiter, daemon=True)
        worker.start()
        started = time.monotonic()
        self.assertTrue(shutdown_runtime(
            server, timeout=5.0, cancel_event=cancel))
        worker.join(5.0)
        self.assertFalse(worker.is_alive())
        self.assertTrue(observed.get("cancelled"))
        self.assertLess(time.monotonic() - started, 30.0)
        self.assertTrue(cancel.is_set())

    def test_shutdown_waits_for_committed_downstream_response(self):
        # Once downstream headers are committed the connection must not
        # be torn: the drain lets the admitted request finish, the
        # client sees the whole body, and its settlement lands.
        from gateway.accounting import normalize_usage
        from decimal import Decimal

        server = self._server()
        port = server.server_address[1]
        ledger = SpendLedger()
        ledger.note_dispatch("downstream#a1")
        outcome = {}

        def client():
            try:
                outcome["result"] = _get(port)
            except Exception as exc:  # noqa: BLE001 -- recorded, asserted
                outcome["error"] = exc

        worker = threading.Thread(target=client, daemon=True)
        worker.start()
        self.assertTrue(_SlowHandler.started.wait(5.0))
        releaser = threading.Timer(0.3, _SlowHandler.hold.set)
        releaser.start()
        try:
            self.assertTrue(
                shutdown_runtime(server, timeout=10.0, ledger=ledger))
        finally:
            releaser.cancel()
        worker.join(5.0)
        self.assertEqual(outcome.get("result"), (200, b"ok"))
        obs = normalize_usage(
            provider="openai", account="acct-1", model="gpt-test",
            route_id="route-a", client_identity="client-1",
            credential_id="cred-1", credential_version="v7",
            attempt=1,
            usage_block={"prompt_tokens": 100,
                         "completion_tokens": 10},
        )
        ledger.record_observation(obs, Decimal("0.12"), "2026-03")
        ledger.settle_attempt_lifecycle("downstream#a1", "uncertain")
        self.assertEqual(
            ledger.attempt_state("downstream#a1"), "uncertain")
        self.assertEqual(len(ledger), 1)

    def test_shutdown_retains_exclusive_ownership_when_drain_fails(self):
        # SQLite settlement with an exclusive owner: an undrained
        # worker may still execute, so shutdown must NOT close (and
        # thereby release) the exclusive claim. Ownership is retained;
        # the process fence (daemon workers die with the process) plus
        # a later takeover + reconcile is the defined policy.
        tmp = tempfile.TemporaryDirectory(prefix="fi-shutdown-xcl-")
        try:
            path = str(Path(tmp.name) / "ledger.db")
            ledger = SqliteSpendLedger(path, exclusive=True)
            ledger.note_dispatch(
                "live#a1", provider="openai", account="acct-1",
                model="gpt-test")
            server = self._server()
            port = server.server_address[1]
            worker = threading.Thread(
                target=_get, args=(port,), daemon=True)
            worker.start()
            self.assertTrue(_SlowHandler.started.wait(5.0))
            cancel = threading.Event()
            try:
                self.assertFalse(shutdown_runtime(
                    server, timeout=0.3, ledger=ledger,
                    cancel_event=cancel))
            finally:
                _SlowHandler.hold.set()
                worker.join(5.0)
            self.assertTrue(cancel.is_set())
            # Ownership retained: the handle is still open, the marker
            # was durably flipped, and the claim row still names us.
            self.assertEqual(
                ledger.attempt_state("live#a1"), "uncertain")
            conn = sqlite3.connect(path)
            try:
                row = conn.execute(
                    "SELECT pid FROM gateway_process_lock WHERE id = 1"
                ).fetchone()
            finally:
                conn.close()
            self.assertIsNotNone(row)
            self.assertEqual(int(row[0]), os.getpid())
            ledger.close()
            # After the last close the claim releases and the uncertain
            # marker survives for the next owner's reconcile path.
            reopened = SqliteSpendLedger(path)
            try:
                self.assertEqual(
                    reopened.attempt_state("live#a1"), "uncertain")
            finally:
                reopened.close()
        finally:
            tmp.cleanup()


class StopReceiptTests(unittest.TestCase):
    """P0-3: the operator-stop reply must not claim a completed
    shutdown when the drain was partial."""

    def test_completed_stop(self) -> None:
        from gateway.runtime.entrypoint import _stop_receipt
        receipt = _stop_receipt(False, True, 30.0)
        self.assertTrue(receipt["stop_requested"])
        self.assertFalse(receipt["already"])
        self.assertTrue(receipt["drained"])
        self.assertTrue(receipt["shutdown_complete"])
        self.assertFalse(receipt["incomplete_drain"])

    def test_partial_drain_is_not_complete(self) -> None:
        from gateway.runtime.entrypoint import _stop_receipt
        receipt = _stop_receipt(False, False, 30.0)
        self.assertTrue(receipt["stop_requested"])
        self.assertFalse(receipt["drained"])
        # The release-blocking lie: shutdown_complete must track the
        # drain outcome, never report True on a partial drain.
        self.assertFalse(receipt["shutdown_complete"])
        self.assertTrue(receipt["incomplete_drain"])

    def test_repeat_stop_is_idempotent(self) -> None:
        from gateway.runtime.entrypoint import _stop_receipt
        receipt = _stop_receipt(True, False, 30.0)
        self.assertTrue(receipt["stop_requested"])
        self.assertTrue(receipt["already"])
        self.assertNotIn("shutdown_complete", receipt)


class GatewayShutdownSignalTests(unittest.TestCase):
    """P0-3: parked retry waits observe the operator-stop signal."""

    def test_unset_signal_reads_false(self) -> None:
        from gateway.runtime.http import _gateway_shutdown_set
        handler = unittest.mock.Mock()
        handler.runtime.shutdown_signal = threading.Event()
        self.assertFalse(_gateway_shutdown_set(handler))

    def test_set_signal_reads_true(self) -> None:
        from gateway.runtime.http import _gateway_shutdown_set
        handler = unittest.mock.Mock()
        signal = threading.Event()
        signal.set()
        handler.runtime.shutdown_signal = signal
        self.assertTrue(_gateway_shutdown_set(handler))

    def test_serving_application_signal_overrides_stale_handler_mirror(self) -> None:
        from types import SimpleNamespace
        from gateway.runtime.http import _gateway_shutdown_set

        active_signal = threading.Event()
        active_signal.set()
        stale_signal = threading.Event()
        handler = SimpleNamespace(
            server=SimpleNamespace(application=SimpleNamespace(
                runtime=SimpleNamespace(shutdown_signal=active_signal))),
            runtime=SimpleNamespace(shutdown_signal=stale_signal),
        )
        self.assertTrue(_gateway_shutdown_set(handler))
        active_signal.clear()
        stale_signal.set()
        self.assertFalse(_gateway_shutdown_set(handler))

    def test_attached_application_without_runtime_ignores_stale_handler_signal(self) -> None:
        from types import SimpleNamespace
        from gateway.runtime.http import _gateway_shutdown_set

        stale_signal = threading.Event()
        stale_signal.set()
        handler = SimpleNamespace(
            server=SimpleNamespace(application=SimpleNamespace(runtime=None)),
            runtime=SimpleNamespace(shutdown_signal=stale_signal),
        )
        self.assertFalse(_gateway_shutdown_set(handler))

    def test_mock_runtime_never_reads_as_shutdown(self) -> None:
        # MagicMock auto-materializes .shutdown_signal with a truthy
        # is_set(); the isinstance gate must reject it.
        from gateway.runtime.http import _gateway_shutdown_set
        handler = unittest.mock.Mock()
        self.assertFalse(_gateway_shutdown_set(handler))

    def test_missing_runtime_reads_false(self) -> None:
        from gateway.runtime.http import _gateway_shutdown_set
        handler = unittest.mock.Mock(spec=[])
        self.assertFalse(_gateway_shutdown_set(handler))

    def test_stop_sets_signal_observed_by_waits(self) -> None:
        # End to end at the seam: shutdown_runtime sets the same
        # event object that _gateway_shutdown_set observes.
        from http.server import BaseHTTPRequestHandler
        from gateway.runtime.http import _gateway_shutdown_set
        from gateway.runtime.server import shutdown_runtime

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

        server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), _Handler, max_workers=2,
            header_timeout=5.0)
        # BaseServer.shutdown() blocks until the serve_forever() loop
        # observes it: without a live server thread shutdown_runtime()
        # deadlocks here instead of draining. Run the real loop so the
        # test exercises the actual lifecycle, not a mock.
        serve_thread = threading.Thread(
            target=server.serve_forever, name="test-gateway-server",
            daemon=True)
        signal = threading.Event()
        handler = unittest.mock.Mock()
        handler.runtime = unittest.mock.Mock()
        handler.runtime.shutdown_signal = signal
        server.application = unittest.mock.Mock()
        server.application.runtime = handler.runtime
        self.assertFalse(_gateway_shutdown_set(handler))
        serve_thread.start()
        try:
            self.assertTrue(
                shutdown_runtime(server, timeout=5.0,
                                 cancel_event=signal))
        finally:
            server.server_close()
        serve_thread.join(timeout=10.0)
        self.assertFalse(serve_thread.is_alive())
        self.assertTrue(signal.is_set())
        self.assertTrue(_gateway_shutdown_set(handler))


if __name__ == "__main__":
    unittest.main()
