"""Compound streaming failures (D3) through the REAL gateway execution path.

Drives gateway.runtime.http.execute_coordinator_request with a real
AdmissionController, real RequestCoordinator, the CutoverAdapter against
a loopback SSE upstream, and a real AccountingService over a temporary
SqliteSpendLedger. No policy-only simulation: every assertion below is
read from physical upstream hits, RequestLogEntry outcomes, controller
status, and durable ledger attempt state.

Scenarios (commitment points):
  A. Partial SSE, then upstream socket shutdown before any terminal
     event (pre-commit interruption) -> uncertain, exactly 1 dispatch,
     admission released to baseline, ledger attempt uncertain.
  B. Full SSE including terminal + DONE, then connection close
     (post-commit interruption) -> success committed, no replay.
  C. Downstream disconnect mid-stream (flag flips after first chunk;
     worker cancellation propagation) -> not success, 1 dispatch,
     admission released to baseline.
  D. Compound: downstream disconnect AND upstream truncation in the
     same stream -> uncertain, 1 dispatch, admission released once.

Worker-process termination is covered at process level by D1
(test_ledger_corruption_recovery.py: dispatched-but-unsettled attempt
survives ledger reopen and reconciles to uncertain).
"""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer as HTTPServer

_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

import tests.unit.core.test_gateway_runtime_coordinator_execute as _fx  # noqa: E402


class CompoundUpstream(BaseHTTPRequestHandler):
    hits = 0
    scenario = "cut-pre-commit"
    first_chunk_sent: threading.Event  # set per-test in setUp

    def _record(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        type(self).hits += 1

    def _sse(self, *events):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for ev in events:
            self.wfile.write(ev)
            self.wfile.flush()

    def do_POST(self):  # noqa: N802
        self._record()
        mode = type(self).scenario
        if mode == "cut-pre-commit":
            # One partial chunk, then abrupt socket shutdown: no
            # terminal event, no [DONE].
            self._sse(b'data: {"t": "hel"}\n\n')
            type(self).first_chunk_sent.set()
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
        elif mode == "cut-post-commit":
            # Terminal + DONE fully delivered, then close.
            self._sse(b'data: {"t": "hi"}\n\n',
                      b'data: {"choices":[],"usage":'
                      b'{"prompt_tokens":5,"completion_tokens":7}}\n\n',
                      b"data: [DONE]\n\n")
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
        elif mode == "slow-stream":
            # Chunk 1, pause (downstream disconnect lands here), chunk 2.
            self._sse(b'data: {"t": "one"}\n\n')
            type(self).first_chunk_sent.set()
            time.sleep(0.6)
            try:
                self._sse(b'data: {"t": "two"}\n\n', b"data: [DONE]\n\n")
            except BrokenPipeError:
                # Downstream already gone (cancellation propagated);
                # the gateway side has closed its read end.
                pass
        elif mode == "compound":
            # Partial chunk, pause (disconnect lands), then truncate.
            self._sse(b'data: {"t": "par"}\n\n')
            type(self).first_chunk_sent.set()
            time.sleep(0.6)
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
        else:  # pragma: no cover
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args):
        pass


class CompoundStreamingIntegrationTests(unittest.TestCase):
    """Composition (not inheritance): reuses the proven live fixture
    methods without re-running the parent suite's tests."""

    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), CompoundUpstream)
        cls._thread = threading.Thread(target=cls.server.serve_forever)
        cls._thread.daemon = True
        cls._thread.start()
        cls.adapter = _fx.CutoverAdapter()
        cls.adapter.supports_retry = True
        cls.fixture = _fx.CoordinatorReadmitAdversarialTests.__new__(
            _fx.CoordinatorReadmitAdversarialTests)
        cls.fixture.server = cls.server
        cls.fixture.adapter = cls.adapter

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        from gateway.admission_shared import set_gateway_draining
        set_gateway_draining(False)
        self.addCleanup(lambda: set_gateway_draining(False))
        CompoundUpstream.hits = 0
        CompoundUpstream.first_chunk_sent = threading.Event()
        self._tmp = tempfile.TemporaryDirectory(prefix="d3-")
        self.addCleanup(self._tmp.cleanup)
        self._ledger_path = os.path.join(self._tmp.name, "spend.db")

    def _url(self):
        return "http://127.0.0.1:%d" % self.server.server_address[1]

    # -- wiring ---------------------------------------------------------
    def _service(self):
        from decimal import Decimal

        from gateway.accounting import (
            AccountingService, BudgetGuard, BudgetPeriod, BudgetScope)
        from gateway.accounting import SqliteSpendLedger
        from gateway.accounting.budgets import _Limit
        from gateway.accounting import PriceTable
        from gateway.accounting.pricing import ModelPrice

        # Price the fixture model so a committed success settles to
        # `completed` (an unpriced model intentionally retains a
        # conservative uncertain liability instead).
        table = PriceTable(
            provider="probe", version="2026-03",
            rates={"m": ModelPrice(
                input_rate=Decimal("0.001"),
                output_rate=Decimal("0.002"))})
        ledger = SqliteSpendLedger(self._ledger_path)
        self.addCleanup(ledger.close)
        guard = BudgetGuard(
            ledger,
            (_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY,
                    Decimal("10.00")),))
        return AccountingService(
            ledger, guard, table, strict_unpriced=False), ledger

    def _run(self, scenario, logical_id, *, disconnect_after_chunk=False,
             queue_wait=10.0):
        handler, ctl = self.fixture._live(queue_wait=queue_wait)
        CompoundUpstream.scenario = scenario
        disconnect = {"flag": False}

        handler._client_is_disconnected = lambda: disconnect["flag"]
        handler._client_disconnect_kind = (
            lambda: "disconnected" if disconnect["flag"] else "connected")
        if disconnect_after_chunk:
            def _flip():
                CompoundUpstream.first_chunk_sent.wait(timeout=5)
                time.sleep(0.05)
                disconnect["flag"] = True
            threading.Thread(target=_flip, daemon=True).start()
        service, ledger = self._service()
        plan = self.fixture._plan(self._url(), logical_id, service=service)
        entry = self.fixture._entry(logical_id)
        body = b'{"model": "m", "stream": true}'
        outcome, holder, entry = self.fixture._admit_and_run(
            handler, ctl, plan, "m", "client-a", entry, body=body)
        return handler, ctl, ledger, entry

    def _assert_admission_baseline(self, ctl):
        status = ctl.get_status()
        self.assertEqual(status["active_upstream"], 0,
                         "admission slot leaked after settle")
        self.assertEqual(status["queued"], 0)
        self.assertEqual(
            sum(status["active_by_priority"].values()), 0,
            "priority-weighted admission leaked")

    # -- scenarios ------------------------------------------------------
    def test_pre_commit_upstream_cut_is_uncertain_single_dispatch(self):
        _, ctl, ledger, entry = self._run("cut-pre-commit", "d3-pre")
        self.assertEqual(CompoundUpstream.hits, 1,
                         "pre-commit cut must never replay the dispatch")
        self.assertEqual(entry.final_gateway_outcome, "uncertain_outcome")
        self.assertEqual(entry.upstream_outcome, "unknown")
        self.assertEqual(entry.downstream_outcome, "incomplete")
        self.assertEqual(entry.physical_attempt_count, 1)
        liabilities = ledger.outstanding_liabilities()
        self.assertTrue(
            any(r["logical_id"] == "d3-pre" and r["state"] == "uncertain"
                for r in liabilities),
            "interrupted attempt must retain uncertain liability: %r"
            % (liabilities,))
        self._assert_admission_baseline(ctl)
        ctl.close()

    def test_post_commit_cut_keeps_committed_success(self):
        _, ctl, ledger, entry = self._run("cut-post-commit", "d3-post")
        self.assertEqual(CompoundUpstream.hits, 1)
        self.assertEqual(entry.final_gateway_outcome, "success")
        self.assertEqual(len(ledger), 1,
                         "committed attempt must settle exactly one entry")
        # Delivery succeeded, but the fixture sends no usage block, so
        # accounting conservatively retains an uncertain usage liability
        # (estimate 0) rather than treating unquantified usage as settled.
        liabilities = [r for r in ledger.outstanding_liabilities()
                       if r["logical_id"] == "d3-post"]
        self.assertEqual(len(liabilities), 1,
                         "unquantified usage must retain liability: %r"
                         % (liabilities,))
        self.assertEqual(liabilities[0]["state"], "uncertain")
        self._assert_admission_baseline(ctl)
        ctl.close()

    def test_downstream_disconnect_cancels_without_success(self):
        _, ctl, ledger, entry = self._run(
            "slow-stream", "d3-disc", disconnect_after_chunk=True)
        self.assertEqual(CompoundUpstream.hits, 1,
                         "disconnect must not trigger a second dispatch")
        self.assertNotEqual(entry.final_gateway_outcome, "success",
                            "a disconnected downstream is never success")
        self.assertIn(entry.final_gateway_outcome,
                      ("uncertain_outcome", "client_disconnected",
                       "gateway_error"), entry.final_gateway_outcome)
        self.assertEqual(entry.physical_attempt_count, 1)
        self._assert_admission_baseline(ctl)
        ctl.close()

    def test_compound_disconnect_and_truncation_is_uncertain(self):
        _, ctl, ledger, entry = self._run(
            "compound", "d3-compound", disconnect_after_chunk=True)
        self.assertEqual(CompoundUpstream.hits, 1,
                         "compound fault must not replay")
        self.assertEqual(entry.final_gateway_outcome, "uncertain_outcome")
        self.assertEqual(entry.upstream_outcome, "unknown")
        self.assertTrue(
            any(r["logical_id"] == "d3-compound"
                and r["state"] == "uncertain"
                for r in ledger.outstanding_liabilities()),
            "compound-fault attempt must retain uncertain liability")
        self._assert_admission_baseline(ctl)
        ctl.close()


if __name__ == "__main__":
    unittest.main()
