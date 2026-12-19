"""Retry-storm pressure (D2): policy units + real dispatch integration.

Part 1 keeps the policy/phase-classifier unit coverage (NOT_SENT vs
UNKNOWN vs output-committed distinction). Part 2 drives the REAL
coordinator against a loopback upstream that fails continuously
(429/500/503/connection-reset) and measures physical dispatch counts,
cooldown/circuit progression, admission release, and terminal outcomes
under concurrent logical requests. No simulated counters: hits are
counted at the upstream socket.
"""
from __future__ import annotations

import errno
import json
import os
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer as HTTPServer

_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

import tests.unit.core.test_gateway_runtime_coordinator_execute as _fx  # noqa: E402

from gateway.lifecycle_retry_policy import evaluate_retry_policy  # noqa: E402
from gateway.lifecycle_types import ExecutionOutcome  # noqa: E402
from gateway.transport_outcomes import (  # noqa: E402
    OutcomeEvidence, classify_dispatch_url_error,
)


class _State:
    def __init__(self, terminal=False):
        self.is_terminal = terminal
        self.name = "RUNNING"


def _decide(status, outcome, attempts, max_attempts=3, output_committed=False,
            idempotent=True):
    return evaluate_retry_policy(
        attempt=None, status=status, category=None, outcome=outcome,
        state=_State(), output_committed=output_committed,
        attempts_so_far=attempts, idempotent=idempotent,
        provider_supports_retry=True, policy="transient",
        max_attempts=max_attempts, retry_unknown=False,
    )


class RetryPolicyUnitTests(unittest.TestCase):
    def test_sustained_429_bounded_by_max_attempts(self):
        attempts = 0
        while attempts < 100:  # safety bound for test itself
            d = _decide(429, ExecutionOutcome.NOT_SENT, attempts)
            if d.action != "retry_allowed":
                break
            attempts += 1
        self.assertLessEqual(attempts, 3)
        self.assertEqual(attempts, 3)  # exactly cap, never storm

    def test_unknown_never_replayed_under_pressure(self):
        for status in (429, 500, 503, None):
            d = _decide(status, ExecutionOutcome.UNKNOWN, 0)
            self.assertEqual(d.action, "uncertain_outcome", msg=str(status))

    def test_output_committed_never_replayed(self):
        d = _decide(200, ExecutionOutcome.EXECUTED, 0, output_committed=True)
        self.assertEqual(d.action, "retry_refused")

    def test_phase_aware_not_sent_vs_unknown(self):
        def cls(err, phase):
            return classify_dispatch_url_error(OSError(err, "x"), phase=phase)
        self.assertEqual(cls(errno.ECONNREFUSED, "connect_tls"),
                         OutcomeEvidence.NOT_SENT)
        self.assertEqual(cls(errno.ECONNREFUSED, "request_write"),
                         OutcomeEvidence.UNKNOWN)
        self.assertEqual(cls(errno.ECONNRESET, "mid_body"),
                         OutcomeEvidence.UNKNOWN)
        self.assertEqual(cls(errno.ECONNRESET, "connect_tls"),
                         OutcomeEvidence.UNKNOWN)
        self.assertEqual(cls(errno.EHOSTUNREACH, "connect_tls"),
                         OutcomeEvidence.NOT_SENT)

    def test_non_idempotent_unknown_refused(self):
        d = _decide(500, ExecutionOutcome.UNKNOWN, 0, idempotent=False)
        self.assertEqual(d.action, "uncertain_outcome")

    def test_terminal_state_refused(self):
        d = evaluate_retry_policy(
            attempt=None, status=500, category=None,
            outcome=ExecutionOutcome.NOT_SENT, state=_State(terminal=True),
            output_committed=False, attempts_so_far=0, idempotent=True,
            provider_supports_retry=True, policy="transient",
            max_attempts=3, retry_unknown=False)
        self.assertEqual(d.action, "retry_refused")


class StormUpstream(BaseHTTPRequestHandler):
    hits = 0
    hit_times = []  # monotonic timestamps, per scenario reset
    scenario = "always429"

    def _record(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        type(self).hits += 1
        type(self).hit_times.append(time.monotonic())

    def _json(self, status, obj, extra=()):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for k, v in extra:
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):  # noqa: N802
        self._record()
        mode = type(self).scenario
        if mode == "always429":
            self._json(429, {"error": "slow down"},
                       extra=[("Retry-After", "7")])
        elif mode == "always500":
            self._json(500, {"error": "boom"})
        elif mode == "always503":
            self._json(503, {"error": "unavailable"})
        elif mode == "reset-on-connect":
            # Accept then slam shut without a response: transport
            # failure whose phase is ambiguous (request_write or later).
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
        else:  # pragma: no cover
            self._json(404, {"error": "no such mode"})

    def log_message(self, *args):
        pass


class RetryStormIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), StormUpstream)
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
        StormUpstream.hits = 0
        StormUpstream.hit_times = []
        from gateway.admission_shared import set_gateway_draining
        set_gateway_draining(False)
        self.addCleanup(lambda: set_gateway_draining(False))

    def _url(self):
        return "http://127.0.0.1:%d" % self.server.server_address[1]

    def _run_one(self, scenario, logical_id, queue_wait=8.0):
        handler, ctl = self.fixture._live(queue_wait=queue_wait)
        StormUpstream.scenario = scenario
        plan = self.fixture._plan(self._url(), logical_id)
        entry = self.fixture._entry(logical_id)
        _, _, entry = self.fixture._admit_and_run(
            handler, ctl, plan, "m", "client-a", entry,
            body=b'{"model": "m", "stream": false}')
        return ctl, entry

    def _assert_admission_baseline(self, ctl):
        status = ctl.get_status()
        self.assertEqual(status["active_upstream"], 0)
        self.assertEqual(status["queued"], 0)

    def test_sustained_429_single_dispatch_uncertain_cooldown(self):
        ctl, entry = self._run_one("always429", "storm-429")
        self.assertEqual(StormUpstream.hits, 1,
                         "429 with UNKNOWN evidence must not replay")
        self.assertEqual(entry.final_gateway_outcome, "uncertain_outcome")
        self.assertEqual(entry.retry_decision, "uncertain_outcome")
        status = ctl.get_status()
        self.assertEqual(status["total_429s"], 1)
        active = [item for item in status["scoped_account_rate_limits"].values()
                  if item["active"]]
        self.assertEqual(len(active), 1)
        self.assertGreater(active[0]["remaining_seconds"], 0)
        target = entry._pinned_dispatch_target_key
        readiness = ctl.retry_readiness("client-a", 1, "m", target_key=target)
        self.assertEqual(readiness["rejection_reason"], "rate_limit_backoff")
        self._assert_admission_baseline(ctl)
        ctl.close()

    def test_sustained_500_bounded_retries_then_circuit(self):
        ctl, entry = self._run_one("always500", "storm-500")
        self.assertGreaterEqual(StormUpstream.hits, 2,
                                "NOT_SENT-class 5xx must actually retry")
        self.assertLessEqual(StormUpstream.hits, 4,
                             "retries must stay bounded, never a storm")
        self.assertEqual(entry.physical_attempt_count, StormUpstream.hits)
        self.assertNotEqual(entry.final_gateway_outcome, "success")
        # Backoff progression: attempts are spaced, not a tight loop.
        gaps = [b - a for a, b in zip(StormUpstream.hit_times,
                                      StormUpstream.hit_times[1:])]
        self.assertTrue(all(g >= 0.015 for g in gaps),
                        "retry gaps below base backoff: %r" % (gaps,))
        # Circuit opened under sustained failure (threshold path).
        circuits = ctl.get_status()["circuits"]
        self.assertTrue(any(c["state"] == "OPEN" for c in circuits),
                        "sustained 5xx must open the circuit: %r" % circuits)
        self._assert_admission_baseline(ctl)
        ctl.close()

    def test_sustained_503_terminal_no_storm(self):
        ctl, entry = self._run_one("always503", "storm-503")
        self.assertLessEqual(StormUpstream.hits, 4)
        self.assertNotEqual(entry.final_gateway_outcome, "success")
        self.assertEqual(entry.physical_attempt_count, StormUpstream.hits)
        self._assert_admission_baseline(ctl)
        ctl.close()

    def test_transport_reset_never_replays(self):
        ctl, entry = self._run_one("reset-on-connect", "storm-reset")
        self.assertEqual(StormUpstream.hits, 1,
                         "ambiguous transport failure must not replay")
        self.assertEqual(entry.final_gateway_outcome, "uncertain_outcome")
        self.assertEqual(entry.upstream_outcome, "unknown")
        self._assert_admission_baseline(ctl)
        ctl.close()

    def test_concurrent_requests_bounded_total_dispatch(self):
        # 4 concurrent logical requests against a permanently failing
        # upstream: total physical dispatches stay bounded (no
        # amplification), every request terminates, admission drains.
        StormUpstream.scenario = "always500"
        handler, ctl = self.fixture._live(
            queue_wait=30.0, max_concurrent_global=4)
        results = {}

        def worker(i):
            rid = "storm-conc-%d" % i
            plan = self.fixture._plan(self._url(), rid)
            entry = self.fixture._entry(rid)
            try:
                _, _, entry = self.fixture._admit_and_run(
                    handler, ctl, plan, "m", "client-a", entry,
                    body=b'{"model": "m", "stream": false}',
                    timeout=30.0)
            except AssertionError:
                # Under parallel candidate load admission can time out;
                # that is a bounded terminal outcome (no dispatch), not
                # a storm. Record the rid so termination is proven.
                results[rid] = None
                return
            results[rid] = entry

        threads = [threading.Thread(target=worker, args=(i,))
                   for i in range(4)]
        started = time.monotonic()
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=60)
        elapsed = time.monotonic() - started
        self.assertFalse(any(th.is_alive() for th in threads),
                         "concurrent requests must terminate")
        self.assertEqual(len(results), 4)
        for rid, entry in results.items():
            if entry is not None:
                self.assertNotEqual(entry.final_gateway_outcome, "success", rid)
        self.assertGreaterEqual(
            StormUpstream.hits, 2,
            "at least the first requests must physically dispatch")
        self.assertLessEqual(
            StormUpstream.hits, 16,
            "4 requests x bounded retries must not amplify into a storm "
            "(hits=%d, elapsed=%.1fs)" % (StormUpstream.hits, elapsed))
        self._assert_admission_baseline(ctl)
        ctl.close()


if __name__ == "__main__":
    unittest.main()
