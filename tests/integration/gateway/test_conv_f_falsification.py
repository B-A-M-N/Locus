"""Conv-F falsification tests: precommit grace, transport-security bypass, admission exhaustion.

Each test targets a guardrail the efficacy audit asserts but never
falsifies. Where existing coverage already proves a property, the test
docstring cites it instead of re-proving it.

  (a) PRECOMMIT (gateway/runtime/http_precommit_gate.py,
      gateway/runtime/http_precommit_classification.py):
      Existing coverage proves a slow-dripping stub is never released as a
      live 200 (test_precommit_failclosed.py::test_slow_drip_stub_never_200,
      test_stub_delayed_past_grace_still_suppressed) and that flowing
      streams complete 200 (test_long_running_sse_progress_releases_200).
      NOT previously proven, falsified here:
        - a fast legitimate stream is not delayed by the grace (elapsed <<
          grace, generous bound so the test cannot flake);
        - the stall deadline fires mid-drip for a stub-shaped prefix, so a
          drip slower than the grace cannot leak as 200 (small mocked
          grace, short sleeps);
        - the precommit hold has an absolute cap that drips cannot extend
          (max_uncommitted_seconds is set-once; gate level, deterministic).
  (b) TRANSPORT (gateway/providers/transport_send.py,
      gateway/providers/transport_policy.py):
      Existing coverage proves one plaintext refusal
      (test_gateway_transport_security.py::
      test_https_only_adapter_refuses_plaintext_without_fallback). NOT
      previously proven, falsified here with a table of bypass spellings
      against the REAL send() enforcement, opt-in disabled: every spelling
      refused pre-dispatch with zero upstream contact, and no secret or
      credential material in the error. Plus: the documented opt-in DOES
      permit loopback (mocked socket), while non-loopback and
      non-provable-loopback (0.0.0.0) stay refused under the same opt-in.
  (c) ADMISSION (gateway/admission_controller.py et al.):
      Existing coverage bounds state maps (test_admission_bounds.py) but
      never EXHAUSTS the configured limits. Falsified here with a
      deterministic clock: over-limit requests are DENIED (typed reason,
      no crash), denials consume no capacity, and releasing held
      reservations restores capacity fully (no leak).

Stdlib-only (+ repo imports). No real network, no sleeps beyond short
bounded ones whose assertions favour slowness (stall/no-leak), plus one
generous upper bound on a local-loopback fast path.
"""

from __future__ import annotations

import json
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from gateway.admission_controller import AdmissionController
from gateway.config import GatewayConfig
from gateway.providers.base import (
    AuthScheme,
    ProviderAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderRequest,
    TranslationMode,
    TransportPolicy,
)
from gateway.providers.transport_policy import (
    TransportPolicySnapshot,
    _is_loopback_host,
    _loopback_plaintext_permitted,
    pin_transport_policy,
    unpin_transport_policy,
)
from gateway.providers.types import PreDispatchValidationError
from gateway.runtime.http_precommit_gate import (
    PRECOMMIT_HOLD_GRACE_S,
    PrecommitGate,
    PrecommitPolicy,
)


# ---------------------------------------------------------------------------
# (a) Precommit grace calibration
# ---------------------------------------------------------------------------


class PrecommitGateCalibrationTests(unittest.TestCase):
    """Gate-level proofs: no wait on the fast path, absolute cap on holds."""

    def test_fast_commit_needs_no_grace_wait(self):
        # Falsifies "the grace delays every streaming response": a
        # legitimately progressing stream commits synchronously, with no
        # timer wait anywhere near the (real, default) grace.
        gate = PrecommitGate(grace_s=PRECOMMIT_HOLD_GRACE_S)
        gate.mark_progress()
        start = time.monotonic()
        committed = gate.try_commit(gate.generation)
        elapsed = time.monotonic() - start
        self.assertTrue(committed)
        self.assertEqual(gate.policy, PrecommitPolicy.COMMITTED)
        # Generous: microseconds expected, half a second allowed.
        self.assertLess(elapsed, 0.5)
        self.assertLess(elapsed, PRECOMMIT_HOLD_GRACE_S / 2)

    def test_hold_has_absolute_cap_drips_cannot_extend(self):
        # Falsifies "a drip can rearm the deadline into an unbounded hold":
        # max_uncommitted_seconds is set-once; later appends (even passing
        # an explicit huge grace) extend the idle deadline but never the
        # absolute cap. Past the cap the gate stalls and commit is refused.
        gate = PrecommitGate(grace_s=0.2, max_uncommitted_seconds=0.3)
        gate.append(b"partial-prefix")
        cap = gate.uncommitted_deadline
        self.assertIsNotNone(cap)
        idle_before = gate.deadline
        gate.append(b"more-bytes", grace_s=60.0)
        self.assertEqual(
            gate.uncommitted_deadline, cap,
            "drip must not extend the absolute uncommitted cap",
        )
        self.assertGreater(
            gate.deadline, idle_before,
            "sanity: the idle deadline DID rearm, so the test is meaningful",
        )
        time.sleep(0.45)  # past the 0.3s cap; slowness only helps the stall
        self.assertTrue(gate.signal_stall(gate.generation))
        self.assertEqual(gate.policy, PrecommitPolicy.STALLED_UNCLASSIFIED)
        self.assertFalse(gate.try_commit(gate.generation))

    def test_stalled_gate_never_commits_live(self):
        # The other half of the calibration: once stalled, no commit path
        # can release the held prefix as a live success.
        gate = PrecommitGate(grace_s=0.05)
        gate.append(b"unclassified-prefix")
        time.sleep(0.15)
        self.assertTrue(gate.signal_stall(gate.generation))
        self.assertFalse(gate.try_commit(gate.generation))
        self.assertFalse(gate.try_commit(gate.generation))


# Real-path precommit tests reuse the house live-loopback fixture.
from verify._harness import running_upstream  # noqa: E402
from tests.integration.gateway.test_gateway_integration_phase25 import (  # noqa: E402
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)
from gateway.credentials.manager import CredentialManager  # noqa: E402

UPSTREAM_SECRET = "upstream-secret-conv-f-001"
ENV = "freeinference"


def _chat_data(payload) -> bytes:
    return b"data: " + json.dumps(payload).encode() + b"\n\n"


def _terminal(text: str = "a genuine answer") -> bytes:
    return _chat_data({"choices": [{"delta": {}, "finish_reason": "stop"}]})


class PrecommitRealPathCalibrationTests(unittest.TestCase):
    def _start(self, upstream, **config_overrides):
        config_overrides.setdefault("stub_retry_budget", 1)
        config_overrides.setdefault("retry_total_seconds", 120)
        config = _base_config(upstream.url, **_AUTH, **config_overrides)
        controllers = _controllers_for(config, {ENV: upstream.url})
        self.manager = CredentialManager()
        self.record = self.manager.register(
            ENV, ENV, UPSTREAM_SECRET, actor="op")
        gateway = GatewayFixture(
            config, controllers=controllers, manager=self.manager).start()
        self.addCleanup(gateway.stop)
        return gateway

    def tearDown(self):
        self.assertEqual(
            self.manager.inflight_count(
                self.record.credential_id, self.record.version), 0)

    def _stream_body(self):
        return json.dumps(
            {"model": "m", "messages": [{"role": "user", "content": "hi"}],
             "stream": True}).encode()

    def test_fast_legitimate_stream_not_delayed_by_grace(self):
        # Falsifies OVERcorrection through the real path: an immediately
        # valid terminal stream completes 200 in a fraction of the grace.
        # Bound is grace/2 (7.5s at the shipped default) while loopback
        # answers in milliseconds: slowness would have to be extreme to
        # flake, and any full-grace delay fails loudly.
        def immediate(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                _chat_data({"choices": [{"delta": {"content": "hello"}}]}))
            handler.wfile.write(_terminal())
            handler.wfile.flush()
            return None

        with running_upstream(immediate) as upstream:
            gateway = self._start(upstream)
            start = time.monotonic()
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            elapsed = time.monotonic() - start
            self.assertEqual(status, 200, body[:300])
            self.assertLess(
                elapsed, PRECOMMIT_HOLD_GRACE_S / 2,
                "fast stream must not wait out the precommit grace",
            )

    def test_stub_drip_slower_than_grace_never_200(self):
        # Falsifies UNDERcorrection at the stall boundary: a stub-shaped
        # prefix dripping slower than the (mocked-small) grace stalls
        # mid-drip with an unclassified prefix and terminates pre-commit
        # instead of leaking as a live 200. Complements the existing
        # default-grace drip proof (test_slow_drip_stub_never_200) by
        # exercising the deadline-fires-mid-drip path specifically.
        prefix = (b"data: " + json.dumps(
            {"choices": [{"delta": {"content": "warming up"}}]}).encode()
            + b"\n\n")
        suffix = _terminal()

        def drip(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(prefix)
            handler.wfile.flush()
            time.sleep(0.4)  # slower than the 0.05s mocked grace
            handler.wfile.write(suffix)
            handler.wfile.flush()
            return None

        with mock.patch(
                "gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05):
            with running_upstream(drip) as upstream:
                gateway = self._start(upstream)
                status, _, body = gateway.post(
                    "/v1/chat/completions", self._stream_body())
                self.assertIn(status, (502, 503, 504), body[:300])
                self.assertNotEqual(status, 200)


# ---------------------------------------------------------------------------
# (b) Transport-security bypass table
# ---------------------------------------------------------------------------


class _StrictHttpsTestAdapter(ProviderAdapter):
    """HTTPS-only adapter whose build_request succeeds (reaches send())."""

    name = "conv-f-strict-https"

    def __init__(self, url: str, headers=None):
        self._url = url
        self._headers = dict(headers or {})

    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="conv-f",
            translation_mode=TranslationMode.TRANSLATED,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(),
        )

    def transport_policy(self) -> TransportPolicy:
        return TransportPolicy()  # allow_http=False: HTTPS required.

    def build_request(self, request, target, credential) -> ProviderRequest:
        return ProviderRequest(
            method="POST", url=self._url, headers=dict(self._headers),
            body=b"{}",
        )

    def classify_error(self, response):
        return None

    def parse_usage(self, *, request=None, request_body=b""):
        return None

    def interpret_stream(self, chunks):
        if False:  # pragma: no cover
            yield None


class _FakeOpener:
    def __init__(self, response):
        self.response = response
        self.calls = []

    def open(self, request, timeout=None):
        self.calls.append(request)
        return self.response


class _FakeHttpResponse:
    def __init__(self, status=200):
        self.status = status
        self.headers = {"Content-Type": "application/json"}


# Every spelling the audit demands, read off what the enforcement parses:
# send() splits request.url with urlsplit and checks parsed.scheme (already
# lowercased by urlsplit), parsed.hostname (lowercased), and
# parsed.username/password. Opt-in disabled must refuse ALL of these.
BYPASS_URLS = [
    "http://127.0.0.1:9/",
    "http://localhost:9/",
    "http://[::1]:9/",
    "HTTP://127.0.0.1:9/",
    "http://127.0.0.1:9",
    "http://127.1:9/",
    "http://0.0.0.0:9/",
    "http://user:pass@127.0.0.1:9/",
    "http://127.0.0.1/",
]


class TransportBypassFalsificationTests(unittest.TestCase):
    def setUp(self):
        # Pin the opt-in OFF explicitly: immune to ambient env either way.
        self._token = pin_transport_policy(TransportPolicySnapshot(
            allow_loopback_plaintext=False,
            allow_insecure_upstream_auth=False,
        ))
        self.addCleanup(unpin_transport_policy, self._token)

    def _send(self, url: str, headers=None):
        adapter = _StrictHttpsTestAdapter(
            url, headers or {"Authorization": "Bearer CANARY-CONVF-SECRET"})
        return adapter.send(ProviderRequest(
            method="POST", url=url,
            headers={"Authorization": "Bearer CANARY-CONVF-SECRET"},
            body=b"{}",
        ))

    def test_bypass_spellings_all_refused_opt_in_disabled(self):
        for url in BYPASS_URLS:
            with self.subTest(url=url):
                with self.assertRaises(
                        PreDispatchValidationError, msg=url) as ctx:
                    self._send(url)
                message = str(ctx.exception)
                # Zero upstream contact is structural (raised before any
                # opener exists); the error must also carry no secret or
                # credential material from the URL or headers.
                self.assertNotIn("CANARY-CONVF-SECRET", message)
                self.assertNotIn("pass", message)
                self.assertNotIn("@", message)

    def test_userinfo_refusal_is_not_scheme_dependent(self):
        # Credential-bearing URLs are refused before policy is even
        # consulted, so no opt-in spelling can bless them.
        token = pin_transport_policy(TransportPolicySnapshot(
            allow_loopback_plaintext=True,
            allow_insecure_upstream_auth=False,
        ))
        try:
            with self.assertRaises(PreDispatchValidationError):
                self._send("http://user:pass@127.0.0.1:9/")
        finally:
            unpin_transport_policy(token)

    def test_opt_in_permits_loopback_but_nothing_else(self):
        token = pin_transport_policy(TransportPolicySnapshot(
            allow_loopback_plaintext=True,
            allow_insecure_upstream_auth=False,
        ))
        try:
            with mock.patch(
                    "gateway.providers.base.build_isolated_opener") as opener:
                opener.return_value = _FakeOpener(_FakeHttpResponse(200))
                execution = self._send("http://127.0.0.1:9/")
                self.assertEqual(execution.response.status, 200)
            # Same opt-in, non-loopback plaintext: still refused.
            with self.assertRaises(PreDispatchValidationError):
                self._send("http://203.0.51.7:9/")
            # Same opt-in, unspecified address (not provably loopback):
            # still refused.
            with self.assertRaises(PreDispatchValidationError):
                self._send("http://0.0.0.0:9/")
        finally:
            unpin_transport_policy(token)

    def test_localhost_follows_resolution_fail_closed(self):
        # "localhost" permission must equal provable loopback, never a
        # suffix match or a blind trust: deterministic in ANY sandbox
        # because both sides read the same resolver outcome.
        token = pin_transport_policy(TransportPolicySnapshot(
            allow_loopback_plaintext=True,
            allow_insecure_upstream_auth=False,
        ))
        try:
            self.assertEqual(
                _loopback_plaintext_permitted("localhost"),
                _is_loopback_host("localhost"),
            )
            self.assertFalse(_loopback_plaintext_permitted("localhost.evil.com"))
            self.assertFalse(_loopback_plaintext_permitted("localhostx"))
            self.assertFalse(_loopback_plaintext_permitted(""))
        finally:
            unpin_transport_policy(token)


# ---------------------------------------------------------------------------
# (c) Admission exhaustion
# ---------------------------------------------------------------------------


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def _test_config(**overrides):
    base = dict(
        upstream="http://127.0.0.1:1",
        upstreams={},
        max_concurrent_global=2,
        max_concurrent_per_client=10,
        max_queue_size=2,
        max_queued_per_client=16,
    )
    base.update(overrides)
    return GatewayConfig(**base)


class AdmissionExhaustionTests(unittest.TestCase):
    def _controller(self, config, clock):
        return AdmissionController(config, clock=clock)

    def _counters(self, controller):
        return {
            "active": controller._active_count,
            "queued": len(controller._queue),
            "client_queued": dict(controller._client_queued),
            "client_inflight": dict(controller._client_inflight),
            "by_model": dict(controller._active_by_model),
            "anomalies": controller._accounting_anomalies,
        }

    def test_global_exhaustion_denies_and_restores_without_leak(self):
        clock = _Clock()
        controller = self._controller(_test_config(), clock)
        # Fill global capacity (2) and the bounded queue (2).
        e1 = controller.request_admission("c1", timeout=60.0)
        e2 = controller.request_admission("c2", timeout=60.0)
        self.assertEqual(e1._admission_state, "admitted")
        self.assertEqual(e2._admission_state, "admitted")
        e3 = controller.request_admission("c3", timeout=60.0)
        e4 = controller.request_admission("c4", timeout=60.0)
        self.assertEqual(e3._admission_state, "queued")
        self.assertEqual(e4._admission_state, "queued")

        # (i) beyond queue capacity: DENIED, typed and observable, no raise.
        before = self._counters(controller)
        diagnostic = {}
        denied = controller.request_admission(
            "c5", timeout=60.0, result_diagnostic=diagnostic)
        self.assertIsNone(denied, "over-limit request must be denied")
        self.assertEqual(diagnostic.get("rejection_reason"),
                         "admission_capacity")
        self.assertEqual(controller._last_rejection_reason,
                         "admission_capacity")

        # (ii) the denial consumed no capacity.
        self.assertEqual(self._counters(controller), before)

        # (iii) releasing restores capacity fully: the queued waiter is
        # promoted, then everything drains to zero with nothing stranded.
        controller.release("c1", 1, "", ticket=e1)
        self.assertTrue(e3.is_set())
        self.assertEqual(e3._admission_state, "admitted")
        self.assertEqual(controller._active_count, 2)
        controller.release("c2", 1, "", ticket=e2)
        controller.release("c3", 1, "", ticket=e3)
        controller.release("c4", 1, "", ticket=e4)
        drained = self._counters(controller)
        self.assertEqual(drained["active"], 0)
        self.assertEqual(drained["queued"], 0)
        self.assertEqual(drained["client_queued"], {})
        self.assertEqual(drained["client_inflight"], {})
        self.assertEqual(drained["by_model"], {})
        self.assertEqual(drained["anomalies"], 0)
        # (iv) status stays observable after the whole cycle.
        status = controller.get_status()
        self.assertEqual(status["active_upstream"], 0)

    def test_per_client_exhaustion_denies(self):
        clock = _Clock()
        controller = self._controller(_test_config(
            max_concurrent_global=8,
            max_concurrent_per_client=1,
            max_queue_size=0,  # no queue: over-limit denies immediately
        ), clock)
        first = controller.request_admission("solo", timeout=60.0)
        self.assertEqual(first._admission_state, "admitted")
        diagnostic = {}
        denied = controller.request_admission(
            "solo", timeout=60.0, result_diagnostic=diagnostic)
        self.assertIsNone(denied)
        self.assertEqual(diagnostic.get("rejection_reason"),
                         "admission_capacity")
        controller.release("solo", 1, "", ticket=first)
        drained = self._counters(controller)
        self.assertEqual(drained["active"], 0)
        self.assertEqual(drained["client_inflight"], {})
        self.assertEqual(drained["anomalies"], 0)

    def test_per_model_exhaustion_denies_with_model_reason(self):
        clock = _Clock()
        controller = self._controller(_test_config(
            max_concurrent_global=8,
            max_concurrent_per_model=1,
            max_queue_size=0,
        ), clock)
        first = controller.request_admission(
            "c1", timeout=60.0, model="model-x")
        self.assertEqual(first._admission_state, "admitted")
        diagnostic = {}
        denied = controller.request_admission(
            "c2", timeout=60.0, model="model-x",
            result_diagnostic=diagnostic)
        self.assertIsNone(denied)
        # The eligibility layer names the exhausted limit precisely ...
        self.assertEqual(
            controller._admission_failure_reason("c2", 1, "model-x"),
            "model_capacity",
        )
        # ... while the queue-full denial surface reports the generic
        # capacity reason (queue disabled here, so no slot to wait in).
        self.assertEqual(diagnostic.get("rejection_reason"),
                         "admission_capacity")
        # A different model is unaffected: contained, not global.
        other = controller.request_admission(
            "c2", timeout=60.0, model="model-y")
        self.assertIsNotNone(other)
        self.assertEqual(other._admission_state, "admitted")
        controller.release("c1", 1, "model-x", ticket=first)
        controller.release("c2", 1, "model-y", ticket=other)
        drained = self._counters(controller)
        self.assertEqual(drained["active"], 0)
        self.assertEqual(drained["by_model"], {})
        self.assertEqual(drained["anomalies"], 0)


if __name__ == "__main__":
    unittest.main()
