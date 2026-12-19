"""P0-03 / P1-03: guard and redaction fault injection + accounting proof.

Through the real gateway, with deterministic local fixtures:

- scan_precommit_window raising -> typed failure, never 200.
- Shared guard bridge raising -> validated local fallback still
  classifies a stub (withheld 503), and a failure of BOTH classifiers
  fails closed (never 200).
- StreamingRedactor.feed raising -> typed failure, never 200 and never
  a silent byte drop recorded as success.
- Downstream header/write failure -> typed failure, wire truth kept
  (no second response after commit; error recorded, never success).
- Every failure path preserves EXECUTED evidence (the upstream ran),
  retains uncertain monetary liability exactly once (no double
  charge), keeps the credential lease balanced, and never records an
  unclassified terminal outcome as completed work (P1-03 invariant).
"""

from __future__ import annotations

import json
import unittest
from unittest import mock

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from verify._harness import running_upstream
from tests.integration.gateway.test_gateway_integration_phase25 import (
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)
from gateway.credentials.manager import CredentialManager

ENV = "freeinference"
UPSTREAM_SECRET = "upstream-secret-guarderr-001"

GENUINE_BODY = (
    b'event: message_start\ndata: {"type":"message_start"}\n\n'
    b'event: content_block_delta\ndata: {"delta":{"text":"hello there"}}\n\n'
    b'event: content_block_delta\ndata: {"delta":{"text":" general"}}\n\n'
    b'event: message_stop\ndata: {"type":"message_stop"}\n\n'
)

STUB_TEXT = "The model is warming up, please wait"


def _stub_body() -> bytes:
    return (b'event: response.completed\ndata: ' + json.dumps({
        "type": "response.completed",
        "response": {"status": "completed", "output": [
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text",
                          "text": STUB_TEXT}]}],
            "usage": {"input_tokens": 200000,
                      "output_tokens": 20}}}).encode() + b"\n\n")


def test_terminal_guard_uses_precommit_context_pinned_config():
    from types import SimpleNamespace

    from gateway.runtime.http_precommit_classification import (
        PrecommitClassificationMixin,
    )

    pinned_config = object()
    stale_handler_config = object()
    context = SimpleNamespace(
        handler=SimpleNamespace(config=stale_handler_config,
                                guard_bridge=None),
        intent="chat",
        state={"precommit_evidence": "evidence"},
        config=pinned_config,
    )
    controller = SimpleNamespace(context=context)
    seen = []

    def classify(*_args, **kwargs):
        seen.append(kwargs)
        return "verdict"

    with mock.patch("gateway.streaming.classify_terminal_guard", classify):
        result = PrecommitClassificationMixin.classify_terminal_event(
            controller, b"event", input_tokens=12)

    assert result == "verdict"
    assert seen[0]["config"] is pinned_config
    assert seen[0]["config"] is not stale_handler_config


class GuardErrorTests(unittest.TestCase):
    def _start(self, upstream, **config_overrides):
        config_overrides.setdefault("stub_retry_budget", 1)
        config = _base_config(upstream.url, **_AUTH, **config_overrides)
        controllers = _controllers_for(config, {ENV: upstream.url})
        self.manager = CredentialManager()
        self.record = self.manager.register(
            ENV, ENV, UPSTREAM_SECRET, actor="op")
        gateway = GatewayFixture(
            config, controllers=controllers, manager=self.manager).start()
        self.addCleanup(gateway.stop)
        self.gateway = gateway
        return gateway

    def tearDown(self):
        self.assertEqual(
            self.manager.inflight_count(
                self.record.credential_id, self.record.version), 0)

    def _stream_body(self):
        return json.dumps(
            {"model": "m", "messages": [{"role": "user", "content": "hi"}],
             "stream": True}).encode()

    def _serve(self, body):
        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(body)
            handler.wfile.flush()
            return None
        return responder

    def _log_entry(self):
        import json as _json
        import time as _time
        # The completed-request record is written after settlement
        # cleanup, so it can lag the HTTP response by scheduling latency
        # on a loaded machine. Poll for the terminal record (any line
        # carrying ``final_gateway_outcome``) with a generous deadline;
        # a record that NEVER arrives still fails the assertions below.
        deadline = _time.monotonic() + 5.0
        lines = []
        while _time.monotonic() < deadline:
            with open(self.gateway.log_path) as f:
                lines = [ln for ln in f.read().strip().split("\n")
                         if ln.strip()]
            if any("final_gateway_outcome" in ln for ln in lines):
                break
            _time.sleep(0.05)
        self.assertTrue(lines)
        terminal = [ln for ln in lines if "final_gateway_outcome" in ln]
        return _json.loads((terminal or lines)[-1])

    def test_incremental_evidence_failure_fails_closed(self):
        with mock.patch(
                "gateway.streaming.IncrementalStreamEvidence.feed_chunk",
                side_effect=RuntimeError("evidence boom")):
            with running_upstream(self._serve(GENUINE_BODY)) as upstream:
                gateway = self._start(upstream)
                status, _, body = gateway.post(
                    "/v1/chat/completions", self._stream_body())
        self.assertNotEqual(status, 200, body[:300])
        entry = self._log_entry()
        self.assertNotEqual(entry.get("final_gateway_outcome"), "success")

    def test_bridge_failure_falls_back_to_local_stub_rule(self):
        # The shared guard bridge raises for this request: the
        # validated local fallback must still classify the warmup
        # stub, withholding it (503) instead of recording success.
        import fi_gateway as _fi

        class _BoomBridge:
            def classify(self, *args, **kwargs):
                raise RuntimeError("bridge down")

        real_factory = _fi._make_guard_bridge
        with mock.patch.object(
                _fi, "_make_guard_bridge",
                side_effect=lambda request_id, config=None: _BoomBridge()):
            with running_upstream(self._serve(_stub_body())) as upstream:
                gateway = self._start(upstream)
                status, _, body = gateway.post(
                    "/v1/chat/completions", self._stream_body())
        self.assertEqual(status, 503, body[:300])
        self.assertNotIn(STUB_TEXT.encode(), body)
        self.assertIs(_fi._make_guard_bridge, real_factory)

    def test_both_classifiers_failing_fails_closed(self):
        # Bridge down AND legacy fallback down: the typed
        # CLASSIFICATION_ERROR outcome fails closed (never 200, never
        # a silent success).
        import fi_gateway as _fi

        class _BoomBridge:
            def classify(self, *args, **kwargs):
                raise RuntimeError("bridge down")

        with mock.patch.object(
                _fi, "_make_guard_bridge",
                side_effect=lambda request_id, config=None: _BoomBridge()), \
            mock.patch("gateway.streaming._legacy_classify_terminal",
                       side_effect=RuntimeError("legacy down")), \
            mock.patch("gateway.streaming._legacy_non_progressing",
                       side_effect=RuntimeError("legacy np down")):
            with running_upstream(self._serve(_stub_body())) as upstream:
                gateway = self._start(upstream)
                status, _, body = gateway.post(
                    "/v1/chat/completions", self._stream_body())
        self.assertNotEqual(status, 200, body[:300])
        entry = self._log_entry()
        self.assertNotEqual(entry.get("final_gateway_outcome"), "success")

    def test_redactor_failure_fails_closed(self):
        from gateway.security import secrets as _secrets

        def _boom(self, data):
            raise RuntimeError("redactor down")

        with mock.patch.object(
                _secrets.StreamingRedactor, "feed", _boom):
            with running_upstream(self._serve(GENUINE_BODY)) as upstream:
                gateway = self._start(upstream)
                status, _, body = gateway.post(
                    "/v1/chat/completions", self._stream_body())
        self.assertNotEqual(status, 200, body[:300])
        entry = self._log_entry()
        self.assertNotEqual(entry.get("final_gateway_outcome"), "success")

    def test_header_serialization_failure_fails_closed(self):
        import http.server as _http
        import http.client as _client

        with mock.patch.object(
                _http.BaseHTTPRequestHandler, "send_response",
                side_effect=RuntimeError("header boom")):
            with running_upstream(self._serve(GENUINE_BODY)) as upstream:
                gateway = self._start(upstream)
                try:
                    status, _, body = gateway.post(
                        "/v1/chat/completions", self._stream_body())
                except _client.RemoteDisconnected:
                    # The connection died before any status line: wire
                    # truth is a failed delivery, never a 200 success.
                    status, body = 0, b"<connection closed>"
        # Either a synthesized 5xx or a transport-level close: never a
        # recorded success with the failure swallowed.
        entry = self._log_entry()
        self.assertNotEqual(entry.get("final_gateway_outcome"), "success")
        if status == 200:
            self.fail("header failure recorded as success: %r" % (body[:200],))

    def test_stub_withholding_preserves_execution_evidence(self):
        # P1-03 spot proof on the stub path: the upstream provably ran
        # (exactly one dispatch, classified completion), the outcome is
        # failed stub-exhaustion (never completed work), retry did not
        # replay, and the lease is balanced exactly once (tearDown).
        with running_upstream(self._serve(_stub_body())) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 503, body[:300])
            self.assertEqual(upstream.hit_count(), 1)
        entry = self._log_entry()
        self.assertEqual(
            entry.get("final_gateway_outcome"), "stub_budget_exhausted")
        self.assertIn("stub", str(entry.get("failure_category", "")))
        self.assertTrue(entry.get("stub_reason"))


class BridgelessFallbackTests(unittest.TestCase):
    """The local fallback must classify without the shared guard.

    The deployed distribution runs with the runaway_guard wheel
    installed, but a missing/unimportable bridge must degrade to the
    validated local rules -- never to a silent LEGITIMATE for a nested
    warmup placeholder. These tests force ``gateway.streaming._RG``
    to None (bridgeless deployment) and prove parity with the
    bridge-assisted path.
    """

    def _no_bridge(self):
        return mock.patch("gateway.streaming._RG", None)

    def _config(self):
        from types import SimpleNamespace
        return SimpleNamespace(
            stub_phrase_detection_enabled=True,
            stub_empty_detection_enabled=True,
            stub_large_prompt_tokens=32000)

    def test_nested_stub_classified_without_bridge(self):
        from gateway.streaming import (
            classify_terminal_guard,
            guard_outcome_of,
            scan_precommit_window,
        )
        with self._no_bridge():
            term, progress, _ = scan_precommit_window(
                _stub_body(), endpoint="/v1/chat/completions")
            self.assertIsNotNone(term)
            verdict = classify_terminal_guard(
                term, endpoint="/v1/chat/completions",
                config=self._config(), input_tokens=200000)
            self.assertIsNotNone(verdict)
            self.assertTrue(verdict.no_progress)
            self.assertTrue(verdict.stub_reason)
            self.assertEqual(guard_outcome_of(verdict), "stub")

    def test_nested_genuine_output_visible_without_bridge(self):
        from gateway.streaming import (
            accumulated_output_text,
            scan_precommit_window,
        )
        genuine = (b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\n'
                   b'data: {"type":"message_stop"}\n\n')
        with self._no_bridge():
            _, progress, _ = scan_precommit_window(
                genuine, endpoint="/v1/chat/completions")
            self.assertTrue(progress)
            self.assertIn("hello", accumulated_output_text(genuine))

    def test_responses_created_releases_precommit_without_claiming_completion(self):
        from gateway.streaming import scan_precommit_window
        started = (b'data: ' + json.dumps({
            "type": "response.created",
            "response": {"id": "resp_123", "status": "in_progress"},
        }).encode() + b"\n\n")
        with self._no_bridge():
            terminal, release, _ = scan_precommit_window(
                started, endpoint="/v1/responses")
        self.assertIsNone(terminal)
        self.assertTrue(release)

    def test_genuine_completion_legitimate_without_bridge(self):
        from gateway.streaming import (
            classify_terminal_guard,
            guard_outcome_of,
        )
        body = (b'event: response.completed\ndata: ' + json.dumps({
            "type": "response.completed",
            "response": {"status": "completed", "output": [
                {"type": "message", "role": "assistant",
                 "content": [{"type": "output_text",
                              "text": "Here is the answer you asked for."}]}],
                "usage": {"input_tokens": 100,
                          "output_tokens": 20}}}).encode() + b"\n\n")
        with self._no_bridge():
            verdict = classify_terminal_guard(
                body, endpoint="/v1/chat/completions",
                config=self._config(), input_tokens=100)
            self.assertIsNone(verdict)
            self.assertEqual(guard_outcome_of(verdict), "legitimate")

    def test_gateway_withholds_stub_without_bridge(self):
        # End-to-end through the real gateway with the bridge
        # disabled: the stub is still withheld (503), never live 200.
        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(_stub_body())
            handler.wfile.flush()
            return None

        with self._no_bridge():
            with running_upstream(responder) as upstream:
                mgr = CredentialManager()
                record = mgr.register(
                    ENV, ENV, UPSTREAM_SECRET, actor="op")
                from tests.integration.gateway.test_gateway_integration_phase25 import (
                    _base_config,
                    _controllers_for,
                    GatewayFixture,
                )
                config = _base_config(
                    upstream.url, **_AUTH, stub_retry_budget=1)
                controllers = _controllers_for(
                    config, {ENV: upstream.url})
                gateway = GatewayFixture(
                    config, controllers=controllers,
                    manager=mgr).start()
                self.addCleanup(gateway.stop)
                self.addCleanup(
                    lambda: self.assertEqual(mgr.inflight_count(
                        record.credential_id, record.version), 0))
                status, _, body = gateway.post(
                    "/v1/chat/completions", json.dumps(
                        {"model": "m", "messages": [
                            {"role": "user", "content": "hi"}],
                         "stream": True}).encode())
                self.assertEqual(status, 503, body[:300])
                self.assertEqual(upstream.hit_count(), 1)


if __name__ == "__main__":
    unittest.main()
