"""P0-01 / P1-01: precommit fail-closed real-socket proof.

Proves through the real gateway that no unclassified terminal outcome is
recorded as completed work, and that split warmup placeholders are judged
on bounded accumulated semantic state:

- Fast and fragmented warmup stubs are withheld (503, never 200).
- A stub delayed past the 1s stall grace is still suppressed.
- A stalled unclassified prefix terminates pre-commit (no 200).
- Precommit window exhaustion fails closed (no 200).
- Best-effort opt-in alone restores slow-start forwarding (documented,
  no stub-suppression guarantee in that mode).
- A flowing multi-event stream still completes 200.
- A long legitimate answer merely quoting a startup message is not
  suppressed.

Slow paths use real sockets with short, deterministic delays. Nothing
here requires paid inference or production keys.
"""

from __future__ import annotations

import http.client
import json
import os
import threading
import time
import unittest
from unittest import mock

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from verify._harness import running_upstream
from test_gateway_integration_phase25 import (
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)

from fi_gateway import GatewayHandler  # noqa: F401  (handler wiring check)
from gateway.credentials.manager import CredentialManager


UPSTREAM_SECRET = "upstream-secret-precommit-001"
ENV = "freeinference"

STUB_TEXT = "The model is warming up, please wait"


def _chat_data(payload) -> bytes:
    return b"data: " + json.dumps(payload).encode() + b"\n\n"


def _fi_completed(text: str) -> bytes:
    # FI-native terminal shape the gate classifies: a response.completed
    # event whose output text carries the warmup phrase.
    return (b'event: response.completed\ndata: ' + json.dumps({
        "type": "response.completed",
        "response": {"status": "completed", "output": [
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": text}]}],
            "usage": {"input_tokens": 200000,
                      "output_tokens": 20}}}).encode() + b"\n\n")


def stub_terminal(text: str = STUB_TEXT) -> bytes:
    return _fi_completed(text)


def delta(text: str) -> bytes:
    return _chat_data({"choices": [{"delta": {"content": text}}]})


def terminal_only() -> bytes:
    return _chat_data({"choices": [
        {"delta": {}, "finish_reason": "stop"}]})


def done_frame() -> bytes:
    # OpenAI-family terminal marker: recognized for the chat endpoint,
    # carrying no text of its own.
    return b"data: [DONE]\n\n"


def split_warmup_frames():
    # Warmup text split across two independent SSE text-delta events
    # plus a text-free terminal event (P1-01).
    return (delta("The model is warming")
            + delta(" up, please wait")
            + done_frame())


START_FRAME = b'event: message_start\ndata: {"type":"message_start"}\n\n'


class PrecommitFailClosedTests(unittest.TestCase):
    def _start(self, upstream, **config_overrides):
        # Single-strike stub budget: the first withheld warmup ends the
        # logical request as 503 (legacy parity), instead of spending
        # the default multi-strike budget on retries.
        config_overrides.setdefault("stub_retry_budget", 1)
        # This suite exercises multi-second streaming/precommit behavior;
        # keep its logical deadline above those scenarios. Short total-budget
        # expiry is covered separately with an explicit one-second deadline.
        config_overrides.setdefault("retry_total_seconds", 120)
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

    # -- fast stubs: withheld, never 200 -----------------------------------

    def _serve_script(self, bodies, delays=None):
        delays = delays or {}
        hits = []

        def responder(hit, handler):
            hits.append(time.monotonic())
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for idx, chunk in enumerate(bodies):
                wait = delays.get(idx, 0)
                if wait:
                    time.sleep(wait)
                handler.wfile.write(chunk)
                handler.wfile.flush()
            return None

        return responder, hits

    def test_stub_one_frame_withheld_never_200(self):
        responder, _hits = self._serve_script([stub_terminal()])
        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 503, body[:300])
            self.assertNotIn(STUB_TEXT.encode(), body)

    def test_stub_fragmented_across_reads_withheld(self):
        full = stub_terminal()
        responder, _hits = self._serve_script(
            [full[:len(full) // 2], full[len(full) // 2:]],
            delays={1: 0.2})
        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 503, body[:300])
            self.assertNotIn(STUB_TEXT.encode(), body)

    # -- delayed stubs: the stall grace is not success evidence -----------

    def test_stub_delayed_past_grace_still_suppressed(self):
        responder, _hits = self._serve_script(
            [stub_terminal()], delays={0: 1.5})
        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            # Nothing was withheld before the delay (first-byte domain:
            # no 504), and the late stub is still classified + withheld.
            self.assertEqual(status, 503, body[:300])
            self.assertNotIn(STUB_TEXT.encode(), body)

    def test_stub_delayed_several_seconds_still_suppressed(self):
        responder, _hits = self._serve_script(
            [stub_terminal()], delays={0: 3.0})
        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 503, body[:300])
            self.assertNotIn(STUB_TEXT.encode(), body)

    # -- slow legitimate start: fail-closed default, best-effort opt-in ---

    def _slow_genuine(self, hit, handler):
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.end_headers()
        time.sleep(1.5)
        handler.wfile.write(delta("hel"))
        handler.wfile.flush()
        handler.wfile.write(delta("lo "))
        handler.wfile.flush()
        handler.wfile.write(terminal_only())
        handler.wfile.flush()
        return None

    def test_slow_first_token_patient_200(self):
        # Nothing is withheld while the upstream is merely quiet, so
        # the stall deadline does not fire: a slow first token is the
        # transport's first-byte domain (patient), and the genuine
        # completion relays 200 once it flows.
        with running_upstream(self._slow_genuine) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 200, body[:300])
            self.assertIn(b"hel", body)

    def test_slow_first_token_best_effort_200(self):
        with mock.patch.dict(
                os.environ, {"FI_GW_PRECOMMIT_BEST_EFFORT": "1"}):
            with running_upstream(self._slow_genuine) as upstream:
                gateway = self._start(upstream)
                status, _, body = gateway.post(
                    "/v1/chat/completions", self._stream_body())
                self.assertEqual(status, 200, body[:300])
                self.assertIn(b"hel", body)

    # -- flowing streams are unaffected ------------------------------------

    def test_long_running_sse_progress_releases_200(self):
        def flow(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for piece in ("one ", "two ", "three ", "four "):
                time.sleep(0.3)
                handler.wfile.write(delta(piece))
                handler.wfile.flush()
            handler.wfile.write(terminal_only())
            handler.wfile.flush()
            return None

        with running_upstream(flow) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 200, body[:300])
            self.assertIn(b"three", body)

    # -- unclassified stall + window exhaustion fail closed ----------------

    @mock.patch("gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05)
    def test_unclassified_stall_terminates_precommit(self):
        def stall(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(START_FRAME)
            handler.wfile.flush()
            time.sleep(4.0)
            return None

        with running_upstream(stall) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertIn(status, (502, 503, 504), body[:300])
            self.assertNotEqual(status, 200)

    def test_local_gate_timeout_neither_replays_nor_opens_provider_circuit(self):
        hits = []
        def stalled_prefix(hit, handler):
            hits.append(hit)
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(START_FRAME)
            handler.wfile.flush()
            time.sleep(0.5)

        with mock.patch("gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05):
            with running_upstream(stalled_prefix) as upstream:
                gateway = self._start(upstream, max_retries_small=4,
                                      circuit_breaker_threshold=1)
                status, _, body = gateway.post(
                    "/v1/chat/completions", self._stream_body())
                self.assertEqual(status, 504, body[:300])
                self.assertEqual(json.loads(body)["error_code"],
                                 "GATEWAY_PRECOMMIT_FAILED")
                self.assertEqual(len(hits), 1, "unclassified execution must not replay")
                controller = gateway.controllers[ENV]
                state = controller.get_status()
                self.assertEqual(state["total_transport_errors"], 0)
                self.assertTrue(all(c["state"] == "CLOSED"
                                    for c in state["circuits"]))
                # Ticket release also lands in settle after the 504 is
                # delivered; poll instead of asserting a first read, which
                # flakes under parallel load. A stuck ticket still fails
                # the final assert (real leak); slowness alone passes.
                deadline = time.monotonic() + 8.0
                while time.monotonic() < deadline:
                    if controller._active_count == 0:
                        break
                    time.sleep(0.05)
                self.assertEqual(controller._active_count, 0)
                # The failure receipt is written in settle after the 504
                # is delivered; poll instead of asserting a first read,
                # which races the write when threads run truly parallel.
                deadline = time.monotonic() + 5.0
                completed = []
                while time.monotonic() < deadline:
                    completed = [
                        e for e in gateway.log_entries()
                        if e.get("gateway_error_code")
                        == "GATEWAY_PRECOMMIT_FAILED"]
                    if completed:
                        break
                    time.sleep(0.05)
                self.assertTrue(completed)
                self.assertEqual(completed[-1]["upstream_status"], 200)
                self.assertEqual(completed[-1]["downstream_status"], 504)
                self.assertEqual(completed[-1]["upstream_outcome"], "unknown")
                self.assertEqual(completed[-1]["physical_attempt_count"], 1)
                self.assertFalse(completed[-1]["stream_diagnostics"]
                                 ["response_start_validated"])

    @mock.patch("gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05)
    def test_valid_responses_start_releases_before_long_silent_generation(self):
        created = (b"data: " + json.dumps({
            "type": "response.created",
            "response": {"id": "resp_slow", "status": "in_progress"},
        }).encode() + b"\n\n")

        def slow_but_started(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(created)
            handler.wfile.flush()
            # Longer than the local precommit grace. A validated Responses
            # start must have committed the stream before this quiet period.
            time.sleep(0.2)
            handler.wfile.write(delta("A useful answer arrives."))
            handler.wfile.write(done_frame())
            handler.wfile.flush()

        with running_upstream(slow_but_started) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 200, body[:300])
            self.assertIn(b"response.created", body)
            self.assertIn(b"A useful answer arrives.", body)
            deadline = time.monotonic() + 5.0
            completed = []
            while time.monotonic() < deadline:
                completed = [e for e in gateway.log_entries()
                             if e.get("stream_diagnostics", {}).get(
                                 "response_start_validated") is True]
                if completed:
                    break
                time.sleep(0.05)
            self.assertTrue(completed, "validated Responses start not logged")

    @mock.patch("gateway.runtime.http.PRECOMMIT_WINDOW_BYTES", 64 * 1024)
    def test_window_exhaustion_fail_closed(self):
        def flood(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            # One 70 KiB line with NO frame terminator: no complete
            # frame, no progress, no terminal -- the byte ceiling must
            # apply its explicit overflow policy, never success.
            handler.wfile.write(b"data: " + b"x" * (70 * 1024))
            handler.wfile.flush()
            time.sleep(1.0)
            return None

        with running_upstream(flood) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertIn(status, (502, 503, 504), body[:300])
            self.assertNotEqual(status, 200)

    # -- P1-01: split warmup vs quoted discussion --------------------------

    def test_split_warmup_across_events_suppressed(self):
        # Buffered intake: the whole body is available pre-commit, so
        # the terminal (text-free) is judged on the bounded accumulated
        # text of the independent delta events and withheld (503).
        # NOTE (documented trade-off): on the *streaming* intake the
        # first progress delta releases the stream live before the
        # terminal arrives, so an incrementally-dripped warmup with
        # early progress cannot be suppressed without also breaking
        # legitimate streaming; the fuse/stub-budget and uncertain
        # liability remain as backstops there.
        body = split_warmup_frames()

        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Content-Length", str(len(body)))
            handler.end_headers()
            handler.wfile.write(body)
            handler.wfile.flush()
            return None

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            plain = json.dumps(
                {"model": "m",
                 "messages": [{"role": "user", "content": "hi"}]}).encode()
            status, _, rbody = gateway.post(
                "/v1/chat/completions", plain)
            self.assertEqual(status, 503, rbody[:300])
            # The stub *reason* is reported (typed failure evidence);
            # the warmup *text* itself must never leak to the client.
            self.assertNotIn(b"The model is warming", rbody)
            self.assertNotIn(b"up, please wait", rbody)

    def test_quoted_startup_discussion_not_suppressed(self):
        essay = (
            "You asked what the phrase 'the model is warming up, please "
            "wait' means. It is a status line some providers emit while "
            "capacity spins up. " * 12)
        self.assertGreater(len(essay), 1000)
        chunks = [delta(essay[i:i + 60])
                  for i in range(0, len(essay), 60)]
        body = b"".join(chunks) + terminal_only()

        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(body)
            handler.wfile.flush()
            return None

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, rbody = gateway.post(
                "/v1/chat/completions", self._stream_body())
            # Long legitimate discussion quoting the phrase: progress
            # releases the stream; the short-text stub rule stays out.
            self.assertEqual(status, 200, rbody[:300])

    # -- slow drip of a stub: terminal classification still withholds it ----

    def test_slow_drip_stub_never_200(self):
        full = stub_terminal()

        def drip(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            half = len(full) // 2
            handler.wfile.write(full[:half])
            handler.wfile.flush()
            time.sleep(2.0)
            handler.wfile.write(full[half:])
            handler.wfile.flush()
            return None

        with running_upstream(drip) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            # The stall deadline fired mid-drip with an unclassified
            # prefix: terminated pre-commit (504-class), never 200.
            self.assertIn(status, (502, 503, 504), body[:300])
            self.assertNotEqual(status, 200)

    def test_streaming_phrase_warmup_held_for_terminal(self):
        # Streaming intake (chunked): a warmup placeholder arriving as
        # an early progress delta would otherwise release live at the
        # first delta, committing a 200 before the terminal arrives.
        # The bounded accumulated stub match holds for the terminal
        # instead; the terminal withholds (503).
        # Boundary (documented trade-off, see _on_chunk): a warmup
        # FRAGMENTED across deltas so no single prefix matches yet
        # still releases live on first progress -- finite inspection
        # cannot out-wait adversarial fragmentation while forwarding
        # live. The buffered intake (split_warmup_across_events)
        # suppresses those; the fuse/stub-budget and uncertain
        # liability remain as backstops on the streaming intake.
        frames = [delta("The model is warming up, please wait"),
                  done_frame()]

        def drip(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            for frame in frames:
                handler.wfile.write(
                    ("%X\r\n" % len(frame)).encode() + frame + b"\r\n")
                handler.wfile.flush()
                time.sleep(0.2)
            handler.wfile.write(b"0\r\n\r\n")
            handler.wfile.flush()
            return None

        with running_upstream(drip) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 503, body[:300])
            self.assertNotIn(b"The model is warming", body)
            self.assertEqual(upstream.hit_count(), 1)


class AccumulatedContextRuleTests(unittest.TestCase):
    """Unit proof for the bounded accumulated semantic state (P1-01)."""

    def _config(self):
        from gateway.config import GatewayConfig
        return GatewayConfig(
            upstream="http://127.0.0.1:1",
            upstreams={})

    def test_short_split_warmup_is_stub(self):
        from gateway.streaming import classify_terminal_guard
        held = (delta("The model is warming")
                + delta(" up, please wait")
                + done_frame())
        from gateway.streaming import scan_precommit_window
        terminal, _progress, _frames = scan_precommit_window(
            held, endpoint="/v1/chat/completions")
        self.assertIsNotNone(terminal)
        verdict = classify_terminal_guard(
            terminal, endpoint="/v1/chat/completions",
            config=self._config(), input_tokens=10,
            bridge=None, context_text=(
                "The model is warming up, please wait"))
        self.assertIsNotNone(verdict)
        self.assertTrue(verdict.no_progress)
        self.assertEqual(verdict.stub_reason, "model_warming")

    def test_long_quoted_discussion_is_not_stub(self):
        from gateway.streaming import classify_terminal_guard, \
            guard_outcome_of, GuardOutcome
        essay = ("A long discussion quoting 'the model is warming up, "
                 "please wait' at length. " * 40)
        self.assertGreater(len(essay), 1000)
        verdict = classify_terminal_guard(
            done_frame(), endpoint="/v1/chat/completions",
            config=self._config(), input_tokens=10,
            bridge=None, context_text=essay)
        # P2: SUSPECTED is an explicit verdict, not a silent None --
        # but its outcome stays legitimate (no_progress False), never
        # a suppression.
        self.assertIsNotNone(verdict)
        self.assertFalse(verdict.no_progress)
        self.assertEqual(verdict.stub_reason, "")
        self.assertTrue(verdict.suspect_reason)
        self.assertIs(guard_outcome_of(verdict), GuardOutcome.LEGITIMATE)

    def test_terminal_text_still_wins_over_context(self):
        from gateway.streaming import classify_terminal_guard
        self.assertIsNone(classify_terminal_guard(
            done_frame(), endpoint="/v1/chat/completions",
            config=self._config(), input_tokens=10,
            bridge=None, context_text="genuine short answer"))

    def test_accumulator_is_bounded(self):
        from gateway.streaming import accumulated_output_text
        big = b"".join(delta("word %d " % i) for i in range(500))
        text = accumulated_output_text(big)
        self.assertLessEqual(len(text), 1000)
        self.assertIn("word 0", text)


class PrecommitScanCacheTests(unittest.TestCase):
    """Whole-window scans run per new frame, not per chunk.

    One terminal frame fragmented across many paced transport chunks
    must cost ~2 scans (first window + terminal frame), not one scan
    per chunk, while the verdict stays identical (withheld stub).
    """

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
        manager = getattr(self, "manager", None)
        if manager is not None:
            self.assertEqual(
                manager.inflight_count(
                    self.record.credential_id, self.record.version), 0)

    def test_fragmented_stub_scans_per_frame_not_per_chunk(self):
        import gateway.streaming as streaming
        full = stub_terminal()
        step = max(1, len(full) // 20)
        bodies = [full[i:i + step] for i in range(0, len(full), step)]
        self.assertGreaterEqual(len(bodies), 15)
        # Pace chunks so each flush arrives as its own gateway read;
        # without pacing, read1 coalescing would collapse them and
        # the test could not distinguish per-chunk from per-frame.
        delays = {i: 0.05 for i in range(1, len(bodies))}

        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for idx, chunk in enumerate(bodies):
                if delays.get(idx):
                    time.sleep(delays[idx])
                handler.wfile.write(chunk)
                handler.wfile.flush()
            return None

        real_scan = streaming.scan_precommit_window
        scan_sizes = []

        def counting(held, endpoint=""):
            scan_sizes.append(len(held))
            return real_scan(held, endpoint=endpoint)

        body = json.dumps(
            {"model": "m", "messages": [{"role": "user", "content": "hi"}],
             "stream": True}).encode()
        with mock.patch.object(
                streaming, "scan_precommit_window", counting):
            with running_upstream(responder) as upstream:
                gateway = self._start(upstream)
                status, _, resp_body = gateway.post(
                    "/v1/chat/completions", body)
        # Identical verdict: the stub is still withheld, never 200.
        self.assertEqual(status, 503, resp_body[:300])
        self.assertNotIn(STUB_TEXT.encode(), resp_body)
        # Incremental cost: scans track frames (first window +
        # terminal frame + at most one settle scan), not chunks.
        self.assertLessEqual(len(scan_sizes), 4)
        self.assertGreater(max(scan_sizes), len(full) // 2)


if __name__ == "__main__":
    unittest.main()
