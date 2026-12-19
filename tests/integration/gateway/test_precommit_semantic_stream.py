"""P1/P2: incremental semantic stream evidence, blind-spot removal, FP cuts.

Proves through unit checks and the real gateway that:

- A warmup phrase split across SSE events (semantic boundaries, not just
  socket-read boundaries) is detected before downstream commitment.
- Detection state stays bounded no matter how much padding surrounds the
  phrase (999 / 1,000 / 1,001 / 4,096 / 65,536 chars, before and after).
- Strict mode never converts a time/byte/event ceiling into a verified
  successful completion.
- Legitimate quotations (quoted, code-fenced, long diverse answers) are
  not suppressed, while padded placeholders still are.

Nothing here requires paid inference or production keys.
"""

from __future__ import annotations

import json
import os
import sys
import time
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from verify._harness import pinned_env, running_upstream
from tests.integration.gateway.test_gateway_integration_phase25 import (
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)

from fi_gateway import GatewayHandler  # noqa: F401  (handler wiring check)
from gateway.credentials.manager import CredentialManager
from gateway.streaming import (
    GuardOutcome,
    IncrementalPhraseMatcher,
    IncrementalStreamEvidence,
    StubEvidence,
    stub_evidence_for,
)


UPSTREAM_SECRET = "upstream-secret-semantic-001"
ENV = "freeinference"

PHRASE = "The model is starting up"


def _chat_data(payload) -> bytes:
    return b"data: " + json.dumps(payload).encode() + b"\n\n"


def delta(text: str) -> bytes:
    return _chat_data({"choices": [{"delta": {"content": text}}]})


def done_frame() -> bytes:
    return b"data: [DONE]\n\n"


def heartbeat_frame() -> bytes:
    return b": keepalive\n\n"


def message_start_frame() -> bytes:
    return b'event: message_start\ndata: {"type":"message_start"}\n\n'


def usage_frame() -> bytes:
    return _chat_data({"usage": {"input_tokens": 5, "output_tokens": 0}})


def tool_call_frame() -> bytes:
    return _chat_data({"choices": [{"delta": {"tool_calls": [
        {"function": {"name": "lookup",
                      "arguments": "{}"}}]}}]})


def terminal_with_text(text: str) -> bytes:
    return _chat_data({"choices": [{"delta": {"content": text},
                                    "finish_reason": "stop"}]})


class PhraseMatcherTests(unittest.TestCase):
    def test_full_phrase_matches_and_state_stays_bounded(self):
        matcher = IncrementalPhraseMatcher()
        self.assertEqual(matcher.feed("The model is starting up"), PHRASE.lower())
        self.assertTrue(matcher.matched_any)
        self.assertLessEqual(matcher.state_bytes, 128)

    def test_split_across_every_character_boundary(self):
        # Every k in 1..len-1: no early match, and the second feed
        # completes the phrase (match). No boundary defeats detection.
        # Partial hold applies only to word-boundary runs of at least
        # MIN_PARTIAL_CHARS: 1-3 char fragments ("t", "th", "the") are
        # ubiquitous in ordinary prose and must not wedge the
        # best-effort gate (installed smoke 7 proved the wedge: a held
        # "hello" prefix never released). Fragments below the floor
        # must explicitly NOT hold; fragments at/above it must.
        from gateway.streaming import IncrementalPhraseMatcher as _M
        floor = _M.MIN_PARTIAL_CHARS
        for k in range(1, len(PHRASE)):
            matcher = IncrementalPhraseMatcher()
            first, second = PHRASE[:k], PHRASE[k:]
            self.assertEqual(matcher.feed(first), "",
                             "unexpected early match at boundary %d" % k)
            if k < floor:
                self.assertFalse(
                    matcher.has_partial_suffix(),
                    "short fragment must not hold at boundary %d" % k)
            else:
                self.assertTrue(
                    matcher.has_partial_suffix(),
                    "partial phrase not recognized at boundary %d" % k)
            self.assertEqual(matcher.feed(second), PHRASE.lower(),
                             "phrase missed at boundary %d" % k)

    def test_genuine_text_has_no_match_and_no_partial(self):
        matcher = IncrementalPhraseMatcher()
        self.assertEqual(matcher.feed("one two three four "), "")
        self.assertFalse(matcher.has_partial_suffix())
        self.assertFalse(matcher.matched_any)

    def test_partial_clears_once_disproven(self):
        matcher = IncrementalPhraseMatcher()
        matcher.feed("the model is")
        self.assertTrue(matcher.has_partial_suffix())
        matcher.feed(" a transformer, not warming anything")
        self.assertFalse(matcher.has_partial_suffix())
        self.assertFalse(matcher.matched_any)

    def test_reset_clears_match_and_suffix(self):
        matcher = IncrementalPhraseMatcher()
        matcher.feed(PHRASE)
        self.assertTrue(matcher.matched_any)
        matcher.reset()
        self.assertFalse(matcher.matched_any)
        self.assertFalse(matcher.has_partial_suffix())
        self.assertEqual(matcher.feed("unrelated"), "")

    def test_padding_before_and_after_never_defeats_match(self):
        for size in (999, 1000, 1001, 4096, 65536):
            for pad in ("x", "lorem ipsum "):
                filler = (pad * ((size // len(pad)) + 1))[:size]
                for held in (filler + PHRASE, PHRASE + filler):
                    matcher = IncrementalPhraseMatcher()
                    # Feed in small drips to simulate SSE chunking.
                    for i in range(0, len(held), 997):
                        matcher.feed(held[i:i + 997])
                    self.assertTrue(
                        matcher.matched_any,
                        "phrase missed with %d filler chars" % size)
                    self.assertLessEqual(matcher.state_bytes, 128)

    def test_case_insensitive(self):
        matcher = IncrementalPhraseMatcher()
        self.assertEqual(matcher.feed("THE MODEL IS STARTING UP"),
                         PHRASE.lower())


class StubEvidenceLevelTests(unittest.TestCase):
    def test_bare_placeholder_is_confirmed(self):
        self.assertIs(stub_evidence_for(PHRASE), StubEvidence.CONFIRMED)
        self.assertIs(
            stub_evidence_for("  " + PHRASE + "  "), StubEvidence.CONFIRMED)

    def test_no_phrase_is_none(self):
        self.assertIs(
            stub_evidence_for("a perfectly ordinary answer"),
            StubEvidence.NONE)

    def test_quoted_mention_is_suspected(self):
        text = ("You asked what '%s, please wait' means. It is a status "
                "line some providers emit while capacity spins up, and "
                "your client should simply retry the request." % PHRASE)
        self.assertIs(stub_evidence_for(text), StubEvidence.SUSPECTED)

    def test_code_example_is_suspected(self):
        text = ("Here is how to detect it:\n```python\nif %r in body:\n"
                "    retry()\n```\nThat check keeps placeholders out of "
                "your logs." % (PHRASE.lower(),))
        self.assertIs(stub_evidence_for(text), StubEvidence.SUSPECTED)

    def test_long_diverse_answer_is_suspected(self):
        words = ("answer discussion explanation context reasoning analysis "
                 "detail example result overview summary insight finding "
                 "report study paper review survey guide manual reference "
                 "notebook chapter section paragraph sentence token stream "
                 "server client request retry budget quota limit window "
                 "policy generation attempt evidence verdict terminal frame "
                 "delta heartbeat marker signal channel socket buffer relay "
                 "commit hold stall grace timeout error failure fault probe "
                 "check test suite gate release deploy config route model "
                 "provider credential ledger spend cost price rate token "
                 "again further moreover however therefore thus hence while "
                 "although despite beyond across under over between through "
                 "alpha beta gamma delta epsilon zeta eta theta iota kappa "
                 "lambda mu nu xi omicron pi rho sigma tau upsilon phi chi "
                 "psi omega north south east west spring summer autumn "
                 "winter river mountain valley forest desert ocean island "
                 "harbor bridge tower castle garden market square street "
                 "house field stone iron copper silver gold brass glass "
                 "paper ink pen brush drum piano violin flute horn bell "
                 "clock wheel chain rope sail anchor helm mast deck keel "
                 "storm calm breeze gale frost dew mist rain snow hail "
                 "cloud star moon sun comet orbit planet comet meteor "
                 "orchard meadow pasture grove brook pond lake falls rapid "
                 "trail path road lane bridge ford gate wall arch dome "
                 "spire vault nave choir altar relic icon mural fresco "
                 "statue bust relief column plinth frieze cornice pediment ")
        text = ("A long answer that mentions %s once, then continues: %s"
                % (PHRASE, words))
        self.assertGreater(len(set(words.split())), 64)
        self.assertIs(stub_evidence_for(text), StubEvidence.SUSPECTED)

    def test_padded_filler_stays_confirmed(self):
        for size in (999, 1000, 1001, 4096, 65536):
            filler = ("filler " * ((size // 7) + 1))[:size]
            for text in (filler + " " + PHRASE, PHRASE + " " + filler):
                self.assertIs(
                    stub_evidence_for(text), StubEvidence.CONFIRMED,
                    "padded placeholder exonerated at size %d" % size)

    def test_tool_calls_make_it_suspected(self):
        self.assertIs(
            stub_evidence_for(PHRASE, tool_calls=1), StubEvidence.SUSPECTED)

    def test_provider_startup_signal_confirms(self):
        text = "some diverse " * 200 + PHRASE
        self.assertIs(
            stub_evidence_for(text, provider_startup_signal=True),
            StubEvidence.CONFIRMED)

    def test_short_unquoted_mention_stays_confirmed_documented(self):
        # Fail-closed residual, documented: a short unquoted mention is
        # indistinguishable from a bare placeholder, so it stays
        # CONFIRMED rather than risk a false success.
        self.assertIs(
            stub_evidence_for(PHRASE + " means cold boot"),
            StubEvidence.CONFIRMED)


class StreamEvidenceTests(unittest.TestCase):
    def _event(self, kind, text="", **fields):
        base = dict(kind=kind, text=text, tool_name="",
                    tool_arguments="", terminal_kind="",
                    incomplete=False, detail="", error=None)
        base.update(fields)
        return SimpleNamespace(**base)

    def test_text_deltas_accumulate_in_order_across_families(self):
        evidence = IncrementalStreamEvidence()
        evidence.feed_event(self._event("text_delta", text="The model is "))
        self.assertIs(evidence.classify(), GuardOutcome.INCOMPLETE)
        evidence.feed_event(self._event("text_delta", text="starting up"))
        self.assertTrue(evidence.stub_evidence() is StubEvidence.CONFIRMED)
        self.assertIs(evidence.finish(), GuardOutcome.STUB)

    def test_tool_call_is_tracked_separately_and_releases(self):
        evidence = IncrementalStreamEvidence()
        evidence.feed_event(self._event(
            "tool_call_delta", tool_name="lookup", tool_arguments="{}"))
        self.assertEqual(evidence.tool_calls, 1)
        self.assertIs(evidence.classify(), GuardOutcome.LEGITIMATE)
        self.assertIs(evidence.stub_evidence(), StubEvidence.NONE)

    def test_tool_like_text_does_not_count_as_tool_progress(self):
        evidence = IncrementalStreamEvidence()
        evidence.feed_event(self._event(
            "text_delta",
            text="<minimax><tool_call>write_todos({})</tool_call></minimax>"))
        self.assertEqual(evidence.tool_calls, 0)
        self.assertIs(evidence.classify(), GuardOutcome.INCOMPLETE)

    def test_terminal_and_error_are_tracked_separately(self):
        evidence = IncrementalStreamEvidence()
        evidence.feed_event(self._event("terminal", terminal_kind="done"))
        self.assertTrue(evidence.terminal_seen)
        evidence.reset()
        evidence.feed_event(self._event(
            "error", error=SimpleNamespace(message="boom")))
        self.assertTrue(evidence.error_seen)
        self.assertIs(evidence.classify(), GuardOutcome.CLASSIFICATION_ERROR)

    def test_reset_is_attempt_local_only(self):
        first = IncrementalStreamEvidence()
        first.feed_event(self._event("text_delta", text=PHRASE))
        self.assertTrue(first.stub_evidence() is StubEvidence.CONFIRMED)
        first.reset()
        self.assertIs(first.stub_evidence(), StubEvidence.NONE)
        self.assertIs(first.classify(), GuardOutcome.INCOMPLETE)
        # A second attempt starts clean; the first attempt's fuse-level
        # verdict object is untouched (separate object, separate state).
        second = IncrementalStreamEvidence()
        self.assertIs(second.stub_evidence(), StubEvidence.NONE)

    def test_feed_held_splits_frames_incrementally(self):
        evidence = IncrementalStreamEvidence()
        held = delta("The model is ") + delta("starting up") + done_frame()
        evidence.feed_held(held[:20], endpoint="/v1/chat/completions")
        self.assertEqual(evidence.events_seen, 0)
        evidence.feed_held(held, endpoint="/v1/chat/completions")
        self.assertGreaterEqual(evidence.events_seen, 3)
        self.assertTrue(evidence.terminal_seen)
        self.assertTrue(evidence.stub_evidence() is StubEvidence.CONFIRMED)

    def test_feed_held_never_rereads_framed_bytes(self):
        evidence = IncrementalStreamEvidence()
        first = delta("hello ") + delta("world ")
        evidence.feed_held(first)
        seen = evidence.events_seen
        words = evidence.text_chars_total
        evidence.feed_held(first + delta("again ") + done_frame())
        self.assertEqual(evidence.events_seen, seen + 2)
        self.assertGreater(evidence.text_chars_total, words)

    def test_heartbeats_and_metadata_never_release(self):
        evidence = IncrementalStreamEvidence()
        evidence.feed_held(heartbeat_frame() + message_start_frame()
                           + usage_frame())
        self.assertGreaterEqual(evidence.heartbeats, 1)

    def test_reasoning_frames_are_counted_without_qualifying_progress(self):
        evidence = IncrementalStreamEvidence()
        evidence.feed_chunk(
            b'data: {"choices":[{"delta":{"reasoning_content":'
            b'"private reasoning"}}]}\n\n')
        self.assertEqual(evidence.reasoning_deltas, 1)
        self.assertFalse(evidence.progress_seen)
        self.assertEqual(evidence.text_chars_total, 0)
        self.assertIs(evidence.classify(), GuardOutcome.INCOMPLETE)

    def test_multibyte_and_escaped_splits_reassemble(self):
        phrase = "Thé modèle — démarré 🚀 «starting»"
        raw = delta(phrase) + done_frame()
        for offset in range(1, len(raw)):
            evidence = IncrementalStreamEvidence()
            evidence.feed_held(raw[:offset])
            evidence.feed_held(raw)
            self.assertGreaterEqual(
                evidence.events_seen, 2,
                "lost frame at byte split %d" % offset)
        # Escaped unicode split across reads reassembles to one frame.
        escaped = ('data: {"choices":[{"delta":{"content":"caf\\u00e9 '
                   'mod\\u00e8le"}}]}\n\n').encode()
        for offset in range(1, len(escaped)):
            evidence = IncrementalStreamEvidence()
            evidence.feed_held(escaped[:offset])
            evidence.feed_held(escaped)
            self.assertIn("café", evidence.diagnostic_sample(),
                          "escape split at %d" % offset)

    def test_event_ceiling_holds_instead_of_releasing(self):
        evidence = IncrementalStreamEvidence(max_events=3)
        evidence.feed_held(delta("a ") * 10 + done_frame())
        self.assertTrue(evidence.saturated)
        # Saturated without a safe verdict: hold (INCOMPLETE), never a
        # fabricated LEGITIMATE from the ceiling itself.
        self.assertIs(evidence.classify(), GuardOutcome.INCOMPLETE)

    def test_oversize_frame_is_a_typed_error(self):
        evidence = IncrementalStreamEvidence(max_pending_bytes=16)
        evidence.feed_held(b"data: " + b"x" * 64)
        self.assertTrue(evidence.frame_error)
        self.assertIs(evidence.classify(), GuardOutcome.CLASSIFICATION_ERROR)
        self.assertIs(evidence.finish(), GuardOutcome.CLASSIFICATION_ERROR)

    def test_memory_stays_bounded_under_padding(self):
        import sys as _sys
        evidence = IncrementalStreamEvidence()
        filler = "filler " * 20000 + PHRASE + " filler" * 20000
        evidence.feed_held(delta(filler) + done_frame())
        self.assertTrue(evidence.stub_evidence() is StubEvidence.CONFIRMED)
        self.assertLess(evidence.diagnostic_bytes(), 8192)
        self.assertLess(evidence.detection_state_bytes(), 256)


class SemanticGatewayTests(unittest.TestCase):
    """End-to-end semantic-boundary proof through the real gateway."""

    def _start(self, upstream, **config_overrides):
        adapter = config_overrides.pop("adapter", None)
        config = _base_config(upstream.url, **_AUTH, **config_overrides)
        controllers = _controllers_for(config, {ENV: upstream.url})
        self.manager = CredentialManager()
        self.record = self.manager.register(
            ENV, ENV, UPSTREAM_SECRET, actor="op")
        gateway = GatewayFixture(
            config, controllers=controllers, manager=self.manager,
            adapter=adapter).start()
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

    def _serve(self, hit, handler, frames, delays=None):
        delays = delays or {}
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.send_header("Transfer-Encoding", "chunked")
        handler.end_headers()
        for idx, frame in enumerate(frames):
            if idx in delays:
                time.sleep(delays[idx])
            handler.wfile.write(
                ("%X\r\n" % len(frame)).encode() + frame + b"\r\n")
            handler.wfile.flush()
        handler.wfile.write(b"0\r\n\r\n")
        handler.wfile.flush()
        return None

    def _post(self, gateway):
        return gateway.post("/v1/chat/completions", self._stream_body())

    # -- §1.1: phrase split across two SSE events is still suppressed ----

    def test_split_phrase_across_two_events_suppressed(self):
        frames = [delta(PHRASE[:12]), delta(PHRASE[12:]), done_frame()]

        def responder(hit, handler):
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream, stub_retry_budget=1)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 503, body[:300])
            self.assertNotIn(b"starting up", body)

    # -- §1.3: multibyte / escaped splits across reads --------------------

    def test_multibyte_split_across_reads_suppressed(self):
        # Registered stub phrase verbatim, wrapped in multibyte text
        # (json.dumps emits \uXXXX escapes, so the split also severs
        # an escape sequence mid-read).
        phrase = "Café update: the model is starting up 🚀 done"
        raw = delta(phrase) + done_frame()
        bodies = [raw[:len(raw) // 2], raw[len(raw) // 2:]]

        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for chunk in bodies:
                handler.wfile.write(chunk)
                handler.wfile.flush()
                time.sleep(0.1)
            return None

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream, stub_retry_budget=1)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 503, body[:300])

    # -- §1.4: heartbeats before the warmup do not release -----------------

    def test_heartbeats_before_warmup_still_suppressed(self):
        frames = [heartbeat_frame(), heartbeat_frame(),
                  delta("The model is warming up, please wait"),
                  done_frame()]

        def responder(hit, handler):
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream, stub_retry_budget=1)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 503, body[:300])

    # -- §1.5: repeated deltas carrying one phrase --------------------------

    def test_repeated_deltas_one_phrase_suppressed(self):
        phrase = "The model is warming up, please wait"
        frames = [delta(phrase[i:i + 7]) for i in range(0, len(phrase), 7)]
        frames.append(done_frame())

        def responder(hit, handler):
            return self._serve(hit, handler, frames, delays={0: 0.1})

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream, stub_retry_budget=1)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 503, body[:300])
            self.assertNotIn(b"warming up", body)

    def test_interactive_no_answer_deadline_cancels_without_replay(self):
        hits = []
        execution_settings = {}

        def responder(hit, handler):
            hits.append(json.loads(hit["body"]))
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            frame = (
                b'data: {"choices":[{"delta":{"reasoning_content":'
                b'"private reasoning that must not be sent"}}]}\n\n')
            try:
                for _ in range(40):
                    handler.wfile.write(frame)
                    handler.wfile.flush()
                    time.sleep(0.01)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return None

        with running_upstream(responder) as upstream:
            from gateway.providers.freeinference import FreeInferenceAdapter
            gateway = self._start(
                upstream, stream_response_profile="interactive",
                interactive_max_uncommitted_seconds=0.05,
                max_retries_small=3,
                adapter=FreeInferenceAdapter())
            # Simulate a config publication after request preparation has
            # pinned its generation. A stale handler binding must not change
            # the deadline for this in-flight request.
            from gateway.runtime import http_execution_preparation
            from gateway.runtime import http_attempt_session
            original_prepare = (
                http_execution_preparation.prepare_http_execution)
            original_execute_attempt = http_attempt_session.execute_attempt

            def prepare_then_stale_handler(*args, **kwargs):
                prepared = original_prepare(*args, **kwargs)
                request_handler = kwargs["handler"]
                request_handler.config = replace(
                    request_handler.config,
                    stream_response_profile="long_running",
                    interactive_max_uncommitted_seconds=5.0,
                    max_body_size=1,
                    first_byte_timeout=0.001,
                    read_idle_timeout=0.002,
                    sse_read_size=1,
                )
                return prepared

            def capture_execute_attempt(**kwargs):
                execution_settings.update({
                    name: kwargs[name] for name in (
                        "max_body_bytes", "first_byte_timeout",
                        "read_idle_timeout", "stream_read_size")
                })
                return original_execute_attempt(**kwargs)

            with pinned_env({"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
                with mock.patch.object(
                        http_execution_preparation,
                        "prepare_http_execution",
                        side_effect=prepare_then_stale_handler), \
                        mock.patch.object(
                            http_attempt_session, "execute_attempt",
                            side_effect=capture_execute_attempt):
                    status, _, body = self._post(gateway)
        self.assertEqual(status, 504, body[:300])
        self.assertEqual(len(hits), 1, "an executed stream must not replay")
        self.assertEqual(hits[0].get("max_tokens"), 1024)
        self.assertNotIn(b"private reasoning", body)
        self.assertEqual(execution_settings["max_body_bytes"],
                         gateway.config.max_body_size)
        self.assertEqual(execution_settings["first_byte_timeout"],
                         gateway.config.first_byte_timeout)
        self.assertEqual(execution_settings["read_idle_timeout"],
                         gateway.config.read_idle_timeout)
        self.assertEqual(execution_settings["stream_read_size"],
                         gateway.config.sse_read_size)

    # -- §1.6: valid output after metadata-only events flows ----------------

    def test_valid_output_after_metadata_only_events_flows(self):
        frames = [message_start_frame(), usage_frame(),
                  delta("hello genuine work"), terminal_with_text("")]

        def responder(hit, handler):
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 200, body[:300])
            self.assertIn(b"hello genuine work", body)

    # -- §1.frame_count: two metadata frames alone never release ------------

    @mock.patch("gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05)
    def test_two_metadata_frames_alone_never_release(self):
        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(message_start_frame())
            handler.wfile.flush()
            handler.wfile.write(usage_frame())
            handler.wfile.flush()
            time.sleep(4.0)
            return None

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = self._post(gateway)
            self.assertIn(status, (502, 503, 504), body[:300])
            self.assertNotEqual(status, 200)

    # -- §1.7: tool calls without textual output are genuine progress --------

    def test_tool_calls_without_text_are_genuine_progress(self):
        frames = [message_start_frame(), tool_call_frame(),
                  _chat_data({"choices": [{"delta": {},
                                           "finish_reason": "tool_calls"}]})]

        def responder(hit, handler):
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 200, body[:300])
            self.assertIn(b"tool_calls", body)

    # -- §1.8: completed warmup is not replayed for a non-idempotent POST --

    def test_completed_warmup_is_not_replayed(self):
        hits = []

        def responder(hit, handler):
            hits.append(hit)
            if len(hits) == 1:
                frames = [delta("The model is warming up, please wait"),
                          done_frame()]
            else:
                frames = [delta("genuine answer after retry"),
                          done_frame()]
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream, stub_retry_budget=2, max_retries_small=3)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 503, body[:300])
            self.assertIn(b"GATEWAY_PROVIDER_STUB", body)
            self.assertNotIn(b"warming up", body)
            self.assertEqual(upstream.hit_count(), 1)

    # -- §3: short quoted mention is no longer suppressed ---------------------

    def test_short_quoted_mention_flows(self):
        text = ("As the docs note, '%s, please wait' is just a status "
                "line; retry shortly." % PHRASE)
        frames = [delta(text), done_frame()]

        def responder(hit, handler):
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 200, body[:300])
            self.assertIn(b"status", body)

    def test_code_example_mention_flows(self):
        text = ("Detect it like this:\n```python\nif '%s' in body:\n"
                "    retry()\n```" % PHRASE.lower())
        frames = [delta(text), done_frame()]

        def responder(hit, handler):
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 200, body[:300])

    # -- §2/§3: padded placeholders never become verified success -------------

    def test_padded_placeholder_after_phrase_suppressed(self):
        filler = "filler " * 800
        frames = [delta("The model is warming up, please wait " + filler),
                  done_frame()]

        def responder(hit, handler):
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream, stub_retry_budget=1)
            status, _, body = self._post(gateway)
            self.assertEqual(status, 503, body[:300])

    def test_huge_padding_before_phrase_never_200(self):
        filler = "x" * 65536
        frames = [delta(filler), delta("The model is warming up, please wait"),
                  done_frame()]

        def responder(hit, handler):
            return self._serve(hit, handler, frames)

        with running_upstream(responder) as upstream:
            gateway = self._start(upstream)
            status, _, body = self._post(gateway)
            # Either the byte ceiling (504) or the terminal stub verdict
            # (503) owns this outcome; a verified 200 must not happen.
            self.assertIn(status, (502, 503, 504), body[:300])
            self.assertNotEqual(status, 200)


if __name__ == "__main__":
    unittest.main()
