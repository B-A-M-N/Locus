"""Conv-C streaming regressions: adapter terminal matrix, SSE framing, parity.

Covers the gaps found by the conv-C streaming audit:

- per-adapter terminal classification (meta, freeinference,
  openai_compatible, passthrough): a complete stream, a truncated
  stream, an error event, and a heartbeat-only stream each map to the
  correct terminal outcome. A 2xx-shaped body alone is never success.
- SSE framing across reads: CRLF/CR/mixed line endings complete the
  passthrough terminal rule; an unterminated trailing [DONE] keeps its
  historical verdict; raw bodies still complete on clean EOF while
  heartbeat-only keepalive never does.
- incremental-vs-whole-byte legacy verdict parity over the full SSE
  boundary vocabulary (LF, CRLF, CR, mixed), including the EOF flush.

Each framing/parity test below FAILS against the pre-fix code:
passthrough split only on b"\\n\\n" (CRLF [DONE] missed, heartbeat-only
comments completed), and the incremental scan only recognized \\n\\n /
\\r\\n\\r\\n mid-stream with no EOF flush.

Live-path tests drive the real gateway HTTP stack
(GatewayHandler over loopback) against counted deterministic upstream
fixtures: one dispatch, admission/lease release, counted chunks.
Nothing here contacts a live provider.
"""

from __future__ import annotations

import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from verify._harness import running_upstream
from tests.integration.gateway.test_gateway_integration_phase25 import (
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)

from gateway.credentials.manager import CredentialManager
from gateway.providers.base import StreamEventKind
from gateway.providers.freeinference import FreeInferenceAdapter
from gateway.providers.meta import MetaAdapter
from gateway.providers.openai_compatible import (
    OpenAICompatibleAdapter,
    OpenAICompatibleConfig,
)
from gateway.providers.passthrough import PassthroughAdapter
from gateway.providers.response_stream import (
    _IncrementalLegacyVerdict,
    _legacy_stream_verdict,
)

UPSTREAM_SECRET = "upstream-conv-c-stream-001"
ENV = "freeinference"

CHAT_COMPLETE_LF = (
    b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'
    b'data: {"choices":[{"finish_reason":"stop"}]}\n\n'
    b'data: [DONE]\n\n'
)
CHAT_TRUNCATED = b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'
CHAT_ERROR = b'data: {"error":{"message":"boom","type":"server_error"}}\n\n'
HEARTBEATS = b": heartbeat\n\n: heartbeat\n\n"

FI_MSG_STOP = (
    b'data: {"type":"message","content":[{"text":"hi"}]}\n\n'
    b'data: {"type":"message_stop"}\n\n'
)


def _terminal_of(events):
    terminals = [e for e in events if e.kind is StreamEventKind.TERMINAL]
    errors = [e for e in events if e.kind is StreamEventKind.ERROR]
    return terminals, errors


class AdapterTerminalMatrixTests(unittest.TestCase):
    """Every configured adapter classifies the four stream shapes."""

    def test_framed_adapters_classify_complete_truncated_error_heartbeat(self):
        for adapter in (MetaAdapter(), FreeInferenceAdapter(),
                        OpenAICompatibleAdapter()):
            with self.subTest(adapter=adapter.name):
                terminals, errors = _terminal_of(
                    list(adapter.interpret_stream(iter([CHAT_COMPLETE_LF]))))
                self.assertEqual(len(terminals), 1)
                self.assertFalse(terminals[0].incomplete)
                self.assertFalse(errors)

                terminals, _ = _terminal_of(
                    list(adapter.interpret_stream(iter([CHAT_TRUNCATED]))))
                self.assertEqual(len(terminals), 1)
                self.assertTrue(terminals[0].incomplete)

                _, errors = _terminal_of(
                    list(adapter.interpret_stream(iter([CHAT_ERROR]))))
                self.assertTrue(errors, adapter.name)

                terminals, _ = _terminal_of(
                    list(adapter.interpret_stream(iter([HEARTBEATS]))))
                self.assertEqual(len(terminals), 1)
                self.assertTrue(
                    terminals[0].incomplete,
                    "%s: heartbeat-only must never be success" % adapter.name)

    def test_freeinference_message_stop_completes(self):
        terminals, errors = _terminal_of(
            list(FreeInferenceAdapter().interpret_stream(iter([FI_MSG_STOP]))))
        self.assertEqual(len(terminals), 1)
        self.assertFalse(terminals[0].incomplete)
        self.assertFalse(errors)

    def test_meta_never_substitutes_the_requested_model(self):
        from gateway.providers.base import (
            CanonicalRequest, ProviderCredential, ProviderTarget,
        )
        target = ProviderTarget(provider="meta", account="a",
                                base_url="https://api.llama.com/v1")
        credential = ProviderCredential(provider="meta", account="a",
                                        secret="k")
        request = CanonicalRequest(
            endpoint="chat", model="Llama-4-Maverick-17B-128E-Instruct-FP8",
            stream=False,
            payload={"messages": [{"role": "user", "content": "hi"}]})
        built = MetaAdapter().build_request(request, target, credential)
        self.assertEqual(
            json.loads(built.body)["model"],
            "Llama-4-Maverick-17B-128E-Instruct-FP8")

    def test_unpreservable_features_are_refused_never_degraded(self):
        from gateway.providers.base import (
            AdapterCapabilitiesError, CanonicalRequest, ProviderCredential,
            ProviderTarget,
        )
        target = ProviderTarget(provider="meta", account="a",
                                base_url="https://api.llama.com/v1")
        credential = ProviderCredential(provider="meta", account="a",
                                        secret="k")
        reasoning = CanonicalRequest(
            endpoint="chat", model="m", stream=False, payload={"messages": []},
            reasoning={"effort": "high"})
        with self.assertRaises(AdapterCapabilitiesError):
            MetaAdapter().build_request(reasoning, target, credential)
        disabled = OpenAICompatibleAdapter(
            OpenAICompatibleConfig(supports_tools=False))
        tools = CanonicalRequest(
            endpoint="chat", model="m", stream=False,
            payload={"messages": []}, tools=({"type": "function"},))
        with self.assertRaises(AdapterCapabilitiesError):
            disabled.build_request(
                tools,
                ProviderTarget(provider="x", account="y",
                               base_url="http://127.0.0.1:9"),
                ProviderCredential(provider="x", account="y", secret="s"))


class PassthroughFramingTests(unittest.TestCase):
    """Passthrough terminal framing across the SSE line-ending vocabulary."""

    def test_done_across_line_endings(self):
        adapter = PassthroughAdapter()
        variants = {
            "lf": (b'data: {"a":1}\n\n', b"data: [DONE]\n\n"),
            "crlf": (b'data: {"a":1}\r\n\r\n', b"data: [DONE]\r\n\r\n"),
            "cr": (b"data: {\"a\":1}\r\r", b"data: [DONE]\r\r"),
            "mixed": (b'data: {"a":1}\n\r\n', b"data: [DONE]\r\n\n"),
        }
        for label, chunks in variants.items():
            with self.subTest(framing=label):
                terminals, _ = _terminal_of(
                    list(adapter.interpret_stream(iter(chunks))))
                self.assertEqual(len(terminals), 1)
                self.assertFalse(terminals[0].incomplete, label)
                self.assertEqual(terminals[0].terminal_kind, "done")

    def test_done_split_across_reads(self):
        adapter = PassthroughAdapter()
        chunks = [b"data: [DO", b"NE]\r", b"\n\r", b"\n"]
        terminals, _ = _terminal_of(
            list(adapter.interpret_stream(iter(chunks))))
        self.assertEqual(len(terminals), 1)
        self.assertFalse(terminals[0].incomplete)

    def test_unterminated_trailing_done_keeps_historical_verdict(self):
        terminals, _ = _terminal_of(
            list(PassthroughAdapter().interpret_stream(
                iter([b"data: [DONE]"]))))
        self.assertEqual(len(terminals), 1)
        self.assertFalse(terminals[0].incomplete)

    def test_truncated_sse_is_incomplete(self):
        terminals, _ = _terminal_of(
            list(PassthroughAdapter().interpret_stream(
                iter([b'data: {"a":1}\n\n']))))
        self.assertEqual(len(terminals), 1)
        self.assertTrue(terminals[0].incomplete)

    def test_heartbeat_only_is_never_complete(self):
        for chunks in ([b": hb\n\n: hb\n\n"],
                       [b": hb\r\n\r\n"],
                       [b"event: ping\n\n"],
                       # SSE metadata fields carry no payload, so a stream
                       # made only of them is keepalive, not a body.
                       [b"event: start\nid: 1\n\n"],
                       [b"id: 5\nretry: 100\n\n"],
                       [b"event: ping\r\nid: 7\r\n\r\n"]):
            with self.subTest(chunks=chunks):
                terminals, _ = _terminal_of(
                    list(PassthroughAdapter().interpret_stream(
                        iter(chunks))))
                self.assertEqual(len(terminals), 1)
                self.assertTrue(terminals[0].incomplete)

    def test_a_data_field_is_not_classified_as_a_heartbeat(self):
        """A `data:` field carries content, so the stream is not keepalive.

        The SSE path treats a data stream without a terminal marker as
        incomplete (detail empty). The heartbeat classification is
        distinct: it names `heartbeat_only`. A body must not be reported
        as a keepalive.
        """
        for chunks in ([b"data: x\n\n"],
                       [b"id: 1\ndata: x\n\n"],
                       [b"event: e\ndata: {\"a\":1}\n\n"]):
            with self.subTest(chunks=chunks):
                terminals, _ = _terminal_of(
                    list(PassthroughAdapter().interpret_stream(
                        iter(chunks))))
                self.assertEqual(len(terminals), 1)
                self.assertNotEqual(getattr(terminals[0], "detail", ""),
                                    "heartbeat_only")

    def test_raw_body_still_completes_on_clean_eof(self):
        for body in (b'{"a": 1}', b"plain bytes", b"\xff\xfe binary"):
            with self.subTest(body=body):
                terminals, _ = _terminal_of(
                    list(PassthroughAdapter().interpret_stream(
                        iter([body]))))
                self.assertEqual(len(terminals), 1)
                self.assertFalse(terminals[0].incomplete)

    def test_empty_stream_is_incomplete(self):
        terminals, _ = _terminal_of(
            list(PassthroughAdapter().interpret_stream(iter(()))))
        self.assertEqual(len(terminals), 1)
        self.assertTrue(terminals[0].incomplete)


class LegacyVerdictParityTests(unittest.TestCase):
    """Incremental scan agrees with the whole-byte oracle, every chunking."""

    FRAMES = (
        b'data: {"t":1}\n\n',
        b'data: {"finish_reason":"stop"}\n\n',
        b'data: [DONE]\n\n',
        b': heartbeat\n\n',
        b'data: {"error":{"message":"boom"}}\n\n',
        b'data: {"type":"message_stop"}\n\n',
        b'data: {"t":2}\r\n\r\n',
        b'data: {"t":3}\r\r',
        b'data: [DONE]\r\r',
        b'data: {"t":4}\n\r\n',
        b'data: {"t":5}\r\n\n',
        b'data: {"type":"message_stop"}\r\r',
    )

    def test_parity_over_vocabularies_chunkings_and_endpoints(self):
        import random
        rng = random.Random(20261102)
        for endpoint in ("/v1/chat/completions", "/v1/messages", "/v1/other"):
            for _ in range(60):
                stream = b"".join(
                    rng.choice(self.FRAMES)
                    for _ in range(rng.randint(1, 10)))
                width = rng.randint(1, 37)
                chunks = [stream[i:i + width]
                          for i in range(0, len(stream), width)]
                expected = _legacy_stream_verdict(
                    iter(chunks), endpoint, 1 << 20)
                verdict = _IncrementalLegacyVerdict(endpoint, 1 << 20)
                for piece in chunks:
                    verdict.feed(piece)
                verdict.finalize()
                self.assertEqual((verdict.done, verdict.bad), expected,
                                 (endpoint, width, stream[:80]))

    def test_lone_cr_terminal_resolves_at_eof(self):
        stream = (b'data: {"choices":[{"finish_reason":"stop"}]}\r\r'
                  b'data: [DONE]\r\r')
        expected = _legacy_stream_verdict(iter([stream]),
                                          "/v1/chat/completions", 1 << 20)
        self.assertEqual(expected, (True, False))
        verdict = _IncrementalLegacyVerdict("/v1/chat/completions", 1 << 20)
        verdict.feed(stream)
        verdict.finalize()
        self.assertEqual((verdict.done, verdict.bad), expected)

    def test_genuinely_unterminated_tail_stays_unresolved(self):
        stream = b'data: {"t":1}\n\n' + b'data: {"partial":true'
        expected = _legacy_stream_verdict(iter([stream]),
                                          "/v1/chat/completions", 1 << 20)
        verdict = _IncrementalLegacyVerdict("/v1/chat/completions", 1 << 20)
        verdict.feed(stream)
        verdict.finalize()
        self.assertEqual((verdict.done, verdict.bad), expected)
        self.assertFalse(verdict.done)


class LiveGatewayFramingTests(unittest.TestCase):
    """Real gateway HTTP path against counted deterministic fixtures."""

    def _start(self, upstream, **config_overrides):
        config = _base_config(upstream.url, **_AUTH, **config_overrides)
        controllers = _controllers_for(config, {ENV: upstream.url})
        self.manager = CredentialManager()
        self.record = self.manager.register(
            ENV, ENV, UPSTREAM_SECRET, actor="op")
        gateway = GatewayFixture(
            config, controllers=controllers, manager=self.manager,
            adapter=FreeInferenceAdapter(),
            adapter_terminal_detection=False).start()
        self.addCleanup(gateway.stop)
        self.gateway = gateway
        return gateway

    def tearDown(self):
        if not hasattr(self, "manager"):
            return
        self.assertEqual(
            self.manager.inflight_count(
                self.record.credential_id, self.record.version), 0)

    def _chat_body(self):
        return json.dumps({
            "model": "audit-model",
            "messages": [{"role": "user", "content": "Reply OK."}],
            "stream": True,
        }).encode()

    def test_crlf_framed_complete_stream_succeeds_end_to_end(self):
        written = {"count": 0}

        def crlf_complete(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for frame in (b'data: {"choices":[{"delta":{"content":"OK"}}]}'
                          b'\r\n\r\n',
                          b'data: {"choices":[{"finish_reason":"stop"}]}'
                          b'\r\n\r\n',
                          b'data: [DONE]\r\n\r\n'):
                handler.wfile.write(frame)
                handler.wfile.flush()
                written["count"] += 1
            return None

        with mock.patch.dict(os.environ, {"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
            with running_upstream(crlf_complete) as upstream:
                gateway = self._start(upstream)
                status, _headers, body = gateway.post(
                    "/v1/chat/completions", self._chat_body(),
                    {"Accept": "text/event-stream",
                     "X-Request-ID": "conv-c-crlf-complete"})
                self.assertEqual(status, 200, body[:400])
                self.assertIn(b'"content":"OK"', body)
                self.assertIn(b"[DONE]", body)
                self.assertEqual(written["count"], 3)
                self.assertEqual(upstream.hit_count(), 1)
                self.assertEqual(
                    gateway.controllers[ENV].get_status()["active_upstream"],
                    0)

    def test_truncated_stream_is_never_success_with_one_dispatch(self):
        def truncated(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"part"}}]}\n\n')
            handler.wfile.flush()
            handler.close_connection = True
            try:
                handler.connection.shutdown(2)
            except OSError:
                pass
            return None

        with mock.patch.dict(os.environ, {"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
            with running_upstream(truncated) as upstream:
                gateway = self._start(upstream)
                status, _headers, body = gateway.post(
                    "/v1/chat/completions", self._chat_body(),
                    {"Accept": "text/event-stream",
                     "X-Request-ID": "conv-c-truncated"})
                self.assertNotIn(b"[DONE]", body)
                self.assertEqual(upstream.hit_count(), 1)
                self.assertEqual(
                    gateway.controllers[ENV].get_status()["active_upstream"],
                    0)


if __name__ == "__main__":
    unittest.main()
