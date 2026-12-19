"""Wave 3 R5: provider-adapter execution, fail-closed and hygienic.

Proves, against the configured adapters and the shared transport:

- every configured adapter declares a usable auth scheme (the fail-closed
  precondition) and unknown provider names raise instead of falling back;
- capability refusal is explicit (no silent feature degradation) via
  select_adapter_for_request;
- the shared isolated transport never follows redirects (no credential
  forwarding), never uses inherited proxies, and rejects
  credential-bearing / non-HTTP(S) URLs;
- one real adapter's full attempt chain — build_request, classify_error,
  parse_usage (REPORTED provenance), interpret_stream terminal vocabulary
  (complete vs truncated) — preserves features end to end.
"""

from __future__ import annotations

import json
import os
import threading
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.error import HTTPError
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from gateway.providers import (
    AdapterCapabilitiesError,
    UnknownProviderError,
    capabilities_for,
    get,
    provider_names,
    select_adapter_for_request,
)
from gateway.providers.base import (
    AdapterCapabilitiesError as CapabilitiesError,
    AuthScheme,
    CanonicalRequest,
    FramedStreamAdapter,
    ProviderAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    ProviderUsage,
    StreamEvent,
    StreamEventKind,
    TokenCount,
    TranslationMode,
    TransportPolicy,
    UsageProvenance,
    build_isolated_opener,
)
from gateway.providers.execution import execute_attempt, forward_via_adapter
from gateway.transport import OutcomeEvidence

TARGET = ProviderTarget(base_url="https://upstream.example")
CREDENTIAL = ProviderCredential(secret="credential-secret-001")


def chat_request(**overrides):
    payload = overrides.pop("payload", {
        "model": "test-model",
        "messages": [{"role": "user", "content": "hi"}],
    })
    fields = dict(endpoint="chat", model="test-model", payload=payload)
    fields.update(overrides)
    return CanonicalRequest(**fields)


class ConfiguredAdapterContractTests(unittest.TestCase):
    """Configured providers declare their scheme; unknown names fail closed."""

    # Loopback-only local providers never send a credential on the wire;
    # every other configured provider must declare a real scheme so the
    # fail-closed auth path has something to enforce.
    LOOPBACK_ONLY = frozenset({"llama_cpp", "ollama"})

    def test_every_configured_adapter_declares_auth_scheme(self):
        names = provider_names()
        self.assertGreater(len(names), 0)
        for name in names:
            with self.subTest(provider=name):
                caps = capabilities_for(name)
                self.assertIsNotNone(caps.auth_scheme)
                if name not in self.LOOPBACK_ONLY:
                    self.assertNotEqual(
                        caps.auth_scheme, AuthScheme.NONE,
                        f"{name} is a configured provider and must not "
                        f"use the NONE scheme")

    def test_unknown_provider_raises_without_fallback(self):
        with self.assertRaises(UnknownProviderError):
            get("definitely-not-a-provider")
        with self.assertRaises(UnknownProviderError):
            capabilities_for("")
        request = chat_request()
        with self.assertRaises(UnknownProviderError):
            select_adapter_for_request(
                request, TARGET, CREDENTIAL,
                preference=["definitely-not-a-provider"])

    def test_local_only_adapters_may_use_none_scheme(self):
        # llama_cpp and ollama are loopback-only local providers; they are
        # the documented exception to the configured-scheme rule.
        for name in ("llama_cpp", "ollama"):
            with self.subTest(provider=name):
                self.assertEqual(
                    capabilities_for(name).auth_scheme, AuthScheme.NONE)


class NoSilentDegradationTests(unittest.TestCase):
    """Unpreservable features are refused loudly, never dropped."""

    def test_reasoning_refused_where_unsupported(self):
        request = chat_request(reasoning={"effort": "low"})
        with self.assertRaises(AdapterCapabilitiesError):
            select_adapter_for_request(
                request, TARGET, CREDENTIAL,
                preference=["openai_compatible"])

    def test_multimodal_refused_where_unsupported(self):
        request = chat_request(payload={
            "model": "test-model",
            "messages": [{"role": "user", "content": [
                {"type": "image_url",
                 "image_url": {"url": "http://example/i.png"}}]}],
        })
        with self.assertRaises(AdapterCapabilitiesError):
            select_adapter_for_request(
                request, TARGET, CREDENTIAL, preference=["llama_cpp"])

    def test_supported_request_selects_deterministically(self):
        request = chat_request(
            tools=[{"type": "function",
                    "function": {"name": "f", "parameters": {}}}])
        first = select_adapter_for_request(
            request, TARGET, CREDENTIAL,
            preference=["openai", "openai_compatible"])
        second = select_adapter_for_request(
            request, TARGET, CREDENTIAL,
            preference=["openai", "openai_compatible"])
        self.assertEqual(first.name, second.name)
        self.assertEqual(first.name, "openai")

    def test_nothing_can_serve_is_typed(self):
        # Neither candidate preserves reasoning: the typed refusal names
        # a provider instead of degrading silently.
        request = chat_request(reasoning={"effort": "low"})
        with self.assertRaises(CapabilitiesError) as ctx:
            select_adapter_for_request(
                request, TARGET, CREDENTIAL,
                preference=["openai_compatible", "llama_cpp"])
        self.assertIn("reasoning", str(ctx.exception))


class SharedTransportHygieneTests(unittest.TestCase):
    """One shared transport: no redirects, no proxies, no URL credentials."""

    @classmethod
    def setUpClass(cls):
        class Redirector(BaseHTTPRequestHandler):
            hits = 0

            def do_GET(self):  # noqa: N802 - handler protocol
                type(self).hits += 1
                target = (
                    f"http://127.0.0.1:{cls.sink.server_address[1]}/landed")
                self.send_response(302)
                self.send_header("Location", target)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        class Sink(BaseHTTPRequestHandler):
            hits = 0
            last_headers: dict = {}

            def do_GET(self):  # noqa: N802 - handler protocol
                type(self).hits += 1
                type(self).last_headers = dict(self.headers)
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *args):
                pass

        cls.Sink = Sink
        cls.sink = HTTPServer(("127.0.0.1", 0), Sink)
        cls.redirector = HTTPServer(("127.0.0.1", 0), Redirector)
        for server in (cls.sink, cls.redirector):
            thread = threading.Thread(target=server.serve_forever)
            thread.daemon = True
            thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.sink.shutdown()
        cls.redirector.shutdown()

    def setUp(self):
        self.Sink.hits = 0
        self.Sink.last_headers = {}

    def test_redirect_is_not_followed_and_carries_no_credential(self):
        opener = build_isolated_opener()
        port = self.redirector.server_address[1]
        request = urllib.request.Request(
            f"http://127.0.0.1:{port}/start",
            headers={"Authorization": "Bearer credential-secret-001",
                     "Connection": "close"},
        )
        # The shared opener refuses to follow: urllib surfaces the 302
        # instead of chasing it (adapter send() converts that into a typed
        # upstream response). The redirect target is never contacted, so
        # no credential can be forwarded.
        with self.assertRaises(HTTPError) as ctx:
            opener.open(request, timeout=10)
        self.assertEqual(ctx.exception.code, 302)
        self.assertEqual(self.Sink.hits, 0)
        self.assertEqual(self.Sink.last_headers, {})

    def test_inherited_proxies_are_suppressed(self):
        proxy_vars = ("http_proxy", "https_proxy", "HTTP_PROXY",
                      "HTTPS_PROXY", "all_proxy", "ALL_PROXY")
        for var in proxy_vars:
            os.environ[var] = "http://127.0.0.1:1/"
            self.addCleanup(os.environ.pop, var, None)
        opener = build_isolated_opener()
        port = self.sink.server_address[1]
        request = urllib.request.Request(
            f"http://127.0.0.1:{port}/direct",
            headers={"Connection": "close"},
        )
        response = opener.open(request, timeout=10)
        try:
            self.assertEqual(response.status, 200)
        finally:
            response.close()
        self.assertEqual(self.Sink.hits, 1)

    def test_send_rejects_credential_bearing_and_non_http_urls(self):
        adapter = get("openai_compatible")
        bad = ProviderRequest(
            method="POST", url="https://user:pass@upstream.example/v1",
            headers={}, body=b"{}")
        with self.assertRaises(ValueError):
            adapter.send(bad, timeout=1)
        plain = ProviderRequest(
            method="GET", url="gopher://upstream.example/x",
            headers={}, body=b"")
        with self.assertRaises(ValueError):
            adapter.send(plain, timeout=1)

    def test_send_enforces_adapter_plain_http_policy(self):
        adapter = get("openai_compatible")
        request = ProviderRequest(
            method="POST", url="http://127.0.0.1:9/v1/chat/completions",
            headers={}, body=b"{}")
        with self.assertRaises(ValueError):
            adapter.send(request, timeout=1)

    def test_bridge_declines_unmappable_path_without_dispatch(self):
        # C3-01 replacement for the deleted bridge-parity case: an
        # endpoint with no mappable intent declines (None) instead of
        # dispatching. HTTPS base URL keeps transport policy out of
        # the assertion; no socket is opened either way.
        adapter = get("openai_compatible")
        self.assertIsNone(
            forward_via_adapter(
                adapter=adapter,
                base_url="https://upstream.example.test/v1",
                raw_path="/v1/embeddings",
                method="POST",
                body=b'{"model": "m"}',
                credential_secret="k1",
                timeout=5.0))

    def test_bridge_declines_empty_payload_without_dispatch(self):
        # C3-01 replacement for the deleted bridge-parity case: an
        # empty JSON payload is refused locally (None), preserving
        # the legacy behavior of forwarding it verbatim elsewhere.
        adapter = get("openai_compatible")
        self.assertIsNone(
            forward_via_adapter(
                adapter=adapter,
                base_url="https://upstream.example.test/v1",
                raw_path="/v1/chat/completions",
                method="POST",
                body=b"{}",
                credential_secret="k1",
                timeout=5.0))


class ExecutionChainTests(unittest.TestCase):
    """One real adapter, full attempt chain, features preserved."""

    def setUp(self):
        self.adapter = get("openai_compatible")

    def test_build_request_preserves_features_and_identity(self):
        tools = [{"type": "function",
                  "function": {"name": "lookup", "parameters": {}}}]
        request = chat_request(
            tools=tools,
            response_format={"type": "json_object"},
            payload={
                "model": "test-model",
                "messages": [{"role": "user", "content": "hi"}],
                "tools": tools,
                "response_format": {"type": "json_object"},
            },
        )
        built = self.adapter.build_request(request, TARGET, CREDENTIAL)
        self.assertTrue(built.url.startswith("https://upstream.example"))
        self.assertEqual(built.headers.get("Authorization"),
                         "Bearer credential-secret-001")
        body = json.loads(built.body)
        self.assertEqual(body["model"], "test-model")
        self.assertEqual(body["tools"], tools)
        self.assertEqual(body["response_format"], {"type": "json_object"})
        # Deny-by-default outbound hygiene: no gateway-internal headers leak.
        for header in built.headers:
            self.assertFalse(header.lower().startswith("x-fi-"))
            self.assertNotIn("cookie", header.lower())

    def test_success_classifies_clean_and_reports_usage(self):
        response = ProviderResponse(
            status=200,
            headers={"content-type": "application/json"},
            body=json.dumps({
                "id": "chatcmpl-1",
                "model": "test-model",
                "choices": [{"message": {"content": "hi"}}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2},
            }).encode(),
        )
        self.assertIsNone(self.adapter.classify_error(response))
        usage = self.adapter.parse_usage(response)
        self.assertEqual(usage.input_tokens.value, 3)
        self.assertEqual(usage.input_tokens.provenance,
                         UsageProvenance.REPORTED)
        self.assertEqual(usage.output_tokens.value, 2)
        self.assertEqual(usage.output_tokens.provenance,
                         UsageProvenance.REPORTED)

    def test_malformed_success_is_protocol_violation(self):
        response = ProviderResponse(
            status=200,
            headers={"content-type": "application/json"},
            body=b'{"not": "a chat completion"}',
        )
        self.assertIsNotNone(self.adapter.classify_error(response))

    def test_stream_terminal_vocabulary(self):
        chunks = [
            b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n',
            b"data: [DONE]\n\n",
        ]
        events = list(self.adapter.interpret_stream(iter(chunks)))
        terminal = events[-1]
        self.assertFalse(terminal.incomplete)

    def test_truncated_stream_is_never_success(self):
        chunks = [b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n']
        events = list(self.adapter.interpret_stream(iter(chunks)))
        terminal = events[-1]
        self.assertTrue(terminal.incomplete)


class _FakeTestAdapter(ProviderAdapter):
    """Minimal adapter with an http-permitting policy (test-only)."""

    name = "fake-test"

    def __init__(self, features=frozenset({"streaming"})):
        self._features = frozenset(features)

    def capabilities(self):
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="fake",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=self._features,
        )

    def build_request(self, request, target, credential):
        if request.tools:
            raise CapabilitiesError(
                "fake-test: tools are not preserved",
                feature="tools",
            )
        if not credential.secret:
            raise CapabilitiesError(
                "fake-test: credential required but absent")
        body = json.dumps(request.payload).encode("utf-8")
        return ProviderRequest(
            method="POST",
            url=target.base_url,
            headers={"Content-Type": "application/json",
                     "Authorization": "Bearer " + credential.secret},
            body=body,
        )

    def classify_error(self, response):
        if response.status == 200:
            try:
                payload = json.loads(response.body.decode("utf-8"))
            except Exception:
                return ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="fake-test: 200 with unparseable body",
                    status=200,
                )
            if payload.get("ok") is True:
                return None
            return ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message="fake-test: 200 with unexpected body",
                status=200,
            )
        if response.status == 429:
            return ProviderError(
                kind=ProviderErrorKind.RATE_LIMITED,
                message="fake-test: throttled",
                status=429,
            )
        return ProviderError(
            kind=ProviderErrorKind.UPSTREAM_OUTAGE,
            message="fake-test: status %d" % response.status,
            status=response.status,
        )

    def parse_usage(self, response, *, request=None, request_body=b""):
        try:
            payload = json.loads(response.body.decode("utf-8"))
        except Exception:
            return ProviderUsage()
        usage = payload.get("usage") or {}

        def counted(value):
            if isinstance(value, bool) or not isinstance(value, int):
                return None
            return TokenCount(
                value=value, provenance=UsageProvenance.REPORTED)

        return ProviderUsage(
            input_tokens=counted(usage.get("input")),
            output_tokens=counted(usage.get("output")),
        )

    def interpret_stream(self, chunks):
        buffer = b"".join(chunks)
        for raw in buffer.split(b"\n\n"):
            line = raw.strip()
            if not line.startswith(b"data:"):
                continue
            data = line[len(b"data:"):].strip()
            if data == b"[DONE]":
                yield StreamEvent(
                    kind=StreamEventKind.TERMINAL, terminal_kind="done")
                return
            yield StreamEvent(
                kind=StreamEventKind.TEXT_DELTA,
                text=data.decode("utf-8", "replace"),
            )
        yield StreamEvent(
            kind=StreamEventKind.TERMINAL, terminal_kind="",
            incomplete=True)

    def transport_policy(self):
        return TransportPolicy(allow_http=True)


class ExecuteAttemptTests(unittest.TestCase):
    """One execution boundary: adapter-owned requests, normalized results."""

    @classmethod
    def setUpClass(cls):
        class Upstream(BaseHTTPRequestHandler):
            hits = 0
            last_headers: dict = {}
            last_path = ""
            last_body = b""

            def _record(self):
                type(self).hits += 1
                type(self).last_headers = dict(self.headers)
                length = int(self.headers.get("Content-Length") or 0)
                type(self).last_body = self.rfile.read(length) if length else b""

            def do_POST(self):  # noqa: N802 - handler protocol
                self._record()
                mode = self.path.rsplit("/", 1)[-1]
                if mode == "error":
                    body = b'{"error": "boom"}'
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif mode == "redirect":
                    self.send_response(302)
                    self.send_header("Location", "/v1/chat/elsewhere")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                elif mode == "sse-ok":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    self.wfile.write(
                        b'data: {"text": "hel"}\n\ndata: {"text": "lo"}\n\n')
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                elif mode == "sse-cut":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    self.wfile.write(b'data: {"text": "hel"}\n\n')
                    self.wfile.flush()
                    try:
                        self.connection.shutdown(2)
                    except OSError:
                        pass
                else:
                    body = (b'{"ok": true, "usage": '
                            b'{"input": 10, "output": 20}}')
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            def log_message(self, *args):
                pass

        cls.Upstream = Upstream
        cls.server = HTTPServer(("127.0.0.1", 0), Upstream)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        self.Upstream.hits = 0
        self.Upstream.last_headers = {}
        self.Upstream.last_body = b""
        self.adapter = _FakeTestAdapter()

    def _target(self, mode):
        port = self.server.server_address[1]
        return ProviderTarget(
            base_url="http://127.0.0.1:%d/v1/chat/%s" % (port, mode))

    def _attempt(self, mode, **overrides):
        request = CanonicalRequest(
            endpoint="chat", model="m",
            payload={"model": "m", "messages": []},
            stream=(mode in ("sse-ok", "sse-cut")),
        )
        kwargs = dict(
            adapter=self.adapter,
            target=self._target(mode),
            request=request,
            credential=ProviderCredential(secret="upstream-secret-001"),
            timeout=10.0,
        )
        kwargs.update(overrides)
        return execute_attempt(**kwargs)

    def test_success_carries_auth_usage_and_evidence(self):
        result = self._attempt("ok")
        self.assertEqual(result.status, 200)
        self.assertIsNone(result.error)
        self.assertFalse(result.terminal_incomplete)
        self.assertEqual(result.evidence, OutcomeEvidence.EXECUTED)
        self.assertEqual(result.adapter_name, "fake-test")
        # Exact outbound identity: provider-shaped URL + Bearer credential.
        self.assertTrue(result.request.url.endswith("/v1/chat/ok"))
        self.assertEqual(
            result.request.headers["Authorization"],
            "Bearer upstream-secret-001",
        )
        self.assertEqual(
            self.Upstream.last_headers.get("Authorization"),
            "Bearer upstream-secret-001",
        )
        self.assertEqual(self.Upstream.hits, 1)
        # REPORTED usage with per-number provenance, never estimated.
        self.assertIsNotNone(result.usage)
        assert result.usage is not None
        assert result.usage.input_tokens is not None
        assert result.usage.output_tokens is not None
        self.assertEqual(result.usage.input_tokens.value, 10)
        self.assertEqual(result.usage.output_tokens.value, 20)
        self.assertEqual(
            result.usage.input_tokens.provenance,
            UsageProvenance.REPORTED,
        )

    def test_capability_refusal_makes_zero_upstream_calls(self):
        with self.assertRaises(CapabilitiesError):
            self._attempt("ok", required_features=("tools",))
        self.assertEqual(self.Upstream.hits, 0)

    def test_build_refusal_makes_zero_upstream_calls(self):
        request = CanonicalRequest(
            endpoint="chat", model="m",
            payload={"model": "m", "messages": []},
            tools=({"type": "function"},),
        )
        with self.assertRaises(CapabilitiesError):
            execute_attempt(
                adapter=self.adapter,
                target=self._target("ok"),
                request=request,
                credential=ProviderCredential(secret="s"),
                timeout=10.0,
            )
        self.assertEqual(self.Upstream.hits, 0)

    def test_http_error_is_normalized_and_executed(self):
        result = self._attempt("error")
        self.assertEqual(result.status, 500)
        self.assertIsNotNone(result.error)
        assert result.error is not None
        self.assertEqual(result.error.kind, ProviderErrorKind.UPSTREAM_OUTAGE)
        self.assertEqual(result.evidence, OutcomeEvidence.EXECUTED)
        self.assertEqual(self.Upstream.hits, 1)

    def test_redirect_is_never_followed(self):
        result = self._attempt("redirect")
        self.assertIsNotNone(result.error)
        # The redirect target is never contacted: no credential forwarding.
        self.assertEqual(self.Upstream.hits, 1)
        self.assertIn("/redirect", result.request.url)

    def test_refused_connection_is_not_sent(self):
        target = ProviderTarget(base_url="http://127.0.0.1:1/v1/chat/x")
        result = execute_attempt(
            adapter=self.adapter,
            target=target,
            request=CanonicalRequest(
                endpoint="chat", model="m", payload={"model": "m"}),
            credential=ProviderCredential(secret="s"),
            timeout=5.0,
        )
        self.assertEqual(result.status, 0)
        self.assertIsNotNone(result.error)
        self.assertEqual(result.evidence, OutcomeEvidence.NOT_SENT)

    def test_complete_stream_terminal_is_clean(self):
        result = self._attempt("sse-ok")
        self.assertEqual(result.status, 200)
        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)
        self.assertEqual(result.evidence, OutcomeEvidence.EXECUTED)
        texts = [e.text for e in result.events
                 if e.kind == StreamEventKind.TEXT_DELTA]
        self.assertEqual(texts, ['{"text": "hel"}', '{"text": "lo"}'])
        terminal = result.events[-1]
        self.assertEqual(terminal.kind, StreamEventKind.TERMINAL)
        self.assertEqual(self.Upstream.hits, 1)

    def test_truncated_stream_is_incomplete_never_success(self):
        result = self._attempt("sse-cut")
        self.assertEqual(result.status, 200)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        # Headers arrived but the body never completed: the attempt may
        # have executed, so evidence stays UNKNOWN (never NOT_SENT).
        self.assertEqual(result.evidence, OutcomeEvidence.UNKNOWN)
        self.assertEqual(self.Upstream.hits, 1)

    def test_oversize_body_is_rejected_after_receipt(self):
        result = self._attempt("ok", max_body_bytes=16)
        self.assertIsNotNone(result.error)
        assert result.error is not None
        self.assertEqual(
            result.error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)
        # The provider did execute; the gateway refused the oversize body.
        self.assertEqual(result.evidence, OutcomeEvidence.EXECUTED)

    def test_predispatch_refusal_is_proven_not_sent(self):
        from gateway.providers.base import PreDispatchValidationError

        assert issubclass(PreDispatchValidationError, ValueError)
        target = ProviderTarget(base_url="ftp://example.invalid/v1/chat/x")
        result = execute_attempt(
            adapter=self.adapter,
            target=target,
            request=CanonicalRequest(
                endpoint="chat", model="m", payload={"model": "m"}),
            credential=ProviderCredential(secret="upstream-secret-001"),
            timeout=10.0,
        )
        # The typed pre-dispatch refusal proves no socket was opened:
        # zero upstream contact and certain non-dispatch.
        self.assertEqual(self.Upstream.hits, 0)
        self.assertIsNotNone(result.error)
        assert result.error is not None
        self.assertEqual(
            result.error.kind, ProviderErrorKind.INVALID_REQUEST)
        self.assertEqual(result.evidence, OutcomeEvidence.NOT_SENT)

    def test_ambiguous_adapter_value_error_is_unknown(self):
        class _BoomAdapter(_FakeTestAdapter):
            def send(self, request, *, timeout=60.0):
                raise ValueError("boom: maybe after sending")

        result = execute_attempt(
            adapter=_BoomAdapter(),
            target=self._target("ok"),
            request=CanonicalRequest(
                endpoint="chat", model="m", payload={"model": "m"}),
            credential=ProviderCredential(secret="upstream-secret-001"),
            timeout=10.0,
        )
        # A bare ValueError from send() cannot prove non-dispatch: the
        # adapter may have raised after transmitting. UNKNOWN, and the
        # old certain-NOT_SENT default must never come back.
        self.assertIsNotNone(result.error)
        assert result.error is not None
        self.assertNotEqual(result.evidence, OutcomeEvidence.NOT_SENT)
        self.assertEqual(result.evidence, OutcomeEvidence.UNKNOWN)

    def test_stream_byte_bound_stops_accumulation(self):
        result = self._attempt("sse-ok", max_stream_bytes=10)
        # The upstream sent ~60 bytes; the 10-byte bound stops the read
        # early: incomplete stream, never a clean terminal, bounded
        # memory regardless of chunk/event counts.
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        assert result.error is not None
        self.assertIn("bytes", result.error.message)
        self.assertEqual(result.evidence, OutcomeEvidence.UNKNOWN)

    def test_default_response_bound_is_finite(self):
        from gateway.providers import execution as execution_mod

        bound = execution_mod.DEFAULT_MAX_RESPONSE_BYTES
        self.assertIsInstance(bound, int)
        self.assertGreater(bound, 0)
        self.assertLessEqual(bound, 256 * 1024 * 1024)
        # A None limit resolves to the finite default, never unbounded.
        result = self._attempt("ok", max_body_bytes=None)
        self.assertIsNone(result.error)
        self.assertEqual(result.evidence, OutcomeEvidence.EXECUTED)

    def test_hooks_observe_headers_then_chunks_in_order(self):
        seen = []
        result = self._attempt(
            "sse-ok",
            on_headers=lambda status, headers: seen.append(
                ("headers", status)),
            on_first_byte=lambda: seen.append(("first-byte", None)),
            on_stream_chunk=lambda chunk: seen.append(
                ("chunk", bytes(chunk))) or True,
        )
        self.assertEqual(result.status, 200)
        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)
        # Headers are reported before any body byte is consumed; chunks
        # arrive in read order; classification is unchanged by hooks.
        self.assertEqual(seen[0], ("headers", 200))
        kinds = [kind for kind, _ in seen]
        self.assertEqual(kinds[0], "headers")
        self.assertEqual(kinds[1], "first-byte")
        self.assertTrue(all(k == "chunk" for k in kinds[2:]))
        self.assertGreater(len(kinds), 1)
        rejoined = b"".join(payload for kind, payload in seen
                            if kind == "chunk")
        self.assertIn(b"[DONE]", rejoined)

    def test_hooks_absent_preserves_buffered_behavior(self):
        plain = self._attempt("sse-ok")
        seen = []
        hooked = self._attempt(
            "sse-ok",
            on_headers=lambda status, headers: seen.append(status),
            on_stream_chunk=lambda chunk: True,
        )
        self.assertEqual(
            (hooked.status, hooked.terminal_incomplete,
             hooked.evidence, len(hooked.events)),
            (plain.status, plain.terminal_incomplete,
             plain.evidence, len(plain.events)))
        self.assertEqual(seen, [200])

    def test_configured_stream_read_size_reaches_provider_pump(self):
        from unittest import mock
        from gateway.providers import response_stream

        observed_sizes = []
        original = response_stream._pump_chunks

        def observe(*args, **kwargs):
            observed_sizes.append(kwargs.get("chunk_size"))
            yield from original(*args, **kwargs)

        with mock.patch.object(
                response_stream, "_pump_chunks", side_effect=observe):
            result = self._attempt("sse-ok", stream_read_size=7)

        self.assertEqual(result.status, 200)
        self.assertFalse(result.terminal_incomplete)
        self.assertIn(7, observed_sizes)

    def test_chunk_cancel_aborts_as_incomplete(self):
        seen = []

        def stop_after_first(chunk):
            seen.append(bytes(chunk))
            return False

        result = self._attempt("sse-ok", on_stream_chunk=stop_after_first)
        self.assertEqual(len(seen), 1)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        # A cancelled relay may have executed: UNKNOWN, never replayed
        # as success and never claimed NOT_SENT.
        self.assertEqual(result.evidence, OutcomeEvidence.UNKNOWN)

    def test_chunk_raise_aborts_as_incomplete(self):
        def boom(chunk):
            raise ConnectionError("downstream went away")

        result = self._attempt("sse-ok", on_stream_chunk=boom)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        self.assertEqual(result.evidence, OutcomeEvidence.UNKNOWN)

    def test_on_headers_fires_for_buffered_responses(self):
        seen = []
        result = self._attempt(
            "ok",
            on_headers=lambda status, headers: seen.append(
                (status, dict(headers))),
        )
        self.assertEqual(result.status, 200)
        self.assertEqual(seen[0][0], 200)


class _CursorCountingRaw:
    """Partial-read-capable upstream handle with a read/close log.

    ``infinite`` supplies more bytes whenever the buffer drains, so a
    test can model a never-ending upstream without storing it.
    """

    def __init__(self, data=b"", *, infinite=None):
        self._buf = bytearray(data)
        self._pos = 0
        self._infinite = infinite
        self.reads = 0
        self.closed = False

    def read(self, n):
        if self.closed:
            raise ValueError("read after close")
        self.reads += 1
        while self._pos >= len(self._buf) and self._infinite is not None:
            more = self._infinite()
            if not more:
                break
            self._buf += more
        if self._pos >= len(self._buf):
            return b""
        out = bytes(self._buf[self._pos:self._pos + n])
        self._pos += len(out)
        if self._pos > 65536:
            del self._buf[:self._pos]
            self._pos = 0
        return out

    def close(self):
        self.closed = True


class _IncrementalFakeAdapter(FramedStreamAdapter):
    """Framed fake adapter: stops pulling chunks at its terminal marker."""

    name = "fake-incr"
    max_frame_bytes = 65536

    def __init__(self, raw=None, status=200):
        self._raw = raw
        self._status = status

    def send(self, request, *, timeout=60.0):
        from gateway.providers.base import Execution

        return Execution(
            provider=self.name,
            request=request,
            response=ProviderResponse(
                status=self._status,
                headers={"content-type": "text/event-stream"},
                body=b"",
                stream=self._raw,
            ),
            raw_handle=self._raw,
        )

    def capabilities(self):
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="fake",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset({"streaming"}),
        )

    def build_request(self, request, target, credential):
        return ProviderRequest(
            method="POST", url=target.base_url, headers={}, body=b"{}")

    def classify_error(self, response):
        return None

    def parse_usage(self, response, *, request=None, request_body=b""):
        return None

    def transport_policy(self):
        return TransportPolicy(allow_http=True)

    def _interpret_frame(self, decoded, state):
        data = decoded.get("data", "")
        if data == "[DONE]":
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL, terminal_kind="done")
            return
        yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=data)


class _DirectStreamAdapter(_FakeTestAdapter):
    """Fake adapter with a scripted in-memory stream (no socket)."""

    def __init__(self, raw, status=200):
        super().__init__()
        self._raw = raw
        self._status = status

    def send(self, request, *, timeout=60.0):
        from gateway.providers.base import Execution

        return Execution(
            provider=self.name,
            request=request,
            response=ProviderResponse(
                status=self._status,
                headers={"content-type": "text/event-stream"},
                body=b"",
                stream=self._raw,
            ),
            raw_handle=self._raw,
        )


def _stream_request():
    return CanonicalRequest(
        endpoint="chat", model="m",
        payload={"model": "m", "messages": []},
        stream=True,
    )


class StreamBoundsTests(unittest.TestCase):
    """P1-02b: incremental interpretation bounds on the stream path."""

    def _execute(self, adapter, raw, **overrides):
        kwargs = dict(
            adapter=adapter,
            target=ProviderTarget(base_url="https://u.example"),
            request=_stream_request(),
            credential=ProviderCredential(secret="upstream-secret-001"),
            timeout=10.0,
        )
        kwargs.update(overrides)
        return execute_attempt(**kwargs)

    def test_long_stream_stops_pulling_after_terminal(self):
        # Ten events, a terminal marker, then an endless tail: a
        # buffering implementation reads the whole tail to the byte
        # bound, but incremental interpretation stops pulling once the
        # terminal marker arrives, so reads stay small and the result
        # is clean with the socket closed.
        head = b"".join(
            b'data: {"t":%d}\n\n' % i for i in range(10))
        head += b"data: [DONE]\n\n"
        raw = _CursorCountingRaw(
            head, infinite=lambda: b'data: {"pad": "x"}\n\n')
        result = self._execute(
            _IncrementalFakeAdapter(raw), raw, max_stream_bytes=1 << 20)
        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)
        self.assertEqual(result.evidence, OutcomeEvidence.EXECUTED)
        texts = [e.text for e in result.events
                 if e.kind == StreamEventKind.TEXT_DELTA]
        self.assertEqual(len(texts), 10)
        self.assertEqual(result.events[-1].kind, StreamEventKind.TERMINAL)
        self.assertLessEqual(raw.reads, 600)
        self.assertTrue(raw.closed)

    def test_infinite_malformed_source_stays_bounded(self):
        # A never-ending source with no event boundary at all must
        # still terminate, report the failure, close the socket, and
        # retain only a bounded diagnostic window -- never the whole
        # bounded stream.
        from gateway.providers import execution as execution_mod

        raw = _CursorCountingRaw(infinite=lambda: b"x" * 4096)
        result = self._execute(
            _IncrementalFakeAdapter(raw), raw, max_stream_bytes=1 << 20)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        self.assertEqual(result.evidence, OutcomeEvidence.UNKNOWN)
        self.assertLessEqual(
            len(result.body), execution_mod.MAX_RETAINED_STREAM_BYTES)
        self.assertTrue(raw.closed)

    def test_oversize_single_event_rejected_bounded(self):
        # One SSE event over the frame bound is a bounded rejection --
        # a single ERROR event -- with bounded reads and retention.
        from gateway.providers import execution as execution_mod

        big = b"data: " + b"y" * (256 * 1024) + b"\n\n"
        raw = _CursorCountingRaw(big)
        adapter = _IncrementalFakeAdapter(raw)
        adapter.max_frame_bytes = 1024
        result = self._execute(
            adapter, raw, max_stream_bytes=8 << 20)
        self.assertEqual(len(result.events), 1)
        self.assertEqual(result.events[0].kind, StreamEventKind.ERROR)
        self.assertIsNotNone(result.error)
        assert result.error is not None
        self.assertEqual(
            result.error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)
        self.assertLessEqual(
            len(result.body), execution_mod.MAX_RETAINED_STREAM_BYTES)
        self.assertTrue(raw.closed)

    def test_malformed_sse_data_is_protocol_error_before_done(self):
        raw = _CursorCountingRaw(
            b'data: {"choices":[{"delta":{"content": nope}}]}\n\n'
            b'data: [DONE]\n\n')
        result = self._execute(_IncrementalFakeAdapter(raw), raw)

        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        self.assertEqual(
            result.error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)
        self.assertEqual(len(result.events), 1)
        self.assertEqual(result.events[0].kind, StreamEventKind.ERROR)
        self.assertTrue(raw.closed)

    def test_opaque_text_sse_data_remains_compatible(self):
        raw = _CursorCountingRaw(
            b"data: first\n\n"
            b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
            b"data: [DONE]\n\n")
        result = self._execute(_IncrementalFakeAdapter(raw), raw)

        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)
        self.assertTrue(any(
            event.kind == StreamEventKind.TEXT_DELTA and event.text == "first"
            for event in result.events))
        self.assertTrue(raw.closed)

    def test_close_exception_does_not_mask_complete_stream(self):
        class RaisingCloseRaw(_CursorCountingRaw):
            def __init__(self, data):
                super().__init__(data)
                self.close_attempts = 0

            def close(self):
                self.close_attempts += 1
                raise OSError("injected close failure")

        raw = RaisingCloseRaw(
            b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
            b'data: [DONE]\n\n')
        result = self._execute(_IncrementalFakeAdapter(raw), raw)

        self.assertGreaterEqual(raw.close_attempts, 1)
        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)
        self.assertEqual(result.evidence, OutcomeEvidence.EXECUTED)

    def test_empty_sse_stream_is_incomplete_for_passthrough_adapter(self):
        from gateway.providers.passthrough import PassthroughAdapter

        events = list(PassthroughAdapter().interpret_stream(iter(())))
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].kind, StreamEventKind.TERMINAL)
        self.assertTrue(events[0].incomplete)

    def test_on_headers_raise_closes_upstream(self):
        # A raising on_headers hook must not leak the upstream handle:
        # the stream is closed and the fault propagates.
        raw = _CursorCountingRaw(b'data: {"t":1}\n\ndata: [DONE]\n\n')
        adapter = _DirectStreamAdapter(raw)

        def _boom(status, headers):
            raise RuntimeError("telemetry down")

        with self.assertRaises(RuntimeError):
            self._execute(adapter, raw, on_headers=_boom)
        self.assertTrue(raw.closed)


if __name__ == "__main__":
    unittest.main()
