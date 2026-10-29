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

sys.path.insert(0, str(Path(__file__).parent))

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
    ProviderCredential,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    UsageProvenance,
    build_isolated_opener,
)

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


if __name__ == "__main__":
    unittest.main()
