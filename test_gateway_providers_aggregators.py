"""Unit tests for the aggregator gateway adapters (OpenCode Zen/Go, Kilo, Cline).

All tests are SYNTHETIC; no network is used. Covers registry resolution,
adapter-owned URL composition, Bearer auth, Cline's OpenAI response-format
header, capability refusal, error classification, stream parsing
(text/tool/usage/[DONE]), and usage provenance.
"""
from __future__ import annotations

import json
import unittest

from gateway.providers import (
    AdapterCapabilitiesError,
    AlibabaAdapter,
    AuthScheme,
    BedrockAdapter,
    CanonicalRequest,
    CerebrasAdapter,
    ClineAdapter,
    CloudflareAdapter,
    DeepInfraAdapter,
    DeepSeekAdapter,
    FireworksAdapter,
    GeminiAdapter,
    GitHubModelsAdapter,
    GroqAdapter,
    HuggingFaceAdapter,
    KiloCodeAdapter,
    MistralAdapter,
    MoonshotAdapter,
    OpenCodeGoAdapter,
    OpenCodeZenAdapter,
    ProviderCredential,
    ProviderErrorKind,
    ProviderResponse,
    ProviderTarget,
    SambaNovaAdapter,
    TogetherAdapter,
    UnknownProviderError,
    XaiAdapter,
    ZaiAdapter,
    create,
    get,
    provider_names,
)
from gateway.providers.aggregators import AggregatorConfig

CREDENTIAL = ProviderCredential(secret="***")
NO_AUTH = ProviderCredential(secret="")


def chat_request(**overrides):
    payload = overrides.pop("payload", {
        "model": "test-model",
        "messages": [{"role": "user", "content": "hi"}],
    })
    defaults = dict(endpoint="chat", model="test-model", payload=payload)
    defaults.update(overrides)
    return CanonicalRequest(**defaults)  # type: ignore[arg-type]


def json_response(status=200, payload=None, headers=None):
    body = json.dumps(payload).encode("utf-8") if payload is not None else b""
    return ProviderResponse(status=status, headers=headers or {}, body=body)


def events_of(adapter, chunks):
    return list(adapter.interpret_stream(chunks))


class TestRegistry(unittest.TestCase):
    def test_names_resolve(self):
        self.assertIsInstance(create("opencode_zen"), OpenCodeZenAdapter)
        self.assertIsInstance(create("opencode_go"), OpenCodeGoAdapter)
        self.assertIsInstance(create("kilo"), KiloCodeAdapter)
        self.assertIsInstance(create("cline"), ClineAdapter)
        for name, cls in [
            ("gemini", GeminiAdapter), ("bedrock", BedrockAdapter),
            ("groq", GroqAdapter), ("cerebras", CerebrasAdapter),
            ("together", TogetherAdapter), ("fireworks", FireworksAdapter),
            ("deepinfra", DeepInfraAdapter), ("mistral", MistralAdapter),
            ("xai", XaiAdapter), ("huggingface", HuggingFaceAdapter),
            ("sambanova", SambaNovaAdapter), ("cloudflare", CloudflareAdapter),
            ("github_models", GitHubModelsAdapter), ("deepseek", DeepSeekAdapter),
            ("zai", ZaiAdapter), ("moonshot", MoonshotAdapter),
            ("alibaba", AlibabaAdapter),
        ]:
            with self.subTest(name=name):
                self.assertIsInstance(create(name), cls)

    def test_aliases_resolve(self):
        for alias, cls in [
            ("opencode", OpenCodeZenAdapter),
            ("zen", OpenCodeZenAdapter),
            ("opencode-go", OpenCodeGoAdapter),
            ("kilocode", KiloCodeAdapter),
            ("kilo_code", KiloCodeAdapter),
            ("google", GeminiAdapter),
            ("aws_bedrock", BedrockAdapter),
            ("together_ai", TogetherAdapter),
            ("fireworks_ai", FireworksAdapter),
            ("mistral_ai", MistralAdapter),
            ("grok", XaiAdapter),
            ("hf", HuggingFaceAdapter),
            ("workers_ai", CloudflareAdapter),
            ("github", GitHubModelsAdapter),
            ("glm", ZaiAdapter),
            ("kimi", MoonshotAdapter),
            ("dashscope", AlibabaAdapter),
            ("qwen", AlibabaAdapter),
        ]:
            self.assertIsInstance(get(alias), cls, alias)

    def test_provider_names_contains_all(self):
        names = provider_names()
        for name in ("opencode_zen", "opencode_go", "kilo", "cline", "gemini",
                     "bedrock", "groq", "cerebras", "together", "fireworks",
                     "deepinfra", "mistral", "xai", "huggingface", "sambanova",
                     "cloudflare", "github_models", "deepseek", "zai",
                     "moonshot", "alibaba"):
            self.assertIn(name, names)

    def test_unknown_name_raises(self):
        with self.assertRaises(UnknownProviderError):
            get("definitely-not-a-provider")


class TestUrls(unittest.TestCase):
    CASES = [
        (OpenCodeZenAdapter, "opencode_zen", "https://opencode.ai/zen/v1"),
        (OpenCodeGoAdapter, "opencode_go", "https://opencode.ai/zen/go/v1"),
        (KiloCodeAdapter, "kilo", "https://ai-gateway.kilo.ai/api/v1"),
        (ClineAdapter, "cline", "https://api.cline.bot/api/v1"),
        (GeminiAdapter, "gemini", "https://generativelanguage.googleapis.com/v1beta/openai"),
        (BedrockAdapter, "bedrock", "https://bedrock-runtime.us-east-1.amazonaws.com/openai/v1"),
        (GroqAdapter, "groq", "https://api.groq.com/openai/v1"),
        (CerebrasAdapter, "cerebras", "https://api.cerebras.ai/v1"),
        (TogetherAdapter, "together", "https://api.together.ai/v1"),
        (FireworksAdapter, "fireworks", "https://api.fireworks.ai/inference/v1"),
        (DeepInfraAdapter, "deepinfra", "https://api.deepinfra.com/v1/openai"),
        (MistralAdapter, "mistral", "https://api.mistral.ai/v1"),
        (XaiAdapter, "xai", "https://api.x.ai/v1"),
        (HuggingFaceAdapter, "huggingface", "https://router.huggingface.co/v1"),
        (SambaNovaAdapter, "sambanova", "https://api.sambanova.ai/v1"),
        (CloudflareAdapter, "cloudflare", "https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/v1"),
        (GitHubModelsAdapter, "github_models", "https://models.github.ai/inference"),
        (DeepSeekAdapter, "deepseek", "https://api.deepseek.com/v1"),
        (ZaiAdapter, "zai", "https://api.z.ai/api/paas/v4"),
        (MoonshotAdapter, "moonshot", "https://api.moonshot.ai/v1"),
        (AlibabaAdapter, "alibaba", "https://dashscope.aliyuncs.com/compatible-mode/v1"),
    ]

    def test_default_base_urls(self):
        for cls, name, base in self.CASES:
            with self.subTest(name=name):
                adapter = cls()
                req = adapter.build_request(
                    chat_request(), ProviderTarget(base_url=""), CREDENTIAL)
                self.assertEqual(req.url, base + "/chat/completions")
                models = adapter.build_request(
                    chat_request(endpoint="models"), ProviderTarget(base_url=""), CREDENTIAL)
                self.assertEqual(models.method, "GET")
                self.assertEqual(models.url, base + "/models")

    def test_explicit_base_with_and_without_version(self):
        for cls, name, _ in self.CASES:
            with self.subTest(name=name):
                adapter = cls()
                plain = adapter.build_request(
                    chat_request(), ProviderTarget(base_url="https://gw.example"), CREDENTIAL)
                self.assertEqual(plain.url, "https://gw.example/v1/chat/completions")
                versioned = adapter.build_request(
                    chat_request(), ProviderTarget(base_url="https://gw.example/v1/"), CREDENTIAL)
                self.assertEqual(versioned.url, "https://gw.example/v1/chat/completions")


class TestAuthAndHeaders(unittest.TestCase):
    def test_bearer_auth(self):
        for cls in (OpenCodeZenAdapter, OpenCodeGoAdapter, KiloCodeAdapter, ClineAdapter):
            with self.subTest(adapter=cls.__name__):
                req = cls().build_request(chat_request(), ProviderTarget(base_url="https://gw.example"), CREDENTIAL)
                self.assertEqual(req.headers["Authorization"], "Bearer ***")

    def test_missing_secret_raises_for_bearer(self):
        for cls in (OpenCodeZenAdapter, OpenCodeGoAdapter, KiloCodeAdapter, ClineAdapter):
            with self.subTest(adapter=cls.__name__), self.assertRaises(AdapterCapabilitiesError):
                cls().build_request(chat_request(), ProviderTarget(base_url="https://gw.example"), NO_AUTH)

    def test_auth_scheme_none_sends_no_authorization(self):
        adapter = OpenCodeZenAdapter(AggregatorConfig(auth_scheme=AuthScheme.NONE))
        req = adapter.build_request(chat_request(), ProviderTarget(base_url="https://gw.example"), NO_AUTH)
        self.assertNotIn("Authorization", req.headers)

    def test_no_attribution_headers(self):
        for cls in (OpenCodeZenAdapter, OpenCodeGoAdapter, KiloCodeAdapter, ClineAdapter):
            self.assertEqual(cls().outbound_extra_headers(), {})

    def test_cline_requests_openai_response_format(self):
        req = ClineAdapter().build_request(
            chat_request(), ProviderTarget(base_url="https://api.cline.bot/api/v1"), CREDENTIAL)
        self.assertEqual(req.headers.get("X-Response-Format"), "openai")
        zen = OpenCodeZenAdapter().build_request(
            chat_request(), ProviderTarget(base_url="https://opencode.ai/zen/v1"), CREDENTIAL)
        self.assertNotIn("X-Response-Format", zen.headers)


class TestCapabilityRefusal(unittest.TestCase):
    def test_tools_refused_when_disabled(self):
        adapter = KiloCodeAdapter(AggregatorConfig(supports_tools=False))
        request = chat_request(payload={
            "model": "m",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function", "function": {"name": "f"}}],
        })
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(request, ProviderTarget(base_url="https://gw.example"), CREDENTIAL)

    def test_unsupported_endpoint_refused(self):
        adapter = ClineAdapter()
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(
                chat_request(endpoint="embeddings"),
                ProviderTarget(base_url="https://gw.example"), CREDENTIAL)


class TestErrorClassification(unittest.TestCase):
    def test_429_is_rate_limited(self):
        error = OpenCodeZenAdapter().classify_error(
            json_response(429, {"error": {"message": "Rate limit exceeded"}}))
        self.assertIsNotNone(error)
        assert error is not None
        self.assertEqual(error.kind, ProviderErrorKind.RATE_LIMITED)

    def test_401_is_auth_failure(self):
        error = KiloCodeAdapter().classify_error(
            json_response(401, {"error": {"message": "bad key"}}))
        self.assertIsNotNone(error)
        assert error is not None
        self.assertEqual(error.kind, ProviderErrorKind.AUTH_FAILURE)

    def test_200_without_choices_data_usage_is_protocol_violation(self):
        error = ClineAdapter().classify_error(json_response(200, {"unexpected": True}))
        self.assertIsNotNone(error)
        assert error is not None
        self.assertEqual(error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)


class TestStreamParsing(unittest.TestCase):
    def test_text_tool_usage_and_done(self):
        adapter = OpenCodeGoAdapter()

        def chunk(payload):
            return (f"data: {json.dumps(payload)}\n\n").encode("utf-8")

        chunks = [
            chunk({"choices": [{"index": 0, "delta": {"content": "hello"}, "finish_reason": None}]}),
            chunk({"choices": [{"index": 0, "delta": {"tool_calls": [{"function": {"name": "f", "arguments": "{}"}}]}, "finish_reason": "tool_calls"}]}),
            chunk({"choices": [], "usage": {"prompt_tokens": 5, "completion_tokens": 3}}),
            b"data: [DONE]\n\n",
        ]
        events = events_of(adapter, chunks)
        self.assertTrue(any(e.kind == "text_delta" and e.text == "hello" for e in events))
        self.assertTrue(any(e.kind == "tool_call_delta" and e.tool_name == "f" for e in events))
        usage_events = [e for e in events if e.kind == "usage"]
        self.assertEqual(len(usage_events), 1)
        usage = usage_events[0].usage
        self.assertIsNotNone(usage)
        assert usage is not None
        self.assertIsNotNone(usage.input_tokens)
        assert usage.input_tokens is not None
        self.assertEqual(usage.input_tokens.value, 5)
        terminals = [e for e in events if e.kind == "terminal"]
        self.assertEqual(len(terminals), 1)
        self.assertFalse(terminals[0].incomplete)
        self.assertEqual(terminals[0].finish_reason, "tool_calls")

    def test_error_frame_is_not_completion(self):
        adapter = KiloCodeAdapter()
        frame = (f"data: {json.dumps({'error': {'message': 'boom'}})}\n\n").encode("utf-8")
        events = events_of(adapter, [frame])
        self.assertTrue(any(e.kind == "error" for e in events))
        self.assertEqual([e for e in events if e.kind == "terminal" and not e.incomplete], [])


class TestUsageProvenance(unittest.TestCase):
    def test_reported_usage(self):
        adapter = ClineAdapter()
        response = json_response(200, {
            "choices": [{"message": {"role": "assistant", "content": "hi"}}],
            "usage": {"prompt_tokens": 11, "completion_tokens": 7},
        })
        usage = adapter.parse_usage(response, request_body=b"hello")
        self.assertIsNotNone(usage.input_tokens)
        self.assertIsNotNone(usage.output_tokens)
        assert usage.input_tokens is not None and usage.output_tokens is not None
        self.assertEqual(usage.input_tokens.value, 11)
        self.assertEqual(usage.input_tokens.provenance.value, "reported")
        self.assertEqual(usage.output_tokens.value, 7)
        self.assertEqual(usage.output_tokens.provenance.value, "reported")

    def test_estimated_usage_when_absent(self):
        adapter = OpenCodeZenAdapter()
        response = json_response(200, {
            "choices": [{"message": {"role": "assistant", "content": "hi"}}],
        })
        usage = adapter.parse_usage(response, request_body=b"x" * 8)
        self.assertIsNotNone(usage.input_tokens)
        self.assertIsNotNone(usage.output_tokens)
        assert usage.input_tokens is not None and usage.output_tokens is not None
        self.assertEqual(usage.input_tokens.provenance.value, "estimated")
        self.assertEqual(usage.output_tokens.provenance.value, "estimated")


class TestCapabilities(unittest.TestCase):
    def test_capabilities(self):
        for cls, name, _base in TestUrls.CASES:
            with self.subTest(name=name):
                caps = cls().capabilities()
                self.assertEqual(caps.provider, name)
                self.assertEqual(caps.extras["endpoint_path"], "/chat/completions")
                self.assertIsNone(caps.context_window)


if __name__ == "__main__":
    unittest.main()
