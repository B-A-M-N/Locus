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
        (OpenCodeZenAdapter, "opencode_zen", "https://opencode.ai/inference"),
        (OpenCodeGoAdapter, "opencode_go", "https://opencode.ai/inference/go"),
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
                request = chat_request(
                    extra={"opencode_session_id": "locus-test"})
                req = adapter.build_request(
                    request, ProviderTarget(base_url=""), CREDENTIAL)
                expected_chat = (
                    base + "/openai/v1/chat/completions"
                    if name.startswith("opencode_") else base + "/chat/completions")
                self.assertEqual(req.url, expected_chat)
                models = adapter.build_request(
                    chat_request(endpoint="models",
                                 extra={"opencode_session_id": "locus-test"}),
                    ProviderTarget(base_url=""), CREDENTIAL)
                self.assertEqual(models.method, "GET")
                expected_models = (
                    base + "/v1/models" if name.startswith("opencode_")
                    else base + "/models")
                self.assertEqual(models.url, expected_models)

    def test_explicit_base_with_and_without_version(self):
        for cls, name, _ in self.CASES:
            with self.subTest(name=name):
                adapter = cls()
                request = chat_request(
                    extra={"opencode_session_id": "locus-test"})
                plain = adapter.build_request(
                    request, ProviderTarget(base_url="https://gw.example"), CREDENTIAL)
                expected_plain = (
                    "https://gw.example/openai/v1/chat/completions"
                    if name.startswith("opencode_")
                    else "https://gw.example/v1/chat/completions")
                self.assertEqual(plain.url, expected_plain)
                versioned = adapter.build_request(
                    request, ProviderTarget(base_url="https://gw.example/v1/"), CREDENTIAL)
                expected_versioned = (
                    "https://gw.example/v1/openai/v1/chat/completions"
                    if name.startswith("opencode_")
                    else "https://gw.example/v1/chat/completions")
                self.assertEqual(versioned.url, expected_versioned)

    def test_opencode_protocol_endpoints_and_legacy_profile(self):
        request = chat_request(extra={"opencode_session_id": "locus-test"})
        for cls, root in (
            (OpenCodeZenAdapter, "https://opencode.ai/inference"),
            (OpenCodeGoAdapter, "https://opencode.ai/inference/go"),
        ):
            adapter = cls()
            with self.subTest(adapter=cls.__name__):
                for intent, expected in (
                    ("chat", "/openai/v1/chat/completions"),
                    ("responses", "/openai/v1/responses"),
                    ("messages", "/anthropic/v1/messages"),
                    ("models", "/v1/models"),
                ):
                    built = adapter.build_request(
                        chat_request(endpoint=intent,
                                     extra={"opencode_session_id": "locus-test"}),
                        ProviderTarget(base_url=""), CREDENTIAL)
                    self.assertEqual(built.url, root + expected)
                legacy = adapter.build_request(
                    request,
                    ProviderTarget(base_url="https://opencode.ai/zen/v1"),
                    CREDENTIAL)
                self.assertEqual(
                    legacy.url, "https://opencode.ai/zen/v1/chat/completions")

    def test_opencode_go_requires_session_identity(self):
        with self.assertRaisesRegex(AdapterCapabilitiesError, "requires a validated session"):
            OpenCodeGoAdapter().build_request(
                chat_request(), ProviderTarget(base_url=""), CREDENTIAL)
        # Console model discovery is a bodyless metadata request.
        models = OpenCodeGoAdapter().build_request(
            chat_request(endpoint="models", extra={}),
            ProviderTarget(base_url=""), CREDENTIAL)
        self.assertEqual(models.url, "https://opencode.ai/inference/go/v1/models")


class TestOpenCodeProtocols(unittest.TestCase):
    def test_capability_record_advertises_native_console_protocols(self):
        expected = (
            "chat_completions", "responses", "anthropic_messages",
            "gemini_generate_content", "openai_embeddings", "system_one",
            "openai_decisions", "model_catalog",
        )
        for adapter in (OpenCodeZenAdapter(), OpenCodeGoAdapter()):
            with self.subTest(provider=adapter.name):
                caps = adapter.capabilities()
                self.assertEqual(caps.protocol_family, "opencode-console")
                self.assertEqual(caps.extras["protocols"], expected)
                self.assertEqual(caps.extras["session_header"],
                                 "x-opencode-session")
                self.assertEqual(
                    caps.extras["session_header_required"],
                    adapter.name == "opencode_go")
                self.assertEqual(
                    caps.extras["session_header_optional_protocols"],
                    ("openai_embeddings", "system_one", "openai_decisions"))
                legacy = adapter.capabilities_for_target(ProviderTarget(
                    base_url="https://opencode.ai/zen/v1"))
                self.assertEqual(legacy.extras["profile"], "legacy")
                self.assertNotIn(
                    "gemini_generate_content", legacy.extras["protocols"])
                self.assertNotIn(
                    "openai_embeddings", legacy.extras["protocols"])
                self.assertNotIn("system_one", legacy.extras["protocols"])
                self.assertNotIn(
                    "openai_decisions", legacy.extras["protocols"])

    def test_gemini_endpoint_uses_model_path_and_native_stream_method(self):
        payload = {"contents": [{"parts": [{"text": "hi"}]}]}
        for cls, root in (
            (OpenCodeZenAdapter, "https://opencode.ai/inference"),
            (OpenCodeGoAdapter, "https://opencode.ai/inference/go"),
        ):
            with self.subTest(adapter=cls.__name__):
                request = CanonicalRequest(
                    endpoint="gemini", model="google/gemini-4-argon",
                    payload=payload,
                    extra={"opencode_session_id": "locus-session"},
                )
                built = cls().build_request(
                    request, ProviderTarget(base_url=""), CREDENTIAL)
                self.assertEqual(
                    built.url,
                    root + "/google/v1beta/models/google%2Fgemini-4-argon:generateContent",
                )
                self.assertEqual(json.loads(built.body), payload)
                self.assertEqual(built.method, "POST")
                streamed = cls().build_request(
                    CanonicalRequest(
                        endpoint="gemini", model="gemini-4-argon", stream=True,
                        payload=payload,
                        extra={"opencode_session_id": "locus-session"},
                    ),
                    ProviderTarget(base_url=""), CREDENTIAL)
                self.assertTrue(streamed.url.endswith(
                    ":streamGenerateContent"))
                self.assertEqual(json.loads(streamed.body), payload)

    def test_gemini_usage_metadata_and_stream_events_are_preserved(self):
        adapter = OpenCodeGoAdapter()
        usage_payload = {
            "candidates": [{"content": {"parts": [{"text": "ok"}]}}],
            "usageMetadata": {
                "promptTokenCount": 12,
                "candidatesTokenCount": 5,
                "cachedContentTokenCount": 3,
            },
            "cost": 0,
            "opencode": {
                "billing_source": "go", "list_cost": 0.02,
                "allowance": 0.02,
            },
        }
        request = CanonicalRequest(
            endpoint="gemini", model="gemini-4-argon", payload={})
        response = json_response(200, usage_payload)
        self.assertIsNone(adapter.classify_error(response))
        usage = adapter.parse_usage(response, request=request)
        self.assertEqual(usage.input_tokens.value, 12)
        self.assertEqual(usage.output_tokens.value, 5)
        self.assertEqual(usage.cache_read_tokens.value, 3)
        self.assertEqual(usage.opencode_billing_source, "go")
        self.assertEqual(str(usage.opencode_allowance_usd), "0.02")

        chunks = [
            b'data: {"candidates":[{"content":{"parts":[{"text":"hello"},{"text":"think","thought":true},{"functionCall":{"name":"lookup","args":{"q":"x"}}}]}}]}\n\n',
            b'data: {"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":5,"cachedContentTokenCount":3},"cost":0,"opencode":{"billing_source":"go","allowance":0.02}}\n\n',
        ]
        events = events_of(adapter, chunks)
        self.assertIn(("text_delta", "hello"),
                      [(event.kind.value, event.text) for event in events])
        self.assertIn(("reasoning_delta", "think"),
                      [(event.kind.value, event.text) for event in events])
        call = next(event for event in events
                    if event.kind.value == "tool_call_delta")
        self.assertEqual(call.tool_name, "lookup")
        self.assertEqual(json.loads(call.tool_arguments), {"q": "x"})
        terminal = [event for event in events
                    if event.kind.value == "terminal"][-1]
        self.assertFalse(terminal.incomplete)
        stream_usage = next(event.usage for event in events
                            if event.kind.value == "usage")
        self.assertEqual(stream_usage.opencode_billing_source, "go")

        invalid_call = events_of(adapter, [
            b'data: {"candidates":[{"content":{"parts":[{"functionCall":{"name":"lookup","args":"not-an-object"}}]}}]}\n\n',
        ])
        protocol_error = next(event for event in invalid_call
                              if event.kind.value == "error")
        self.assertEqual(
            protocol_error.error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)

    def test_native_payloads_and_bearer_auth_are_preserved(self):
        adapter = OpenCodeGoAdapter()
        cases = (
            ("chat", "/openai/v1/chat/completions", {
                "model": "m", "messages": [{"role": "user", "content": "hi"}],
                "tools": [{"type": "function", "function": {"name": "f"}}],
                "reasoning_effort": "high",
            }),
            ("responses", "/openai/v1/responses", {
                "model": "m", "input": "hi", "reasoning": {"effort": "high"},
                "tools": [{"type": "function", "name": "f"}],
            }),
            ("messages", "/anthropic/v1/messages", {
                "model": "m", "max_tokens": 42,
                "messages": [{"role": "user", "content": "hi"}],
                "thinking": {"type": "enabled", "budget_tokens": 32},
                "tools": [{"name": "f", "input_schema": {"type": "object"}}],
            }),
        )
        for endpoint, path, payload in cases:
            with self.subTest(endpoint=endpoint):
                built = adapter.build_request(
                    CanonicalRequest(endpoint=endpoint, model="m", stream=True,
                                     payload=payload,
                                     extra={"opencode_session_id": "locus-test"}),
                    ProviderTarget(base_url=""), CREDENTIAL)
                self.assertTrue(built.url.endswith(path))
                self.assertEqual(built.headers["Authorization"], "Bearer ***")
                self.assertEqual(built.headers["x-opencode-session"], "locus-test")
                self.assertNotIn("x-api-key", {key.lower() for key in built.headers})
                serialized = json.loads(built.body)
                self.assertEqual(serialized["stream"], True)
                for key, value in payload.items():
                    self.assertEqual(serialized[key], value)

    def test_go_entitlement_denial_is_terminal_provider_error(self):
        response = json_response(403, {"error": {"message": "Go allowance exhausted"}})
        error = OpenCodeGoAdapter().classify_error(response)
        self.assertIsNotNone(error)
        assert error is not None
        self.assertEqual(error.kind, ProviderErrorKind.INVALID_REQUEST)
        self.assertEqual(error.status, 403)

    def test_mixed_native_streams_keep_their_terminal_semantics(self):
        chat = OpenCodeGoAdapter().interpret_stream([
            b'data: {"choices":[{"delta":{"content":"chat"}}]}\n\n',
            b"data: [DONE]\n\n",
        ])
        chat_events = list(chat)
        self.assertTrue(any(event.text == "chat" for event in chat_events))
        self.assertFalse(chat_events[-1].incomplete)

        responses = list(OpenCodeGoAdapter().interpret_stream([
            b'event: response.output_text.delta\ndata: {"type":"response.output_text.delta","delta":"response"}\n\n',
            b'event: response.completed\ndata: {"type":"response.completed","response":{}}\n\n',
        ]))
        self.assertTrue(any(event.text == "response" for event in responses))
        self.assertFalse(responses[-1].incomplete)

        messages = list(OpenCodeZenAdapter().interpret_stream([
            b'event: content_block_delta\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"message"}}\n\n',
            b'event: message_stop\ndata: {"type":"message_stop"}\n\n',
        ]))
        self.assertTrue(any(event.text == "message" for event in messages))
        self.assertFalse(messages[-1].incomplete)


class TestAuthAndHeaders(unittest.TestCase):
    def test_bearer_auth(self):
        for cls in (OpenCodeZenAdapter, OpenCodeGoAdapter, KiloCodeAdapter, ClineAdapter):
            with self.subTest(adapter=cls.__name__):
                request = chat_request(extra={"opencode_session_id": "locus-test"})
                req = cls().build_request(request, ProviderTarget(base_url="https://gw.example"), CREDENTIAL)
                self.assertEqual(req.headers["Authorization"], "Bearer ***")

    def test_missing_secret_raises_for_bearer(self):
        for cls in (OpenCodeZenAdapter, OpenCodeGoAdapter, KiloCodeAdapter, ClineAdapter):
            with self.subTest(adapter=cls.__name__), self.assertRaises(AdapterCapabilitiesError):
                request = chat_request(extra={"opencode_session_id": "locus-test"})
                cls().build_request(request, ProviderTarget(base_url="https://gw.example"), NO_AUTH)

    def test_auth_scheme_none_sends_no_authorization(self):
        adapter = KiloCodeAdapter(AggregatorConfig(auth_scheme=AuthScheme.NONE))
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
