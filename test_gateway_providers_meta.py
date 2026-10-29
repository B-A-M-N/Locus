"""Unit tests for the Meta Llama API provider adapter.

Covers: adapter-owned URL composition for every supported base form
(bare host, trailing slash, /v1-suffixed, /compat/v1-suffixed, plus the
config-default fallback), auth-header scheme per AuthScheme (Bearer
forwarded VERBATIM including the real Llama pipe-key format, no
authorization header for AuthScheme.NONE, refusal on a missing credential
for a bearer deployment), capability refusal instead of silent feature
degradation (tools when disabled; reasoning under the default config),
error classification (401 -> AUTH_FAILURE, 429 -> RATE_LIMITED, 5xx ->
OVERLOAD, a 200 whose body lacks choices/data/usage -> PROTOCOL_VIOLATION),
stream interpretation (DONE-sentinel terminal with incomplete=False; an
in-stream error frame is an ERROR event, never a completed stream), usage
provenance (REPORTED vs ESTIMATED), and the capabilities record.

The provider name "meta" IS registered in the registry; the TestMetaRegistry
class below asserts the registry-level contract (resolution, aliases,
provider_names, unknown-name refusal, DEFAULT_PROVIDER unchanged).

All tests are SYNTHETIC; no network is used.
"""

from __future__ import annotations

import json
import unittest

from gateway.providers import (
    UnknownProviderError,
    create,
    get,
    provider_names,
)
from gateway.providers.base import (
    AdapterCapabilitiesError,
    AuthScheme,
    CanonicalRequest,
    FEATURE_REASONING,
    FEATURE_STREAMING,
    FEATURE_TOOLS,
    FEATURE_USAGE_IN_STREAM,
    ProviderCredential,
    ProviderErrorKind,
    ProviderResponse,
    ProviderTarget,
    TranslationMode,
)
from gateway.providers.meta import MetaAdapter, MetaConfig
from gateway.providers.registry import DEFAULT_PROVIDER

TARGET = ProviderTarget(base_url="https://api.llama.example")
CREDENTIAL = ProviderCredential(secret="LLM|607358788850350|nx9.secret")
NO_AUTH = ProviderCredential(secret="")


def chat_request(**overrides):
    payload = overrides.pop("payload", {
        "model": "Llama-3.3-70B-Instruct",
        "messages": [{"role": "user", "content": "hi"}],
    })
    defaults = dict(endpoint="chat", model="Llama-3.3-70B-Instruct", payload=payload)
    defaults.update(overrides)
    return CanonicalRequest(**defaults)


def json_response(status=200, payload=None, headers=None):
    body = json.dumps(payload).encode("utf-8") if payload is not None else b""
    return ProviderResponse(status=status, headers=headers or {}, body=body)


def sse(*frames):
    return [f"data: {frame}\n\n".encode("utf-8") for frame in frames]


def events_of(adapter, chunks):
    return list(adapter.interpret_stream(chunks))


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------


class TestMetaRegistry(unittest.TestCase):
    def test_meta_name_resolves(self):
        self.assertIsInstance(create("meta"), MetaAdapter)

    def test_aliases_resolve_to_meta(self):
        for alias in ("meta", "meta_llama", "llama_api", "llamaapi"):
            self.assertIsInstance(get(alias), MetaAdapter, alias)

    def test_provider_names_contains_meta(self):
        self.assertIn("meta", provider_names())

    def test_unknown_name_raises(self):
        with self.assertRaises(UnknownProviderError):
            get("definitely-not-a-provider")

    def test_default_provider_unchanged(self):
        self.assertEqual(DEFAULT_PROVIDER, "freeinference")


# ---------------------------------------------------------------------------
# URL composition
# ---------------------------------------------------------------------------


class TestMetaUrls(unittest.TestCase):
    def setUp(self):
        self.adapter = MetaAdapter()

    def chat_url(self, base):
        return self.adapter.build_request(
            chat_request(), ProviderTarget(base_url=base), CREDENTIAL
        ).url

    def models_url(self, base):
        return self.adapter.build_request(
            chat_request(endpoint="models"), ProviderTarget(base_url=base), CREDENTIAL
        ).url

    def test_base_with_version(self):
        self.assertEqual(
            self.chat_url("https://api.llama.com/v1"),
            "https://api.llama.com/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("https://api.llama.com/v1"),
            "https://api.llama.com/v1/models",
        )

    def test_base_without_version(self):
        self.assertEqual(
            self.chat_url("https://api.llama.com"),
            "https://api.llama.com/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("https://api.llama.com"),
            "https://api.llama.com/v1/models",
        )

    def test_base_with_trailing_slash(self):
        self.assertEqual(
            self.chat_url("https://api.llama.com/"),
            "https://api.llama.com/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("https://api.llama.com/"),
            "https://api.llama.com/v1/models",
        )

    def test_compat_base_with_version(self):
        self.assertEqual(
            self.chat_url("https://api.llama.com/compat/v1"),
            "https://api.llama.com/compat/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("https://api.llama.com/compat/v1"),
            "https://api.llama.com/compat/v1/models",
        )

    def test_empty_target_falls_back_to_config_base(self):
        req = self.adapter.build_request(
            chat_request(), ProviderTarget(base_url=""), CREDENTIAL
        )
        self.assertEqual(req.url, "https://api.llama.com/v1/chat/completions")


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------


class TestMetaAuth(unittest.TestCase):
    def test_bearer_with_pipe_key_forwarded_verbatim(self):
        adapter = MetaAdapter()
        req = adapter.build_request(chat_request(), TARGET, CREDENTIAL)
        # A Llama API key contains PIPE characters; the secret must cross
        # byte for byte, not mangled or truncated.
        self.assertEqual(req.headers["Authorization"], "Bearer LLM|607358788850350|nx9.secret")

    def test_auth_scheme_none_sends_no_authorization(self):
        adapter = MetaAdapter(MetaConfig(auth_scheme=AuthScheme.NONE))
        req = adapter.build_request(chat_request(), TARGET, NO_AUTH)
        self.assertNotIn("Authorization", req.headers)

    def test_missing_secret_raises_for_bearer(self):
        adapter = MetaAdapter()
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(chat_request(), TARGET, NO_AUTH)

    def test_no_attribution_headers(self):
        # Meta has no referral/title headers; the base default is inherited.
        self.assertEqual(MetaAdapter().outbound_extra_headers(), {})
        req = MetaAdapter().build_request(chat_request(), TARGET, CREDENTIAL)
        self.assertNotIn("HTTP-Referer", req.headers)
        self.assertNotIn("X-OpenRouter-Title", req.headers)


# ---------------------------------------------------------------------------
# Capability refusal
# ---------------------------------------------------------------------------


class TestMetaCapabilityRefusal(unittest.TestCase):
    def test_tools_refused_when_disabled(self):
        adapter = MetaAdapter(MetaConfig(supports_tools=False))
        request = chat_request(payload={
            "model": "Llama-3.3-70B-Instruct",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function", "function": {"name": "f"}}],
        })
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(request, TARGET, CREDENTIAL)

    def test_reasoning_refused_with_default_config(self):
        adapter = MetaAdapter()
        self.assertFalse(adapter.capabilities().has_feature(FEATURE_REASONING))
        request = chat_request(reasoning={"effort": "high"})
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(request, TARGET, CREDENTIAL)


# ---------------------------------------------------------------------------
# Error classification
# ---------------------------------------------------------------------------


class TestMetaErrorClassification(unittest.TestCase):
    def setUp(self):
        self.adapter = MetaAdapter()

    def classify(self, status, payload, headers=None):
        error = self.adapter.classify_error(json_response(status, payload, headers))
        self.assertIsNotNone(error)
        return error

    def test_401_auth_failure(self):
        error = self.classify(401, {
            "error": {"message": "Invalid API key"},
        })
        self.assertEqual(error.kind, ProviderErrorKind.AUTH_FAILURE)

    def test_429_rate_limited(self):
        error = self.classify(429, {
            "error": {"message": "Team rate limit exceeded"},
        }, headers={"retry-after": "3"})
        self.assertEqual(error.kind, ProviderErrorKind.RATE_LIMITED)
        self.assertEqual(error.retry_after, 3)

    def test_5xx_overload(self):
        error = self.classify(503, {
            "error": {"message": "Service unavailable"},
        })
        self.assertEqual(error.kind, ProviderErrorKind.OVERLOAD)

    def test_200_without_choices_data_usage_is_protocol_violation(self):
        error = self.adapter.classify_error(json_response(200, {"ok": True}))
        self.assertIsNotNone(error)
        self.assertEqual(error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)


# ---------------------------------------------------------------------------
# Stream interpretation
# ---------------------------------------------------------------------------


class TestMetaStream(unittest.TestCase):
    def test_done_sentinel_is_terminal_incomplete_false(self):
        adapter = MetaAdapter()
        frame = json.dumps({
            "id": "gen-1",
            "choices": [{
                "index": 0,
                "delta": {"content": "hi"},
                "finish_reason": "stop",
            }],
        })
        events = events_of(adapter, sse(frame, "[DONE]"))
        terminal = [e for e in events if e.kind == "terminal"]
        self.assertEqual(len(terminal), 1)
        self.assertFalse(terminal[0].incomplete)
        self.assertEqual(terminal[0].terminal_kind, "data: [DONE]")
        self.assertEqual(terminal[0].finish_reason, "stop")

    def test_mid_stream_error_frame_is_error_not_completion(self):
        adapter = MetaAdapter()
        frame = json.dumps({
            "id": "gen-1",
            "choices": [{"index": 0, "finish_reason": "error"}],
            "error": {"message": "Rate limit exceeded"},
        })
        events = events_of(adapter, sse(frame))
        kinds = [e.kind for e in events]
        self.assertIn("error", kinds)
        completed = [e for e in events if e.kind == "terminal" and not e.incomplete]
        self.assertEqual(completed, [])

    def test_text_deltas_reach_the_client(self):
        adapter = MetaAdapter()
        frame = json.dumps({
            "choices": [{"delta": {"content": "hello"}, "finish_reason": None}],
        })
        events = events_of(adapter, sse(frame, "[DONE]"))
        self.assertTrue(any(e.kind == "text_delta" and e.text == "hello" for e in events))


# ---------------------------------------------------------------------------
# Usage provenance
# ---------------------------------------------------------------------------


class TestMetaUsage(unittest.TestCase):
    def test_reported_usage(self):
        adapter = MetaAdapter()
        response = json_response(200, {
            "choices": [{"message": {"role": "assistant", "content": "hi"}}],
            "usage": {"prompt_tokens": 11, "completion_tokens": 7},
        })
        usage = adapter.parse_usage(response, request_body=b"hello")
        self.assertEqual(usage.input_tokens.value, 11)
        self.assertEqual(usage.input_tokens.provenance.value, "reported")
        self.assertEqual(usage.output_tokens.value, 7)
        self.assertEqual(usage.output_tokens.provenance.value, "reported")

    def test_estimated_usage_when_absent(self):
        adapter = MetaAdapter()
        response = json_response(200, {
            "choices": [{"message": {"role": "assistant", "content": "hi"}}],
        })
        usage = adapter.parse_usage(response, request_body=b"x" * 8)
        self.assertEqual(usage.input_tokens.provenance.value, "estimated")
        self.assertEqual(usage.output_tokens.provenance.value, "estimated")


# ---------------------------------------------------------------------------
# Capabilities record
# ---------------------------------------------------------------------------


class TestMetaCapabilities(unittest.TestCase):
    def test_capabilities(self):
        caps = MetaAdapter().capabilities()
        self.assertEqual(caps.provider, "meta")
        self.assertEqual(caps.extras["endpoint_path"], "/chat/completions")
        self.assertIsNone(caps.context_window)
        self.assertIn(FEATURE_TOOLS, caps.features)
        self.assertIn(FEATURE_STREAMING, caps.features)
        self.assertIn(FEATURE_USAGE_IN_STREAM, caps.features)
        self.assertNotIn(FEATURE_REASONING, caps.features)
        self.assertEqual(caps.stream_terminal_kinds, ("data: [DONE]",))
        self.assertEqual(caps.translation_mode, TranslationMode.NATIVE_PASSTHROUGH)


if __name__ == "__main__":
    unittest.main()
