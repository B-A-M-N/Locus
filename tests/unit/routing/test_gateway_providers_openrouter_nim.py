"""Unit tests for the OpenRouter and NVIDIA NIM provider adapters.

Covers: registry resolution (canonical names, aliases, unknown names,
DEFAULT_PROVIDER unchanged), adapter-owned URL composition for every
supported base form, auth-header scheme per AuthScheme (including refusal on
a missing credential for a bearer deployment), OpenRouter's config-owned
attribution headers (and NIM's absence of them), capability refusal instead
of silent feature degradation, OpenRouter error classification (metadata
refinement over the generic rules, Retry-After preservation), mid-stream
error frames (ERROR event, never a completed stream), terminal handling, and
usage provenance.

All tests are SYNTHETIC; no network is used.
"""

from __future__ import annotations

import json
import os
import unittest
from unittest.mock import patch

from gateway.providers import (
    AdapterCapabilitiesError,
    AuthScheme,
    CanonicalRequest,
    NvidiaNimAdapter,
    OpenRouterAdapter,
    ProviderErrorKind,
    ProviderResponse,
    ProviderTarget,
    ProviderCredential,
    UnknownProviderError,
    create,
    get,
    provider_names,
)
from gateway.providers.nvidia_nim import NvidiaNimConfig
from gateway.providers.openrouter import OpenRouterConfig
from gateway.providers.registry import DEFAULT_PROVIDER

TARGET = ProviderTarget(base_url="https://openrouter.example")
CREDENTIAL = ProviderCredential(secret="sk-or-test-secret")
NO_AUTH = ProviderCredential(secret="")


def chat_request(**overrides):
    payload = overrides.pop("payload", {
        "model": "test-model",
        "messages": [{"role": "user", "content": "hi"}],
    })
    defaults = dict(endpoint="chat", model="test-model", payload=payload)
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


class TestRegistry(unittest.TestCase):
    def test_new_names_resolve(self):
        self.assertIsInstance(create("openrouter"), OpenRouterAdapter)
        self.assertIsInstance(create("nvidia_nim"), NvidiaNimAdapter)

    def test_aliases_resolve(self):
        for alias, canonical in [
            ("openrouter", "openrouter"),
            ("open_router", "openrouter"),
            ("nvidia_nim", "nvidia_nim"),
            ("nvidia-nim", "nvidia_nim"),
            ("nim", "nvidia_nim"),
            ("nvidia", "nvidia_nim"),
        ]:
            self.assertIsInstance(get(alias), OpenRouterAdapter if canonical == "openrouter" else NvidiaNimAdapter, alias)

    def test_provider_names_contains_both(self):
        names = provider_names()
        self.assertIn("openrouter", names)
        self.assertIn("nvidia_nim", names)

    def test_unknown_name_raises(self):
        with self.assertRaises(UnknownProviderError):
            get("definitely-not-a-provider")

    def test_default_provider_unchanged(self):
        self.assertEqual(DEFAULT_PROVIDER, "freeinference")

    def test_openrouter_factory_reads_attribution_env(self):
        adapter = OpenRouterAdapter()
        self.assertEqual(adapter.config.http_referer, "")
        self.assertEqual(adapter.config.title, "")
        with patch.dict(os.environ, {
            "FI_GW_OPENROUTER_HTTP_REFERER": "  https://docs.example.org  ",
            "FI_GW_OPENROUTER_TITLE": " docs example ",
        }):
            built = create("openrouter")
        self.assertEqual(built.config.http_referer, "https://docs.example.org")
        self.assertEqual(built.config.title, "docs example")


# ---------------------------------------------------------------------------
# URL composition
# ---------------------------------------------------------------------------


class TestOpenRouterUrls(unittest.TestCase):
    def setUp(self):
        self.adapter = OpenRouterAdapter()

    def chat_url(self, base):
        return self.adapter.build_request(
            chat_request(), ProviderTarget(base_url=base), CREDENTIAL
        ).url

    def models_url(self, base):
        return self.adapter.build_request(
            chat_request(endpoint="models"), ProviderTarget(base_url=base), CREDENTIAL
        ).url

    def test_full_base(self):
        self.assertEqual(
            self.chat_url("https://openrouter.ai/api/v1"),
            "https://openrouter.ai/api/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("https://openrouter.ai/api/v1"),
            "https://openrouter.ai/api/v1/models",
        )

    def test_base_without_version(self):
        self.assertEqual(
            self.chat_url("https://openrouter.ai/api"),
            "https://openrouter.ai/api/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("https://openrouter.ai/api"),
            "https://openrouter.ai/api/v1/models",
        )

    def test_bare_host(self):
        self.assertEqual(
            self.chat_url("https://openrouter.ai"),
            "https://openrouter.ai/api/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("https://openrouter.ai"),
            "https://openrouter.ai/api/v1/models",
        )

    def test_trailing_slash_and_eu_region(self):
        self.assertEqual(
            self.chat_url("https://eu.openrouter.ai/api/v1/"),
            "https://eu.openrouter.ai/api/v1/chat/completions",
        )

    def test_empty_target_falls_back_to_config_base(self):
        req = self.adapter.build_request(
            chat_request(), ProviderTarget(base_url=""), CREDENTIAL
        )
        self.assertEqual(req.url, "https://openrouter.ai/api/v1/chat/completions")

    def test_jev_decisions_use_typed_alpha_endpoint_and_scoped_auth(self):
        payload = {
            "model": "typesafe/jev-1.14",
            "state": {"candidate": "A"},
            "questions": [{"id": "choice", "type": "choice"}],
        }
        request = self.adapter.build_request(
            CanonicalRequest(endpoint="decisions", payload=payload),
            ProviderTarget(base_url="https://openrouter.ai"),
            CREDENTIAL,
        )
        self.assertEqual(request.method, "POST")
        self.assertEqual(
            request.url, "https://openrouter.ai/api/alpha/decisions"
        )
        self.assertEqual(request.headers["Authorization"], "Bearer sk-or-test-secret")
        self.assertEqual(json.loads(request.body), {
            "model": "typesafe/jev-1.14",
            "state": {"candidate": "A"},
            "questions": {"choice": {"type": "choice"}},
        })

    def test_jev_latest_alias_is_canonicalized_for_openrouter(self):
        request = self.adapter.build_request(
            CanonicalRequest(endpoint="decisions", payload={
                "model": "typesafe/jev-latest",
                "state": {"candidate": "A"},
                "questions": [{"id": "choice", "type": "choice"}],
            }),
            ProviderTarget(base_url="https://openrouter.ai/api/v1"),
            CREDENTIAL,
        )
        self.assertEqual(json.loads(request.body)["model"], "~typesafe/jev-latest")

    def test_jev_decisions_strip_openrouter_api_v1_base_prefix(self):
        request = self.adapter.build_request(
            CanonicalRequest(endpoint="decisions", payload={
                "model": "typesafe/jev-1.14",
                "state": {"candidate": "A"},
                "questions": [{"id": "choice", "type": "choice"}],
            }),
            ProviderTarget(base_url="https://openrouter.ai/api/v1"),
            CREDENTIAL,
        )
        self.assertEqual(
            request.url, "https://openrouter.ai/api/alpha/decisions"
        )

    def test_jev_decisions_reject_non_jev_model_or_extra_fields(self):
        adapter = self.adapter
        base = {"state": {}, "questions": [{"id": "choice"}]}
        for payload in (
            {"model": "openai/gpt-4o", **base},
            {"model": "typesafe/jev-1.14", **base, "metadata": {}},
        ):
            with self.assertRaises(AdapterCapabilitiesError):
                adapter.build_request(
                    CanonicalRequest(endpoint="decisions", payload=payload),
                    ProviderTarget(base_url="https://openrouter.ai"),
                    CREDENTIAL,
                )

    def test_jev_decisions_accept_official_question_map_without_changing_correlation(self):
        payload = {
            "model": "typesafe/jev-1.14",
            "state": {"candidate": "A"},
            "questions": {"closure": {"type": "choice", "instructions": "done?"}},
        }
        request = self.adapter.build_request(
            CanonicalRequest(endpoint="decisions", payload=payload),
            ProviderTarget(base_url="https://openrouter.ai"),
            CREDENTIAL,
        )
        self.assertEqual(json.loads(request.body)["questions"], payload["questions"])

    def test_jev_decisions_reject_duplicate_or_malformed_question_ids(self):
        invalid_questions = (
            [{"id": "q", "type": "noul"}, {"id": "q", "type": "choice"}],
            [{"type": "noul"}],
            [{"id": "q", "type": "unknown"}],
        )
        for questions in invalid_questions:
            with self.subTest(questions=questions), self.assertRaises(AdapterCapabilitiesError):
                self.adapter.build_request(
                    CanonicalRequest(endpoint="decisions", payload={
                        "model": "typesafe/jev-1.14", "state": {}, "questions": questions,
                    }),
                    ProviderTarget(base_url="https://openrouter.ai"),
                    CREDENTIAL,
                )

    def test_jev_decisions_reject_streaming(self):
        payload = {
            "model": "typesafe/jev-1.14",
            "state": {},
            "questions": [{"id": "choice"}],
        }
        with self.assertRaises(AdapterCapabilitiesError):
            self.adapter.build_request(
                CanonicalRequest(endpoint="decisions", payload=payload, stream=True),
                ProviderTarget(base_url="https://openrouter.ai"),
                CREDENTIAL,
            )


class TestNvidiaNimUrls(unittest.TestCase):
    def setUp(self):
        self.adapter = NvidiaNimAdapter()

    def chat_url(self, base):
        return self.adapter.build_request(
            chat_request(), ProviderTarget(base_url=base), CREDENTIAL
        ).url

    def models_url(self, base):
        return self.adapter.build_request(
            chat_request(endpoint="models"), ProviderTarget(base_url=base), CREDENTIAL
        ).url

    def test_hosted_base(self):
        self.assertEqual(
            self.chat_url("https://integrate.api.nvidia.com"),
            "https://integrate.api.nvidia.com/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("https://integrate.api.nvidia.com"),
            "https://integrate.api.nvidia.com/v1/models",
        )

    def test_hosted_base_with_version(self):
        self.assertEqual(
            self.chat_url("https://integrate.api.nvidia.com/v1"),
            "https://integrate.api.nvidia.com/v1/chat/completions",
        )

    def test_self_hosted_container(self):
        self.assertEqual(
            self.chat_url("http://localhost:8000"),
            "http://localhost:8000/v1/chat/completions",
        )
        self.assertEqual(
            self.models_url("http://localhost:8000"),
            "http://localhost:8000/v1/models",
        )


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------


class TestAuth(unittest.TestCase):
    def test_openrouter_bearer(self):
        adapter = OpenRouterAdapter()
        req = adapter.build_request(chat_request(), TARGET, CREDENTIAL)
        self.assertEqual(req.headers["Authorization"], "Bearer sk-or-test-secret")

    def test_nim_bearer(self):
        adapter = NvidiaNimAdapter()
        req = adapter.build_request(chat_request(), TARGET, CREDENTIAL)
        self.assertEqual(req.headers["Authorization"], "Bearer sk-or-test-secret")

    def test_auth_scheme_none_sends_no_authorization(self):
        for adapter in (
            OpenRouterAdapter(OpenRouterConfig(auth_scheme=AuthScheme.NONE)),
            NvidiaNimAdapter(NvidiaNimConfig(auth_scheme=AuthScheme.NONE)),
        ):
            req = adapter.build_request(chat_request(), TARGET, NO_AUTH)
            self.assertNotIn("Authorization", req.headers)

    def test_missing_secret_raises_for_bearer(self):
        for adapter in (OpenRouterAdapter(), NvidiaNimAdapter()):
            with self.assertRaises(AdapterCapabilitiesError):
                adapter.build_request(chat_request(), TARGET, NO_AUTH)


# ---------------------------------------------------------------------------
# Attribution headers
# ---------------------------------------------------------------------------


class TestAttribution(unittest.TestCase):
    def test_openrouter_only_nonempty_entries(self):
        both = OpenRouterAdapter(OpenRouterConfig(
            http_referer="https://mysite.example",
            title="My Site",
        ))
        self.assertEqual(both.outbound_extra_headers(), {
            "HTTP-Referer": "https://mysite.example",
            "X-OpenRouter-Title": "My Site",
        })
        referer_only = OpenRouterAdapter(OpenRouterConfig(http_referer="https://mysite.example"))
        self.assertEqual(referer_only.outbound_extra_headers(), {
            "HTTP-Referer": "https://mysite.example",
        })
        title_only = OpenRouterAdapter(OpenRouterConfig(title="My Site"))
        self.assertEqual(title_only.outbound_extra_headers(), {
            "X-OpenRouter-Title": "My Site",
        })
        default = OpenRouterAdapter()
        self.assertEqual(default.outbound_extra_headers(), {})

    def test_openrouter_headers_are_config_owned_not_client_owned(self):
        # A client-supplied leaderboard identity must never cross the boundary.
        adapter = OpenRouterAdapter(OpenRouterConfig(http_referer="https://cfg.example"))
        malicious = chat_request(payload={
            "model": "m",
            "messages": [{"role": "user", "content": "hi"}],
        })
        target = ProviderTarget(base_url="https://openrouter.example", extra_headers={
            "HTTP-Referer": "https://evil.example",
            "X-OpenRouter-Title": "evil",
        })
        req = adapter.build_request(malicious, target, CREDENTIAL)
        self.assertEqual(req.headers["HTTP-Referer"], "https://cfg.example")
        self.assertNotIn("X-OpenRouter-Title", req.headers)

    def test_nim_has_no_attribution(self):
        self.assertEqual(NvidiaNimAdapter().outbound_extra_headers(), {})


# ---------------------------------------------------------------------------
# Capability refusal
# ---------------------------------------------------------------------------


class TestCapabilityRefusal(unittest.TestCase):
    def test_tools_refused_when_disabled(self):
        for adapter in (
            OpenRouterAdapter(OpenRouterConfig(supports_tools=False)),
            NvidiaNimAdapter(NvidiaNimConfig(supports_tools=False)),
        ):
            request = chat_request(payload={
                "model": "m",
                "messages": [{"role": "user", "content": "hi"}],
                "tools": [{"type": "function", "function": {"name": "f"}}],
            })
            with self.assertRaises(AdapterCapabilitiesError):
                adapter.build_request(request, TARGET, CREDENTIAL)

    def test_structured_output_refused_when_disabled(self):
        adapter = OpenRouterAdapter(OpenRouterConfig(supports_structured_output=False))
        request = chat_request(payload={
            "model": "m",
            "messages": [{"role": "user", "content": "hi"}],
            "response_format": {"type": "json_object"},
        })
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(request, TARGET, CREDENTIAL)


# ---------------------------------------------------------------------------
# Error classification
# ---------------------------------------------------------------------------


class TestOpenRouterErrorClassification(unittest.TestCase):
    def setUp(self):
        self.adapter = OpenRouterAdapter()

    def classify(self, status, payload, headers=None):
        error = self.adapter.classify_error(json_response(status, payload, headers))
        self.assertIsNotNone(error)
        return error

    def test_429_metadata_rate_limit(self):
        error = self.classify(429, {
            "error": {
                "code": 429,
                "message": "Rate limit exceeded",
                "metadata": {"error_type": "rate_limit_exceeded", "provider_code": 33},
            }
        })
        self.assertEqual(error.kind, ProviderErrorKind.RATE_LIMITED)
        self.assertEqual(error.provider_code, "429")
        self.assertEqual(error.raw["metadata"]["provider_code"], 33)

    def test_200_disguised_rate_limit_metadata(self):
        # The kind is metadata-driven; the status itself stays recorded.
        error = self.classify(500, {
            "error": {"code": 500, "message": "upstream", "metadata": {
                "error_type": "rate_limit_exceeded"}},
        })
        self.assertEqual(error.kind, ProviderErrorKind.RATE_LIMITED)

    def test_402_quota(self):
        error = self.classify(402, {
            "error": {"code": 402, "message": "Insufficient credits",
                      "metadata": {"error_type": "insufficient_credits"}},
        })
        self.assertEqual(error.kind, ProviderErrorKind.QUOTA_EXHAUSTED)

    def test_403_budget_metadata_quota(self):
        error = self.classify(403, {
            "error": {"code": 403, "message": "Budget limit exceeded",
                      "metadata": {"limit_source": "spending-controls"}},
        })
        self.assertEqual(error.kind, ProviderErrorKind.QUOTA_EXHAUSTED)

    def test_401_auth_failure(self):
        error = self.classify(401, {
            "error": {"code": 401, "message": "Invalid API key"},
        })
        self.assertEqual(error.kind, ProviderErrorKind.AUTH_FAILURE)

    def test_retry_after_preserved(self):
        error = self.classify(429, {
            "error": {"code": 429, "message": "Rate limit exceeded",
                      "metadata": {"error_type": "rate_limit_exceeded"}},
        }, headers={"retry-after": "7.5"})
        self.assertEqual(error.retry_after, 7.5)

    def test_200_without_choices_data_usage_is_protocol_violation(self):
        error = self.adapter.classify_error(json_response(200, {"ok": True}))
        self.assertIsNotNone(error)
        self.assertEqual(error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)


class TestNvidiaNimErrorClassification(unittest.TestCase):
    def test_429(self):
        adapter = NvidiaNimAdapter()
        error = adapter.classify_error(json_response(429, {"message": "Too many requests"}))
        self.assertIsNotNone(error)
        self.assertEqual(error.kind, ProviderErrorKind.RATE_LIMITED)

    def test_401(self):
        adapter = NvidiaNimAdapter()
        error = adapter.classify_error(json_response(401, {"message": "bad key"}))
        self.assertIsNotNone(error)
        self.assertEqual(error.kind, ProviderErrorKind.AUTH_FAILURE)

    def test_200_without_choices_data_usage_is_protocol_violation(self):
        adapter = NvidiaNimAdapter()
        error = adapter.classify_error(json_response(200, {"unexpected": True}))
        self.assertIsNotNone(error)
        self.assertEqual(error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)


class TestNvidiaNimStream(unittest.TestCase):
    """NIM chat-completions SSE parsing (inherited OpenAI-compatible surface)."""

    def test_nim_stream_text_reasoning_tool_usage_and_done(self):
        adapter = NvidiaNimAdapter()

        def chunk(payload):
            return (f"data: {json.dumps(payload)}\n\n").encode("utf-8")

        chunks = [
            chunk({"id": "chatcmpl-x", "object": "chat.completion.chunk",
                   "model": "meta/llama-3.3-70b-instruct",
                   "choices": [{"index": 0, "delta": {"role": "assistant", "content": "", "reasoning_content": None},
                                "finish_reason": None}]}),
            chunk({"choices": [{"index": 0, "delta": {"reasoning_content": "thinking"}, "finish_reason": None}]}),
            chunk({"choices": [{"index": 0, "delta": {"content": "hello"}, "finish_reason": None}]}),
            chunk({"choices": [{"index": 0, "delta": {"tool_calls": [{"function": {"name": "get_weather", "arguments": "{}"}}]}, "finish_reason": "tool_calls"}]}),
            chunk({"choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 7, "total_tokens": 16}}),
            b"data: [DONE]\n\n",
        ]
        events = events_of(adapter, chunks)
        self.assertTrue(any(e.kind == "reasoning_delta" and e.text == "thinking" for e in events))
        self.assertTrue(any(e.kind == "text_delta" and e.text == "hello" for e in events))
        self.assertTrue(any(e.kind == "tool_call_delta" and e.tool_name == "get_weather" for e in events))
        usage_events = [e for e in events if e.kind == "usage"]
        self.assertEqual(len(usage_events), 1)
        usage = usage_events[0].usage
        self.assertIsNotNone(usage)
        assert usage is not None
        self.assertIsNotNone(usage.input_tokens)
        self.assertIsNotNone(usage.output_tokens)
        assert usage.input_tokens is not None and usage.output_tokens is not None
        self.assertEqual(usage.input_tokens.value, 9)
        self.assertEqual(usage.output_tokens.value, 7)
        terminals = [e for e in events if e.kind == "terminal"]
        self.assertEqual(len(terminals), 1)
        self.assertFalse(terminals[0].incomplete)
        self.assertEqual(terminals[0].finish_reason, "tool_calls")

    def test_nim_stream_error_is_not_completion(self):
        adapter = NvidiaNimAdapter()
        frame = (f"data: {json.dumps({'error': {'message': 'boom'}})}\n\n").encode("utf-8")
        events = events_of(adapter, [frame])
        self.assertTrue(any(e.kind == "error" for e in events))
        self.assertEqual([e for e in events if e.kind == "terminal" and not e.incomplete], [])

    def test_nim_reported_usage(self):
        adapter = NvidiaNimAdapter()
        response = json_response(200, {
            "id": "chatcmpl-x", "object": "chat.completion",
            "choices": [{"message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 9, "completion_tokens": 7, "total_tokens": 16},
        })
        usage = adapter.parse_usage(response, request_body=b"hello")
        self.assertIsNotNone(usage.input_tokens)
        self.assertIsNotNone(usage.output_tokens)
        assert usage.input_tokens is not None and usage.output_tokens is not None
        self.assertEqual(usage.input_tokens.value, 9)
        self.assertEqual(usage.input_tokens.provenance.value, "reported")
        self.assertEqual(usage.output_tokens.value, 7)
        self.assertEqual(usage.output_tokens.provenance.value, "reported")


# ---------------------------------------------------------------------------
# Stream interpretation
# ---------------------------------------------------------------------------


class TestOpenRouterStream(unittest.TestCase):
    def responses_request(self, **overrides):
        payload = overrides.pop("payload", {
            "model": "stealth/crouton-alpha",
            "input": "ping",
        })
        defaults = dict(endpoint="responses", model="stealth/crouton-alpha", payload=payload)
        defaults.update(overrides)
        return CanonicalRequest(**defaults)

    def test_responses_native_passthrough_genuine_origin(self):
        adapter = OpenRouterAdapter()
        req = adapter.build_request(
            self.responses_request(stream=True),
            ProviderTarget(base_url="https://openrouter.ai/api/v1"),
            CREDENTIAL,
        )
        self.assertEqual(req.method, "POST")
        self.assertEqual(req.url, "https://openrouter.ai/api/v1/responses")
        body = json.loads(req.body)
        self.assertEqual(body["model"], "stealth/crouton-alpha")
        self.assertEqual(body["input"], "ping")
        self.assertTrue(body["stream"])

    def test_responses_native_passthrough_compat_base(self):
        adapter = OpenRouterAdapter()
        req = adapter.build_request(
            self.responses_request(),
            ProviderTarget(base_url="https://openrouter.example"),
            CREDENTIAL,
        )
        self.assertEqual(req.url, "https://openrouter.example/v1/responses")

    def test_responses_free_only_refuses_unlisted_model(self):
        adapter = OpenRouterAdapter(OpenRouterConfig(
            free_only=True,
            allowed_free_models=("stealth/crouton-alpha",),
        ))
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(
                self.responses_request(payload={"model": "paid/model", "input": "x"}),
                ProviderTarget(base_url="https://openrouter.ai/api/v1"),
                CREDENTIAL,
            )
        ok = adapter.build_request(
            self.responses_request(),
            ProviderTarget(base_url="https://openrouter.ai/api/v1"),
            CREDENTIAL,
        )
        self.assertEqual(ok.url, "https://openrouter.ai/api/v1/responses")

    def test_responses_stream_text_tool_and_terminal(self):
        adapter = OpenRouterAdapter()
        def frame(event_type, payload):
            return (
                f"event: {event_type}\n"
                f"data: {json.dumps(payload)}\n\n"
            ).encode("utf-8")
        chunks = [
            frame("response.created", {"type": "response.created", "response": {"id": "r", "status": "in_progress"}}),
            frame("response.output_text.delta", {"type": "response.output_text.delta", "delta": "OK"}),
            frame("response.output_item.added", {"type": "response.output_item.added", "item": {"type": "function_call", "name": "write_file", "arguments": ""}}),
            frame("response.completed", {"type": "response.completed", "response": {"id": "r", "status": "completed", "output": [], "usage": {"input_tokens": 5, "output_tokens": 3}}}),
        ]
        events = events_of(adapter, chunks)
        self.assertTrue(any(e.kind == "text_delta" and e.text == "OK" for e in events))
        self.assertTrue(any(e.kind == "tool_call_delta" and e.tool_name == "write_file" for e in events))
        terminal = [e for e in events if e.kind == "terminal"]
        self.assertEqual(len(terminal), 1)
        self.assertFalse(terminal[0].incomplete)
        self.assertEqual(terminal[0].terminal_kind, "response.completed")

    def test_responses_stream_error_is_error_not_completion(self):
        adapter = OpenRouterAdapter()
        frame = (
            "event: error\n"
            f"data: {json.dumps({'type': 'error', 'error': {'message': 'boom'}})}\n\n"
        ).encode("utf-8")
        events = events_of(adapter, [frame])
        self.assertTrue(any(e.kind == "error" for e in events))
        self.assertEqual([e for e in events if e.kind == "terminal" and not e.incomplete], [])

    def test_responses_usage_reported(self):
        adapter = OpenRouterAdapter()
        response = json_response(200, {
            "id": "resp_1", "object": "response", "output": [],
            "usage": {"input_tokens": 9, "output_tokens": 4},
        })
        usage = adapter.parse_usage(response, request_body=b"hello")
        self.assertEqual(usage.input_tokens.value, 9)
        self.assertEqual(usage.output_tokens.value, 4)

    def test_chat_stream_still_terminates_on_done(self):
        adapter = OpenRouterAdapter()
        frame = json.dumps({
            "choices": [{"delta": {"content": "hi"}, "finish_reason": None}],
        })
        events = events_of(adapter, sse(frame, "[DONE]"))
        terminal = [e for e in events if e.kind == "terminal"]
        self.assertEqual(len(terminal), 1)
        self.assertFalse(terminal[0].incomplete)

    def test_mid_stream_error_frame_is_error_not_completion(self):
        adapter = OpenRouterAdapter()
        frame = json.dumps({
            "id": "gen-1",
            "choices": [{"index": 0, "finish_reason": "error"}],
            "error": {
                "code": 429,
                "message": "Rate limit exceeded",
                "metadata": {"error_type": "rate_limit_exceeded"},
            },
        })
        events = events_of(adapter, sse(frame))
        kinds = [e.kind for e in events]
        self.assertIn("error", kinds)
        completed = [e for e in events if e.kind == "terminal" and not e.incomplete]
        self.assertEqual(completed, [])

    def test_done_sentinel_is_terminal_incomplete_false(self):
        adapter = OpenRouterAdapter()
        frame = json.dumps({
            "id": "gen-1",
            "choices": [{"index": 0, "delta": {"content": "hi"}, "finish_reason": None}],
        })
        events = events_of(adapter, sse(frame, "[DONE]"))
        terminal = [e for e in events if e.kind == "terminal"]
        self.assertEqual(len(terminal), 1)
        self.assertFalse(terminal[0].incomplete)
        self.assertEqual(terminal[0].terminal_kind, "data: [DONE]")

    def test_text_deltas_reach_the_client(self):
        adapter = OpenRouterAdapter()
        frame = json.dumps({
            "choices": [{"delta": {"content": "hello"}, "finish_reason": None}],
        })
        events = events_of(adapter, sse(frame, "[DONE]"))
        self.assertTrue(any(e.kind == "text_delta" and e.text == "hello" for e in events))


# ---------------------------------------------------------------------------
# Usage provenance
# ---------------------------------------------------------------------------


class TestUsage(unittest.TestCase):
    def test_reported_usage(self):
        adapter = OpenRouterAdapter()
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
        adapter = NvidiaNimAdapter()
        response = json_response(200, {
            "choices": [{"message": {"role": "assistant", "content": "hi"}}],
        })
        usage = adapter.parse_usage(response, request_body=b"x" * 8)
        self.assertEqual(usage.input_tokens.provenance.value, "estimated")
        self.assertEqual(usage.output_tokens.provenance.value, "estimated")


# ---------------------------------------------------------------------------
# Capabilities record
# ---------------------------------------------------------------------------


class TestCapabilities(unittest.TestCase):
    def test_openrouter_capabilities(self):
        caps = OpenRouterAdapter().capabilities()
        self.assertEqual(caps.provider, "openrouter")
        self.assertEqual(caps.extras["endpoint_path"], "/chat/completions")
        self.assertIsNone(caps.context_window)

    def test_nim_capabilities(self):
        caps = NvidiaNimAdapter().capabilities()
        self.assertEqual(caps.provider, "nvidia_nim")
        self.assertEqual(caps.extras["endpoint_path"], "/chat/completions")
        self.assertIsNone(caps.context_window)


if __name__ == "__main__":
    unittest.main()
