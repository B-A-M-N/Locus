"""Focused unit tests for the gateway.providers abstraction (Phase 3:
provider adapters).

Covers: per-adapter request serialization (method/url/headers/body, including
the exact auth-header scheme per provider), outbound hygiene (no X-Locus-* /
cookie / Proxy-Authorization headers ever sent upstream), error normalization
into ProviderErrorKind, protocol-violation detection on malformed 200 bodies,
usage extraction with REPORTED vs ESTIMATED provenance, per-adapter stream
terminal-event detection (including incomplete streams), capability refusal
instead of silent feature degradation, and the registry (resolution, unknown
names, per-provider capabilities).

All stream tests feed SYNTHETIC chunk sequences; no network is used.
"""

from __future__ import annotations

import json
import unittest

from gateway.providers import (
    AdapterCapabilitiesError,
    AnthropicAdapter,
    AuthScheme,
    CanonicalRequest,
    LlamaCppAdapter,
    OllamaAdapter,
    OpenAIAdapter,
    OpenAICompatibleAdapter,
    ProviderErrorKind,
    ProviderResponse,
    ProviderRequest,
    ProviderTarget,
    ProviderCredential,
    TranslationMode,
    UnknownProviderError,
    capabilities_for,
    capabilities_table,
    create,
    get,
    provider_names,
)
from gateway.providers.freeinference import FreeInferenceAdapter
from gateway.providers.registry import DEFAULT_PROVIDER
from gateway.providers.base import join_upstream_url as base_join_upstream_url
from gateway.routing import join_upstream_url as routing_join_upstream_url
from gateway.providers.headers import resolve_outbound_credential_headers
from gateway.security.endpoint_policy import CredentialPolicy


class TestURLJoining(unittest.TestCase):
    def test_one_routing_owner_preserves_provider_root_compatibility(self):
        self.assertIs(base_join_upstream_url, routing_join_upstream_url)
        self.assertEqual(
            routing_join_upstream_url("https://api.example/v1", "/v1/chat"),
            "https://api.example/v1/chat")
        self.assertEqual(
            routing_join_upstream_url(
                "https://api.example/anthropic", "/anthropic/v1/messages"),
            "https://api.example/anthropic/v1/messages")
        with self.assertRaises(ValueError):
            routing_join_upstream_url(
                "https://api.example/v1", "https://evil.example")

def _header_ci(headers, name):
    """Case-insensitive header lookup.

    The shared outbound builder emits legacy ``_forward`` header casing
    (``X-Api-Key``); header names are case-insensitive on the wire, so
    assertions must not pin dict-key case.
    """
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    raise KeyError(name)


TARGET = ProviderTarget(base_url="https://upstream.example")
CREDENTIAL = ProviderCredential(secret="sk-test-secret")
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
    if isinstance(payload, (bytes, bytearray)):
        body = bytes(payload)  # raw (non-JSON) bodies, e.g. Cloudflare edge text
    elif payload is not None:
        body = json.dumps(payload).encode("utf-8")
    else:
        body = b""
    return ProviderResponse(status=status, headers=headers or {}, body=body)


def sse(*frames):
    """Synthetic SSE byte chunks from data-payload strings."""
    chunks = []
    for frame in frames:
        chunks.append(f"data: {frame}\n\n".encode("utf-8"))
    return chunks


def events_of(adapter, chunks):
    return list(adapter.interpret_stream(chunks))


# ---------------------------------------------------------------------------
# Request building: method/url/headers/body + auth scheme per provider
# ---------------------------------------------------------------------------


class TestRequestBuilding(unittest.TestCase):
    def test_openai_compatible_bearer_by_default(self):
        adapter = OpenAICompatibleAdapter()
        req = adapter.build_request(chat_request(), TARGET, CREDENTIAL)
        self.assertEqual(req.method, "POST")
        self.assertEqual(req.url, "https://upstream.example/v1/chat/completions")
        self.assertEqual(req.headers["Authorization"], "Bearer sk-test-secret")
        self.assertNotIn("x-api-key", req.headers)
        body = json.loads(req.body)
        self.assertEqual(body["model"], "test-model")
        self.assertEqual(req.headers["Content-Length"], str(len(req.body)))

    def test_openai_compatible_x_api_key_mode(self):
        adapter = OpenAICompatibleAdapter()
        adapter.config = type(adapter.config)(auth_scheme=AuthScheme.X_API_KEY)
        req = adapter.build_request(chat_request(), TARGET, CREDENTIAL)
        self.assertEqual(_header_ci(req.headers, "x-api-key"), "sk-test-secret")
        self.assertNotIn("Authorization", req.headers)

    def test_openai_native_bearer_and_responses_path(self):
        adapter = OpenAIAdapter()
        req = adapter.build_request(chat_request(endpoint="responses"), TARGET, CREDENTIAL)
        self.assertEqual(req.url, "https://upstream.example/v1/responses")
        self.assertEqual(req.headers["Authorization"], "Bearer sk-test-secret")
        body = json.loads(req.body)
        self.assertIn("model", body)

    def test_openai_native_translates_response_format_to_text_format(self):
        adapter = OpenAIAdapter()
        req = adapter.build_request(
            chat_request(
                endpoint="responses",
                response_format={"type": "json_schema", "json_schema": {"name": "x"}},
            ),
            TARGET, CREDENTIAL,
        )
        body = json.loads(req.body)
        self.assertEqual(
            body["text"]["format"]["type"], "json_schema"
        )
        self.assertNotIn("response_format", body)

    def test_anthropic_x_api_key_and_version_header(self):
        adapter = AnthropicAdapter()
        req = adapter.build_request(
            chat_request(endpoint="messages"), TARGET, CREDENTIAL
        )
        self.assertEqual(req.method, "POST")
        self.assertEqual(req.url, "https://upstream.example/v1/messages")
        self.assertEqual(_header_ci(req.headers, "x-api-key"), "sk-test-secret")
        self.assertEqual(req.headers["anthropic-version"], "2023-06-01")
        self.assertNotIn("Authorization", req.headers)

    def test_anthropic_missing_secret_raises_for_x_api_key(self):
        # Restored strict contract (P0-02): a secret-requiring
        # scheme refuses pre-dispatch when no managed secret exists
        # and the caller supplied no credential of its own. The
        # adapter must never invent a credential, and an empty
        # managed secret never satisfies the requirement -- so the
        # request is refused with zero upstream contact instead of
        # being dispatched anonymously for the upstream to 401.
        adapter = AnthropicAdapter()
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(
                chat_request(endpoint="messages"), TARGET, NO_AUTH
            )

    def test_anthropic_forwards_client_credential_without_managed_secret(
        self,
    ):
        # Explicit passthrough still works: with no managed secret,
        # a caller-supplied credential IS the upstream identity and
        # is forwarded verbatim under the scheme header.
        adapter = AnthropicAdapter()
        req = adapter.build_request(
            chat_request(
                endpoint="messages",
                client_headers={"x-api-key": "client-key-001"},
            ),
            TARGET,
            NO_AUTH,
        )
        self.assertEqual(_header_ci(req.headers, "x-api-key"),
                         "client-key-001")

    def test_ollama_no_auth_header(self):
        adapter = OllamaAdapter()
        req = adapter.build_request(chat_request(), TARGET, NO_AUTH)
        self.assertEqual(req.url, "https://upstream.example/api/chat")
        self.assertNotIn("Authorization", req.headers)
        self.assertNotIn("x-api-key", req.headers)

    def test_ollama_translates_json_schema_response_format(self):
        adapter = OllamaAdapter()
        schema = {"type": "object"}
        req = adapter.build_request(
            chat_request(
                response_format={"type": "json_schema", "json_schema": {"schema": schema}}
            ),
            TARGET, NO_AUTH,
        )
        self.assertEqual(json.loads(req.body)["format"], schema)

    def test_ollama_refuses_untranslatable_response_format(self):
        adapter = OllamaAdapter()
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(
                chat_request(response_format={"type": "json_object"}),
                TARGET, NO_AUTH,
            )

    def test_llama_cpp_no_auth_header(self):
        adapter = LlamaCppAdapter()
        req = adapter.build_request(chat_request(), TARGET, NO_AUTH)
        self.assertEqual(req.url, "https://upstream.example/v1/chat/completions")
        self.assertNotIn("Authorization", req.headers)
        self.assertNotIn("x-api-key", req.headers)

    def test_freeinference_bearer_on_both_families(self):
        adapter = FreeInferenceAdapter()
        openai_req = adapter.build_request(chat_request(), TARGET, CREDENTIAL)
        self.assertEqual(openai_req.url, "https://upstream.example/v1/chat/completions")
        self.assertEqual(openai_req.headers["Authorization"], "Bearer sk-test-secret")
        self.assertEqual(
            openai_req.headers["User-Agent"],
            "Locus/1.0 (BAMNLABS GATEWAY)",
        )
        anthropic_req = adapter.build_request(
            chat_request(endpoint="messages"), TARGET, CREDENTIAL
        )
        self.assertEqual(anthropic_req.url, "https://upstream.example/v1/messages")
        self.assertEqual(anthropic_req.headers["Authorization"], "Bearer sk-test-secret")
        self.assertEqual(
            anthropic_req.headers["User-Agent"],
            "Locus/1.0 (BAMNLABS GATEWAY)",
        )

    def test_freeinference_models_get_request(self):
        adapter = FreeInferenceAdapter()
        req = adapter.build_request(
            chat_request(endpoint="models", payload={}), TARGET, CREDENTIAL
        )
        self.assertEqual(req.method, "GET")
        self.assertEqual(req.url, "https://upstream.example/v1/models")
        self.assertEqual(req.body, b"")
        self.assertEqual(
            req.headers["User-Agent"],
            "Locus/1.0 (BAMNLABS GATEWAY)",
        )


# ---------------------------------------------------------------------------
# Outbound hygiene: no gateway control headers, cookies, proxy auth
# ---------------------------------------------------------------------------


class TestOutboundHygiene(unittest.TestCase):
    DIRTY_HEADERS = {
        "X-Locus-Gateway-Status-Key": "status-secret",
        "X-Locus-Request-Intent": "primary",
        "X-Locus-Gateway-Request-ID": "req-123",
        "X-FI-Gateway-Status-Key": "status-secret",
        "X-FI-Request-Intent": "primary",
        "X-FI-Gateway-Request-ID": "req-123",
        "Cookie": "session=steal",
        "Proxy-Authorization": "Basic attacker",
        "Authorization": "Bearer client-key",
        "x-api-key": "client-key",
        "Transfer-Encoding": "chunked",
        "Connection": "keep-alive",
    }

    FORBIDDEN = {
        "x-locus-gateway-status-key", "x-locus-request-intent",
        "x-locus-gateway-request-id",
        "x-fi-gateway-status-key", "x-fi-request-intent", "x-fi-gateway-request-id",
        "cookie", "proxy-authorization", "authorization", "x-api-key",
        "transfer-encoding",
    }

    def assert_clean(self, headers, adapter=None, credential=None):
        """Auth-scheme-aware outbound hygiene.

        Forbidden headers must never reach upstream EXCEPT the adapter's OWN
        auth header, which must carry the adapter's credential, never the
        client's dirty value.
        """
        sent = {name.lower() for name in headers}
        leaked = sent & self.FORBIDDEN - {"authorization", "x-api-key"}
        self.assertEqual(leaked, set(), f"forbidden headers leaked upstream: {leaked}")
        # The shared builder always emits the gateway-managed
        # `Connection: close` (legacy _forward bytes). A dirty client or
        # target-configured value must never survive.
        for name, value in headers.items():
            if name.lower() == "connection":
                self.assertEqual(
                    value, "close",
                    f"attacker-controlled Connection reached upstream: {value!r}")
        name = adapter.name if adapter else ""
        if name in ("openai_compatible", "openai", "freeinference"):
            # Bearer-scheme providers: own credential in, dirty key out.
            self.assertIn("authorization", sent)
            self.assertEqual(headers["Authorization"], f"Bearer {credential.secret}")
            self.assertNotEqual(
                headers["Authorization"].lower(), "bearer client-key")
            self.assertNotIn("x-api-key", sent)
        elif name == "anthropic":
            self.assertNotIn("authorization", sent)
            self.assertIn("x-api-key", sent)
            self.assertEqual(_header_ci(headers, "x-api-key"), credential.secret)
            self.assertNotEqual(_header_ci(headers, "x-api-key"), "client-key")
        else:
            # no-auth local engines: neither credential header at all
            self.assertNotIn("authorization", sent)
            self.assertNotIn("x-api-key", sent)

    def test_no_dirty_header_reaches_any_upstream(self):
        dirty_target = ProviderTarget(base_url="https://upstream.example", extra_headers=self.DIRTY_HEADERS)
        cases = [
            (OpenAICompatibleAdapter(), CREDENTIAL, chat_request()),
            (OpenAIAdapter(), CREDENTIAL, chat_request(endpoint="responses")),
            (AnthropicAdapter(), CREDENTIAL, chat_request(endpoint="messages")),
            (OllamaAdapter(), NO_AUTH, chat_request()),
            (LlamaCppAdapter(), NO_AUTH, chat_request()),
            (FreeInferenceAdapter(), CREDENTIAL, chat_request()),
        ]
        for adapter, credential, request in cases:
            with self.subTest(adapter=adapter.name):
                req = adapter.build_request(request, dirty_target, credential)
                self.assert_clean(req.headers, adapter=adapter, credential=credential)

    def test_anthropic_sends_only_its_own_x_api_key(self):
        dirty_target = ProviderTarget(base_url="https://upstream.example", extra_headers=self.DIRTY_HEADERS)
        adapter = AnthropicAdapter()
        req = adapter.build_request(chat_request(endpoint="messages"), dirty_target, CREDENTIAL)
        self.assertEqual(_header_ci(req.headers, "x-api-key"), "sk-test-secret")
        self.assertNotIn("Authorization", req.headers)
        self.assertNotIn("cookie", {k.lower() for k in req.headers})
        self.assertNotIn("proxy-authorization", {k.lower() for k in req.headers})

    def test_local_engines_send_no_credential_header_at_all(self):
        for adapter in (OllamaAdapter(), LlamaCppAdapter()):
            with self.subTest(adapter=adapter.name):
                req = adapter.build_request(chat_request(), TARGET, NO_AUTH)
                sent = {name.lower() for name in req.headers}
                self.assertNotIn("authorization", sent)
                self.assertNotIn("x-api-key", sent)

    def test_endpoint_policy_none_strips_managed_and_caller_credentials(self):
        headers = resolve_outbound_credential_headers(
            scheme=AuthScheme.NONE,
            client_headers={"Authorization": "Bearer caller", "x-api-key": "caller"},
            credential_secret="managed-secret",
            body_length=0,
            endpoint_credential_policy=CredentialPolicy.NONE,
        )
        lowered = {name.lower() for name in headers}
        self.assertNotIn("authorization", lowered)
        self.assertNotIn("x-api-key", lowered)

    def test_endpoint_policy_none_cannot_use_caller_auth_to_satisfy_provider_scheme(self):
        with self.assertRaises(AdapterCapabilitiesError):
            resolve_outbound_credential_headers(
                scheme=AuthScheme.BEARER,
                client_headers={"Authorization": "Bearer caller"},
                credential_secret="",
                body_length=0,
                endpoint_credential_policy=CredentialPolicy.NONE,
            )

    def test_endpoint_policy_provider_uses_managed_credential(self):
        headers = resolve_outbound_credential_headers(
            scheme=AuthScheme.BEARER,
            client_headers={"Authorization": "Bearer caller"},
            credential_secret="managed-secret",
            body_length=0,
            endpoint_credential_policy=CredentialPolicy.PROVIDER,
        )
        self.assertEqual(headers.get("Authorization"), "Bearer managed-secret")

    def test_unknown_endpoint_credential_policy_fails_closed(self):
        with self.assertRaises(AdapterCapabilitiesError):
            resolve_outbound_credential_headers(
                scheme=AuthScheme.BEARER,
                client_headers={"Authorization": "Bearer caller"},
                credential_secret="managed-secret",
                body_length=0,
                endpoint_credential_policy="provider-or-anonymous",
            )


# ---------------------------------------------------------------------------
# Error normalization
# ---------------------------------------------------------------------------


class TestErrorNormalization(unittest.TestCase):
    def test_openai_invalid_api_key_is_auth_failure(self):
        adapter = OpenAICompatibleAdapter()
        response = json_response(401, {"error": {"code": "invalid_api_key", "message": "bad key"}})
        error = adapter.classify_error(response)
        self.assertEqual(error.kind, ProviderErrorKind.AUTH_FAILURE)

    def test_openai_429_is_rate_limited_with_retry_after(self):
        adapter = OpenAICompatibleAdapter()
        response = json_response(
            429, {"error": {"code": "rate_limit_exceeded", "message": "rate limit"}},
            headers={"Retry-After": "12"},
        )
        error = adapter.classify_error(response)
        self.assertEqual(error.kind, ProviderErrorKind.RATE_LIMITED)
        self.assertEqual(error.retry_after, 12.0)

    def test_openai_quota_and_overload(self):
        adapter = OpenAICompatibleAdapter()
        quota = adapter.classify_error(
            json_response(429, {"error": {"code": "insufficient_quota"}}))
        self.assertEqual(quota.kind, ProviderErrorKind.QUOTA_EXHAUSTED)
        overload = adapter.classify_error(
            json_response(503, {"error": {"code": "server_error", "message": "overloaded"}}))
        self.assertEqual(overload.kind, ProviderErrorKind.OVERLOAD)

    def test_anthropic_overloaded_error_is_overload(self):
        adapter = AnthropicAdapter()
        response = json_response(
            529, {"type": "error", "error": {"type": "overloaded_error", "message": "overloaded"}})
        error = adapter.classify_error(response)
        self.assertEqual(error.kind, ProviderErrorKind.OVERLOAD)

    def test_anthropic_authentication_error(self):
        adapter = AnthropicAdapter()
        response = json_response(
            401, {"type": "error", "error": {"type": "authentication_error", "message": "invalid x-api-key"}})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.AUTH_FAILURE)

    def test_anthropic_rate_limit_error(self):
        adapter = AnthropicAdapter()
        response = json_response(
            429, {"type": "error", "error": {"type": "rate_limit_error", "message": "Number of requests"}})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.RATE_LIMITED)

    def test_ollama_model_not_found_is_invalid_request(self):
        adapter = OllamaAdapter()
        response = json_response(404, {"error": "model 'x' not found, try pulling it first"})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.INVALID_REQUEST)

    def test_llama_cpp_error_shape_normalized(self):
        adapter = LlamaCppAdapter()
        # llama.cpp's own shape: a bare-string error
        response = json_response(400, {"error": "invalid grammar"})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.INVALID_REQUEST)
        # and the 503 slot-exhaustion case
        busy = json_response(503, {"error": {"message": "slot unavailable", "type": "server_error"}})
        self.assertEqual(adapter.classify_error(busy).kind, ProviderErrorKind.OVERLOAD)

    def test_freeinference_edge_rejection_is_fi_specific(self):
        adapter = FreeInferenceAdapter()
        response = json_response(
            403, b"error code: 1010", headers={"Server": "cloudflare"})
        error = adapter.classify_error(response)
        self.assertEqual(error.kind, ProviderErrorKind.EDGE_REJECTION)
        # NOT universal: no other adapter classifies edge rejections.
        for other in (OpenAICompatibleAdapter(), AnthropicAdapter(), OllamaAdapter()):
            with self.subTest(adapter=other.name):
                classified = other.classify_error(response)
                self.assertNotEqual(
                    classified.kind, ProviderErrorKind.EDGE_REJECTION)

    def test_freeinference_route_exhaustion_is_overload_with_signal(self):
        adapter = FreeInferenceAdapter()
        response = json_response(
            503, {"error": {"code": "AllCircuitsOpenError", "message": "all provider circuits are open"}})
        error = adapter.classify_error(response)
        self.assertEqual(error.kind, ProviderErrorKind.OVERLOAD)
        self.assertTrue(adapter.adaptive_signal_snapshot()["route_exhausted"])

    def test_freeinference_rate_limit_scope_signal(self):
        adapter = FreeInferenceAdapter()
        response = json_response(
            429, {"error": {"code": "rate_limited", "message": "slow down", "scope": "model"}})
        self.assertEqual(adapter.classify_error(response).kind, ProviderErrorKind.RATE_LIMITED)
        self.assertEqual(adapter.adaptive_signal_snapshot()["rate_limit_scope"], "model")


# ---------------------------------------------------------------------------
# Protocol violation on malformed 200 bodies (rule 4)
# ---------------------------------------------------------------------------


class TestProtocolViolation(unittest.TestCase):
    def test_openai_compatible_200_without_choices_is_violation(self):
        adapter = OpenAICompatibleAdapter()
        response = json_response(200, {"unexpected": "shape"})
        error = adapter.classify_error(response)
        self.assertEqual(error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)

    def test_openai_compatible_valid_success_is_none(self):
        adapter = OpenAICompatibleAdapter()
        response = json_response(200, {
            "choices": [{"message": {"role": "assistant", "content": "hi"}}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2},
        })
        self.assertIsNone(adapter.classify_error(response))

    def test_openai_responses_200_without_output_is_violation(self):
        adapter = OpenAIAdapter()
        response = json_response(200, {"nonsense": True})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.PROTOCOL_VIOLATION)

    def test_anthropic_200_without_message_is_violation(self):
        adapter = AnthropicAdapter()
        response = json_response(200, {"choices": [{"message": "openai-shaped"}]})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.PROTOCOL_VIOLATION)

    def test_anthropic_valid_message_is_none(self):
        adapter = AnthropicAdapter()
        response = json_response(200, {
            "type": "message",
            "content": [{"type": "text", "text": "hi"}],
        })
        self.assertIsNone(adapter.classify_error(response))

    def test_ollama_200_without_message_is_violation(self):
        adapter = OllamaAdapter()
        response = json_response(200, {"unrelated": True})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.PROTOCOL_VIOLATION)

    def test_llama_cpp_200_unrecognized_is_violation(self):
        adapter = LlamaCppAdapter()
        response = json_response(200, {"random": "body"})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.PROTOCOL_VIOLATION)

    def test_freeinference_200_mismatched_family_is_violation(self):
        adapter = FreeInferenceAdapter()
        response = json_response(200, {"totally": "different"})
        self.assertEqual(
            adapter.classify_error(response).kind, ProviderErrorKind.PROTOCOL_VIOLATION)


# ---------------------------------------------------------------------------
# Usage extraction with provenance
# ---------------------------------------------------------------------------


class TestUsageExtraction(unittest.TestCase):
    def test_openai_compliant_reported_usage_with_cache(self):
        adapter = OpenAICompatibleAdapter()
        response = json_response(200, {
            "choices": [],
            "usage": {
                "prompt_tokens": 100, "completion_tokens": 20,
                "prompt_tokens_details": {"cached_tokens": 40},
            },
        })
        usage = adapter.parse_usage(response, request=chat_request(), request_body=b"x" * 64)
        self.assertEqual(usage.input_tokens.value, 100)
        self.assertEqual(usage.input_tokens.provenance.value, "reported")
        self.assertEqual(usage.output_tokens.value, 20)
        self.assertEqual(usage.cached_input_tokens.value, 40)
        self.assertEqual(usage.cached_input_tokens.provenance.value, "reported")

    def test_estimated_when_provider_reports_nothing(self):
        for adapter, kwargs in (
            (OpenAICompatibleAdapter(), {}),
            (OpenAIAdapter(), {}),
            (AnthropicAdapter(), {}),
            (OllamaAdapter(), {}),
            (LlamaCppAdapter(), {}),
            (FreeInferenceAdapter(), {}),
        ):
            with self.subTest(adapter=adapter.name):
                response = json_response(200, {"choices": []} if adapter.name != "anthropic" else {"type": "message", "content": []})
                usage = adapter.parse_usage(
                    response, request=chat_request(), request_body=b"a" * 400)
                self.assertEqual(usage.input_tokens.provenance.value, "estimated")
                self.assertGreater(usage.input_tokens.value, 0)
                self.assertEqual(usage.output_tokens.provenance.value, "estimated")

    def test_anthropic_distinct_usage_shape(self):
        adapter = AnthropicAdapter()
        response = json_response(200, {
            "type": "message", "content": [],
            "usage": {
                "input_tokens": 50, "output_tokens": 10,
                "cache_read_input_tokens": 30, "cache_creation_input_tokens": 5,
            },
        })
        usage = adapter.parse_usage(response, request=chat_request(endpoint="messages"))
        self.assertEqual(usage.input_tokens.value, 50)
        self.assertEqual(usage.cached_input_tokens.value, 30)
        self.assertEqual(usage.cache_write_tokens.value, 5)
        self.assertEqual(usage.output_tokens.value, 10)
        for count in (usage.input_tokens, usage.output_tokens,
                      usage.cached_input_tokens, usage.cache_write_tokens):
            self.assertEqual(count.provenance.value, "reported")

    def test_ollama_usage_fields(self):
        adapter = OllamaAdapter()
        response = json_response(200, {
            "message": {"role": "assistant", "content": "hi"},
            "done": True,
            "prompt_eval_count": 12, "eval_count": 34,
        })
        usage = adapter.parse_usage(response, request=chat_request())
        self.assertEqual(usage.input_tokens.value, 12)
        self.assertEqual(usage.output_tokens.value, 34)
        self.assertEqual(usage.input_tokens.provenance.value, "reported")

    def test_openai_responses_usage_shape(self):
        adapter = OpenAIAdapter()
        response = json_response(200, {
            "object": "response",
            "usage": {
                "input_tokens": 70, "output_tokens": 9,
                "input_tokens_details": {"cached_tokens": 25},
            },
        })
        usage = adapter.parse_usage(response, request=chat_request(endpoint="responses"))
        self.assertEqual(usage.input_tokens.value, 70)
        self.assertEqual(usage.cached_input_tokens.value, 25)


# ---------------------------------------------------------------------------
# Stream interpretation: terminal events per provider vocabulary
# ---------------------------------------------------------------------------


class TestStreamTerminals(unittest.TestCase):
    def test_anthropic_message_stop_terminates(self):
        adapter = AnthropicAdapter()
        chunks = sse(
            json.dumps({"type": "message_start", "message": {
                "usage": {"input_tokens": 5}}}),
            json.dumps({"type": "content_block_delta", "delta": {
                "type": "text_delta", "text": "Hello"}}),
            json.dumps({"type": "message_delta", "delta": {"stop_reason": "end_turn"}}),
            json.dumps({"type": "message_stop"}),
        )
        events = events_of(adapter, chunks)
        kinds = [e.kind.value for e in events]
        self.assertIn("text_delta", kinds)
        self.assertIn("usage", kinds)
        terminal = events[-1]
        self.assertEqual(terminal.kind.value, "terminal")
        self.assertEqual(terminal.terminal_kind, "message_stop")
        self.assertFalse(terminal.incomplete)
        self.assertEqual(terminal.finish_reason, "end_turn")

    def test_anthropic_stream_without_message_stop_is_incomplete(self):
        adapter = AnthropicAdapter()
        chunks = sse(
            json.dumps({"type": "message_start", "message": {"usage": {"input_tokens": 5}}}),
            json.dumps({"type": "content_block_delta", "delta": {
                "type": "text_delta", "text": "partial"}}),
        )
        terminal = events_of(adapter, chunks)[-1]
        self.assertEqual(terminal.kind.value, "terminal")
        self.assertTrue(terminal.incomplete)
        self.assertEqual(terminal.detail, "no_terminal_event")

    def test_openai_done_sentinel_terminates(self):
        adapter = OpenAIAdapter()  # default Responses surface uses typed events
        chunks = sse(
            json.dumps({"type": "response.output_text.delta", "delta": "Hi"}),
            json.dumps({"type": "response.completed", "response": {
                "status": "completed",
                "usage": {"input_tokens": 8, "output_tokens": 2}},
            }),
        )
        events = events_of(adapter, chunks)
        terminal = events[-1]
        self.assertEqual(terminal.kind.value, "terminal")
        self.assertEqual(terminal.terminal_kind, "response.completed")
        self.assertFalse(terminal.incomplete)
        self.assertIn("usage", [e.kind.value for e in events])

    def test_openai_chat_completions_done_sentinel_terminates(self):
        adapter = OpenAIAdapter(
            config=type(OpenAIAdapter.__name__, (), {"surface": "chat_completions"}).__new__(
                type(OpenAIAdapter.__name__, (), {"surface": "chat_completions"})
            ),
        )
        # Build a proper config object (the上面的 hack only for isinstance-safe)
        from gateway.providers.openai import OpenAINativeConfig
        adapter = OpenAIAdapter(config=OpenAINativeConfig(surface="chat_completions"))
        chunks = sse(
            json.dumps({"choices": [{"delta": {"content": "Hi"}}]}),
            json.dumps({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
            "[DONE]",
        )
        events = events_of(adapter, chunks)
        terminal = events[-1]
        self.assertEqual(terminal.kind.value, "terminal")
        self.assertEqual(terminal.terminal_kind, "data: [DONE]")
        self.assertFalse(terminal.incomplete)
        self.assertEqual(terminal.finish_reason, "stop")

    def test_openai_chat_completions_without_done_is_incomplete(self):
        from gateway.providers.openai import OpenAINativeConfig
        adapter = OpenAIAdapter(config=OpenAINativeConfig(surface="chat_completions"))
        chunks = sse(json.dumps({"choices": [{"delta": {"content": "Hi"}}]}))
        terminal = events_of(adapter, chunks)[-1]
        self.assertTrue(terminal.incomplete)

    def test_ollama_done_true_line_terminates(self):
        adapter = OllamaAdapter()
        chunks = [
            (json.dumps({"message": {"content": "Hel"}}) + "\n").encode("utf-8"),
            (json.dumps({"message": {"content": "lo"}}) + "\n").encode("utf-8"),
            (json.dumps({"done": True, "done_reason": "stop",
                         "prompt_eval_count": 7, "eval_count": 3}) + "\n").encode("utf-8"),
        ]
        events = events_of(adapter, chunks)
        kinds = [e.kind.value for e in events]
        self.assertEqual(kinds.count("text_delta"), 2)
        self.assertIn("usage", kinds)
        terminal = events[-1]
        self.assertEqual(terminal.kind.value, "terminal")
        self.assertEqual(terminal.terminal_kind, 'ndjson "done": true')
        self.assertFalse(terminal.incomplete)

    def test_ollama_stream_without_done_true_is_incomplete(self):
        adapter = OllamaAdapter()
        chunks = [(json.dumps({"message": {"content": "partial"}}) + "\n").encode("utf-8")]
        terminal = events_of(adapter, chunks)[-1]
        self.assertTrue(terminal.incomplete)

    def test_done_sentinel_means_nothing_to_ollama(self):
        # The generic [DONE] heuristic must NOT be Ollama's terminal authority.
        adapter = OllamaAdapter()
        chunks = [b"data: [DONE]\n\n"]
        with self.assertRaises(Exception):
            # Ollama speaks NDJSON; an SSE line is not valid NDJSON JSON object
            events_of(adapter, chunks)

    def test_freeinference_both_family_terminals(self):
        adapter = FreeInferenceAdapter()
        openai_chunks = sse(
            json.dumps({"choices": [{"delta": {"content": "a"}}]}),
            "[DONE]",
        )
        terminal = events_of(adapter, openai_chunks)[-1]
        self.assertEqual(terminal.terminal_kind, "data: [DONE]")
        anthropic_chunks = sse(
            json.dumps({"type": "content_block_delta", "delta": {
                "type": "text_delta", "text": "b"}}),
            json.dumps({"type": "message_stop"}),
        )
        terminal = events_of(adapter, anthropic_chunks)[-1]
        self.assertEqual(terminal.terminal_kind, "message_stop")

    def test_stream_error_event_surfaces(self):
        adapter = AnthropicAdapter()
        chunks = sse(json.dumps({
            "type": "error",
            "error": {"type": "overloaded_error", "message": "overloaded"}}))
        events = events_of(adapter, chunks)
        error_events = [e for e in events if e.kind.value == "error"]
        self.assertTrue(error_events)
        self.assertEqual(error_events[0].error.kind, ProviderErrorKind.OVERLOAD)


# ---------------------------------------------------------------------------
# Capability refusal (rule 2: never silently degrade)
# ---------------------------------------------------------------------------


class TestCapabilityRefusal(unittest.TestCase):
    def test_ollama_refuses_reasoning_metadata(self):
        adapter = OllamaAdapter()
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(
                chat_request(reasoning={"effort": "high"}), TARGET, NO_AUTH)
        self.assertEqual(ctx.exception.feature, "reasoning")

    def test_ollama_refuses_structured_output_object_form(self):
        adapter = OllamaAdapter()
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(
                chat_request(response_format={"type": "json_object"}),
                TARGET, NO_AUTH)
        self.assertEqual(ctx.exception.feature, "structured_output")

    def test_llama_cpp_refuses_reasoning(self):
        adapter = LlamaCppAdapter()
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(
                chat_request(reasoning={"effort": "high"}), TARGET, NO_AUTH)
        self.assertEqual(ctx.exception.feature, "reasoning")

    def test_refusal_raises_before_wire_bytes_exist(self):
        # Payload-level feature requests hit the same capability gate as the
        # structured mirror fields: a raw "reasoning" object in the payload
        # against a provider without reasoning support must be REFUSED, not
        # forwarded verbatim.
        refusing = OllamaAdapter()  # capabilities() lacks FEATURE_REASONING
        self.assertFalse(refusing.capabilities().has_feature("reasoning"))
        request = chat_request(payload={
            "model": "m", "messages": [], "reasoning": {"effort": "high"}})
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            refusing.build_request(request, TARGET, NO_AUTH)
        self.assertEqual(ctx.exception.feature, "reasoning")
        # A provider that DOES declare reasoning support must not refuse the
        # same payload.
        supporting = AnthropicAdapter()  # capabilities() declares FEATURE_REASONING
        self.assertTrue(supporting.capabilities().has_feature("reasoning"))
        req = supporting.build_request(request, TARGET, CREDENTIAL)
        self.assertIsInstance(req, ProviderRequest)

    def test_streaming_refusal_when_unsupported(self):
        adapter = OpenAICompatibleAdapter()
        adapter.config = type(adapter.config)(supports_streaming=False)
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(chat_request(stream=True), TARGET, CREDENTIAL)
        self.assertEqual(ctx.exception.feature, "streaming")

    def test_tools_refusal_when_unsupported(self):
        adapter = OpenAICompatibleAdapter()
        adapter.config = type(adapter.config)(supports_tools=False)
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(
                chat_request(tools=({"name": "f"},)), TARGET, CREDENTIAL)
        self.assertEqual(ctx.exception.feature, "tools")

    def test_multimodal_refusal_when_unsupported(self):
        adapter = OpenAICompatibleAdapter()
        adapter.config = type(adapter.config)(supports_multimodal=False)
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(chat_request(payload={
                "model": "m",
                "messages": [{"role": "user", "content": [
                    {"type": "text", "text": "look"},
                    {"type": "image_url", "image_url": {"url": "https://x/y.png"}},
                ]}],
            }), TARGET, CREDENTIAL)
        self.assertEqual(ctx.exception.feature, "multimodal")

    def test_anthropic_refuses_untranslatable_response_format(self):
        adapter = AnthropicAdapter()
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(
                chat_request(
                    endpoint="messages",
                    response_format={"type": "json_schema",
                                     "json_schema": {"name": "x", "schema": {}}},
                ),
                TARGET, CREDENTIAL)
        self.assertEqual(ctx.exception.feature, "structured_output")

    def test_unknown_endpoint_intent_refused(self):
        for adapter, credential in (
            (OpenAICompatibleAdapter(), CREDENTIAL),
            (OpenAIAdapter(), CREDENTIAL),
            (AnthropicAdapter(), CREDENTIAL),
            (OllamaAdapter(), NO_AUTH),
            (LlamaCppAdapter(), NO_AUTH),
            (FreeInferenceAdapter(), CREDENTIAL),
        ):
            with self.subTest(adapter=adapter.name):
                with self.assertRaises(AdapterCapabilitiesError):
                    adapter.build_request(
                        chat_request(endpoint="teleport"), TARGET, credential)


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------


class TestRegistry(unittest.TestCase):
    def test_known_providers_resolve(self):
        for name in ("freeinference", "openai", "openai_compatible",
                     "anthropic", "ollama", "llama_cpp"):
            with self.subTest(provider=name):
                adapter = get(name)
                self.assertEqual(adapter.capabilities().provider, adapter.name)

    def test_aliases_resolve(self):
        self.assertEqual(get("fi").name, "freeinference")
        self.assertEqual(get("claude").name, "anthropic")
        self.assertEqual(get("llamacpp").name, "llama_cpp")

    def test_freeinference_staging_has_separate_provider_identity(self):
        production = get("freeinference")
        staging = get("freeinference_staging")
        self.assertEqual(production.name, "freeinference")
        self.assertEqual(staging.name, "freeinference_staging")
        self.assertEqual(staging.capabilities().provider, "freeinference_staging")
        self.assertIsNot(production, staging)
        self.assertEqual(
            production.capabilities().features,
            staging.capabilities().features,
        )

    def test_jev_openrouter_account_has_separate_provider_identity(self):
        general = get("openrouter")
        jev = get("openrouter_jev")
        self.assertEqual(general.name, "openrouter")
        self.assertEqual(jev.name, "openrouter_jev")
        self.assertEqual(jev.capabilities().provider, "openrouter_jev")
        self.assertIsNot(general, jev)
        self.assertEqual(general.capabilities().features, jev.capabilities().features)

    def test_unknown_provider_fails_loudly(self):
        with self.assertRaises(UnknownProviderError) as ctx:
            get("definitely-not-a-provider")
        self.assertIn("definitely-not-a-provider", str(ctx.exception))
        self.assertIn("freeinference", str(ctx.exception))  # lists known names

    def test_empty_name_fails_loudly(self):
        with self.assertRaises(UnknownProviderError):
            get("")

    def test_capabilities_reported_per_provider(self):
        table = capabilities_table()
        self.assertEqual(set(table), set(provider_names()))
        for name, caps in table.items():
            with self.subTest(provider=name):
                self.assertTrue(caps.features)
                self.assertTrue(caps.stream_terminal_kinds)
                self.assertIn(caps.translation_mode, list(TranslationMode))
                self.assertIn(caps.auth_scheme, list(AuthScheme))

    def test_default_provider_is_deterministic(self):
        self.assertEqual(DEFAULT_PROVIDER, "freeinference")
        adapter = get(DEFAULT_PROVIDER)
        self.assertEqual(adapter.name, "freeinference")

    def test_create_returns_fresh_instances(self):
        first = create("freeinference")
        second = create("freeinference")
        self.assertIsNot(first, second)
        # and shared instance is stable
        self.assertIs(get("freeinference"), get("freeinference"))

    def test_locus_adaptive_signals_are_per_instance(self):
        first = create("freeinference")
        second = create("freeinference")
        first.adaptive_signals.edge_rejection = True
        self.assertFalse(second.adaptive_signals.edge_rejection)

    def test_passthrough_mode_declared(self):
        # Rule 1: adapters declare their mode; all current ones are passthrough.
        for name in provider_names():
            with self.subTest(provider=name):
                caps = capabilities_for(name)
                self.assertEqual(caps.translation_mode, TranslationMode.NATIVE_PASSTHROUGH)


# ---------------------------------------------------------------------------
# Transport policy
# ---------------------------------------------------------------------------


class TestTransportPolicy(unittest.TestCase):
    def test_transport_policy_is_adapter_owned(self):
        for name in provider_names():
            with self.subTest(provider=name):
                adapter = get(name)
                policy = adapter.transport_policy()
                self.assertFalse(policy.follow_redirects)
                self.assertFalse(policy.use_environment_proxies)


if __name__ == "__main__":
    unittest.main()
