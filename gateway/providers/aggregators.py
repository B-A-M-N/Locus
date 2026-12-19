"""Aggregator/gateway provider adapters (OpenAI-compatible chat surface).

These adapters target hosted aggregator gateways that expose the standard
OpenAI ``/v1/chat/completions`` + ``/v1/models`` surface behind a Bearer API
key. They are thin, config-driven subclasses of the OpenAI-compatible parent;
all parsing (usage provenance, SSE deltas, tool calls, error classification)
is inherited. The default ``base_url`` is the documented hosted endpoint and
is operator-overridable via ``ProviderTarget.base_url``.
"""
from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from typing import Dict, Optional

from gateway.providers.base import (
    AdapterCapabilitiesError,
    AuthScheme,
    CanonicalRequest,
    ProviderCredential,
    ProviderRequest,
    ProviderTarget,
    check_feature_request,
    serialize_json,
)
from gateway.providers.openai_compatible import (
    OpenAICompatibleAdapter,
    OpenAICompatibleConfig,
)

CHAT_COMPLETIONS_PATH = "/chat/completions"
MODELS_PATH = "/models"
VERSION_SEGMENT = "/v1"


@dataclass(frozen=True)
class AggregatorConfig(OpenAICompatibleConfig):
    """Per-deployment knobs for a hosted aggregator gateway."""

    base_url: str = ""
    supports_tools: bool = True
    supports_structured_output: bool = True
    supports_streaming: bool = True
    supports_multimodal: bool = True
    supports_reasoning: bool = True
    auth_scheme: AuthScheme = AuthScheme.BEARER
    context_window: Optional[int] = None
    protocol_family: str = "openai-chat-completions"


class AggregatorAdapter(OpenAICompatibleAdapter):
    """OpenAI-compatible hosted gateway with owned URL composition.

    The base is normalized to end in ``/v1``; ``/chat/completions`` and
    ``/models`` are appended by this adapter. Bearer auth is the default;
    ``AuthScheme.NONE`` is available for keyless deployments.
    """

    name = "aggregator"
    default_base_url = ""

    def __init__(self, config: Optional[AggregatorConfig] = None) -> None:
        if config is None:
            config = AggregatorConfig(base_url=self.default_base_url)
        elif not config.base_url:
            config = dataclasses.replace(config, base_url=self.default_base_url)
        self.config = config

    @staticmethod
    def _normalized_base(base_url: str) -> str:
        base = (base_url or "").rstrip("/")
        # Google's OpenAI-compatible surface and Bedrock's OpenAI-compatible
        # surface both end in ``/openai`` rather than ``/v1``; Z.ai ends in
        # ``/v4``; GitHub Models ends in ``/inference``. Keep those suffixes
        # so the version segment is not duplicated.
        if (base.endswith(VERSION_SEGMENT) or base.endswith("/openai")
                or base.endswith("/v4") or base.endswith("/inference")):
            return base
        return base + VERSION_SEGMENT

    def _effective_base(self, target: ProviderTarget) -> str:
        return self._normalized_base(
            target.base_url if target.base_url else self.config.base_url
        )

    def capabilities(self):
        caps = super().capabilities()
        return dataclasses.replace(
            caps,
            provider=self.name,
            context_window=self.config.context_window,
            extras={"endpoint_path": CHAT_COMPLETIONS_PATH},
        )

    def build_request(
        self,
        request: CanonicalRequest,
        target: ProviderTarget,
        credential: ProviderCredential,
    ) -> ProviderRequest:
        check_feature_request(self.capabilities(), request)
        payload = dict(request.payload)
        base = self._effective_base(target)
        if request.endpoint == "models":
            url = base + MODELS_PATH
            headers = self._headers(
                target, credential, body=b"",
                client_headers=request.client_headers)
            return ProviderRequest("GET", url, headers, b"")
        if request.endpoint not in {"chat", "completion"}:
            raise AdapterCapabilitiesError(
                f"{self.name}: unsupported endpoint intent {request.endpoint!r}"
            )
        url = base + CHAT_COMPLETIONS_PATH
        if not payload:
            raise AdapterCapabilitiesError(
                f"{self.name}: chat request carries no serializable payload"
            )
        if request.model and "model" not in payload:
            payload["model"] = request.model
        if request.stream:
            payload["stream"] = True
        if request.tools and not self.config.supports_tools:
            raise AdapterCapabilitiesError(
                f"{self.name}: cannot preserve tool calling", feature="tools"
            )
        if request.response_format and "response_format" not in payload:
            payload["response_format"] = dict(request.response_format)
        body = serialize_json(payload)
        headers = self._headers(
            target, credential, body,
            client_headers=request.client_headers)
        return ProviderRequest("POST", url, headers, body)


class _OpenCodeAdapterMixin:
    def capabilities(self):
        caps = super().capabilities()
        return dataclasses.replace(
            caps,
            protocol_family="opencode-console",
            extras={
                **dict(caps.extras),
                "protocols": (
                    "chat_completions", "responses", "anthropic_messages",
                    "gemini_generate_content", "openai_embeddings",
                    "system_one", "openai_decisions", "model_catalog",
                ),
                "session_header": "x-opencode-session",
                "session_header_required": self.name == "opencode_go",
                "session_header_optional_protocols": (
                    "openai_embeddings", "system_one", "openai_decisions",
                ),
                "profile": "console",
            },
        )

    def capabilities_for_target(self, target: ProviderTarget):
        """Return profile-aware protocol capabilities for a bound route."""
        caps = self.capabilities()
        base = self._effective_base(target)
        legacy_profile = base in {
            "https://opencode.ai/zen/v1",
            "https://opencode.ai/zen/go/v1",
        }
        if not legacy_profile:
            return caps
        extras = dict(caps.extras)
        extras["profile"] = "legacy"
        extras["protocols"] = tuple(
            protocol for protocol in extras["protocols"]
            if protocol not in {
                "gemini_generate_content", "openai_embeddings",
                "system_one", "openai_decisions",
            })
        return dataclasses.replace(caps, extras=extras)

    def _effective_base(self, target: ProviderTarget) -> str:
        return (target.base_url or self.config.base_url).rstrip("/")

    def build_request(self, request, target, credential):
        from gateway.providers.opencode import build_opencode_request
        return build_opencode_request(self, request, target, credential)

    def classify_error(self, response):
        from gateway.providers.opencode import classify_opencode_response
        return classify_opencode_response(self, response)

    def parse_usage(self, response, *, request=None, request_body=b""):
        from gateway.providers.opencode import parse_opencode_usage
        return parse_opencode_usage(
            response, request=request, request_body=request_body)

    def interpret_stream(self, chunks):
        from gateway.providers.opencode import interpret_opencode_stream
        return interpret_opencode_stream(chunks)

    def stream_terminal_kinds(self):
        from gateway.providers.opencode import OPENCODE_TERMINAL_KINDS
        return OPENCODE_TERMINAL_KINDS


class OpenCodeZenAdapter(_OpenCodeAdapterMixin, AggregatorAdapter):
    """OpenCode Zen hosted models across Console's supported text APIs."""

    name = "opencode_zen"
    default_base_url = "https://opencode.ai/inference"


class OpenCodeGoAdapter(_OpenCodeAdapterMixin, AggregatorAdapter):
    """OpenCode Go subscription models across Console's supported APIs."""

    name = "opencode_go"
    default_base_url = "https://opencode.ai/inference/go"


class KiloCodeAdapter(AggregatorAdapter):
    """Kilo Code AI Gateway (OpenAI-compatible chat surface)."""

    name = "kilo"
    default_base_url = "https://ai-gateway.kilo.ai/api/v1"


class ClineAdapter(AggregatorAdapter):
    """Cline API (OpenAI-compatible chat surface).

    Cline wraps non-streaming replies in a legacy ``{success, data}`` envelope
    unless the client sends ``X-Response-Format: openai``; the adapter adds
    that header so buffered responses keep the standard top-level shape.
    """

    name = "cline"
    default_base_url = "https://api.cline.bot/api/v1"

    def _headers(
        self,
        target: ProviderTarget,
        credential: ProviderCredential,
        body: bytes = b"",
        client_headers=None,
    ) -> Dict[str, str]:
        headers = super()._headers(
            target, credential, body=body, client_headers=client_headers
        )
        headers.setdefault("X-Response-Format", "openai")
        return headers


class GeminiAdapter(AggregatorAdapter):
    """Google Gemini via the OpenAI-compatible endpoint.

    Google serves Gemini through
    ``https://generativelanguage.googleapis.com/v1beta/openai/`` with a
    Bearer API key; the chat and models paths hang off that base.
    """

    name = "gemini"
    default_base_url = "https://generativelanguage.googleapis.com/v1beta/openai"


class BedrockAdapter(AggregatorAdapter):
    """Amazon Bedrock via the OpenAI-compatible Chat Completions endpoint.

    Bedrock exposes ``POST .../openai/v1/chat/completions`` on the
    ``bedrock-runtime`` endpoint for an operator-chosen region, authenticated
    with a Bedrock API key (Bearer) or SigV4 credentials. The default base
    uses ``us-east-1``; the region must be set on the target for other
    regions. ``bedrock-runtime`` does not implement ``GET /models``, so
    model listing against this adapter is expected to fail upstream.
    """

    name = "bedrock"
    default_base_url = "https://bedrock-runtime.us-east-1.amazonaws.com/openai/v1"


class GroqAdapter(AggregatorAdapter):
    """Groq OpenAI-compatible inference."""

    name = "groq"
    default_base_url = "https://api.groq.com/openai/v1"


class CerebrasAdapter(AggregatorAdapter):
    """Cerebras OpenAI-compatible inference."""

    name = "cerebras"
    default_base_url = "https://api.cerebras.ai/v1"


class TogetherAdapter(AggregatorAdapter):
    """Together AI OpenAI-compatible inference."""

    name = "together"
    default_base_url = "https://api.together.ai/v1"


class FireworksAdapter(AggregatorAdapter):
    """Fireworks AI OpenAI-compatible inference."""

    name = "fireworks"
    default_base_url = "https://api.fireworks.ai/inference/v1"


class DeepInfraAdapter(AggregatorAdapter):
    """DeepInfra OpenAI-compatible inference."""

    name = "deepinfra"
    default_base_url = "https://api.deepinfra.com/v1/openai"


class MistralAdapter(AggregatorAdapter):
    """Mistral AI OpenAI-compatible inference."""

    name = "mistral"
    default_base_url = "https://api.mistral.ai/v1"


class XaiAdapter(AggregatorAdapter):
    """xAI OpenAI-compatible inference."""

    name = "xai"
    default_base_url = "https://api.x.ai/v1"


class HuggingFaceAdapter(AggregatorAdapter):
    """Hugging Face Inference Providers router (OpenAI-compatible)."""

    name = "huggingface"
    default_base_url = "https://router.huggingface.co/v1"


class SambaNovaAdapter(AggregatorAdapter):
    """SambaNova Cloud OpenAI-compatible inference."""

    name = "sambanova"
    default_base_url = "https://api.sambanova.ai/v1"


class CloudflareAdapter(AggregatorAdapter):
    """Cloudflare Workers AI OpenAI-compatible inference.

    The hosted endpoint embeds the account id in the path
    (``.../accounts/{account_id}/ai/v1``), so the target ``base_url`` must
    carry the real account id; the default keeps the placeholder.
    """

    name = "cloudflare"
    default_base_url = "https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/v1"


class GitHubModelsAdapter(AggregatorAdapter):
    """GitHub Models OpenAI-compatible inference."""

    name = "github_models"
    default_base_url = "https://models.github.ai/inference"


class DeepSeekAdapter(AggregatorAdapter):
    """DeepSeek OpenAI-compatible inference."""

    name = "deepseek"
    default_base_url = "https://api.deepseek.com/v1"


class ZaiAdapter(AggregatorAdapter):
    """Z.ai (GLM) OpenAI-compatible inference."""

    name = "zai"
    default_base_url = "https://api.z.ai/api/paas/v4"


class MoonshotAdapter(AggregatorAdapter):
    """Moonshot AI (Kimi) OpenAI-compatible inference."""

    name = "moonshot"
    default_base_url = "https://api.moonshot.ai/v1"


class AlibabaAdapter(AggregatorAdapter):
    """Alibaba Cloud DashScope OpenAI-compatible inference."""

    name = "alibaba"
    default_base_url = "https://dashscope.aliyuncs.com/compatible-mode/v1"
