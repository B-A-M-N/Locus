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
        if not base.endswith(VERSION_SEGMENT):
            base += VERSION_SEGMENT
        return base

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


class OpenCodeZenAdapter(AggregatorAdapter):
    """OpenCode Zen hosted models (OpenAI-compatible chat surface)."""

    name = "opencode_zen"
    default_base_url = "https://opencode.ai/zen/v1"


class OpenCodeGoAdapter(AggregatorAdapter):
    """OpenCode Go subscription models (OpenAI-compatible chat surface)."""

    name = "opencode_go"
    default_base_url = "https://opencode.ai/zen/go/v1"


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
