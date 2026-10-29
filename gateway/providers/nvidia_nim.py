"""NVIDIA NIM adapter: OpenAI-compatible chat-completions surface.

Targets the OpenAI-compatible surface ONLY. NIM also exposes an
Anthropic-format surface at ``<base>/v1/messages`` and does NOT validate the
``x-api-key`` header on that surface; this adapter deliberately does not
touch that surface -- use the dedicated Anthropic adapter against a real
Anthropic deployment instead.

Protocol facts (verified against the sources below on 2026-10-28):

- Hosted API catalog base URL: ``https://integrate.api.nvidia.com``; chat
  endpoint ``POST <base>/v1/chat/completions``, models listing
  ``GET <base>/v1/models``.
  Source: https://docs.api.nvidia.com/nim/reference/llm-apis
- Auth for the HOSTED endpoint: ``Authorization: Bearer $NVIDIA_API_KEY``
  (AuthScheme.BEARER). NVIDIA documents the personal key at the NGC site
  and the API catalog at build.nvidia.com.
  Source: https://docs.api.nvidia.com/nim/docs/authentication
- A SELF-HOSTED NIM container (default ``http://<host>:8000``) serves the
  same OpenAI-compatible surface and does not require a credential, so the
  auth scheme is operator-selectable (``AuthScheme.NONE`` for a local
  container).
  Source: https://docs.nvidia.com/nim/large-language-models/latest/api-reference.html
- Model ids are publisher-prefixed, e.g. ``meta/llama-3.3-70b-instruct``,
  ``nvidia/nemotron-3-super-120b-a12b``, ``mistralai/mistral-nemotron``,
  ``qwen/qwen3-next-80b-a3b-instruct``, ``deepseek-ai/deepseek-v4-flash``,
  ``openai/gpt-oss-120b``, ``microsoft/phi-4-mini-instruct``.
- Capability note: NIM's catalog mixes models with and without tool-calling
  / reasoning support (there are dedicated ``-thinking`` and
  ``flash-reasoning`` models), so the provider-level capability record below
  reflects the provider's API SURFACE, and per-model feature support is a
  model-level property the router can narrow with a capability requirement.
"""
from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from typing import Optional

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
class NvidiaNimConfig(OpenAICompatibleConfig):
    """Per-deployment knobs for a NIM endpoint (hosted or self-hosted)."""

    base_url: str = "https://integrate.api.nvidia.com"
    supports_tools: bool = True
    supports_structured_output: bool = True
    supports_streaming: bool = True
    supports_multimodal: bool = True
    supports_reasoning: bool = True
    auth_scheme: AuthScheme = AuthScheme.BEARER
    context_window: Optional[int] = None
    protocol_family: str = "openai-chat-completions"


class NvidiaNimAdapter(OpenAICompatibleAdapter):
    """The NVIDIA NIM OpenAI-compatible surface with owned URL composition.

    The parent's ``build_request`` hardcodes ``/v1/chat/completions`` against
    the target base URL; NIM's base does not include ``/v1``, so this adapter
    normalizes the base to end in ``/v1`` and appends ``/chat/completions``
    and ``/models`` itself. NIM has NO attribution headers: the base
    ``ProviderAdapter.outbound_extra_headers`` default (``{}``) is inherited.
    """

    name = "nvidia_nim"

    def __init__(self, config: Optional[NvidiaNimConfig] = None) -> None:
        self.config = config or NvidiaNimConfig()

    # -- URL composition -----------------------------------------------------

    @staticmethod
    def _normalized_base(base_url: str) -> str:
        """Strip a trailing slash and append /v1 unless already present."""
        base = (base_url or "").rstrip("/")
        if not base.endswith(VERSION_SEGMENT):
            base += VERSION_SEGMENT
        return base

    def _effective_base(self, target: ProviderTarget) -> str:
        return self._normalized_base(
            target.base_url if target.base_url else self.config.base_url
        )

    # -- capabilities ----------------------------------------------------------

    def capabilities(self):
        caps = super().capabilities()
        return dataclasses.replace(
            caps,
            provider=self.name,
            context_window=self.config.context_window,
            extras={"endpoint_path": CHAT_COMPLETIONS_PATH},
        )

    # -- request -------------------------------------------------------------------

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

    # -- errors / usage / streaming: inherited from the OpenAI-compatible parent ---
