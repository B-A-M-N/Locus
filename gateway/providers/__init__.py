"""Provider abstraction: adapters, capabilities, and registry.

Public surface of the package (Phase 3 provider-abstraction work package):

- ``ProviderAdapter`` -- the adapter contract every provider implements;
- ``ProviderCapabilities`` / ``TranslationMode`` / ``AuthScheme`` --
  declared protocol capabilities and modes;
- ``CanonicalRequest`` / ``ProviderRequest`` / ``ProviderResponse`` /
  ``ProviderTarget`` / ``ProviderCredential`` -- request/response types;
- ``ProviderUsage`` / ``TokenCount`` / ``UsageProvenance`` -- usage with
  per-number provenance (REPORTED vs ESTIMATED);
- ``ProviderError`` / ``ProviderErrorKind`` / ``AdapterCapabilitiesError`` /
  ``UnknownProviderError`` -- the normalized error taxonomy;
- ``StreamEvent`` / ``StreamEventKind`` -- the internal stream vocabulary;
- ``Execution`` -- the cancellable in-flight handle;
- adapters: ``FreeInferenceAdapter``, ``OpenAIAdapter``,
  ``OpenAICompatibleAdapter``, ``AnthropicAdapter``, ``OllamaAdapter``,
  ``LlamaCppAdapter``, ``OpenRouterAdapter``, ``NvidiaNimAdapter``,
  ``MetaAdapter``;
- registry: ``get`` / ``create`` / ``capabilities_for`` / ``provider_names`` /
  ``select_adapter_for_request`` / ``DEFAULT_PROVIDER``.

Integration into the gateway request path is a SEPARATE later task; this
package is self-contained and its behaviour is unit-tested in
``test_gateway_providers.py``.
"""
from __future__ import annotations

from gateway.providers.aggregators import (
    AggregatorAdapter,
    AlibabaAdapter,
    BedrockAdapter,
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
    SambaNovaAdapter,
    TogetherAdapter,
    XaiAdapter,
    ZaiAdapter,
)
from gateway.providers.anthropic import AnthropicAdapter
from gateway.providers.base import (
    FEATURE_MULTIMODAL,
    FEATURE_REASONING,
    FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT,
    FEATURE_TOOLS,
    FEATURE_USAGE_IN_STREAM,
    AdapterCapabilitiesError,
    AuthScheme,
    CanonicalRequest,
    Execution,
    FramedStreamAdapter,
    ProviderAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    ProviderUnavailableError,
    ProviderUsage,
    StreamEvent,
    StreamEventKind,
    TokenCount,
    TranslationMode,
    UnknownProviderError,
    UsageProvenance,
    require_feature,
)
from gateway.providers.execution import AttemptResult, execute_attempt
from gateway.providers.freeinference import FreeInferenceAdapter
from gateway.providers.llama_cpp import LlamaCppAdapter
from gateway.providers.meta import MetaAdapter
from gateway.providers.meta_model_api import MetaModelApiAdapter
from gateway.providers.nvidia_nim import NvidiaNimAdapter
from gateway.providers.ollama import OllamaAdapter
from gateway.providers.openai import OpenAIAdapter
from gateway.providers.openai_compatible import OpenAICompatibleAdapter
from gateway.providers.openrouter import OpenRouterAdapter
from gateway.providers.typesafe import TypeSafeAdapter, TypeSafeConfig
from gateway.providers.registry import (
    DEFAULT_PROVIDER,
    capabilities_for,
    capabilities_table,
    create,
    get,
    provider_names,
    select_adapter_for_request,
)

__all__ = [
    # contract
    "ProviderAdapter",
    "FramedStreamAdapter",
    "ProviderCapabilities",
    "TranslationMode",
    "AuthScheme",
    "CanonicalRequest",
    "ProviderRequest",
    "ProviderResponse",
    "ProviderTarget",
    "ProviderCredential",
    "ProviderUnavailableError",
    "ProviderUsage",
    "TokenCount",
    "UsageProvenance",
    "ProviderError",
    "ProviderErrorKind",
    "AdapterCapabilitiesError",
    "UnknownProviderError",
    "StreamEvent",
    "StreamEventKind",
    "Execution",
    "AttemptResult",
    "execute_attempt",
    "require_feature",
    # features
    "FEATURE_TOOLS",
    "FEATURE_STRUCTURED_OUTPUT",
    "FEATURE_STREAMING",
    "FEATURE_MULTIMODAL",
    "FEATURE_REASONING",
    "FEATURE_USAGE_IN_STREAM",
    # adapters
    "FreeInferenceAdapter",
    "OpenAIAdapter",
    "OpenAICompatibleAdapter",
    "AnthropicAdapter",
    "OllamaAdapter",
    "LlamaCppAdapter",
    "OpenRouterAdapter",
    "TypeSafeAdapter",
    "TypeSafeConfig",
    "AggregatorAdapter",
    "OpenCodeZenAdapter",
    "OpenCodeGoAdapter",
    "KiloCodeAdapter",
    "ClineAdapter",
    "GeminiAdapter",
    "BedrockAdapter",
    "GroqAdapter",
    "CerebrasAdapter",
    "TogetherAdapter",
    "FireworksAdapter",
    "DeepInfraAdapter",
    "MistralAdapter",
    "XaiAdapter",
    "HuggingFaceAdapter",
    "SambaNovaAdapter",
    "CloudflareAdapter",
    "GitHubModelsAdapter",
    "DeepSeekAdapter",
    "ZaiAdapter",
    "MoonshotAdapter",
    "AlibabaAdapter",
    "NvidiaNimAdapter",
    "MetaAdapter",
    "MetaModelApiAdapter",
    # registry
    "DEFAULT_PROVIDER",
    "get",
    "create",
    "capabilities_for",
    "capabilities_table",
    "provider_names",
    "select_adapter_for_request",
]
