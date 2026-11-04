"""Provider registry: name -> adapter, capability queries, default selection.

Rules:
  - known provider names resolve to a fresh adapter instance (adapters are
    stateless with respect to requests; FI's adaptive signals are per-adapter
    instance, so ``get`` returns the shared instance for stateless adapters
    and callers that need per-request FI signals construct via ``create``);
  - unknown names raise :class:`UnknownProviderError` -- never a silent
    fallback to some default adapter;
  - the deterministic default is ``freeinference`` (the incumbent), selected
    explicitly, never implicitly on a failed lookup.
"""
from __future__ import annotations

from typing import Callable, Dict, List, Mapping, Optional
from gateway.environment import gateway_env

from gateway.providers.aggregators import (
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
    AdapterCapabilitiesError,
    CanonicalRequest,
    ProviderAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderTarget,
    UnknownProviderError,
)
from gateway.providers.freeinference import (
    FIConfig,
    FreeInferenceAdapter,
    FreeInferenceStagingAdapter,
)
from gateway.providers.llama_cpp import LlamaCppAdapter
from gateway.providers.meta import MetaAdapter
from gateway.providers.meta_model_api import MetaModelApiAdapter
from gateway.providers.nvidia_nim import NvidiaNimAdapter
from gateway.providers.ollama import OllamaAdapter
from gateway.providers.openai import OpenAIAdapter
from gateway.providers.openai_compatible import OpenAICompatibleAdapter
from gateway.providers.openrouter import (
    OpenRouterAdapter,
    OpenRouterConfig,
    OpenRouterJevAdapter,
)
from gateway.providers.typesafe import TypeSafeAdapter

#: Deterministic default provider (the incumbent). Selection must be explicit.
DEFAULT_PROVIDER = "freeinference"


def _stripped_env(name: str) -> str:
    """Read an env var, trimmed; empty means unset (the registry is the
    composition root: the provider package itself never imports os.environ)."""
    return (gateway_env(name, "") or "").strip()


def _create_openrouter() -> OpenRouterAdapter:
    """Build the OpenRouter adapter, reading optional leaderboard-attribution
    configuration from the environment (stripped; empty means unset)."""
    return OpenRouterAdapter(OpenRouterConfig(
        http_referer=_stripped_env("LOCUS_OPENROUTER_HTTP_REFERER"),
        title=_stripped_env("LOCUS_OPENROUTER_TITLE"),
    ))


def _create_openrouter_jev() -> OpenRouterJevAdapter:
    """Create Jev's isolated OpenRouter adapter identity with same headers."""
    return OpenRouterJevAdapter(OpenRouterConfig(
        http_referer=_stripped_env("LOCUS_OPENROUTER_HTTP_REFERER"),
        title=_stripped_env("LOCUS_OPENROUTER_TITLE"),
    ))


def _create_freeinference() -> FreeInferenceAdapter:
    enabled = _stripped_env("LOCUS_FREEINFERENCE_TOOL_NAME_TRANSLATION").lower()
    return FreeInferenceAdapter(FIConfig(
        translate_tool_names=enabled in {"1", "true", "yes", "on"},
    ))


def _create_freeinference_staging() -> FreeInferenceStagingAdapter:
    enabled = _stripped_env("LOCUS_FREEINFERENCE_TOOL_NAME_TRANSLATION").lower()
    return FreeInferenceStagingAdapter(FIConfig(
        translate_tool_names=enabled in {"1", "true", "yes", "on"},
    ))

#: Factory signatures so registry-built adapters take no constructor state.
_ADAPTER_FACTORIES: Dict[str, Callable[[], ProviderAdapter]] = {
    "freeinference": _create_freeinference,
    "freeinference_staging": _create_freeinference_staging,
    "openai": OpenAIAdapter,
    "openai_compatible": OpenAICompatibleAdapter,
    "anthropic": AnthropicAdapter,
    "ollama": OllamaAdapter,
    "llama_cpp": LlamaCppAdapter,
    "openrouter": _create_openrouter,
    "openrouter_jev": _create_openrouter_jev,
    "opencode_zen": OpenCodeZenAdapter,
    "opencode_go": OpenCodeGoAdapter,
    "kilo": KiloCodeAdapter,
    "cline": ClineAdapter,
    "gemini": GeminiAdapter,
    "bedrock": BedrockAdapter,
    "groq": GroqAdapter,
    "cerebras": CerebrasAdapter,
    "together": TogetherAdapter,
    "fireworks": FireworksAdapter,
    "deepinfra": DeepInfraAdapter,
    "mistral": MistralAdapter,
    "xai": XaiAdapter,
    "huggingface": HuggingFaceAdapter,
    "sambanova": SambaNovaAdapter,
    "cloudflare": CloudflareAdapter,
    "github_models": GitHubModelsAdapter,
    "deepseek": DeepSeekAdapter,
    "zai": ZaiAdapter,
    "moonshot": MoonshotAdapter,
    "alibaba": AlibabaAdapter,
    "typesafe": TypeSafeAdapter,
    "nvidia_nim": NvidiaNimAdapter,
    "meta": MetaAdapter,
    "meta_model_api": MetaModelApiAdapter,
}

#: Names that alias to a canonical provider (resolved transparently).
_ALIASES: Mapping[str, str] = {
    "fi": "freeinference",
    "freeinference": "freeinference",
    "freeinference_staging": "freeinference_staging",
    "openai": "openai",
    "openai_compatible": "openai_compatible",
    "anthropic": "anthropic",
    "claude": "anthropic",
    "ollama": "ollama",
    "llama_cpp": "llama_cpp",
    "llamacpp": "llama_cpp",
    "llama-cpp": "llama_cpp",
    "openrouter": "openrouter",
    "openrouter_jev": "openrouter_jev",
    "opencode_zen": "opencode_zen",
    "opencode": "opencode_zen",
    "zen": "opencode_zen",
    "opencode_go": "opencode_go",
    "opencode-go": "opencode_go",
    "go": "opencode_go",
    "kilo": "kilo",
    "kilocode": "kilo",
    "kilo_code": "kilo",
    "cline": "cline",
    "gemini": "gemini",
    "google": "gemini",
    "bedrock": "bedrock",
    "aws_bedrock": "bedrock",
    "groq": "groq",
    "cerebras": "cerebras",
    "together": "together",
    "together_ai": "together",
    "fireworks": "fireworks",
    "fireworks_ai": "fireworks",
    "deepinfra": "deepinfra",
    "mistral": "mistral",
    "mistral_ai": "mistral",
    "xai": "xai",
    "grok": "xai",
    "huggingface": "huggingface",
    "hf": "huggingface",
    "sambanova": "sambanova",
    "cloudflare": "cloudflare",
    "workers_ai": "cloudflare",
    "github_models": "github_models",
    "github": "github_models",
    "deepseek": "deepseek",
    "zai": "zai",
    "glm": "zai",
    "moonshot": "moonshot",
    "kimi": "moonshot",
    "alibaba": "alibaba",
    "dashscope": "alibaba",
    "qwen": "alibaba",
    "typesafe": "typesafe",
    "open_router": "openrouter",
    "nvidia_nim": "nvidia_nim",
    "nvidia-nim": "nvidia_nim",
    "nim": "nvidia_nim",
    "nvidia": "nvidia_nim",
    "meta": "meta",
    "meta_model_api": "meta_model_api",
    "meta-model-api": "meta_model_api",
    "meta_llama": "meta",
    "llama_api": "meta",
    "llamaapi": "meta",
}


def provider_names() -> List[str]:
    """All canonical provider names, sorted for determinism."""
    return sorted(_ADAPTER_FACTORIES)


def resolve_name(name: str) -> str:
    """Resolve an alias to a canonical provider name; raises on unknown."""
    if not isinstance(name, str) or not name.strip():
        raise UnknownProviderError(str(name), _ADAPTER_FACTORIES)
    canonical = _ALIASES.get(name.strip().lower())
    if canonical is None or canonical not in _ADAPTER_FACTORIES:
        raise UnknownProviderError(name, _ADAPTER_FACTORIES)
    return canonical


def create(name: str) -> ProviderAdapter:
    """Create a fresh adapter instance for a provider name.

    Fresh instances keep FI's adaptive-signal state per-request when callers
    need that isolation.
    """
    canonical = resolve_name(name)
    return _ADAPTER_FACTORIES[canonical]()


_SHARED: Dict[str, ProviderAdapter] = {}


def get(name: str) -> ProviderAdapter:
    """Return the shared adapter instance for a provider name.

    Unknown names raise :class:`UnknownProviderError` with the full known list
    -- no default fallback, ever.
    """
    canonical = resolve_name(name)
    adapter = _SHARED.get(canonical)
    if adapter is None:
        adapter = _ADAPTER_FACTORIES[canonical]()
        _SHARED[canonical] = adapter
    return adapter


def capabilities_for(name: str) -> ProviderCapabilities:
    """Capability record for one provider; raises on unknown names."""
    return get(name).capabilities()


def capabilities_table() -> Dict[str, ProviderCapabilities]:
    """Capabilities for every registered provider."""
    return {name: capabilities_for(name) for name in provider_names()}


def select_adapter_for_request(
    request: CanonicalRequest,
    target: ProviderTarget,
    credential: ProviderCredential,
    *,
    preference: Optional[List[str]] = None,
) -> ProviderAdapter:
    """Deterministically pick an adapter that can serve the request.

    Walks ``preference`` (default: alphabetical provider order, which keeps
    the choice deterministic) and returns the first adapter whose
    capabilities cover every feature the request uses. Raises
    :class:`UnknownProviderError` for unknown preference names and
    :class:`AdapterCapabilitiesError` when NO registered provider preserves
    the request -- there is no silent lowest-common-denominator downgrade.
    """
    order = list(preference) if preference else provider_names()
    resolved: List[str] = []
    for name in order:
        resolved.append(resolve_name(name))  # unknown -> UnknownProviderError
    last_error: Optional[AdapterCapabilitiesError] = None
    for name in resolved:
        adapter = get(name)
        try:
            adapter.build_request(request, target, credential)
        except AdapterCapabilitiesError as exc:
            last_error = exc
            continue
        return adapter
    raise last_error or AdapterCapabilitiesError(
        "no registered provider can preserve this request"
    )
