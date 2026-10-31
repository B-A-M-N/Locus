"""Provider feature declarations and pre-serialization request gates."""
from __future__ import annotations

from typing import Any

from gateway.providers.types import (
    FEATURE_MULTIMODAL, FEATURE_REASONING, FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT, FEATURE_TOOLS, AdapterCapabilitiesError,
    CanonicalRequest, ProviderCapabilities,
)


def _has_image_content(node: Any, depth: int = 0) -> bool:
    """Whether a payload carries image parts (multimodal detection)."""
    if depth > 8:
        return False
    if isinstance(node, list):
        return any(_has_image_content(item, depth + 1) for item in node)
    if not isinstance(node, dict):
        return False
    if "image_url" in node or node.get("type") in {"image", "input_image"}:
        return True
    return any(
        _has_image_content(value, depth + 1)
        for key, value in node.items()
        if key in {"content", "delta", "message", "messages", "input", "parts"}
    )


def require_feature(capabilities: ProviderCapabilities, feature: str) -> None:
    """Raise AdapterCapabilitiesError unless the provider preserves ``feature``."""
    if not capabilities.has_feature(feature):
        raise AdapterCapabilitiesError(
            f"provider {capabilities.provider!r} cannot preserve feature {feature!r}; "
            "refusing instead of silently degrading",
            feature=feature,
        )


def check_feature_request(
    capabilities: ProviderCapabilities, request: CanonicalRequest
) -> None:
    """Refuse any request feature the adapter cannot preserve correctly."""
    caps = capabilities
    if request.tools and not caps.has_feature(FEATURE_TOOLS):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} cannot preserve tool calling; "
            "refusing instead of silently dropping tools",
            feature=FEATURE_TOOLS,
        )
    if request.response_format and not caps.has_feature(FEATURE_STRUCTURED_OUTPUT):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} cannot preserve structured output; "
            "refusing instead of silently ignoring response_format",
            feature=FEATURE_STRUCTURED_OUTPUT,
        )
    if request.reasoning and not caps.has_feature(FEATURE_REASONING):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} cannot preserve reasoning metadata; "
            "refusing instead of silently dropping it",
            feature=FEATURE_REASONING,
        )
    if request.stream and not caps.has_feature(FEATURE_STREAMING):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} does not support streaming",
            feature=FEATURE_STREAMING,
        )
    if not request.stream and not request.payload:
        pass  # payload presence is validated by each adapter's serializer
    # Feature detection must also cover the RAW PAYLOAD: a request whose
    # structured mirror fields are empty but whose near-native body carries a
    # feature-requesting key is asking for that feature just as much. Forward
    # it verbatim to a provider that cannot preserve it and the feature is
    # silently degraded (dropped, or distorted by an engine that ignores it).
    _payload_features: Tuple[Tuple[Tuple[str, ...], str], ...] = (
        (("tools", "functions"), FEATURE_TOOLS),
        (("response_format", "json_schema"), FEATURE_STRUCTURED_OUTPUT),
        (("reasoning",), FEATURE_REASONING),
    )
    for keys, feature in _payload_features:
        requested = any(bool(request.payload.get(key)) for key in keys)
        if requested and not caps.has_feature(feature):
            raise AdapterCapabilitiesError(
                f"provider {caps.provider!r} cannot preserve feature {feature!r} "
                f"requested via payload key(s) {', '.join(keys)}; "
                "refusing instead of silently degrading",
                feature=feature,
            )
    if _has_image_content(dict(request.payload)) and not caps.has_feature(FEATURE_MULTIMODAL):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} cannot preserve multimodal image input; "
            "refusing instead of silently dropping image parts",
            feature=FEATURE_MULTIMODAL,
        )
