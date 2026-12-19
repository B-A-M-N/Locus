"""Capability metadata per model/target (Phase 3b: model registry).

Feature-name constants are imported from ``gateway.providers.base`` when
available so the two layers never drift; this package falls back to its own
identical constants so it stays importable while the provider package is
being edited concurrently.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, FrozenSet, Mapping

try:  # pragma: no cover - import path depends on provider package state
    from gateway.providers.base import (  # type: ignore
        FEATURE_MULTIMODAL,
        FEATURE_REASONING,
        FEATURE_STREAMING,
        FEATURE_STRUCTURED_OUTPUT,
        FEATURE_TOOLS,
        FEATURE_USAGE_IN_STREAM,
    )
except Exception:  # pragma: no cover - standalone fallback
    FEATURE_TOOLS = "tools"
    FEATURE_STRUCTURED_OUTPUT = "structured_output"
    FEATURE_STREAMING = "streaming"
    FEATURE_MULTIMODAL = "multimodal"
    FEATURE_REASONING = "reasoning"
    FEATURE_USAGE_IN_STREAM = "usage_in_stream"

__all__ = [
    "FEATURE_TOOLS",
    "FEATURE_STRUCTURED_OUTPUT",
    "FEATURE_STREAMING",
    "FEATURE_MULTIMODAL",
    "FEATURE_REASONING",
    "FEATURE_USAGE_IN_STREAM",
    "ModelCapabilities",
]


@dataclass(frozen=True)
class ModelCapabilities:
    """Frozen capability record for one model on one target.

    ``features`` is the set of supported feature names; ``context_window`` is
    the maximum prompt+completion token budget (``None`` means unknown and is
    allowed as an unverified capability for compatibility). ``metadata`` carries any
    per-model extras (price tier, deprecation notes, ...).
    """

    features: FrozenSet[str] = frozenset()
    unsupported: FrozenSet[str] = frozenset()
    context_window: int | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "features", frozenset(self.features))
        object.__setattr__(self, "unsupported", frozenset(self.unsupported))
        if self.features & self.unsupported:
            raise ValueError(
                f"model capability features overlap: {sorted(self.features & self.unsupported)}"
            )
        for key in ("input_token_hard_limit", "input_token_warn_limit"):
            if key not in self.metadata:
                continue
            value = self.metadata[key]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"model capability {key!r} must be a non-negative integer")

    def has_feature(self, feature: str) -> bool:
        return feature in self.features

    def support_status(self, feature: str) -> str:
        if feature in self.features:
            return "supported"
        if feature in self.unsupported:
            return "unsupported"
        return "unknown"

    def supports_all(self, required) -> bool:
        """True when every required feature is present."""
        required_set = frozenset(required)
        return required_set.issubset(self.features)

    def supports_context(self, required_tokens: int | None) -> bool:
        """True when the model can carry the request's token budget."""
        if required_tokens is None:
            return True
        if self.context_window is None:
            return True
        return required_tokens <= self.context_window

    def as_dict(self) -> dict:
        return {
            "features": tuple(sorted(self.features)),
            "unsupported_features": tuple(sorted(self.unsupported)),
            "context_window": self.context_window,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any] | None) -> "ModelCapabilities":
        raw = raw or {}
        features = raw.get("features", ())
        if isinstance(features, str):
            features = (features,)
        unsupported = raw.get("unsupported_features", ())
        if isinstance(unsupported, str) or not isinstance(unsupported, (list, tuple)):
            raise ValueError("model capability 'unsupported_features' must be a list/tuple of strings")
        for item in unsupported:
            if not isinstance(item, str) or not item:
                raise ValueError("model capability 'unsupported_features' must be a list/tuple of nonempty strings")
        return cls(
            features=frozenset(features),
            unsupported=frozenset(unsupported),
            context_window=raw.get("context_window"),
            metadata=dict(raw.get("metadata", {})),
        )
