"""Request classification feeding retry-count and admission-priority decisions.

Extracted byte-exact from ``fi_gateway.py``. Pure functions: size bucket ->
max retries, and request kind -> admission priority. No I/O, no shared state.
The retry *attempt orchestration* itself lives in the shared runaway guard
(``_make_guard_bridge``); this module only classifies the request that feeds it.
"""
import json

from gateway.config import GatewayConfig


def classify_request_size(estimated_tokens: int, config: GatewayConfig) -> str:
    if estimated_tokens < config.small_threshold:
        return "small"
    elif estimated_tokens < config.medium_threshold:
        return "medium"
    elif estimated_tokens < config.large_threshold:
        return "large"
    return "very-large"


def max_retries_for_size(size_bucket: str, config: GatewayConfig) -> int:
    mapping = {
        "small": config.max_retries_small,
        "medium": config.max_retries_medium,
        "large": config.max_retries_large,
        "very-large": config.max_retries_very_large,
    }
    return mapping.get(size_bucket, config.max_retries_medium)


def classify_request_kind(body: bytes, explicit_intent: str = "") -> str:
    """Classify trusted client intent before falling back to request shape.

    Model identity is not a reliable proxy for foreground/background work. The
    caller may provide an explicit trusted intent; otherwise requests are
    conservative unknown/P1 rather than promoted by a hardcoded model list.
    """
    intent = (explicit_intent or "").strip().lower()
    if intent in {"primary", "foreground", "interactive", "p0"}:
        return "primary"
    if intent in {"classifier", "background", "p2"}:
        return "classifier"
    if intent in {"compaction", "p1"}:
        return "unknown"
    try:
        req = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return "unknown"
    return "unknown" if isinstance(req, dict) else "unknown"


def kind_to_priority(kind: str) -> int:
    """Lower number = higher priority."""
    mapping = {
        "primary": 0,
        "unknown": 1,
        "classifier": 2,
    }
    return mapping.get(kind, 1)
