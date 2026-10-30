"""Request classification feeding retry-count and admission-priority decisions.

Extracted byte-exact from ``fi_gateway.py``. Pure functions: size bucket ->
max retries, and request kind -> admission priority. No I/O, no shared state.
The retry *attempt orchestration* itself lives in the shared runaway guard
(``_make_guard_bridge``); this module only classifies the request that feeds it.
"""
import json
from urllib.parse import urlsplit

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


def _path_is_ancillary(path: str, method: str) -> bool:
    """Identify gateway operations that should yield to generation traffic."""
    try:
        normalized = urlsplit(path).path.rstrip("/").lower() or "/"
    except (TypeError, ValueError):
        normalized = ""
    verb = str(method or "").upper()

    # Batch submission, polling, cancellation, and file operations consume
    # provider and gateway resources without being interactive generations.
    # Match the versioned endpoint at any environment prefix (for example
    # /staging/v1/batches/...) while keeping similar unrelated paths alone.
    for endpoint in ("/v1/batches", "/v1/files"):
        if normalized.endswith(endpoint) or normalized.endswith(endpoint + "/"):
            return True
        if endpoint + "/" in normalized:
            return True

    # Model discovery is metadata work. Health/readiness endpoints are local
    # control-plane responses and never acquire upstream admission slots.
    return verb in {"GET", "HEAD"} and normalized.endswith("/v1/models")


def classify_request_kind(
    body: bytes,
    explicit_intent: str = "",
    *,
    path: str = "",
    method: str = "",
    trusted_muse_foreground: bool = False,
) -> str:
    """Classify foreground and ancillary work into bounded priority classes.

    ``trusted_muse_foreground`` is supplied only by the identity layer after
    validating an authenticated client against ``priority_clients``. Model
    names alone never grant priority. Batch/file and model-discovery paths are
    always ancillary, even when an allowlisted client sends a foreground hint.
    """
    if _path_is_ancillary(path, method):
        return "classifier"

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
    if (
        trusted_muse_foreground
        and str(method or "").upper() == "POST"
        and any(
            urlsplit(path).path.lower().endswith(endpoint)
            for endpoint in (
                "/v1/chat/completions", "/v1/completions",
                "/v1/responses", "/v1/messages",
            )
        )
        and isinstance(req, dict)
        and str(req.get("model", "")).strip().lower().startswith("muse-")
    ):
        return "primary"
    return "unknown"


def kind_to_priority(kind: str) -> int:
    """Lower number = higher priority."""
    mapping = {
        "primary": 0,
        "unknown": 1,
        "classifier": 2,
    }
    return mapping.get(kind, 1)
