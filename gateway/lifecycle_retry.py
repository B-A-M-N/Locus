"""Pure retry classification and backoff policy."""
from __future__ import annotations

import random
from typing import TYPE_CHECKING

from gateway.routing import retry_after_seconds

if TYPE_CHECKING:
    from gateway.config import GatewayConfig


def retryable_failure(status: int, category: str) -> bool:
    """
    Whether a failed attempt is worth repeating.

    ``edge_rejection`` is deliberately excluded. A WAF/CDN refusal is
    deterministic for this client, so an immediate retry only repeats the
    same blocked request -- and would keep an upstream circuit open against
    a provider that is actually healthy. The caller should fix its client
    identity rather than hammer the edge.

    ``route_disabled`` is likewise excluded: an administrative refusal
    is deterministic for this deployment, so retrying only repeats the
    same denied dispatch. The operator must re-enable the route first.

    ``credential_unavailable`` is likewise excluded: the bound
    credential is known-bad until requalified, so an immediate retry
    would repeat the same refused dispatch.
    """
    if category in {"edge_rejection", "upstream_redirect_rejected",
                    "route_disabled", "credential_unavailable"}:
        return False
    return status == 429 or category in {
        "provider_route_exhausted", "upstream_5xx", "timeout", "tls",
        "connection", "transport",
    }


def retry_delay(config: GatewayConfig, attempt: int, retry_after: "str | None") -> float:
    advertised = retry_after_seconds(retry_after)
    base = (
        advertised
        if advertised is not None
        else config.retry_base_seconds * (2 ** max(0, attempt))
    )
    base = min(config.retry_max_seconds, max(0.0, base))
    jitter = base * config.retry_jitter * (2 * random.random() - 1)
    return min(config.retry_max_seconds, max(0.0, base + jitter))

