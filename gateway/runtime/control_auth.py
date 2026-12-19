"""Shared authentication policy for gateway operator HTTP endpoints."""

from __future__ import annotations

import hmac
from typing import Any

from gateway.config import (
    GATEWAY_STATUS_HEADER,
    LEGACY_GATEWAY_STATUS_HEADER,
    active_generation_config,
)


def authorize_control_request(handler: Any) -> bool:
    """Verify the configured status credential using the active config."""
    presented = (handler.headers.get(GATEWAY_STATUS_HEADER, "")
                 or handler.headers.get(LEGACY_GATEWAY_STATUS_HEADER, ""))
    status_secret = active_generation_config(handler).status_api_key
    return bool(
        presented and status_secret
        and hmac.compare_digest(presented, status_secret)
    )


__all__ = ["authorize_control_request"]
