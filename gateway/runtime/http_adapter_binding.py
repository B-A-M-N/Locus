"""Resolve an adapter from one HTTP execution context."""
from __future__ import annotations

from typing import Any


def route_adapter_for_context(context: Any) -> Any:
    """Use the pinned route adapter, falling back only for direct fixtures."""
    if getattr(context, "route_adapter_pinned", False):
        return getattr(context, "route_adapter", None)
    handler = getattr(context, "handler", None)
    resolver = getattr(handler, "_route_adapter", None)
    return resolver() if callable(resolver) else None
