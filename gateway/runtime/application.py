"""Shared application reference attached to the HTTP server."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class GatewayApplication:
    """Stable handler-facing reference to the published runtime.

    The application reference itself is immutable. Runtime publication swaps
    ``runtime.generation`` atomically, while accepted requests pin one
    generation from that runtime before resolving their route.
    """

    runtime: Any

    @property
    def generation(self) -> Any:
        return getattr(self.runtime, "generation", None)


__all__ = ["GatewayApplication"]
