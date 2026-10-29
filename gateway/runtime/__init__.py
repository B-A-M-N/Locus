"""gateway.runtime — sole composition and request-orchestration layer.

Coordinates operations; every other module owns the decisions and
mechanics in its own domain.
"""

from gateway.runtime.context import (
    RequestPlan,
    RequestResources,
    RuntimeGeneration,
    new_logical_request_id,
)
from gateway.runtime.composition import (
    Runtime,
    adopt_handler_runtime,
    build_generation,
    build_runtime,
)

__all__ = [
    "Runtime",
    "RuntimeGeneration",
    "RequestPlan",
    "RequestResources",
    "adopt_handler_runtime",
    "build_generation",
    "build_runtime",
    "new_logical_request_id",
]
