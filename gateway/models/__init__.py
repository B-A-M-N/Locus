"""Model identity package: capabilities, aliases, registry (Phase 3b)."""

from gateway.models.aliases import (
    AliasError,
    AliasResolutionError,
    AliasTable,
    AliasValidationError,
)
from gateway.models.capabilities import ModelCapabilities
from gateway.models.registry import (
    ModelRegistry,
    ModelRegistryError,
    ModelSpec,
    UnknownModelError,
)

__all__ = [
    "AliasError",
    "AliasResolutionError",
    "AliasTable",
    "AliasValidationError",
    "ModelCapabilities",
    "ModelRegistry",
    "ModelRegistryError",
    "ModelSpec",
    "UnknownModelError",
]
