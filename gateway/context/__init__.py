"""Protected passive context characterization and cooperative context contracts (LOC-R29)."""
from __future__ import annotations

from gateway.context.characterization import characterize_request_context
from gateway.context.prefix_identity import (
    PrefixCharacterization,
    PrefixCheckpoint,
    compute_incremental_prefix_chain,
    longest_common_prefix_checkpoint,
)

__all__ = [
    "PrefixCharacterization",
    "PrefixCheckpoint",
    "characterize_request_context",
    "compute_incremental_prefix_chain",
    "longest_common_prefix_checkpoint",
]
