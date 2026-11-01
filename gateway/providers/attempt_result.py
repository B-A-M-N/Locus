"""Normalized result type for one physical provider attempt."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Tuple

from gateway.providers.base import (
    ProviderError, ProviderRequest, ProviderTarget, ProviderUsage, StreamEvent,
)
from gateway.transport import OutcomeEvidence


@dataclass(frozen=True)
class AttemptResult:
    """Normalized outcome of one physical upstream attempt."""

    adapter_name: str
    target: ProviderTarget
    request: ProviderRequest
    status: int = 0
    headers: Mapping[str, str] = field(default_factory=dict)
    body: bytes = b""
    events: Tuple[StreamEvent, ...] = ()
    terminal_incomplete: bool = False
    error: Optional[ProviderError] = None
    usage: Optional[ProviderUsage] = None
    evidence: OutcomeEvidence = OutcomeEvidence.UNKNOWN
    # Typed terminal guard verdict (gateway.streaming.
    # TerminalGuardVerdict) when a completed 2xx body was classified
    # as a non-progressing completion (warmup stub or unclassified
    # no-progress). Set even though ``error`` is also set: the
    # coordinator consumes the verdict for stub-budget/fuse/retry
    # decisions. None for genuine progress or when no classifier was
    # provided.
    guard_verdict: Optional[Any] = None
    # Route-disable generation that authorized (or, on refusal,
    # denied) this attempt: the coordinator stamps every physical
    # attempt so dispatch records pin the exact policy version, and
    # a disable-then-enable sequence cannot masquerade as continuous
    # enablement. Zero when route administration is not in play.
    route_disable_generation: int = 0
    # Content-free failure facts from the adapter's transport boundary.
    # Values are allowlisted by phase/category/reused; never exception text.
    transport_diagnostic: Mapping[str, Any] = field(default_factory=dict)
    # Content-free connect/write/response-header intervals from the adapter.
    transport_timings: Mapping[str, Any] = field(default_factory=dict)
