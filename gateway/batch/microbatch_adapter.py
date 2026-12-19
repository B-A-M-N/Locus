"""Microbatch request/result contracts and verified synthetic adapter (LOC-R28-02)."""
from __future__ import annotations

from dataclasses import dataclass, field
import threading
from typing import Any, Mapping, Protocol, Sequence


@dataclass
class MicrobatchItem:
    """One logical request eligible for capability-gated microbatching."""

    logical_request_id: str
    principal_id: str
    payload_bytes: bytes
    estimated_input_tokens: int
    deadline_monotonic: float
    cancel_event: threading.Event = field(default_factory=threading.Event)
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @property
    def is_cancelled(self) -> bool:
        return self.cancel_event.is_set()


@dataclass(frozen=True)
class MicrobatchItemResult:
    """Per-logical-request outcome returned by an aggregate backend."""

    logical_request_id: str
    status: int
    body: bytes
    input_tokens: int = 0
    output_tokens: int = 0
    cache_status: str = "UNKNOWN"
    error: str | None = None
    cancelled: bool = False


class MicrobatchBackendAdapter(Protocol):
    """Explicit multi-request execution contract for compatible backends."""

    supports_microbatch_aggregation: bool
    distinguishes_individual_requests: bool

    def execute_aggregate(
        self,
        items: Sequence[MicrobatchItem],
    ) -> Mapping[str, MicrobatchItemResult]:
        ...


class SyntheticMicrobatchBackend:
    """Verified compatible multi-request backend for deterministic testing."""

    supports_microbatch_aggregation: bool = True
    distinguishes_individual_requests: bool = True

    def __init__(self, *, cache_status: str = "UNKNOWN") -> None:
        self.cache_status = cache_status
        self.aggregate_calls: list[list[str]] = []

    def execute_aggregate(
        self,
        items: Sequence[MicrobatchItem],
    ) -> Mapping[str, MicrobatchItemResult]:
        active_ids = [it.logical_request_id for it in items if not it.is_cancelled]
        self.aggregate_calls.append(list(active_ids))
        results: dict[str, MicrobatchItemResult] = {}
        for item in items:
            if item.is_cancelled:
                results[item.logical_request_id] = MicrobatchItemResult(
                    logical_request_id=item.logical_request_id,
                    status=499,
                    body=b"",
                    cancelled=True,
                    error="client_cancelled",
                )
            else:
                results[item.logical_request_id] = MicrobatchItemResult(
                    logical_request_id=item.logical_request_id,
                    status=200,
                    body=b'{"ok":true,"id":"' + item.logical_request_id.encode("ascii") + b'"}',
                    input_tokens=item.estimated_input_tokens,
                    output_tokens=8,
                    cache_status=self.cache_status,
                )
        return results


__all__ = [
    "MicrobatchBackendAdapter",
    "MicrobatchItem",
    "MicrobatchItemResult",
    "SyntheticMicrobatchBackend",
]
