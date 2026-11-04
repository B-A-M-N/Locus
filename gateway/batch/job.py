"""Batch data model: durable job records, per-request results, usage provenance."""
from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class BatchExecutionMode(str, Enum):
    """How a job is executed against its provider.

    ``NATIVE`` delegates the whole job to a provider-declared asynchronous
    batch API (``FEATURE_NATIVE_BATCH``). ``GATEWAY_MANAGED`` runs each
    request through the gateway's existing inference path under admission
    control. The mode is resolved from the provider's declared capabilities
    at submission time, before any upstream traffic.
    """

    NATIVE = "native"
    GATEWAY_MANAGED = "gateway_managed"


class BatchJobState(str, Enum):
    """Durable lifecycle state of one batch job.

    ``PENDING`` is recorded before the first upstream submission attempt so
    an interrupted submission reconciles on restart instead of being lost.
    ``UNCERTAIN`` marks an upstream operation whose completion status cannot
    be proven after an interruption; it must be reconciled, never replayed
    blindly.
    """

    PENDING = "pending"          # recorded, no upstream submission yet
    QUEUED = "queued"            # accepted by upstream (native) or admission
    RUNNING = "running"          # actively executing (gateway-managed) / in flight (native)
    COMPLETED = "completed"      # all requests have a terminal result and usage is known
    FAILED = "failed"            # a terminal failure prevents completion
    CANCELLED = "cancelled"      # operator/client cancelled before terminal completion
    UNCERTAIN = "uncertain"      # interrupted upstream work; requires reconciliation


class UsageProvenance(str, Enum):
    """Provenance of a token or cost figure in a batch record.

    ``KNOWN`` is provider-reported (authoritative). ``ESTIMATED`` is gateway
    computed (e.g. an admission weight or price * tokens when the provider
    published neither). ``UNKNOWN`` means the value could not be established
    at all. These are deliberately distinct from per-attempt telemetry's
    reported/estimated vocabulary because a batch record must never present
    an unknown or estimated value as authoritative.
    """

    KNOWN = "known"
    ESTIMATED = "estimated"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class UsageFigure:
    """One token or cost number plus its provenance."""

    value: Optional[int]
    provenance: UsageProvenance

    @classmethod
    def unknown(cls) -> "UsageFigure":
        return cls(None, UsageProvenance.UNKNOWN)

    def to_dict(self) -> Dict[str, Any]:
        return {"value": self.value, "provenance": self.provenance.value}


@dataclass(frozen=True)
class JobUsageSummary:
    """Aggregate token usage and cost for a job with per-part provenance.

    ``cost_provenance`` distinguishes an actually billed cost (KNOWN) from a
    price-per-token estimate (ESTIMATED) and from a value that cannot be
    established (UNKNOWN). No batch record reports an unknown or estimated
    cost as a billed figure.
    """

    input_tokens: UsageFigure = field(default_factory=UsageFigure.unknown)
    output_tokens: UsageFigure = field(default_factory=UsageFigure.unknown)
    cost_usd: UsageFigure = field(default_factory=UsageFigure.unknown)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "input_tokens": self.input_tokens.to_dict(),
            "output_tokens": self.output_tokens.to_dict(),
            "cost_usd": self.cost_usd.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: Optional[Dict[str, Any]]) -> "JobUsageSummary":
        if not isinstance(data, dict):
            return cls()
        return cls(
            input_tokens=_figure(data.get("input_tokens")),
            output_tokens=_figure(data.get("output_tokens")),
            cost_usd=_figure(data.get("cost_usd")),
        )


def _figure(data: Any) -> UsageFigure:
    if not isinstance(data, dict):
        return UsageFigure.unknown()
    provenance = UsageProvenance(data.get("provenance", "unknown"))
    return UsageFigure(_maybe_int(data.get("value")), provenance)


def _maybe_int(value: Any) -> Optional[int]:
    if isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


class RequestOutcome(str, Enum):
    """Terminal outcome of one request inside a batch.

    Mirrors the gateway's request lifecycle: ``completed`` (verified
    terminal), ``failed`` (terminal provider/gateway failure), ``uncertain``
    (interrupted; completion unknown), ``cancelled``. Never replayed after a
    visible result.
    """

    COMPLETED = "completed"
    FAILED = "failed"
    UNCERTAIN = "uncertain"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class BatchRequestResult:
    """Per-request terminal result. Keeps CONTENT out of records.

    Only bounded timings, counts, typed outcomes, and approved provider
    identifiers are stored. Prompt and response text never appear here;
    ``index`` is the 0-based position in the submitted request list and an
    `Upstream Id`` ties the record to the provider's own identifier.
    """

    index: int
    outcome: RequestOutcome
    status: int = 0
    adapter_name: str = ""
    provider: str = ""
    account: str = ""
    model: str = ""
    upstream_id: str = ""
    error_kind: str = ""
    error_code: str = ""
    evidence: str = ""
    duration_ms: Optional[float] = None
    usage: JobUsageSummary = field(default_factory=JobUsageSummary)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "index": self.index,
            "outcome": self.outcome.value,
            "status": self.status,
            "adapter_name": self.adapter_name,
            "provider": self.provider,
            "account": self.account,
            "model": self.model,
            "upstream_id": self.upstream_id,
            "error_kind": self.error_kind,
            "error_code": self.error_code,
            "evidence": self.evidence,
            "duration_ms": self.duration_ms,
            "usage": self.usage.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "BatchRequestResult":
        return cls(
            index=int(data.get("index", 0)),
            outcome=RequestOutcome(data.get("outcome", "uncertain")),
            status=int(data.get("status", 0) or 0),
            adapter_name=str(data.get("adapter_name", "")),
            provider=str(data.get("provider", "")),
            account=str(data.get("account", "")),
            model=str(data.get("model", "")),
            upstream_id=str(data.get("upstream_id", "")),
            error_kind=str(data.get("error_kind", "")),
            error_code=str(data.get("error_code", "")),
            evidence=str(data.get("evidence", "")),
            duration_ms=(
                float(data["duration_ms"]) if data.get("duration_ms") is not None else None),
            usage=JobUsageSummary.from_dict(data.get("usage")),
        )


@dataclass
class BatchJobRecord:
    """The durable record of one batch job.

    ``requests`` carries the submitter's per-request descriptors (index,
    model, and a validated, bounded payload fingerprint -- never content).
    ``results`` accumulates one :class:`BatchRequestResult` per request index
    as it settles. ``usage`` aggregates tokens/cost. ``mode`` is fixed at
    submission from the provider capability declaration, so a provider that
    later loses native-batch support cannot silently change how an
    in-flight job is executed.
    """

    job_id: str
    client: str                      # owning client identity (authorized principal name)
    environment: str
    provider: str
    account: str
    mode: BatchExecutionMode
    state: BatchJobState
    idempotency_key: str = ""
    upstream_batch_id: str = ""
    #: A client/operator asked to cancel a job that was already RUNNING (or
    #: whose upstream completion is UNKNOWN). The job is NOT silently marked
    #: CANCELLED: the flag records the cancellation request and the owning
    #: executor reconciles the in-flight work at the next boundary, converting
    #: to CANCELLED only when it can prove no visible output was delivered.
    #: PENDING/QUEUED jobs are cancelled locally without setting this flag.
    cancel_requested: bool = False
    requests: List[Dict[str, Any]] = field(default_factory=list)
    results: List[BatchRequestResult] = field(default_factory=list)
    usage: JobUsageSummary = field(default_factory=JobUsageSummary)
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    request_count: int = 0

    def error_kind_code_pairs(self) -> List[Dict[str, Any]]:
        """Content-free failure summary per settled request."""
        return [{
            "index": r.index, "outcome": r.outcome.value,
            "error_kind": r.error_kind, "error_code": r.error_code,
        } for r in self.results]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def __post_init__(self) -> None:
        if self.request_count <= 0:
            self.request_count = len(self.requests)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "BatchJobRecord":
        created = data.get("created_at", time.time())
        updated = data.get("updated_at", created)
        return cls(
            job_id=str(data.get("job_id", "")),
            client=str(data.get("client", "")),
            environment=str(data.get("environment", "")),
            provider=str(data.get("provider", "")),
            account=str(data.get("account", "")),
            mode=BatchExecutionMode(data.get("mode", "gateway_managed")),
            state=BatchJobState(
                data.get("state") if data.get("state") in BatchJobState._value2member_map_
                else "pending"),
            idempotency_key=str(data.get("idempotency_key", "")),
            upstream_batch_id=str(data.get("upstream_batch_id", "")),
            cancel_requested=bool(data.get("cancel_requested", False)),
            requests=list(data.get("requests") or []),
            results=[
                BatchRequestResult.from_dict(item)
                for item in data.get("results") or []
                if isinstance(item, dict)],
            usage=JobUsageSummary.from_dict(data.get("usage")),
            created_at=float(created),
            updated_at=float(updated),
            request_count=int(data.get("request_count", 0) or 0),
        )


__all__ = [
    "BatchExecutionMode", "BatchJobRecord", "BatchJobState",
    "BatchRequestResult", "JobUsageSummary", "RequestOutcome",
    "UsageFigure", "UsageProvenance",
]