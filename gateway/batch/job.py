"""Batch data model: durable job records, per-request results, usage provenance.

State machine (single owner: ``gateway.batch.store``; see also
``gateway/batch/README.md``)::

    PENDING --claim (CAS, single worker)--> SUBMITTING
    SUBMITTING --remote id recorded--> QUEUED --poll--> RUNNING
        --> COMPLETED | FAILED | CANCELLED
    SUBMITTING (no remote id, interrupted) --> UNCERTAIN (never resubmitted)
    PENDING + complete staged payload --> resumable (stays PENDING)
    PENDING, no staged payload --> FAILED (local, no dispatch; NOT uncertain)
    QUEUED (native, remote id) --> stays QUEUED (poll, never local-cancel)
    RUNNING / UNCERTAIN --> UNCERTAIN on interrupt (reconcile, never replay)

Mode resolution is capability AND operator enablement, not capability
alone: ``provider_default`` resolves to NATIVE only when the provider
declares ``FEATURE_NATIVE_BATCH`` *and* the operator allowlists that
provider in ``batch_native_providers`` (``LOCUS_BATCH_NATIVE_PROVIDERS``,
default empty). An explicit ``native`` request fails closed unless both
hold; it never silently weakens to gateway-managed.
"""
from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_EVEN, InvalidOperation
from enum import Enum
from typing import Any, Dict, List, Optional, Union

#: Microdollars per USD. Money in batch records is stored as integer
#: microdollars (``cost_micros``) so fractional cents survive round-trips
#: that the historical integer ``cost_usd`` figure could not represent.
MICRODOLLARS_PER_USD = 1_000_000

class BatchRecordCorruptionError(ValueError):
    """A persisted batch record carries an unknown mode/state/outcome.

    Hydration must fail closed with this typed error; it must never
    silently default an unknown persisted value to GATEWAY_MANAGED or
    PENDING (that would change how an in-flight job executes or resurrect
    a job that was never pending).
    """


MoneyAmount = Union[int, str, Decimal]

def _to_decimal(amount: MoneyAmount) -> Decimal:
    """Exact Decimal for a money amount; rejects bool/float-imprecision traps."""
    if isinstance(amount, bool):
        raise ValueError("money amount must not be a bool")
    if isinstance(amount, Decimal):
        value = amount
    elif isinstance(amount, int):
        value = Decimal(amount)
    elif isinstance(amount, str):
        try:
            value = Decimal(amount.strip())
        except (InvalidOperation, AttributeError) as exc:
            raise ValueError(f"invalid money amount {amount!r}") from exc
    elif isinstance(amount, float):
        # Floats are accepted only via their shortest repr so 0.1 does not
        # become 0.10000000000000000555...; callers should prefer Decimal/str.
        value = Decimal(repr(amount))
    else:
        raise ValueError(f"invalid money amount type {type(amount).__name__}")
    if not value.is_finite():
        raise ValueError("money amount must be finite")
    if value < 0:
        raise ValueError("money amount must not be negative")
    return value


def usd_to_micros(amount: MoneyAmount, *, rounding: Any = ROUND_HALF_EVEN) -> int:
    """Convert USD to integer microdollars.

    Default rounding is HALF_EVEN (exact money conversion). For a
    reservation use :func:`reserve_micros_from_usd`, which rounds UP so a
    sub-micro remainder never under-reserves.
    """
    micros = _to_decimal(amount) * MICRODOLLARS_PER_USD
    return int(micros.to_integral_value(rounding=rounding))


def reserve_micros_from_usd(amount: MoneyAmount) -> int:
    """Conservative reservation: ``ceil(usd * 1e6)`` microdollars.

    Any positive remainder below one micro still reserves one micro;
    an exact micro lands on itself. Never rounds down.
    """
    return usd_to_micros(amount, rounding=ROUND_CEILING)


def micros_to_usd(micros: int) -> Decimal:
    """Exact USD Decimal for integer microdollars."""
    if isinstance(micros, bool) or not isinstance(micros, int):
        raise ValueError("micros must be an int")
    if micros < 0:
        raise ValueError("micros must not be negative")
    return Decimal(micros) / Decimal(MICRODOLLARS_PER_USD)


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
    SUBMITTING = "submitting"    # CAS-claimed by one worker; submission in flight, remote id unknown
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
    #: Precise money: integer microdollars. ``cost_usd`` is retained only
    #: for backwards compatibility with historical records (its int value
    #: was whole dollars); new code must read ``cost_micros``.
    cost_micros: UsageFigure = field(default_factory=UsageFigure.unknown)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "input_tokens": self.input_tokens.to_dict(),
            "output_tokens": self.output_tokens.to_dict(),
            "cost_usd": self.cost_usd.to_dict(),
            "cost_micros": self.cost_micros.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: Optional[Dict[str, Any]]) -> "JobUsageSummary":
        if not isinstance(data, dict):
            return cls()
        cost_usd = _figure(data.get("cost_usd"))
        cost_micros = _figure_micros(data, cost_usd)
        return cls(
            input_tokens=_figure(data.get("input_tokens")),
            output_tokens=_figure(data.get("output_tokens")),
            cost_usd=cost_usd,
            cost_micros=cost_micros,
        )


def _figure_micros(data: Dict[str, Any], cost_usd: UsageFigure) -> UsageFigure:
    """Parse ``cost_micros``, migrating historical ``cost_usd`` without relabelling.

    Migration rule (the point of the money model): provenance is preserved
    exactly. An UNKNOWN historical figure stays UNKNOWN with no value --
    it is never upgraded to ESTIMATED, and a whole-dollar int is never
    treated as a precise micro figure. Only a KNOWN/ESTIMATED historical
    whole-dollar value converts (``dollars * 1e6``), keeping its provenance.
    """
    if isinstance(data.get("cost_micros"), dict):
        return _figure(data.get("cost_micros"), strict_int=True)
    if cost_usd.provenance == UsageProvenance.UNKNOWN or cost_usd.value is None:
        return UsageFigure.unknown()
    if cost_usd.provenance in (UsageProvenance.KNOWN, UsageProvenance.ESTIMATED):
        return UsageFigure(cost_usd.value * MICRODOLLARS_PER_USD, cost_usd.provenance)
    return UsageFigure.unknown()


def _figure(data: Any, *, strict_int: bool = False) -> UsageFigure:
    if not isinstance(data, dict):
        return UsageFigure.unknown()
    try:
        provenance = UsageProvenance(data.get("provenance", "unknown"))
    except ValueError:
        return UsageFigure.unknown()
    if provenance == UsageProvenance.UNKNOWN:
        # An unknown figure carries no value, whatever a corrupt/legacy
        # payload claims; never promote it to a number.
        return UsageFigure.unknown()
    value = _maybe_int(data.get("value"), strict=strict_int)
    if value is None:
        # Corrupt / non-integral / string / fractional / negative values
        # must NOT stay KNOWN/ESTIMATED with a truncated or missing
        # number: the whole figure degrades to UNKNOWN.
        return UsageFigure.unknown()
    return UsageFigure(value, provenance)


def _maybe_int(value: Any, *, strict: bool = False) -> Optional[int]:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float):
        # Never silently truncate a fractional money/token value.
        if not value.is_integer():
            return None
        ivalue = int(value)
        return ivalue if ivalue >= 0 else None
    if isinstance(value, Decimal):
        if value != value.to_integral_value():
            return None
        ivalue = int(value)
        return ivalue if ivalue >= 0 else None
    # Strings (even numeric ones), None, and other types are corrupt for
    # a typed figure: never coerce them into a KNOWN number.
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
    # ---- executable capacity scope -------------------------------------
    # The Go authority enforces SCOPED concurrency limits, so the
    # background submission's permit must carry the COMPLETE executable
    # identity: the resolved executable model, the canonical target, the
    # endpoint, and the outbound credential-capacity scope (an opaque
    # bucket/fingerprint -- NEVER secret material).
    #
    # ``model`` is the single executable model this job's submission is
    # charged to. A native job with SEVERAL executable models cannot be
    # represented by one model-scoped permit, so it is refused explicitly
    # rather than charged to an arbitrary model; ``models`` records every
    # declared executable model so that refusal can be detected.
    model: str = ""
    models: List[str] = field(default_factory=list)
    target_id: str = ""
    endpoint: str = ""
    credential_scope: str = ""
    runtime_generation: int = 0
    #: Number of provider-explicit retryable (429/5xx) submit responses
    #: recorded for this job. A SUBMITTING job with attempts > 0 was NOT
    #: dispatched (the provider answered retryable), so it stays claimable
    #: for retry within the executor's retry budget -- unlike a crash
    #: window (attempts == 0, no response), which reconciles to UNCERTAIN.
    submit_attempts: int = 0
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

    @property
    def terminal(self) -> bool:
        """True if the job has reached a terminal state."""
        return self.state in (
            BatchJobState.COMPLETED,
            BatchJobState.FAILED,
            BatchJobState.CANCELLED,
        )

    @property
    def is_terminal(self) -> bool:
        """Alias for terminal property."""
        return self.terminal

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "BatchJobRecord":
        created = data.get("created_at", time.time())
        updated = data.get("updated_at", created)
        raw_mode = data.get("mode", "gateway_managed")
        raw_state = data.get("state")
        try:
            mode = BatchExecutionMode(raw_mode)
        except ValueError as exc:
            raise BatchRecordCorruptionError(
                f"unknown persisted batch execution mode {raw_mode!r}") from exc
        try:
            state = BatchJobState(raw_state)
        except ValueError as exc:
            raise BatchRecordCorruptionError(
                f"unknown persisted batch job state {raw_state!r}") from exc
        return cls(
            job_id=str(data.get("job_id", "")),
            client=str(data.get("client", "")),
            environment=str(data.get("environment", "")),
            provider=str(data.get("provider", "")),
            account=str(data.get("account", "")),
            mode=mode,
            state=state,
            idempotency_key=str(data.get("idempotency_key", "")),
            upstream_batch_id=str(data.get("upstream_batch_id", "")),
            submit_attempts=int(data.get("submit_attempts", 0) or 0),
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
    "MICRODOLLARS_PER_USD", "BatchExecutionMode", "BatchJobRecord", "BatchJobState",
    "BatchRecordCorruptionError",
    "BatchRequestResult", "JobUsageSummary", "RequestOutcome",
    "UsageFigure", "UsageProvenance", "micros_to_usd",
    "reserve_micros_from_usd", "usd_to_micros",
]