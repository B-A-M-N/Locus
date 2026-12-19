"""Provider-facing request, response, event, and capability types."""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, Iterable, Mapping, Optional, Tuple

from gateway.security.endpoint_policy import CredentialPolicy


class TranslationMode(str, Enum):
    """How an adapter relates a canonical request to the provider protocol."""

    NATIVE_PASSTHROUGH = "native_passthrough"
    TRANSLATED = "translated"


class AuthScheme(str, Enum):
    """How the credential becomes the provider's auth header."""

    BEARER = "bearer"          # Authorization: Bearer <secret>
    X_API_KEY = "x-api-key"    # x-api-key: <secret>
    NONE = "none"              # local engines: no auth header at all


class ProviderErrorKind(str, Enum):
    """The one internal error taxonomy every adapter normalizes into."""

    AUTH_FAILURE = "auth_failure"
    RATE_LIMITED = "rate_limited"
    QUOTA_EXHAUSTED = "quota_exhausted"
    OVERLOAD = "overload"
    INVALID_REQUEST = "invalid_request"
    UPSTREAM_OUTAGE = "upstream_outage"
    #: Raised by the GATEWAY (not the provider) when the downstream client
    #: goes away mid-relay. Never a provider-health signal: the upstream
    #: may have been perfectly healthy.
    CLIENT_DISCONNECTED = "client_disconnected"
    PROTOCOL_VIOLATION = "protocol_violation"
    #: Provider accepted and executed a request but returned an explicit
    #: non-complete terminal response (for example Responses max_output_tokens).
    #: This is not a transport-health failure and must never authorize replay.
    INCOMPLETE_RESPONSE = "incomplete_response"
    UNKNOWN = "unknown"
    #: Raised by the GATEWAY (not the provider) when a request asks for a
    #: feature the adapter cannot preserve correctly.
    CAPABILITY_ERROR = "capability_error"
    #: Raised by the GATEWAY (not the provider) when the route is
    #: administratively disabled (operator control plane or static
    #: environment policy). Never a provider-health signal, never a
    #: replay trigger: the refusal proves pre-dispatch non-execution.
    ROUTE_DISABLED = "route_disabled"
    #: Raised by the GATEWAY (not the provider) when the bound
    #: credential is ineligible at dispatch time (provider-confirmed
    #: exhaustion, auth failure, or rate-limit recorded after the
    #: initial check). Never a provider-health signal, never a replay
    #: trigger: refusing a known-bad credential locally is the
    #: suppression mechanism, not evidence against the provider.
    CREDENTIAL_UNAVAILABLE = "credential_unavailable"
    #: FI-specific: an edge/WAF refusal that never reached the credential
    #: check. Only the FreeInference adapter classifies into this kind; it is
    #: deliberately NOT universal behaviour.
    EDGE_REJECTION = "edge_rejection"


class UsageProvenance(str, Enum):
    """Whether a usage number is provider-reported or gateway-estimated."""

    REPORTED = "reported"
    ESTIMATED = "estimated"


class StreamEventKind(str, Enum):
    """The one internal stream-event vocabulary every adapter maps into."""

    TEXT_DELTA = "text_delta"
    TOOL_CALL_DELTA = "tool_call_delta"
    REASONING_DELTA = "reasoning_delta"
    USAGE = "usage"
    TERMINAL = "terminal"
    ERROR = "error"


FEATURE_TOOLS = "tools"


FEATURE_STRUCTURED_OUTPUT = "structured_output"


FEATURE_STREAMING = "streaming"


FEATURE_MULTIMODAL = "multimodal"


FEATURE_REASONING = "reasoning"


FEATURE_USAGE_IN_STREAM = "usage_in_stream"


#: A provider that exposes a NATIVE asynchronous batch API the gateway can
#: delegate whole jobs to (a documented ``/v1/batches``-style endpoint that
#: accepts a job, tracks its lifecycle upstream, and reports per-request
#: results). Optional and opt-in: a provider that does not declare it MUST
#: use the gateway-managed batch strategy, never native delegation. See
#: ``gateway.providers.capabilities.native_batch_mode``.
FEATURE_NATIVE_BATCH = "native_batch"


@dataclass(frozen=True)
class ProviderError(Exception):
    """A normalized upstream failure. Everything non-2xx funnels here."""

    kind: ProviderErrorKind
    message: str = ""
    status: int = 0
    provider_code: str = ""
    retry_after: Optional[float] = None
    rate_limit_scope: str = ""
    raw: Optional[Mapping[str, Any]] = None

    def __str__(self) -> str:  # pragma: no cover - trivial
        return f"provider {self.kind.value}: {self.message or '(no detail)'}"


class PreDispatchValidationError(ValueError):
    """Local pre-dispatch validation failed; nothing was sent.

    Raised by :meth:`ProviderAdapter.send` BEFORE any socket is opened
    (bad scheme, missing hostname, credential-bearing URL, forbidden
    plain-HTTP). It subclasses :class:`ValueError` so existing
    ``except ValueError`` handlers keep catching it, but the execution
    boundary only treats THIS type as proof of non-dispatch: a bare
    ``ValueError`` escaping ``send()`` from anywhere else is ambiguous
    (an adapter may raise after sending) and must be ``UNKNOWN``.
    """


class AdapterCapabilitiesError(ProviderError):
    """A request asks for a feature the adapter cannot preserve correctly.

    Raised by ``build_request`` BEFORE any bytes are serialized or sent. The
    feature must be refused, never silently dropped or distorted.
    """

    def __init__(self, message: str, feature: str = "") -> None:
        super().__init__(kind=ProviderErrorKind.CAPABILITY_ERROR, message=message)
        self.feature = feature


class ProviderUnavailableError(Exception):
    """A bound provider adapter cannot serve this request.

    Raised when a CONFIGURED provider's adapter fails to supply its
    declared protocol behavior (e.g. ``capabilities()`` raises). For a
    configured provider, falling back to another auth scheme or a generic
    passthrough would be an unsafe default: fail closed with a typed
    configuration/provider-unavailable error instead. Bearer compatibility
    is retained only for an explicitly configured legacy passthrough
    route (no adapter bound).
    """

    status = 500
    code = "provider_unavailable"


class UnknownProviderError(KeyError):
    """Registry lookup for a provider name that has no adapter.

    Deliberately a hard error: unknown provider names must never fall back to
    some default adapter silently.
    """

    def __init__(self, name: str, known: Iterable[str]) -> None:
        self.name = name
        self.known = tuple(sorted(known))
        super().__init__(
            f"unknown provider {name!r}; known providers: {', '.join(self.known)}"
        )


@dataclass(frozen=True)
class CanonicalRequest:
    """A provider-neutral request.

    ``endpoint`` is the intent: ``chat`` | ``messages`` | ``responses`` |
    ``completion`` | ``models``. ``payload`` carries the near-native body the
    gateway forwards or translates; structured fields mirror it for capability
    checking so an adapter can refuse unpreservable features before
    serialization. ``client_headers`` are inbound headers a caller wants
    forwarded; adapters apply the deny-by-default hygiene filter before use.
    """

    endpoint: str
    model: str = ""
    stream: bool = False
    tools: Tuple[Mapping[str, Any], ...] = ()
    response_format: Optional[Mapping[str, Any]] = None
    reasoning: Optional[Mapping[str, Any]] = None
    payload: Mapping[str, Any] = field(default_factory=dict)
    client_headers: Mapping[str, str] = field(default_factory=dict)
    extra: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ProviderRequest:
    """The serialized request: everything needed to put bytes on the wire."""

    method: str
    url: str
    headers: Mapping[str, str]
    body: bytes
    # Non-secret tenant identity added by the execution boundary. Connection
    # reuse is scoped to this identity in addition to origin and credential.
    connection_scope: Tuple[str, ...] = ()


@dataclass(frozen=True)
class ProviderResponse:
    """One upstream response: status, headers, buffered body, stream handle."""

    status: int
    headers: Mapping[str, str] = field(default_factory=dict)
    body: bytes = b""
    stream: Optional[Any] = None
    # Content-free elapsed times captured by the provider transport.
    transport_timings: Mapping[str, Any] = field(default_factory=dict)

    @property
    def content_type(self) -> str:
        normalized = {str(k).lower(): str(v) for k, v in self.headers.items()}
        return (normalized.get("content-type") or "").lower()

    @property
    def is_sse(self) -> bool:
        return "text/event-stream" in self.content_type


@dataclass(frozen=True)
class ProviderTarget:
    """Where a request goes: the selected upstream root and its extras.

    ``provider``/``account`` name the validated executable identity for
    this target. They ride along so accounting, logging, and credential
    selection read ONE target instead of reassembling the identity from
    plan fields; transport uses only ``base_url``/``extra_headers``.
    """

    base_url: str
    extra_headers: Mapping[str, str] = field(default_factory=dict)
    provider: str = ""
    account: str = ""


@dataclass(frozen=True)
class ProviderCredential:
    """The credential material an adapter turns into its auth header.

    ``provider``/``account`` name the validated executable identity this
    secret was selected for. Empty means unbound (pass-through mode: the
    client's own credential IS the upstream identity). A non-empty secret
    bound to one identity must never serialize for another: adapters
    refuse the mismatch pre-dispatch instead of leaking the secret
    across a provider/account boundary.
    """

    secret: str = ""
    provider: str = ""
    account: str = ""
    #: True when the route forbids client-credential passthrough. An
    #: absent secret on such a route must never forward the caller's
    #: credential upstream; the dispatch layer fails closed first and
    #: the header builder strips as defense in depth.
    managed_route: bool = False
    #: Endpoint registry credential policy, normalized once as an enum.
    #: When NONE, no managed credential is injected and client
    #: credentials are always stripped, even if a managed secret exists.
    endpoint_credential_policy: Optional[CredentialPolicy] = None


@dataclass(frozen=True)
class TokenCount:
    """One token number plus its provenance."""

    value: int
    provenance: UsageProvenance


@dataclass(frozen=True)
class ProviderCacheCapabilities:
    """Three-state cache capability contract for one provider/account/model (LOC-R29-A01).

    Uses ``True`` (verified supported), ``False`` (explicitly unsupported), or
    ``None`` (unknown). Never infers support from generic API compatibility.
    """

    automatic_prefix_cache: Optional[bool] = None
    explicit_cache_markers: Optional[bool] = None
    session_affinity: Optional[bool] = None
    selectable_backend: Optional[bool] = None
    cache_read_reporting: Optional[bool] = None
    cache_write_reporting: Optional[bool] = None
    cache_ttl_seconds: Optional[int] = None
    native_cache_refresh: Optional[bool] = None
    synthetic_refresh_permitted: bool = False
    cache_scope_kind: str = "account_model"
    evidence_source: str = "unknown"


def provider_cache_capabilities_for(
    provider: str,
    *,
    auth_mode: str = "api_key",
) -> ProviderCacheCapabilities:
    """Return conservative provider-specific cache capability declarations."""
    p = str(provider or "").strip().lower()
    mode = str(auth_mode or "api_key").strip().lower()
    if p in {"anthropic", "claude"}:
        if mode in {"oauth", "subscription"}:
            return ProviderCacheCapabilities(
                automatic_prefix_cache=None,
                explicit_cache_markers=True,
                session_affinity=None,
                selectable_backend=False,
                cache_read_reporting=True,
                cache_write_reporting=True,
                cache_ttl_seconds=300,
                native_cache_refresh=False,
                synthetic_refresh_permitted=False,
                cache_scope_kind="account_model",
                evidence_source="provider_contract_oauth_restricted",
            )
        return ProviderCacheCapabilities(
            automatic_prefix_cache=False,
            explicit_cache_markers=True,
            session_affinity=None,
            selectable_backend=False,
            cache_read_reporting=True,
            cache_write_reporting=True,
            cache_ttl_seconds=300,
            native_cache_refresh=False,
            synthetic_refresh_permitted=False,
            cache_scope_kind="account_model",
            evidence_source="provider_contract",
        )
    if p in {"openrouter", "deepseek"}:
        return ProviderCacheCapabilities(
            automatic_prefix_cache=True,
            explicit_cache_markers=(p == "openrouter"),
            session_affinity=(p == "openrouter"),
            selectable_backend=(p == "openrouter"),
            cache_read_reporting=True,
            cache_write_reporting=None,
            cache_ttl_seconds=600,
            native_cache_refresh=False,
            synthetic_refresh_permitted=False,
            cache_scope_kind="endpoint" if p == "openrouter" else "account_model",
            evidence_source="provider_contract",
        )
    if p == "freeinference":
        return ProviderCacheCapabilities(
            automatic_prefix_cache=None,
            explicit_cache_markers=False,
            session_affinity=None,
            selectable_backend=False,
            cache_read_reporting=True,
            cache_write_reporting=None,
            cache_ttl_seconds=None,
            native_cache_refresh=False,
            synthetic_refresh_permitted=False,
            cache_scope_kind="account_model",
            evidence_source="passive_observation_only",
        )
    if p == "openai":
        return ProviderCacheCapabilities(
            automatic_prefix_cache=True,
            explicit_cache_markers=False,
            session_affinity=None,
            selectable_backend=False,
            cache_read_reporting=True,
            cache_write_reporting=False,
            cache_ttl_seconds=300,
            native_cache_refresh=False,
            synthetic_refresh_permitted=False,
            cache_scope_kind="account_model",
            evidence_source="provider_contract",
        )
    return ProviderCacheCapabilities()


@dataclass(frozen=True)
class CacheTelemetry:
    """Normalized provider cache evidence for one physical attempt.

    The read state is explicit: absence is UNKNOWN, a reported zero is MISS,
    a positive reported count is HIT, contradictory fields are CONFLICT, and
    UNSUPPORTED is reserved for an adapter that explicitly knows the provider
    cannot report this measurement. Eligible input carries its own provenance
    and provider-specific accounting basis so consumers do not guess a ratio.
    """

    read_tokens: Optional[int] = None
    write_tokens: Optional[int] = None
    read_provenance: str = "absent"
    write_provenance: str = "absent"
    observation_state: str = "UNKNOWN"
    anomaly: Optional[str] = None
    accounting_basis: str = "unknown"
    eligible_input_tokens: Optional[int] = None
    eligible_input_provenance: str = "absent"
    raw_read_tokens: Optional[int] = None
    raw_write_tokens: Optional[int] = None

    @classmethod
    def from_tokens(
        cls,
        *,
        read: Optional[TokenCount] = None,
        write: Optional[TokenCount] = None,
        eligible_input: Optional[TokenCount] = None,
        read_supported: Optional[bool] = None,
        anomaly: Optional[str] = None,
        accounting_basis: str = "unknown",
        raw_read_tokens: Optional[int] = None,
        raw_write_tokens: Optional[int] = None,
    ) -> "CacheTelemetry":
        def reported(token: Optional[TokenCount]) -> Optional[int]:
            value = getattr(token, "value", None)
            provenance = getattr(token, "provenance", None)
            if (provenance is UsageProvenance.REPORTED
                    and isinstance(value, int)
                    and not isinstance(value, bool) and value >= 0):
                return value
            return None

        read_value = reported(read)
        write_value = reported(write)
        eligible_value = reported(eligible_input)
        if (not anomaly and read_value is not None
                and eligible_value is not None
                and read_value > eligible_value):
            anomaly = "cache_read_exceeds_eligible_input"
        if anomaly:
            state = "CONFLICT"
            read_value = None
            read_source = "conflict"
        elif read_supported is False and read_value is None:
            state = "UNSUPPORTED"
            read_source = "unsupported"
        elif read_value is None:
            state = "UNKNOWN"
            read_source = "absent"
        else:
            state = "HIT" if read_value > 0 else "MISS"
            read_source = "reported"
        if anomaly and write is not None:
            write_source = "conflict"
        elif write_value is not None:
            write_source = "reported"
        elif read_supported is False and write is None:
            write_source = "unsupported"
        else:
            write_source = "absent"
        eligible_source = (
            "reported" if eligible_value is not None
            else ("estimated" if eligible_input is not None else "absent")
        )
        return cls(
            read_tokens=read_value,
            write_tokens=write_value,
            read_provenance=read_source,
            write_provenance=write_source,
            observation_state=state,
            anomaly=anomaly,
            accounting_basis=accounting_basis,
            eligible_input_tokens=eligible_value,
            eligible_input_provenance=eligible_source,
            raw_read_tokens=raw_read_tokens,
            raw_write_tokens=raw_write_tokens,
        )


@dataclass(frozen=True)
class ProviderUsage:
    """Provider-reported (or estimated) token accounting.

    Every number carries its own provenance: REPORTED when the provider
    published it, ESTIMATED when the gateway had to guess. ``raw`` preserves
    the provider's usage block for diagnostics.
    """

    input_tokens: Optional[TokenCount] = None
    output_tokens: Optional[TokenCount] = None
    cached_input_tokens: Optional[TokenCount] = None
    cache_write_tokens: Optional[TokenCount] = None
    model: str = ""
    raw: Mapping[str, Any] = field(default_factory=dict)
    # `cached_input_tokens` remains for compatibility with older consumers;
    # new telemetry uses the semantically explicit cache-read field.
    cache_read_tokens: Optional[TokenCount] = None
    cache_telemetry: CacheTelemetry = field(default_factory=CacheTelemetry)
    # OpenCode Console billing facts remain distinct from Locus's own price
    # table cost. These typed allowlisted fields are safe to persist; `raw`
    # remains diagnostic-only and is never copied into durable accounting.
    opencode_cost_usd: Optional[Decimal] = None
    opencode_list_cost_usd: Optional[Decimal] = None
    opencode_billing_source: str = ""
    opencode_cost_estimated: Optional[bool] = None
    opencode_allowance_usd: Optional[Decimal] = None


@dataclass(frozen=True)
class StreamEvent:
    """One normalized stream event.

    ``terminal`` events with ``incomplete=True`` mean inference did not
    complete. This can be an explicit provider terminal such as
    ``response.incomplete`` or an adapter marker for a stream that ended
    without a terminal frame; both are unsuccessful outcomes.
    """

    kind: StreamEventKind
    text: str = ""
    tool_name: str = ""
    tool_arguments: str = ""
    finish_reason: str = ""
    usage: Optional[ProviderUsage] = None
    error: Optional[ProviderError] = None
    terminal_kind: str = ""
    incomplete: bool = False
    detail: str = ""


@dataclass
class Execution:
    """A handle carrying enough state for ``cancel()`` to abort in flight."""

    provider: str
    request: ProviderRequest
    response: Optional[ProviderResponse] = None
    raw_handle: Optional[Any] = None
    cancelled: bool = False

    def cancel(self) -> None:
        self.cancelled = True
        handle = self.raw_handle
        if handle is not None:
            try:
                handle.close()
            except Exception:
                pass


@dataclass(frozen=True)
class ProviderCapabilities:
    """Frozen capability record for one provider."""

    provider: str
    protocol_family: str
    translation_mode: TranslationMode
    auth_scheme: AuthScheme
    features: frozenset
    stream_terminal_kinds: Tuple[str, ...] = ()
    context_window: Optional[int] = None
    extras: Mapping[str, Any] = field(default_factory=dict)

    def has_feature(self, feature: str) -> bool:
        return feature in self.features
