"""Provider-adapter contract: capabilities, canonical/serialized types,
normalized errors, stream-event vocabulary, and the shared transport/hygiene
contract every adapter reuses. Direct connection pooling and pinned transport
policy live in :mod:`gateway.providers.transport_policy`.

Design rules encoded here (from the provider-abstraction audit):

1. Adapters declare a translation mode: NATIVE_PASSTHROUGH forwards a
   near-native payload unchanged; TRANSLATED converts between unrelated
   protocol families. Neither is universal -- each adapter owns its own.
2. Translation must only advertise features it can preserve correctly. The
   capability check below turns a request for an unpreservable feature into an
   explicit :class:`AdapterCapabilitiesError`, never a silent degradation.
3. Terminal stream events are provider-specific: every adapter declares
   ``stream_terminal_kinds`` from ITS OWN event vocabulary. There is no
   generic "saw a [DONE]" authority here.
4. A 200 whose body does not match the provider's declared shape is a
   protocol violation, not success.

This module owns provider types and adapter behavior. It imports no gateway
scheduling or admission authority.
"""
from __future__ import annotations

import hashlib
import json
import urllib.error
import urllib.request
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import (
    Any,
    Dict,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Optional,
    Tuple,
)

from gateway.security.headers import (
    ALLOWED_CLIENT_HEADERS,
    GATEWAY_HEADER_PREFIX,
    HOP_BY_HOP_HEADERS,
)
from gateway.routing import join_upstream_url
from gateway.transport import classify_transport_failure

from gateway.providers.transport_policy import (
    NoRedirectHandler, TransportPolicy, TransportPolicySnapshot,
    _DIRECT_CONNECTION_POOL, _DirectHTTPConnectionPool, _PooledHTTPResponse,
    _ReusableHTTPConnection, _ReusableHTTPSConnection,
    _connection_reuse_enabled, _enable_low_latency_tcp,
    _insecure_upstream_auth_permitted, _is_loopback_host,
    _loopback_plaintext_permitted, build_isolated_opener,
    pin_transport_policy, pinned_transport_policy,
    snapshot_transport_policy_from_env, unpin_transport_policy,
)



# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# Feature constants
# ---------------------------------------------------------------------------

FEATURE_TOOLS = "tools"
FEATURE_STRUCTURED_OUTPUT = "structured_output"
FEATURE_STREAMING = "streaming"
FEATURE_MULTIMODAL = "multimodal"
FEATURE_REASONING = "reasoning"
FEATURE_USAGE_IN_STREAM = "usage_in_stream"


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# Request / response types
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# Usage
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TokenCount:
    """One token number plus its provenance."""

    value: int
    provenance: UsageProvenance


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


def _int_or_none(value: Any) -> Optional[int]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if value < 0:
        return None
    return int(value)


def usage_block_from(response: ProviderResponse) -> Optional[Dict[str, Any]]:
    """Extract the ``usage`` dict from a buffered JSON response body."""
    try:
        payload = json.loads(response.body.decode("utf-8", errors="strict"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        return None
    if not isinstance(payload, dict):
        return None
    usage = payload.get("usage")
    if isinstance(usage, dict):
        return dict(usage)
    nested = payload.get("response")
    if isinstance(nested, dict) and isinstance(nested.get("usage"), dict):
        return dict(nested["usage"])
    return None


# ---------------------------------------------------------------------------
# Stream events
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# SSE framing: gateway.streaming is the single authority.
# ---------------------------------------------------------------------------
# ``gateway.streaming`` does not import this module, so importing the
# canonical helpers here is cycle-safe. The legacy names below are kept as
# aliases so existing ``from gateway.providers.base import ...`` consumers
# (and their ``except StreamFrameTooLarge`` clauses) keep working against
# the one implementation.
from gateway.streaming import (
    SSEFrameTooLarge,
    _iter_sse_events,
    _parse_sse_event,
)


StreamFrameTooLarge = SSEFrameTooLarge
iter_sse_events = _iter_sse_events


def iter_ndjson(chunks: Iterable[bytes], max_line_size: int = 1024 * 1024) -> Iterator[Dict[str, Any]]:
    """Yield parsed JSON objects from an NDJSON stream (one object per line)."""
    if max_line_size <= 0:
        raise ValueError("max_line_size must be positive")
    pending = bytearray()
    for chunk in chunks:
        pending.extend(chunk)
        while True:
            newline = pending.find(b"\n")
            if newline < 0:
                if len(pending) > max_line_size:
                    raise StreamFrameTooLarge(
                        f"upstream NDJSON line exceeded {max_line_size} bytes"
                    )
                break
            line = bytes(pending[:newline])
            del pending[: newline + 1]
            stripped = line.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped.decode("utf-8", errors="strict"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise StreamFrameTooLarge(
                    "upstream NDJSON line is not valid JSON"
                ) from exc
            if not isinstance(obj, dict):
                raise StreamFrameTooLarge("upstream NDJSON line is not a JSON object")
            yield obj


def _has_image_content(node: Any, depth: int = 0) -> bool:
    """Whether a payload carries image parts (multimodal detection)."""
    if depth > 8:
        return False
    if isinstance(node, list):
        return any(_has_image_content(item, depth + 1) for item in node)
    if not isinstance(node, dict):
        return False
    if "image_url" in node or node.get("type") in {"image", "input_image"}:
        return True
    return any(
        _has_image_content(value, depth + 1)
        for key, value in node.items()
        if key in {"content", "delta", "message", "messages", "input", "parts"}
    )


# ---------------------------------------------------------------------------
# Outbound-header hygiene (deny by default; mirrors gateway.security.headers)
# ---------------------------------------------------------------------------

_COOKIE_HEADERS = frozenset({"cookie", "cookie2", "set-cookie"})
_CREDENTIAL_HEADERS = frozenset({"authorization", "x-api-key"})
_FORBIDDEN_PREFIXES = (GATEWAY_HEADER_PREFIX, "proxy-")


def _credential_connection_fingerprint(headers: Mapping[str, str]) -> str:
    """Return a non-reversible pool namespace for outbound credentials.

    The raw value is never retained in the pool key or emitted to logs. A
    separate keep-alive socket per key prevents one account's connection
    lifecycle from being shared with another account on the same origin.
    """
    pairs = sorted(
        (str(name).lower(), str(value))
        for name, value in (headers or {}).items()
        if str(name).lower() in _CREDENTIAL_HEADERS
    )
    if not pairs:
        return "anonymous"
    digest = hashlib.sha256()
    for name, value in pairs:
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(value.encode("utf-8"))
        digest.update(b"\0")
    return digest.hexdigest()


def sanitize_client_headers(headers: Mapping[str, str]) -> Dict[str, str]:
    """Keep only explicitly allowlisted client headers.

    Gateway control headers (``X-FI-*``), hop-by-hop headers, cookies,
    proxy-authentication metadata and client credentials never cross the
    adapter boundary: adapters build their OWN auth header from the
    credential, and no header can relabel the request.
    """
    outbound: Dict[str, str] = {}
    for name, value in (headers or {}).items():
        lowered = str(name).lower()
        if lowered.startswith(_FORBIDDEN_PREFIXES):
            continue
        if lowered in HOP_BY_HOP_HEADERS or lowered in _COOKIE_HEADERS:
            continue
        if lowered in _CREDENTIAL_HEADERS or lowered in MANAGED_OUTBOUND_HEADERS:
            continue
        if lowered not in ALLOWED_CLIENT_HEADERS:
            continue
        outbound[str(name)] = str(value)
    return outbound


MANAGED_OUTBOUND_HEADERS = frozenset({
    "content-length", "host", "accept-encoding", "expect", "connection",
})


def resolve_outbound_credential_headers(
    *,
    scheme: str,
    client_headers: Optional[Mapping[str, str]],
    credential_secret: str,
    body_length: int,
    extra_headers: Optional[Mapping[str, str]] = None,
    adapter_name: str = "adapter",
    managed_route: bool = False,
) -> Dict[str, str]:
    """Shared managed-vs-passthrough credential rule (legacy parity).

    Managed secret present -> client credentials are stripped and the
    managed secret is injected under the scheme header. No managed
    secret -> the client credential (if any) is forwarded verbatim
    (pass-through execution; the client credential IS the upstream
    identity, as legacy ``_forward`` did with
    ``allow_passthrough=True``). With neither, a secret-requiring
    scheme refuses pre-dispatch (P0-02): an empty managed secret
    never satisfies the requirement by itself. Adapters must never
    invent a credential.
    """
    scheme_name = str(
        getattr(scheme, "value", scheme) or "").strip().lower()
    if (scheme_name and scheme_name != "none"
            and not str(credential_secret or "").strip()):
        # P0-02 strict provider authentication contract: Bearer (and
        # x-api-key) require a secret. Refuse before serialization
        # when no managed secret exists and the caller supplied no
        # credential of its own. Explicit passthrough still works:
        # a client-supplied credential IS the upstream identity.
        # The failure carries no secret material.
        supplied = False
        try:
            for _name, _value in dict(client_headers or {}).items():
                if (str(_name or "").strip().lower()
                        in ("authorization", "x-api-key")
                        and str(_value or "").strip()):
                    supplied = True
                    break
        except Exception:
            supplied = False
        if not supplied:
            raise AdapterCapabilitiesError(
                "%s: auth scheme %r requires a credential but none "
                "was supplied" % (adapter_name, scheme_name),
                feature="authentication",
            )
    from gateway.security.headers import build_outbound_headers

    incoming = dict(client_headers or {})
    return build_outbound_headers(
        incoming,
        upstream_api_key=credential_secret or "",
        body_length=body_length,
        auth_scheme=scheme,
        extra_headers=dict(extra_headers or {}) or None,
        managed_route=managed_route,
    )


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


# ---------------------------------------------------------------------------
# The adapter contract
# ---------------------------------------------------------------------------


class ProviderAdapter(ABC):
    """The provider-adapter contract.

    Subclasses own: request serialization, authentication, capability
    declaration and refusal, transport policy, error normalization, stream
    interpretation (including terminal-event detection), and usage extraction.
    """

    name: str = ""

    @abstractmethod
    def capabilities(self) -> "ProviderCapabilities":
        """Declare this provider's protocol capabilities."""

    @abstractmethod
    def build_request(
        self,
        request: CanonicalRequest,
        target: ProviderTarget,
        credential: ProviderCredential,
    ) -> ProviderRequest:
        """Serialize a canonical request into provider-shaped wire bytes."""

    @abstractmethod
    def classify_error(self, response: ProviderResponse) -> Optional[ProviderError]:
        """Normalize a response; ``None`` only when it matches the declared
        success shape. A 200 with an unexpected body is a protocol violation."""

    @abstractmethod
    def parse_usage(
        self,
        response: ProviderResponse,
        *,
        request: Optional[CanonicalRequest] = None,
        request_body: bytes = b"",
    ) -> ProviderUsage:
        """Extract token accounting with per-number provenance."""

    @abstractmethod
    def interpret_stream(self, chunks: Iterable[bytes]) -> Generator[StreamEvent, None, None]:
        """Translate raw stream chunks into the internal event vocabulary.

        Always yields a TERMINAL event: either the adapter's own terminal
        marker (``incomplete=False``) or, when the stream ends without one, an
        ``incomplete=True`` terminal so a truncated stream is never success.
        """

    @abstractmethod
    def transport_policy(self) -> TransportPolicy:
        """Declare this adapter's outbound transport policy."""

    def outbound_extra_headers(self) -> Dict[str, str]:
        """Provider-owned outbound headers injected on every upstream request.

        Empty by default. A provider that needs attribution headers (for
        example OpenRouter's HTTP-Referer / X-OpenRouter-Title) returns them
        here. The gateway applies these LAST through
        gateway.security.headers.build_outbound_headers(extra_headers=...),
        so a provider may deliberately override a managed header.
        """
        return {}

    def send(
        self,
        request: ProviderRequest,
        *,
        timeout: float = 60.0,
    ) -> Execution:
        """Send one serialized request under the adapter's transport policy."""
        policy = self.transport_policy()
        execution = Execution(provider=self.name, request=request)
        parsed = urllib.request.urlsplit(request.url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise PreDispatchValidationError(
                "upstream must be an HTTP(S) URL with a hostname")
        if parsed.username is not None or parsed.password is not None:
            raise PreDispatchValidationError(
                "credential-bearing upstream URLs are not allowed")
        if parsed.scheme == "http" and not policy.allow_http:
            # P1-04: a strict HTTPS-only adapter refuses plaintext, and a
            # loopback destination does not override the adapter's own
            # transport policy. The single explicit exception is an
            # operator-pinned loopback-plaintext policy for local
            # test/sidecar fixtures (FI_GW_ALLOW_LOOPBACK_HTTP=1);
            # without it the refusal happens here with zero upstream
            # contact. Matches the forward_via_adapter refusal, which
            # has no implicit carve-out.
            if not _loopback_plaintext_permitted(parsed.hostname or ""):
                raise PreDispatchValidationError(
                    f"{self.name}: plain-text HTTP upstream is not allowed "
                    "by transport policy (set FI_GW_ALLOW_LOOPBACK_HTTP=1 "
                    "to permit loopback cleartext explicitly)"
                )
        if parsed.scheme == "http":
            # P0-08: a credential-bearing plaintext upstream requires
            # explicit operator opt-in, else it is refused pre-dispatch
            # with zero upstream contact. The loopback carve-out above
            # stays the only trusted-plaintext case. Mirrors the
            # install-time config refusal
            # (FI_GW_ALLOW_INSECURE_UPSTREAM_AUTH). Generation-pinned:
            # the in-flight attempt uses the pinned snapshot, never a
            # live environment flip mid-attempt.
            if not _is_loopback_host(parsed.hostname or ""):
                lowered = {str(k).lower() for k in (request.headers or {})}
                carries_credential = bool(
                    lowered & {"authorization", "x-api-key"}
                )
                if (carries_credential
                        and not _insecure_upstream_auth_permitted()):
                    raise PreDispatchValidationError(
                        f"{self.name}: credential-bearing plain-text HTTP "
                        "upstream requires FI_GW_ALLOW_INSECURE_UPSTREAM_AUTH=1"
                    )
        reuse_connections = (
            _connection_reuse_enabled()
            and not policy.follow_redirects
            and not policy.use_environment_proxies
        )
        if reuse_connections:
            headers = {
                key: value for key, value in request.headers.items()
                if str(key).lower() not in {"connection", "proxy-connection"}
            }
        elif not policy.follow_redirects:
            headers = dict(request.headers)
            headers["Connection"] = "close"
        else:  # pragma: no cover - no adapter ships follow_redirects today
            headers = dict(request.headers)
        http_request = urllib.request.Request(
            request.url,
            data=request.body if request.body else None,
            method=request.method,
            headers=headers,
        )
        if reuse_connections:
            scope = tuple(request.connection_scope or ())
            scope += (self.name, _credential_connection_fingerprint(
                request.headers))
            status, headers_map, body, stream, raw_handle = (
                _DIRECT_CONNECTION_POOL.request(
                    request, timeout, isolation_scope=scope))
            execution.response = ProviderResponse(
                status=status, headers=headers_map, body=body, stream=stream)
            execution.raw_handle = raw_handle
            return execution
        opener = build_isolated_opener()
        try:
            response = opener.open(http_request, timeout=timeout)
        except urllib.error.HTTPError as exc:
            body = exc.read(65_536) if exc.fp else b""
            # Lowercase keys match the legacy _forward contract: every
            # internal consumer reads normalized names and the relayed
            # wire bytes carry the same casing as the legacy path.
            headers_map = {str(k).lower(): str(v) for k, v in (exc.headers or {}).items()}
            if 300 <= exc.code < 400:
                # P0-08: redirects are refused, never followed, and the
                # Location is dropped at transport so it cannot be
                # relayed downstream across a route boundary (mirrors
                # normalize_upstream_open, which drops body AND Location).
                # The dropped body must not leave framing headers behind:
                # a stale Content-Length would read as a truncated body
                # downstream (retryable transport failure) instead of the
                # terminal redirect refusal, repeating the refused dispatch.
                headers_map.pop("location", None)
                headers_map.pop("content-length", None)
                headers_map.pop("transfer-encoding", None)
                body = b""
            execution.response = ProviderResponse(
                status=exc.code, headers=headers_map, body=body, stream=None
            )
            exc.close()
            return execution
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            # The isolated urllib path is the production default. Preserve
            # bounded, content-free transport facts here so the attempt and
            # request logs can distinguish timeout/reset classes without
            # recording exception text, URLs, headers, or credentials.
            diagnostic = classify_transport_failure(
                getattr(exc, "reason", exc), phase="unknown", reused=False)
            if isinstance(exc, urllib.error.URLError):
                try:
                    exc._gw_transport_diagnostic = diagnostic
                except (AttributeError, TypeError):
                    wrapped = urllib.error.URLError(exc.reason)
                    wrapped._gw_transport_diagnostic = diagnostic
                    raise wrapped from exc
                raise
            wrapped = urllib.error.URLError(exc)
            wrapped._gw_transport_diagnostic = diagnostic
            raise wrapped from exc
        headers_map = {str(k).lower(): str(v) for k, v in response.headers.items()}
        if 300 <= int(getattr(response, "status", 0) or 0) < 400:
            # Same refusal on the non-error path: no Location survives
            # for a downstream relay, and no framing header may claim
            # the dropped body (see above).
            headers_map.pop("location", None)
            headers_map.pop("content-length", None)
            headers_map.pop("transfer-encoding", None)
        execution.response = ProviderResponse(
            status=response.status, headers=headers_map, body=b"", stream=response
        )
        execution.raw_handle = response
        return execution

    def cancel(self, execution: Execution) -> None:
        """Abort an in-flight execution."""
        execution.cancel()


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


class FramedStreamAdapter(ProviderAdapter):
    """Shared stream machinery: framing strategy + terminal/incomplete rule.

    Subclasses implement ``_frame_chunks`` / ``_decode_frame`` for their wire
    format (SSE or NDJSON) and ``_interpret_frame`` for their event schema.
    """

    max_frame_bytes: int = 1024 * 1024

    def transport_policy(self) -> TransportPolicy:
        return TransportPolicy()

    def _frame_chunks(self, chunks: Iterable[bytes]) -> Iterator[Any]:
        yield from iter_sse_events(chunks, self.max_frame_bytes)

    def _decode_frame(self, frame: Any) -> Dict[str, Any]:
        return frame if isinstance(frame, dict) else _parse_sse_event(frame)

    def _interpret_frame(
        self, decoded: Dict[str, Any], state: Dict[str, Any]
    ) -> Iterator[StreamEvent]:
        raise NotImplementedError  # pragma: no cover - abstract

    def interpret_stream(self, chunks: Iterable[bytes]) -> Generator[StreamEvent, None, None]:
        state: Dict[str, Any] = {}
        terminal = False
        error_seen = False
        for frame in self._frame_chunks(chunks):
            try:
                decoded = self._decode_frame(frame)
            except StreamFrameTooLarge as exc:
                yield StreamEvent(
                    kind=StreamEventKind.ERROR,
                    error=ProviderError(
                        kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                        message=str(exc),
                    ),
                )
                return
            for event in self._interpret_frame(decoded, state):
                # Both completed and explicitly incomplete terminal events
                # end the provider event stream. Continuing after an
                # incomplete terminal can otherwise let a later generic
                # marker (for example [DONE]) overwrite provider truth.
                if event.kind is StreamEventKind.TERMINAL:
                    terminal = True
                elif event.kind is StreamEventKind.ERROR:
                    error_seen = True
                yield event
                if terminal:
                    return
        if not terminal and not error_seen:
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                incomplete=True,
                terminal_kind="",
                detail="no_terminal_event",
            )


# ---------------------------------------------------------------------------
# Capability gate (rule 2: refuse, never silently degrade)
# ---------------------------------------------------------------------------


def require_feature(capabilities: ProviderCapabilities, feature: str) -> None:
    """Raise AdapterCapabilitiesError unless the provider preserves ``feature``."""
    if not capabilities.has_feature(feature):
        raise AdapterCapabilitiesError(
            f"provider {capabilities.provider!r} cannot preserve feature {feature!r}; "
            "refusing instead of silently degrading",
            feature=feature,
        )


def check_feature_request(
    capabilities: ProviderCapabilities, request: CanonicalRequest
) -> None:
    """Refuse any request feature the adapter cannot preserve correctly."""
    caps = capabilities
    if request.tools and not caps.has_feature(FEATURE_TOOLS):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} cannot preserve tool calling; "
            "refusing instead of silently dropping tools",
            feature=FEATURE_TOOLS,
        )
    if request.response_format and not caps.has_feature(FEATURE_STRUCTURED_OUTPUT):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} cannot preserve structured output; "
            "refusing instead of silently ignoring response_format",
            feature=FEATURE_STRUCTURED_OUTPUT,
        )
    if request.reasoning and not caps.has_feature(FEATURE_REASONING):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} cannot preserve reasoning metadata; "
            "refusing instead of silently dropping it",
            feature=FEATURE_REASONING,
        )
    if request.stream and not caps.has_feature(FEATURE_STREAMING):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} does not support streaming",
            feature=FEATURE_STREAMING,
        )
    if not request.stream and not request.payload:
        pass  # payload presence is validated by each adapter's serializer
    # Feature detection must also cover the RAW PAYLOAD: a request whose
    # structured mirror fields are empty but whose near-native body carries a
    # feature-requesting key is asking for that feature just as much. Forward
    # it verbatim to a provider that cannot preserve it and the feature is
    # silently degraded (dropped, or distorted by an engine that ignores it).
    _payload_features: Tuple[Tuple[Tuple[str, ...], str], ...] = (
        (("tools", "functions"), FEATURE_TOOLS),
        (("response_format", "json_schema"), FEATURE_STRUCTURED_OUTPUT),
        (("reasoning",), FEATURE_REASONING),
    )
    for keys, feature in _payload_features:
        requested = any(bool(request.payload.get(key)) for key in keys)
        if requested and not caps.has_feature(feature):
            raise AdapterCapabilitiesError(
                f"provider {caps.provider!r} cannot preserve feature {feature!r} "
                f"requested via payload key(s) {', '.join(keys)}; "
                "refusing instead of silently degrading",
                feature=feature,
            )
    if _has_image_content(dict(request.payload)) and not caps.has_feature(FEATURE_MULTIMODAL):
        raise AdapterCapabilitiesError(
            f"provider {caps.provider!r} cannot preserve multimodal image input; "
            "refusing instead of silently dropping image parts",
            feature=FEATURE_MULTIMODAL,
        )


# ---------------------------------------------------------------------------
# Shared body helpers
# ---------------------------------------------------------------------------


def serialize_json(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def decode_json_body(response: ProviderResponse) -> Optional[Any]:
    try:
        return json.loads(response.body.decode("utf-8", errors="strict"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        return None


def extract_retry_after(headers: Mapping[str, str]) -> Optional[float]:
    normalized = {str(k).lower(): str(v) for k, v in (headers or {}).items()}
    raw = normalized.get("retry-after")
    if not raw:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if value >= 0 else None
