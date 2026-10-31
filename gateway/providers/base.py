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


from gateway.providers.types import (
    FEATURE_MULTIMODAL, FEATURE_REASONING, FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT, FEATURE_TOOLS, FEATURE_USAGE_IN_STREAM,
    AdapterCapabilitiesError, AuthScheme, CanonicalRequest, Execution,
    PreDispatchValidationError, ProviderCapabilities, ProviderCredential,
    ProviderError, ProviderErrorKind, ProviderRequest, ProviderResponse,
    ProviderTarget, ProviderUnavailableError, ProviderUsage, StreamEvent,
    StreamEventKind, TokenCount, TranslationMode, UnknownProviderError,
    UsageProvenance,
)


# ---------------------------------------------------------------------------
# Request / response types
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Usage
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# The adapter contract
# ---------------------------------------------------------------------------


from gateway.providers.transport_send import ProviderSendMixin


class ProviderAdapter(ProviderSendMixin, ABC):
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

    def cancel(self, execution: Execution) -> None:
        """Abort an in-flight execution."""
        execution.cancel()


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
