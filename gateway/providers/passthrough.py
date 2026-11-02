"""Verbatim (adapter-less) upstream passthrough.

Fallback migration (P0-4): the requests the adapter-owned executor
cannot translate -- unmapped endpoints, missing adapters, empty
bodies, unparsable or non-dict payloads -- keep the legacy
forward-raw contract instead of falling back to ``_proxy``/``_forward``:

* method, path, headers and body cross the boundary byte-for-byte
  (``build_outbound_headers`` hygiene still applies: gateway-control,
  hop-by-hop, cookie and duplicate-credential headers never cross);
* provider-owned headers from the selected route adapter still apply
  after client headers, even when the endpoint itself is unmapped;
* the credential is the managed upstream secret when one is bound,
  else the client's own credential headers (pass-through mode);
* redirects are refused, environment proxies are never inherited
  (shared isolated transport, same as every adapter);
* retries, admission re-entry, telemetry, accounting and the request
  log all run through the normal coordinator pipeline -- a
  passthrough attempt is an ordinary physical attempt.

What is intentionally NOT preserved: the legacy opener inherited
proxy handling from the process environment; the isolated transport
does not. A deployment that relied on ``HTTP(S)_PROXY`` for gateway
-> upstream traffic must set the explicit gateway proxy policy
instead of inheriting it.
"""

from __future__ import annotations

from typing import Any, Generator, Iterable, Mapping

from gateway.providers.base import (
    FEATURE_MULTIMODAL,
    FEATURE_REASONING,
    FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT,
    FEATURE_TOOLS,
    FEATURE_USAGE_IN_STREAM,
    AuthScheme,
    CanonicalRequest,
    PreDispatchValidationError,
    ProviderAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderTarget,
    StreamEvent,
    StreamEventKind,
    TranslationMode,
    TransportPolicy,
)
from gateway.security.headers import build_outbound_headers

#: Upper bound for the read-only usage scan: usage blocks are small;
#: anything larger is not a usage observation worth JSON-parsing.
_MAX_USAGE_SCAN_BYTES = 1 << 20


def _is_heartbeat_only(buffer: bytes) -> bool:
    """Whether data-less bytes are SSE keepalive rather than a raw body.

    True when every non-blank line is an SSE frame that carries NO
    payload: a comment (``:``) or a reserved metadata field. ``event``,
    ``id`` and ``retry`` are metadata, so a stream of only those fields is
    keepalive, not a completed body. ``data`` is the payload field: any
    data field means a body, never a keepalive.

    Uses the shared SSE line grammar, including its no-colon rule -- a bare
    reserved field name (line like ``event`` with no ``:``) is still a field
    whose value is empty, hence framing evidence just like the ``event:``
    form. A body line that is not a reserved field name (JSON, text, binary)
    stays a raw body whose clean EOF completes it. Never raises.
    """
    try:
        from gateway.streaming_sse import _sse_field_names
        names, has_lines = _sse_field_names(buffer)
        if not has_lines:
            return False
        for name in names:
            if name in _SSE_PAYLOAD_FIELDS:
                # A data field carries content: this is a body, not a
                # keepalive.
                return False
            if name not in _SSE_METADATA_FIELDS:
                # A non-reserved field name is not SSE framing: a raw
                # body whose clean EOF completes it.
                return False
        return True
    except Exception:
        return False

#: Reserved SSE field names that carry no inference output (keepalive).
_SSE_METADATA_FIELDS: frozenset[bytes] = frozenset((b"event", b"id", b"retry"))
#: Reserved SSE field name that carries payload.
_SSE_PAYLOAD_FIELDS: frozenset[bytes] = frozenset((b"data",))

#: ``CanonicalRequest.extra`` keys carrying the verbatim wire image.
EXTRA_METHOD = "passthrough_method"
EXTRA_URL = "passthrough_url"
EXTRA_BODY = "passthrough_body"
EXTRA_CLIENT_HEADERS = "passthrough_client_headers"
EXTRA_PROVIDER_HEADERS = "passthrough_provider_headers"


class PassthroughAdapter(ProviderAdapter):
    """A provider adapter that translates nothing.

    ``build_request`` serializes the verbatim wire image stored on the
    canonical request's ``extra`` mapping (see
    :func:`passthrough_request`). Capability-wise it preserves
    everything by construction -- bytes cross unchanged, so no
    requested feature can be degraded by translation -- and declares
    the full feature vocabulary accordingly. Usage observations are
    read-only: a recognized JSON usage block is preserved as REPORTED
    counts (cache evidence included); anything unrecognized stays
    absent (never zero-filled) so enforced accounting stays
    fail-closed.
    """

    name = "passthrough"

    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="passthrough",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset({
                FEATURE_STREAMING,
                FEATURE_TOOLS,
                FEATURE_STRUCTURED_OUTPUT,
                FEATURE_REASONING,
                FEATURE_MULTIMODAL,
                FEATURE_USAGE_IN_STREAM,
            }),
        )

    def transport_policy(self) -> TransportPolicy:
        # Plain-HTTP upstreams are the loopback/test and on-premise
        # case the legacy forwarder always allowed; redirects stay
        # refused and environment proxies stay uninherited.
        return TransportPolicy(allow_http=True)

    def build_request(
        self,
        request: CanonicalRequest,
        target: ProviderTarget,
        credential: ProviderCredential,
    ) -> ProviderRequest:
        import urllib.request as _urllib_request

        extra = dict(getattr(request, "extra", None) or {})
        method = str(extra.get(EXTRA_METHOD, "POST") or "POST").upper()
        url = str(extra.get(EXTRA_URL, "") or "")
        raw_body = extra.get(EXTRA_BODY, b"")
        body = bytes(raw_body) if isinstance(raw_body, (bytes, bytearray)) else b""
        client_headers = dict(extra.get(EXTRA_CLIENT_HEADERS, None) or {})
        provider_headers = dict(extra.get(EXTRA_PROVIDER_HEADERS, None) or {})
        if not url:
            raise ValueError("passthrough requires an explicit upstream URL")
        # P0-08: the validated executable destination is authoritative.
        # The verbatim URL must itself be a safe HTTP(S) destination, and
        # when the target names one it must stay under that destination's
        # origin -- a mismatched/unsafe substitution is refused
        # pre-dispatch, never serialized.
        parsed_url = _urllib_request.urlsplit(url)
        if parsed_url.scheme not in {"http", "https"} or not parsed_url.hostname:
            raise PreDispatchValidationError(
                "passthrough requires an HTTP(S) upstream URL with a hostname"
            )
        if parsed_url.username is not None or parsed_url.password is not None:
            raise PreDispatchValidationError(
                "credential-bearing upstream URLs are not allowed"
            )
        base_url = str(getattr(target, "base_url", "") or "")
        if base_url:
            parsed_base = _urllib_request.urlsplit(base_url)

            def _origin(parsed: object) -> object:
                host = str(getattr(parsed, "hostname", "") or "").lower()
                try:
                    port = int(getattr(parsed, "port", None) or 0)
                except (TypeError, ValueError):
                    port = 0
                if not port:
                    port = 443 if getattr(parsed, "scheme", "") == "https" else 80
                return (getattr(parsed, "scheme", ""), host, port)

            if _origin(parsed_url) != _origin(parsed_base):
                raise PreDispatchValidationError(
                    "passthrough URL origin does not match the validated target destination"
                )
        # P0-08: no managed secret to an unauthorized identity. When the
        # target names a (provider, account) identity and a secret is
        # present, the credential must be bound to that same identity;
        # a foreign (or unbound) secret is refused pre-dispatch. An
        # empty secret stays pass-through mode (the client credential IS
        # the upstream identity).
        target_provider = str(getattr(target, "provider", "") or "")
        target_account = str(getattr(target, "account", "") or "")
        secret = str(getattr(credential, "secret", "") or "")
        if (target_provider or target_account) and secret:
            if (str(getattr(credential, "provider", "") or "") != target_provider
                    or str(getattr(credential, "account", "") or "") != target_account):
                raise PreDispatchValidationError(
                    "managed secret is not bound to the target provider/account identity"
                )
        headers = build_outbound_headers(
            client_headers,
            upstream_api_key=credential.secret or "",
            body_length=len(body),
            # No adapter owns the scheme on the passthrough route: the
            # historical Bearer [REDACTED] (empty secret keeps the client
            # credential, which IS the upstream credential there).
            auth_scheme="bearer",
            extra_headers=provider_headers,
        )
        return ProviderRequest(url=url, method=method, headers=headers, body=body)

    def classify_error(self, response: Any) -> Any:
        status = int(getattr(response, "status", 0) or 0)
        if 200 <= status < 300:
            return None
        if status == 429:
            return ProviderError(
                kind=ProviderErrorKind.RATE_LIMITED,
                message="passthrough: upstream throttled",
                status=status,
            )
        if status == 401:
            return ProviderError(
                kind=ProviderErrorKind.AUTH_FAILURE,
                message="passthrough: upstream rejected the credential",
                status=status,
            )
        if 300 <= status < 400:
            # Redirects are refused by transport, never followed: a 3xx
            # that surfaces here is terminal and must not replay.
            return ProviderError(
                kind=ProviderErrorKind.INVALID_REQUEST,
                message="passthrough: upstream redirect refused",
                status=status,
            )
        if 400 <= status < 500:
            # Client errors never benefit from a replay.
            return ProviderError(
                kind=ProviderErrorKind.INVALID_REQUEST,
                message="passthrough: upstream rejected the request (status %d)"
                % status,
                status=status,
            )
        return ProviderError(
            kind=ProviderErrorKind.UPSTREAM_OUTAGE,
            message="passthrough: upstream failure (status %d)" % status,
            status=status,
        )

    def parse_usage(
        self, response: Any, *, request: Any = None, request_body: bytes = b""
    ) -> Any:
        # Read-only usage extraction on the verbatim path: the body
        # still crosses byte-for-byte, but a recognized JSON usage
        # block is preserved as a REPORTED observation (cache evidence
        # included) instead of being dropped. Anything unrecognized --
        # oversize, non-JSON, non-dict, or no usage block -- stays
        # absent (never zero-filled) so enforced spend stays
        # fail-closed.
        from gateway.providers.base import (
            ProviderUsage,
            TokenCount,
            UsageProvenance,
            usage_block_from,
        )
        from gateway.usage import normalize_cache_telemetry

        try:
            body = bytes(getattr(response, "body", None) or b"")
        except (TypeError, ValueError):
            return None
        if len(body) > _MAX_USAGE_SCAN_BYTES:
            return None
        usage = usage_block_from(response)
        if not isinstance(usage, dict):
            return None

        def _reported_int(*names: str) -> Any:
            for name in names:
                value = usage.get(name)
                if (isinstance(value, int)
                        and not isinstance(value, bool) and value >= 0):
                    return value
            return None

        input_count = _reported_int("input_tokens", "prompt_tokens")
        output_count = _reported_int("output_tokens", "completion_tokens")
        cache = normalize_cache_telemetry(usage, provider=self.name)
        if (input_count is None and output_count is None
                and cache.observation_state not in {
                    "HIT", "MISS", "CONFLICT", "UNSUPPORTED"}):
            # A usage-shaped block that measured nothing: stay unknown.
            return None
        return ProviderUsage(
            input_tokens=(
                TokenCount(input_count, UsageProvenance.REPORTED)
                if input_count is not None else None
            ),
            output_tokens=(
                TokenCount(output_count, UsageProvenance.REPORTED)
                if output_count is not None else None
            ),
            cached_input_tokens=(
                TokenCount(cache.read_tokens, UsageProvenance.REPORTED)
                if cache.read_tokens is not None else None
            ),
            cache_read_tokens=(
                TokenCount(cache.read_tokens, UsageProvenance.REPORTED)
                if cache.read_tokens is not None else None
            ),
            cache_write_tokens=(
                TokenCount(cache.write_tokens, UsageProvenance.REPORTED)
                if cache.write_tokens is not None else None
            ),
            cache_telemetry=cache,
            model=str(usage.get("model") or ""),
            raw=dict(usage),
        )

    def interpret_stream(self, chunks: Iterable[bytes]) -> Generator[StreamEvent, None, None]:
        # SSE-shaped traffic ends on the terminal marker; anything else
        # is raw bytes where a clean EOF is the complete body. A stream
        # that ends without its terminal marker is incomplete, never a
        # successful completion. Framing uses the shared SSE boundary
        # owner (CR, LF, and CRLF line endings, mixed freely) so a
        # CRLF-framed upstream [DONE] is not missed; an unterminated
        # trailing [DONE] still counts, matching the historical verdict.
        from gateway.streaming_sse import (
            _find_sse_boundary, _parse_sse_event, _sse_field_names,
        )
        buffer = b"".join(chunks)
        if not buffer:
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                terminal_kind="",
                incomplete=True,
                detail="empty_stream",
            )
            return
        if b"data:" not in buffer:
            # No data lines: either raw bytes (a clean EOF completes the
            # body) or a metadata-only SSE stream (comment/reserved-field
            # frames with no content), which is keepalive, never a complete
            # inference result. Under the SSE line grammar a bare no-colon
            # reserved field name is still SSE framing, not a raw body.
            if _is_heartbeat_only(buffer):
                yield StreamEvent(
                    kind=StreamEventKind.TERMINAL, terminal_kind="",
                    incomplete=True, detail="heartbeat_only",
                )
                return
            if not _SSE_PAYLOAD_FIELDS.isdisjoint(
                    _sse_field_names(buffer)[0]):
                # A bare ``data`` field (no colon) is payload framing, yet
                # this branch has no ``data:`` terminal: missing semantic
                # output must never become a fabricated success.
                yield StreamEvent(
                    kind=StreamEventKind.TERMINAL, terminal_kind="",
                    incomplete=True,
                )
                return
            yield StreamEvent(kind=StreamEventKind.TERMINAL, terminal_kind="done")
            return
        pos = 0
        tail_at = 0
        while True:
            found = _find_sse_boundary(buffer, pos, eof=True)
            if found is None:
                tail_at = pos
                break
            event_end, separator = found
            frame = buffer[pos:event_end + separator]
            tail_at = event_end + separator
            try:
                if _parse_sse_event(frame)["data"].strip() == "[DONE]":
                    yield StreamEvent(
                        kind=StreamEventKind.TERMINAL, terminal_kind="done"
                    )
                    return
            except Exception:
                pass
            pos = tail_at
        tail = buffer[tail_at:]
        if tail.strip():
            try:
                if _parse_sse_event(tail)["data"].strip() == "[DONE]":
                    yield StreamEvent(
                        kind=StreamEventKind.TERMINAL, terminal_kind="done"
                    )
                    return
            except Exception:
                pass
        yield StreamEvent(
            kind=StreamEventKind.TERMINAL, terminal_kind="", incomplete=True
        )


def passthrough_request(
    *,
    method: str,
    url: str,
    client_headers: Mapping[str, str],
    body: bytes,
    stream: bool = False,
    provider_headers: Mapping[str, str] | None = None,
) -> CanonicalRequest:
    """Build the canonical request carrying a verbatim wire image.

    The translator-facing fields stay empty (nothing is translated);
    the exact bytes live under ``extra`` for
    :meth:`PassthroughAdapter.build_request`.
    """
    return CanonicalRequest(
        endpoint="passthrough",
        model="",
        stream=bool(stream),
        payload={},
        client_headers=dict(client_headers or {}),
        extra={
            EXTRA_METHOD: method,
            EXTRA_URL: url,
            EXTRA_BODY: bytes(body or b""),
            EXTRA_CLIENT_HEADERS: dict(client_headers or {}),
            EXTRA_PROVIDER_HEADERS: dict(provider_headers or {}),
        },
    )
