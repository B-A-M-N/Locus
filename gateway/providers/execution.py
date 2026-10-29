"""gateway.providers.execution — one adapter-owned execution boundary.

Connects the pieces each adapter already exposes (capabilities,
``build_request``, ``classify_error``, ``parse_usage``,
``interpret_stream``, ``transport_policy`` + ``send``) into a single
physical attempt that returns a normalized :class:`AttemptResult`.

Ownership: the ADAPTER owns protocol translation, auth, error
normalization, stream vocabulary, usage extraction and transport policy.
This module only orchestrates those calls in a fixed order and maps
transport outcomes to the shared
:class:`gateway.transport.OutcomeEvidence` vocabulary (NOT_SENT only on
positive proof of non-dispatch; UNKNOWN whenever transmission cannot be
excluded). It implements no model-selection, credential, pricing or
retry policy.

Not yet the live path: ``fi_gateway._forward`` still drives production
traffic until this boundary reproduces its behavior under qualification.
"""

from __future__ import annotations

import urllib.error
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Optional, Tuple

from gateway.providers.base import (
    AdapterCapabilitiesError,
    CanonicalRequest,
    PreDispatchValidationError,
    ProviderCredential,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    ProviderUsage,
    StreamEvent,
)
from gateway.transport import OutcomeEvidence, classify_url_error_reason

#: Finite default ceiling for one upstream response body (buffered or
#: accumulated stream bytes). Matches the gateway's own default inbound
#: body ceiling (``GatewayConfig.max_body_size`` default 64 MiB) so the
#: execution boundary never grows an unbounded ``bytearray`` when the
#: caller passes no explicit limit. Callers with their own policy pass
#: ``max_body_bytes`` / ``max_stream_bytes`` explicitly.
DEFAULT_MAX_RESPONSE_BYTES = 64 * 1024 * 1024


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


def execute_attempt(
    *,
    adapter: Any,
    target: ProviderTarget,
    request: CanonicalRequest,
    credential: ProviderCredential,
    required_features: Iterable[str] = (),
    timeout: float = 60.0,
    max_body_bytes: Optional[int] = None,
    max_stream_events: int = 65536,
    max_stream_bytes: Optional[int] = None,
) -> AttemptResult:
    """Run one physical attempt through the adapter and normalize it.

    1. Refuse unpreservable capabilities locally (no dispatch, typed
       :class:`AdapterCapabilitiesError`).
    2. Serialize via ``adapter.build_request`` (its own refusal also
       fails locally with zero upstream calls).
    3. Dispatch via ``adapter.send`` under the adapter's transport
       policy (isolated opener: no redirects, no inherited proxies).
    4. Normalize errors via ``classify_error``; extract usage via
       ``parse_usage``; interpret streams via ``interpret_stream``,
       which always ends in a TERMINAL event (``incomplete=True``
       when the stream died without the adapter's terminal marker).
    """
    capabilities = adapter.capabilities()
    for feature in required_features:
        if not capabilities.has_feature(feature):
            raise AdapterCapabilitiesError(
                "%s: capability %r is not preserved by this provider"
                % (adapter.name, feature),
                feature=feature,
            )
    provider_request = adapter.build_request(request, target, credential)

    try:
        execution = adapter.send(provider_request, timeout=timeout)
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", exc)
        evidence = classify_url_error_reason(reason)
        return AttemptResult(
            adapter_name=adapter.name,
            target=target,
            request=provider_request,
            error=ProviderError(
                kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                message="upstream dispatch failed: %s" % (reason,),
            ),
            evidence=evidence,
        )
    except PreDispatchValidationError as exc:
        # Proven pre-dispatch refusal inside send(): no socket was opened,
        # so non-dispatch is certain.
        return AttemptResult(
            adapter_name=adapter.name,
            target=target,
            request=provider_request,
            error=ProviderError(
                kind=ProviderErrorKind.INVALID_REQUEST,
                message="refused upstream target: %s" % (exc,),
            ),
            evidence=OutcomeEvidence.NOT_SENT,
        )
    except ValueError as exc:
        # Ambiguous: an adapter may raise ValueError AFTER sending (post-
        # dispatch validation, response handling). Without proof of non-
        # dispatch the attempt may have executed: UNKNOWN, never NOT_SENT.
        return AttemptResult(
            adapter_name=adapter.name,
            target=target,
            request=provider_request,
            error=ProviderError(
                kind=ProviderErrorKind.UNKNOWN,
                message="upstream dispatch failed: %s" % (exc,),
            ),
            evidence=OutcomeEvidence.UNKNOWN,
        )
    except Exception as exc:  # noqa: BLE001 - boundary must normalize
        return AttemptResult(
            adapter_name=adapter.name,
            target=target,
            request=provider_request,
            error=ProviderError(
                kind=ProviderErrorKind.UNKNOWN,
                message="upstream dispatch failed: %s" % (exc,),
            ),
            evidence=OutcomeEvidence.UNKNOWN,
        )

    response = execution.response
    if response is None:  # pragma: no cover - defensive; send always sets it
        return AttemptResult(
            adapter_name=adapter.name,
            target=target,
            request=provider_request,
            error=ProviderError(
                kind=ProviderErrorKind.UNKNOWN,
                message="adapter returned no response",
            ),
            evidence=OutcomeEvidence.UNKNOWN,
        )
    # A missing limit is not an unlimited limit: resolve None to the
    # finite policy default so neither path can grow without a ceiling.
    body_bound = (DEFAULT_MAX_RESPONSE_BYTES if max_body_bytes is None
                  else max_body_bytes)
    stream_bound = (DEFAULT_MAX_RESPONSE_BYTES if max_stream_bytes is None
                    else max_stream_bytes)
    if not request.stream or response.stream is None:
        return _finish_buffered(
            adapter, target, provider_request, request, credential,
            response, execution, body_bound,
        )
    return _finish_stream(
        adapter, target, provider_request, response, execution,
        max_stream_events, stream_bound,
    )


def _finish_buffered(adapter: Any, target: ProviderTarget,
                     provider_request: ProviderRequest,
                     request: CanonicalRequest,
                     credential: ProviderCredential,
                     response: ProviderResponse, execution: Any,
                     max_body_bytes: int) -> AttemptResult:
    body = bytes(response.body or b"")
    raw = getattr(response, "stream", None)
    if raw is not None and not body:
        # try/finally: a read failure must still close the handle --
        # the old code leaked the socket when _read_bounded raised.
        try:
            body = _read_bounded(raw, max_body_bytes)
        finally:
            try:
                raw.close()
            except Exception:
                pass
    if len(body) > max_body_bytes:
        return AttemptResult(
            adapter_name=adapter.name,
            target=target,
            request=provider_request,
            status=response.status,
            headers=dict(response.headers or {}),
            error=ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message="upstream body %d bytes exceeds %d byte bound"
                % (len(body), max_body_bytes),
                status=response.status,
            ),
            evidence=OutcomeEvidence.EXECUTED,
        )
    buffered = ProviderResponse(
        status=response.status,
        headers=dict(response.headers or {}),
        body=body,
    )
    error = adapter.classify_error(buffered)
    usage = adapter.parse_usage(
        buffered, request=request, request_body=provider_request.body)
    return AttemptResult(
        adapter_name=adapter.name,
        target=target,
        request=provider_request,
        status=response.status,
        headers=dict(response.headers or {}),
        body=body,
        error=error,
        usage=usage,
        evidence=OutcomeEvidence.EXECUTED,
    )


def _finish_stream(adapter: Any, target: ProviderTarget,
                   provider_request: ProviderRequest,
                   response: ProviderResponse, execution: Any,
                   max_events: int, max_bytes: int) -> AttemptResult:
    # NOTE: this path still accumulates the stream before interpreting
    # it (no progressive delivery yet -- that lands with coordinator
    # execution, which owns the downstream writer). The accumulation is
    # now bounded in BYTES, not just chunk/event counts, so a hostile
    # upstream cannot grow memory without limit.
    raw = response.stream
    chunks: list[bytes] = []
    buffered_bytes = 0
    read_error: Optional[str] = None
    try:
        while True:
            chunk = raw.read(16384)
            if not chunk:
                break
            chunks.append(chunk)
            buffered_bytes += len(chunk)
            if buffered_bytes > max_bytes:
                read_error = "stream exceeded %d buffered bytes" % (
                    max_bytes,)
                break
            if len(chunks) > max_events * 4:
                read_error = "stream exceeded %d buffered chunks" % (
                    max_events * 4,)
                break
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        read_error = "stream read failed: %s" % (exc,)
    except Exception as exc:  # noqa: BLE001 - boundary must normalize
        read_error = "stream read failed: %s" % (exc,)
    finally:
        try:
            raw.close()
        except Exception:
            pass
    events = list(adapter.interpret_stream(iter(chunks)))
    if len(events) > max_events:
        events = events[:max_events]
    terminal_incomplete = True
    usage: Optional[ProviderUsage] = None
    error: Optional[ProviderError] = None
    for event in events:
        if event.usage is not None and usage is None:
            usage = event.usage
        if event.error is not None and error is None:
            error = event.error
    if events and events[-1].kind.name == "TERMINAL":
        terminal_incomplete = bool(events[-1].incomplete)
    if read_error is not None:
        terminal_incomplete = True
        if error is None:
            error = ProviderError(
                kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                message=read_error,
                status=response.status,
            )
    elif terminal_incomplete and error is None:
        error = ProviderError(
            kind=ProviderErrorKind.PROTOCOL_VIOLATION,
            message="stream ended without the provider terminal marker",
            status=response.status,
        )
    # Headers were accepted from the upstream, so the attempt reached the
    # provider even when the body later truncated: UNKNOWN (never NOT_SENT)
    # unless the failure itself proves non-dispatch, which a post-header
    # read failure cannot.
    return AttemptResult(
        adapter_name=adapter.name,
        target=target,
        request=provider_request,
        status=response.status,
        headers=dict(response.headers or {}),
        events=tuple(events),
        terminal_incomplete=terminal_incomplete,
        error=error,
        usage=usage,
        evidence=OutcomeEvidence.EXECUTED
        if not terminal_incomplete and error is None
        else OutcomeEvidence.UNKNOWN,
    )


def _read_bounded(raw: Any, bound: Optional[int]) -> bytes:
    out = bytearray()
    limit = (bound + 1) if bound is not None else None
    while True:
        chunk = raw.read(16384)
        if not chunk:
            break
        out += chunk
        if limit is not None and len(out) > limit:
            break
    return bytes(out)
