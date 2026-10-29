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

import json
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
from gateway.transport import (
    OutcomeEvidence,
    _iter_bytes,
    classify_url_error_reason,
)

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
    on_headers: Any = None,
    on_stream_chunk: Any = None,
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

    Live-relay hooks (both optional, both handler-owned):

    - ``on_headers(status, headers)`` runs once the upstream
      response headers are accepted, before any body byte is
      consumed -- the earliest point header telemetry can be
      reported.
    - ``on_stream_chunk(chunk)`` runs per raw stream chunk during
      the streaming pump, in read order, before terminal
      classification. Returning ``False`` cancels the relay (the
      pump reports ``cancelled`` and the result is terminally
      incomplete). Raising also cancels. Either hook being absent
      preserves the exact previous buffered behavior.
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
    if on_headers is not None:
        on_headers(response.status, dict(response.headers or {}))
    if not request.stream or response.stream is None:
        return _finish_buffered(
            adapter, target, provider_request, request, credential,
            response, execution, body_bound,
        )
    return _finish_stream(
        adapter, target, provider_request, response, execution,
        max_stream_events, stream_bound,
        on_stream_chunk=on_stream_chunk,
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


@dataclass(frozen=True)
class StreamPumpResult:
    """Terminal state of one incremental stream relay.

    ``outcome`` is ``completed`` | ``cancelled`` | ``over_budget`` |
    ``read_error``. The pump never raises for transport conditions;
    the caller maps the outcome to its own error vocabulary. The
    upstream handle is always closed and every budget byte released
    before this is returned.
    """

    outcome: str
    bytes_read: int = 0
    chunks: int = 0
    error: Optional[str] = None


def pump_stream(raw: Any, *, on_chunk: Any, cancel_check: Any = None,
                byte_budget: Any = None, budget_timeout: Any = None,
                max_bytes: int, chunk_size: int = 16384,
                max_chunks: Any = None) -> StreamPumpResult:
    """Relay an upstream byte stream incrementally.

    Reads ``raw`` chunk by chunk, acquiring each chunk from
    ``byte_budget`` (process-wide backpressure) when given, and calls
    ``on_chunk(chunk)`` as bytes arrive -- the consumer observes the
    first byte without waiting for the last, and returning ``False``
    (or ``cancel_check()`` going true) stops the relay. Ordering and
    boundaries are preserved: chunks pass through untouched, in read
    order. ``max_bytes``/``max_chunks`` bound per-request accumulation;
    exceeding them, a read failure, or cancellation all close the
    handle, release the budget, and report a terminal outcome.
    """
    leases: list = []
    bytes_read = 0
    chunks = 0
    outcome = "completed"
    error: Optional[str] = None
    try:
        while True:
            if cancel_check is not None and cancel_check():
                outcome, error = "cancelled", "cancelled by downstream"
                break
            try:
                chunk = raw.read(chunk_size)
            except (urllib.error.URLError, OSError, TimeoutError) as exc:
                outcome, error = "read_error", \
                    "stream read failed: %s" % (exc,)
                break
            except Exception as exc:  # noqa: BLE001 - boundary normalizes
                outcome, error = "read_error", \
                    "stream read failed: %s" % (exc,)
                break
            if not chunk:
                break
            if len(chunk) + bytes_read > max_bytes:
                outcome, error = "over_budget", \
                    "stream exceeded %d buffered bytes" % (max_bytes,)
                break
            if max_chunks is not None and chunks >= max_chunks:
                outcome, error = "over_budget", \
                    "stream exceeded %d buffered chunks" % (max_chunks,)
                break
            if byte_budget is not None:
                try:
                    leases.append(byte_budget.acquire(
                        len(chunk), timeout=budget_timeout))
                except (TimeoutError, ValueError) as exc:
                    outcome, error = "over_budget", "%s" % (exc,)
                    break
            bytes_read += len(chunk)
            chunks += 1
            try:
                keep_going = on_chunk(chunk)
            except Exception as exc:  # noqa: BLE001 - consumer fault
                outcome, error = "cancelled", \
                    "downstream consumer failed: %s" % (exc,)
                break
            if keep_going is False:
                outcome, error = "cancelled", "cancelled by downstream"
                break
    finally:
        try:
            raw.close()
        except Exception:
            pass
        for lease in leases:
            try:
                lease.release()
            except Exception:
                pass
    return StreamPumpResult(outcome=outcome, bytes_read=bytes_read,
                            chunks=chunks, error=error)


def _finish_stream(adapter: Any, target: ProviderTarget,
                   provider_request: ProviderRequest,
                   response: ProviderResponse, execution: Any,
                   max_events: int, max_bytes: int,
                   on_stream_chunk: Any = None) -> AttemptResult:
    # NOTE: this path still accumulates the stream before interpreting
    # it (no progressive delivery yet -- that lands with coordinator
    # execution, which owns the downstream writer). The accumulation is
    # now bounded in BYTES, not just chunk/event counts, so a hostile
    # upstream cannot grow memory without limit.
    # Progressive delivery lives here now: chunks flow through the pump
    # one at a time (a future relay passes a downstream writer as
    # on_chunk); this buffered path just collects them, so the
    # byte/chunk bounds and close discipline are identical.
    raw = response.stream
    chunks: list[bytes] = []

    def _collect_and_relay(chunk: bytes) -> Any:
        chunks.append(chunk)
        if on_stream_chunk is not None:
            return on_stream_chunk(chunk)
        return None

    pumped = pump_stream(
        raw, on_chunk=_collect_and_relay, max_bytes=max_bytes,
        # Legacy allowed max_events * 4 + 1 chunks before breaking;
        # keep the bound exact.
        max_chunks=max_events * 4 + 1)
    read_error: Optional[str] = None
    if pumped.outcome != "completed":
        read_error = pumped.error or "stream %s" % (pumped.outcome,)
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


#: Maps a routed path onto the adapter's endpoint intent. Anything else
#: (custom paths, non-POST/GET-models) is not bridged: the adapter only
#: knows its own canonical endpoint set.
_ADAPTER_INTENT_BY_SUFFIX = (
    ("/v1/chat/completions", "POST", "chat"),
    ("/v1/completions", "POST", "completion"),
    ("/v1/responses", "POST", "responses"),
    ("/v1/messages", "POST", "messages"),
    ("/v1/models", "GET", "models"),
)


def forward_via_adapter(*, adapter: Any, base_url: str, raw_path: str,
                        method: str, body: bytes, model: str = "",
                        stream_requested: bool = False,
                        client_headers: Any = (),
                        credential_secret: str = "",
                        timeout: float = 60.0,
                        normalize_kwargs: Any = ()) -> Any:
    """Execute one attempt through a provider adapter (legacy 4-tuple).

    The cutover bridge: adapter-owned serialization (``build_request``,
    including sanitized client headers), adapter-owned transport
    (``send`` under the adapter's isolated-opener policy), and the shared
    ``gateway.streaming.normalize_upstream_open`` response handling -- so
    both paths classify, bound, and wrap the upstream identically.

    Returns ``(status, headers, body_iter, error, outcome_phase,
    diagnostics)`` or None when the bridge does not apply (no mappable
    endpoint intent, non-JSON/empty body, plain-http upstream the adapter
    policy refuses). The caller falls back to the legacy construction on
    None and owns retry, relay, and settlement either way.
    """
    from gateway.streaming import normalize_upstream_open

    if adapter is None:
        return None
    intent = None
    for suffix, want_method, name in _ADAPTER_INTENT_BY_SUFFIX:
        if method == want_method and raw_path.endswith(suffix):
            intent = name
            break
    if intent is None:
        return None
    try:
        payload = json.loads(body.decode("utf-8")) if body else None
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict) or not payload:
        # The adapter refuses empty payloads locally; the legacy path
        # forwards them. Preserve legacy behavior until that refusal is
        # qualified as its own change.
        return None
    if base_url.startswith("http://"):
        try:
            allow_http = adapter.transport_policy().allow_http
        except Exception:
            allow_http = False
        if not allow_http:
            return None
    try:
        provider_request = adapter.build_request(
            CanonicalRequest(
                endpoint=intent,
                model=model,
                stream=stream_requested,
                payload=payload,
                client_headers=dict(client_headers or {}),
            ),
            ProviderTarget(base_url=base_url),
            ProviderCredential(secret=credential_secret),
        )
    except (AdapterCapabilitiesError, PreDispatchValidationError):
        # Proven pre-dispatch refusal: no socket was opened.
        return (0, {"content-type": "application/json"},
                _iter_bytes(b""), "adapter_refused", "not_sent", None)
    except Exception as exc:
        return 0, {}, _iter_bytes(b""), str(exc), "not_sent", None
    outcome_phase = ""
    try:
        execution = adapter.send(provider_request, timeout=timeout)
    except urllib.error.URLError as exc:
        # Same evidence rule as the legacy path: only pre-dispatch
        # failures (DNS, refused/unreachable network) prove NOT_SENT.
        reason = getattr(exc, "reason", exc)
        if classify_url_error_reason(reason) is OutcomeEvidence.NOT_SENT:
            outcome_phase = "not_sent"
        else:
            outcome_phase = "unknown"
        return 0, {}, _iter_bytes(b""), str(reason), outcome_phase, None
    except (AdapterCapabilitiesError, PreDispatchValidationError):
        return (0, {"content-type": "application/json"},
                _iter_bytes(b""), "adapter_refused", "not_sent", None)
    except Exception as exc:
        return 0, {}, _iter_bytes(b""), str(exc), "unknown", None
    response = execution.response
    if response is None:  # pragma: no cover - send always responds
        return 0, {}, _iter_bytes(b""), "adapter_no_response", \
            "unknown", None
    if response.stream is not None:
        status, normalized, body_iter, error, diagnostics = (
            normalize_upstream_open(
                response.status, dict(response.headers or {}),
                response.stream,
                **dict(normalize_kwargs or {}),
            )
        )
    else:
        status, normalized, body_iter, error, _ = (
            normalize_upstream_open(
                response.status, dict(response.headers or {}),
                prebuffered_body=bytes(response.body or b""),
                **dict(normalize_kwargs or {}),
            )
        )
        diagnostics = None
    return status, normalized, body_iter, error, outcome_phase, diagnostics
