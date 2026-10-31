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

This is the physical-attempt boundary used by the live Locus request path;
``gateway.runtime.coordinator`` owns its retry and lifecycle decisions.
"""

from __future__ import annotations

import json
import socket
import threading
import time
import urllib.error
from dataclasses import dataclass, field, replace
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
    StreamEventKind,
    StreamFrameTooLarge,
)
from gateway.transport import (
    OutcomeEvidence,
    _iter_bytes,
    classify_url_error_reason,
    classify_transport_failure,
    transport_diagnostic_suffix,
)
from gateway.providers.stream_pump import (
    PumpWaitAborted, StreamPumpResult, _PumpBox, _pump_chunks, pump_stream,
)
from gateway.providers.attempt_result import AttemptResult
from gateway.providers.response import (
    MAX_RETAINED_STREAM_BYTES, _finish_buffered, _finish_stream,
    _legacy_stream_verdict, _read_bounded, _IncrementalLegacyVerdict,
    response_is_sse,
)

#: Finite default ceiling for one upstream response body (buffered or
#: accumulated stream bytes). Matches the gateway's own default inbound
#: body ceiling (``GatewayConfig.max_body_size`` default 64 MiB) so the
#: execution boundary never grows an unbounded ``bytearray`` when the
#: caller passes no explicit limit. Callers with their own policy pass
#: ``max_body_bytes`` / ``max_stream_bytes`` explicitly.
DEFAULT_MAX_RESPONSE_BYTES = 64 * 1024 * 1024

#: Bounded diagnostic window retained from a failed or truncated stream
#: for the terminal error response. Never the whole bounded stream:
#: error relay carries a prefix, not a second copy of the body budget.
MAX_RETAINED_STREAM_BYTES = 64 * 1024


def _close_response_stream(response: Any, execution: Any = None) -> None:
    """Best-effort close of an upstream response and its execution.

    Never raises: cleanup must not mask the original failure. Closing
    the raw stream releases the socket; closing the execution handle
    (when it exposes one) releases adapter-level resources.
    """
    for handle in (getattr(response, "stream", None), execution):
        close = getattr(handle, "close", None)
        if callable(close):
            try:
                close()
            except Exception:
                pass



def execute_attempt(
    *,
    adapter: Any,
    target: ProviderTarget,
    request: CanonicalRequest,
    credential: ProviderCredential,
    required_features: Iterable[str] = (),
    timeout: float = 60.0,
    deadline_monotonic: Optional[float] = None,
    max_body_bytes: Optional[int] = None,
    max_stream_events: int = 65536,
    max_stream_bytes: Optional[int] = None,
    on_headers: Any = None,
    on_stream_chunk: Any = None,
    on_attempt_start: Any = None,
    adapter_terminal_detection: bool = False,
    terminal_classifier: Any = None,
    on_wait_tick: Any = None,
    on_deadline: Any = None,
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
       Terminal AUTHORITY depends on ``adapter_terminal_detection``:
       opted-in requests let the adapter vocabulary decide; otherwise
       the legacy gateway terminal rule (``[DONE]`` / finish_reason /
       message_stop per endpoint family) decides, exactly as the
       pre-cutover relay did.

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

    - ``terminal_classifier(event, input_tokens)`` classifies one
      terminal SSE event of a complete buffered 2xx body (see
      ``gateway.streaming.classify_terminal_guard``). A
      non-progressing verdict turns the attempt into an unsuccessful
      one (error set, evidence stays EXECUTED) carrying the typed
      verdict for the coordinator's stub-budget/fuse logic.
      Callables accepting an optional ``held`` keyword additionally
      receive the complete body bytes so a warmup placeholder split
      across independent SSE events is judged on bounded accumulated
      text (P1-01); two-argument callables keep working unchanged.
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
    if isinstance(provider_request, ProviderRequest):
        provider_request = replace(
            provider_request,
            connection_scope=(
                str(target.provider or credential.provider or ""),
                str(target.account or credential.account or ""),
            ),
        )

    if on_attempt_start is not None:
        on_attempt_start()
    try:
        execution = adapter.send(provider_request, timeout=timeout)
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", exc)
        evidence = classify_url_error_reason(reason)
        diagnostic = getattr(exc, "_gw_transport_diagnostic", None)
        if not isinstance(diagnostic, Mapping):
            diagnostic = classify_transport_failure(
                reason, phase="unknown", reused=False)
        phase = str(diagnostic.get("phase", "unknown"))
        if phase not in {"connect_tls", "response_headers", "mid_body"}:
            phase = "unknown"
        category = str(diagnostic.get("category", "unknown"))
        if category not in {
                "dns", "refused", "timeout", "tls", "transport_reset",
                "http_protocol", "unknown"}:
            category = "unknown"
        safe_diagnostic = {
            "phase": phase,
            "category": category,
            "reused": bool(diagnostic.get("reused", False)),
        }
        return AttemptResult(
            adapter_name=adapter.name,
            target=target,
            request=provider_request,
            error=ProviderError(
                kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                message="upstream dispatch failed: %s" % (reason,),
            ),
            evidence=evidence,
            transport_diagnostic=safe_diagnostic,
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
    deadline_timer = None

    def cancel_deadline_timer() -> None:
        if deadline_timer is not None:
            deadline_timer.cancel()

    def finish_response(factory):
        try:
            return factory()
        finally:
            cancel_deadline_timer()

    if response.stream is not None and deadline_monotonic is not None:
        remaining_s = deadline_monotonic - time.monotonic()
        if remaining_s <= 0:
            _close_response_stream(response, execution)
            return AttemptResult(
                adapter_name=adapter.name,
                target=target,
                request=provider_request,
                status=response.status,
                headers=dict(response.headers or {}),
                error=ProviderError(
                    kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                    message="end-to-end request deadline exceeded",
                    status=response.status,
                ),
                terminal_incomplete=True,
                evidence=OutcomeEvidence.UNKNOWN,
            )

        def abort_expired_response():
            if on_deadline is not None:
                try:
                    on_deadline()
                except Exception:
                    pass
            raw = getattr(response, "stream", None)
            try:
                from gateway.transport import _transport_socket
                upstream_socket = _transport_socket(raw)
                if upstream_socket is not None:
                    upstream_socket.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            _close_response_stream(response, execution)

        deadline_timer = threading.Timer(
            remaining_s, abort_expired_response)
        deadline_timer.daemon = True
        deadline_timer.start()
    # A missing limit is not an unlimited limit: resolve None to the
    # finite policy default so neither path can grow without a ceiling.
    body_bound = (DEFAULT_MAX_RESPONSE_BYTES if max_body_bytes is None
                  else max_body_bytes)
    stream_bound = (DEFAULT_MAX_RESPONSE_BYTES if max_stream_bytes is None
                    else max_stream_bytes)
    if on_headers is not None:
        try:
            on_headers(response.status, dict(response.headers or {}))
        except Exception:
            # The hook runs before any body byte is consumed: close the
            # upstream handle first so a telemetry fault cannot leak
            # the socket, then let the fault propagate loudly.
            _close_response_stream(response, execution)
            cancel_deadline_timer()
            raise
    if response.stream is None:
        return finish_response(lambda: _finish_buffered(
            adapter, target, provider_request, request, credential,
            response, execution, body_bound,
            terminal_classifier=terminal_classifier,
        ))
    # SSE terminal semantics follow the RESPONSE, not the request
    # flag: an SSE-speaking upstream on a non-stream request still
    # needs terminal detection (legacy `_forward` parity), or its
    # truncation presents as a clean EOF completion.
    expect_terminal = bool(request.stream) or response_is_sse(response)
    if not request.stream:
        # Legacy parity: a non-streaming request buffers only when the
        # upstream declares a finite length that fits the bound. An
        # unknown-length (chunked / close-delimited) response relays
        # incrementally exactly like a stream, so a downstream
        # disconnect is observed mid-stall instead of after a
        # fully-buffered (and now useless) read. EOF is the terminal
        # signal for non-SSE bodies; SSE bodies (detected above from
        # the response content-type) still require their terminal
        # marker below.
        try:
            known_length = int(
                (dict(response.headers or {}).get("content-length") or "")
                .strip() or -1)
        except (TypeError, ValueError):
            known_length = -1
        if 0 <= known_length <= body_bound:
            return finish_response(lambda: _finish_buffered(
                adapter, target, provider_request, request, credential,
                response, execution, body_bound,
                terminal_classifier=terminal_classifier,
            ))
        if known_length > body_bound:
            # Declared finite length over the body bound: receive
            # (bounded) then refuse with the oversize verdict. The
            # stream path below enforces stream_bound, not the body
            # policy, so without this a declared-oversize body would
            # stream past its policy ceiling without a verdict.
            return finish_response(lambda: _finish_buffered(
                adapter, target, provider_request, request, credential,
                response, execution, body_bound,
                terminal_classifier=terminal_classifier,
            ))
    endpoint = str(getattr(request, "endpoint", "") or "")
    if endpoint == "messages":
        legacy_endpoint = "/v1/messages"
    elif endpoint in ("chat", "completion"):
        legacy_endpoint = "/v1/chat/completions"
    else:
        legacy_endpoint = ""
    return finish_response(lambda: _finish_stream(
        adapter, target, provider_request, response, execution,
        max_stream_events, stream_bound,
        on_stream_chunk=on_stream_chunk,
        adapter_terminal_detection=adapter_terminal_detection,
        legacy_endpoint=legacy_endpoint,
        expect_terminal=expect_terminal,
        on_wait_tick=on_wait_tick,
    ))


#: Maps a routed path onto the adapter's endpoint intent. Anything else
#: (custom paths, non-POST/GET-models) is not bridged: the adapter only
#: knows its own canonical endpoint set.
_ADAPTER_INTENT_BY_SUFFIX = (
    ("/v1/chat/completions", "POST", "chat"),
    ("/v1/completions", "POST", "completion"),
    ("/v1/responses", "POST", "responses"),
    ("/v1/messages", "POST", "messages"),
    ("/v1/models", "GET", "models"),
    ("/api/alpha/decisions", "POST", "decisions"),
)


#: Generation intents whose upstream protocol expresses an output cap
#: under a known request field. The runtime may propagate a priced
#: ceiling into the canonical payload under this field so the provider
#: -- not just the reservation -- enforces it. Intents absent here
#: (``models``, unmapped paths) carry no generatable output to bound.
_OUTPUT_CAP_FIELD_BY_INTENT = {
    "chat": "max_tokens",
    "completion": "max_tokens",
    "messages": "max_tokens",
    "responses": "max_output_tokens",
}


def output_cap_field_for_intent(intent: Any) -> Optional[str]:
    """Request field enforcing an output cap for one intent, if known."""
    return _OUTPUT_CAP_FIELD_BY_INTENT.get(intent)



def intent_for(method: str, raw_path: str) -> Optional[str]:
    """Adapter endpoint intent for an HTTP method + path, if mappable.

    Returns ``None`` when the path/method is outside the adapter's
    canonical endpoint set: those requests stay on the legacy
    forwarding path, which preserves arbitrary-path passthrough until
    an adapter owns the endpoint. The cutover branch uses this to
    decide per request, so unmapped traffic is never forced through
    an adapter that cannot preserve it.
    """
    path = raw_path.split("?", 1)[0]
    for suffix, want_method, name in _ADAPTER_INTENT_BY_SUFFIX:
        if method == want_method and path.endswith(suffix):
            return name
    return None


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
        # P0-08: a missing adapter is a refusal (not_sent), never a
        # silent fallback to the legacy construction without any
        # adapter-owned transport policy.
        return (0, {"content-type": "application/json"},
                _iter_bytes(b""), "adapter_refused", "not_sent", None)
    intent = intent_for(method, raw_path)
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
            # P0-08: plaintext to an HTTPS-required route refuses
            # (not_sent) instead of re-entering the legacy path, which
            # could emit the request and its credential as cleartext.
            return (0, {"content-type": "application/json"},
                    _iter_bytes(b""), "adapter_refused", "not_sent", None)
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
