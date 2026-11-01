"""Finalize buffered upstream provider responses."""
from __future__ import annotations

from typing import Any, Optional

from gateway.providers.attempt_result import AttemptResult
from gateway.providers.base import (
    CanonicalRequest, ProviderCredential, ProviderError, ProviderErrorKind,
    ProviderRequest, ProviderResponse, ProviderTarget, StreamEvent,
    StreamEventKind,
)
from gateway.providers.response_io import _read_bounded, response_is_sse
from gateway.transport import OutcomeEvidence, _iter_bytes


def _finish_buffered(adapter: Any, target: ProviderTarget,
                     provider_request: ProviderRequest,
                     request: CanonicalRequest,
                     credential: ProviderCredential,
                     response: ProviderResponse, execution: Any,
                     max_body_bytes: int,
                     terminal_classifier: Any = None) -> AttemptResult:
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
            # A generic HTTP 429 does not prove the provider never began
            # inference (for example, an aggregator may relay an upstream
            # provider's response). Only an adapter-specific protocol
            # guarantee may downgrade this to NOT_EXECUTED.
            evidence=(OutcomeEvidence.UNKNOWN
                      if response.status == 429
                      else OutcomeEvidence.EXECUTED),
        )
    # Content-Length completeness: a response that declares a finite
    # length but delivers fewer (or more) bytes truncated mid-body --
    # a clean EOF or RST after a short read is still a truncation, not
    # a success. The fragment is dropped (never relayed as a complete
    # body) and the attempt fails; execution evidence stays EXECUTED
    # (headers arrived, so the upstream provably ran).
    try:
        declared_length = int(
            (dict(response.headers or {}).get("content-length") or "")
            .strip() or -1)
    except (TypeError, ValueError):
        declared_length = -1
    if declared_length >= 0 and len(body) != declared_length:
        return AttemptResult(
            adapter_name=adapter.name,
            target=target,
            request=provider_request,
            status=response.status,
            headers=dict(response.headers or {}),
            error=ProviderError(
                kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                message="upstream body truncated: got %d of %d bytes"
                % (len(body), declared_length),
                status=response.status,
            ),
            terminal_incomplete=True,
            evidence=(OutcomeEvidence.UNKNOWN
                      if response.status == 429
                      else OutcomeEvidence.EXECUTED),
        )
    buffered = ProviderResponse(
        status=response.status,
        headers=dict(response.headers or {}),
        body=body,
    )
    error = adapter.classify_error(buffered)
    usage = adapter.parse_usage(
        buffered, request=request, request_body=provider_request.body)
    guard_verdict: Any = None
    if (error is None and terminal_classifier is not None
            and 200 <= response.status < 300
            and response_is_sse(buffered)):
        # A complete SSE body is classified BEFORE any downstream
        # commitment (nothing has been relayed on the buffered path):
        # a warmup stub or other non-progressing completion is an
        # unsuccessful attempt even at HTTP 200. The last SSE event
        # carries the terminal marker; earlier events are progress
        # evidence the classifier already accounts for.
        try:
            from gateway.streaming import _iter_sse_events
            terminal_event: Optional[bytes] = None
            for event_frame in _iter_sse_events([body]):
                terminal_event = bytes(event_frame)
            if terminal_event is not None:
                input_tokens: Optional[int] = None
                try:
                    reported = getattr(usage, "input_tokens", None)
                    value = getattr(reported, "value", None)
                    if (isinstance(value, int)
                            and not isinstance(value, bool)
                            and value >= 0):
                        input_tokens = value
                except Exception:
                    input_tokens = None
                if input_tokens is None:
                    try:
                        from gateway.usage import estimate_tokens
                        input_tokens = int(estimate_tokens(
                            bytes(provider_request.body or b"")) or 0)
                    except Exception:
                        input_tokens = 0
                try:
                    guard_verdict = terminal_classifier(
                        terminal_event, input_tokens, held=bytes(body))
                except TypeError:
                    # Callables with the legacy two-argument contract
                    # classify the terminal event alone.
                    guard_verdict = terminal_classifier(
                        terminal_event, input_tokens)
        except Exception:
            guard_verdict = None
        if guard_verdict is not None and bool(
                getattr(guard_verdict, "no_progress", False)):
            error = ProviderError(
                kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                message=("upstream returned non-progressing completion"
                         " (%s)" % (
                             getattr(guard_verdict, "stub_reason", "")
                             or "no_progress",)),
                status=response.status,
            )
    return AttemptResult(
        adapter_name=adapter.name,
        target=target,
        request=provider_request,
        status=response.status,
        headers=dict(response.headers or {}),
        body=body,
        error=error,
        usage=usage,
        # A generic HTTP 429 is not proof that inference did not execute;
        # adapter-specific protocol evidence is required before replay.
        evidence=(OutcomeEvidence.UNKNOWN
                  if response.status == 429
                  else OutcomeEvidence.EXECUTED),
        guard_verdict=guard_verdict,
    )
