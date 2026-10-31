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
    # Typed terminal guard verdict (gateway.streaming.
    # TerminalGuardVerdict) when a completed 2xx body was classified
    # as a non-progressing completion (warmup stub or unclassified
    # no-progress). Set even though ``error`` is also set: the
    # coordinator consumes the verdict for stub-budget/fuse/retry
    # decisions. None for genuine progress or when no classifier was
    # provided.
    guard_verdict: Optional[Any] = None
    # Route-disable generation that authorized (or, on refusal,
    # denied) this attempt: the coordinator stamps every physical
    # attempt so dispatch records pin the exact policy version, and
    # a disable-then-enable sequence cannot masquerade as continuous
    # enablement. Zero when route administration is not in play.
    route_disable_generation: int = 0
    # Content-free failure facts from the adapter's transport boundary.
    # Values are allowlisted by phase/category/reused; never exception text.
    transport_diagnostic: Mapping[str, Any] = field(default_factory=dict)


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
            evidence=(OutcomeEvidence.NOT_EXECUTED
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
            evidence=(OutcomeEvidence.NOT_EXECUTED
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
        # An upstream HTTP 429 is an explicit rejection before inference
        # execution, so one bounded Retry-After retry is safe even for a
        # normally non-idempotent generation POST. Other received statuses
        # remain execution-uncertain and require idempotent semantics.
        evidence=(OutcomeEvidence.NOT_EXECUTED
                  if response.status == 429
                  else OutcomeEvidence.EXECUTED),
        guard_verdict=guard_verdict,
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


class _PumpBox:
    """Mutable outcome of one pump run (generators cannot return by ref)."""

    __slots__ = ("outcome", "error", "bytes_read", "chunks")

    def __init__(self) -> None:
        self.outcome = "completed"
        self.error: Optional[str] = None
        self.bytes_read = 0
        self.chunks = 0


class PumpWaitAborted(Exception):
    """The wait-tick aborted a blocked pump read (request thread).

    Raised by an ``on_wait_tick`` callback to stop the relay promptly
    (precommit stall deadline, downstream disconnect observed while
    idle). Caught by the pump and reported as ``cancelled``, never as
    a transport ``read_error``.
    """


def _read_with_tick(raw: Any, read_size: int, *,
                    on_wait_tick: Any = None,
                    cancel_check: Any = None) -> bytes:
    """Blocking read with 0.25s-granularity wait ticks (request thread).

    Used only when ``on_wait_tick`` is installed AND the raw handle
    exposes a selectable socket; otherwise a plain blocking read with
    exactly the legacy behavior. Each empty poll invokes the tick on
    the request thread (the gate lock is never held across it): the
    tick returning ``False`` -- or raising :class:`PumpWaitAborted` --
    aborts the pump as cancelled. Silence beyond the socket's own
    timeout preserves the legacy read-timeout failure.

    Bounded skew: buffered-reader over-read can delay an already
    available chunk by up to one 0.25s poll quantum; EOF/FIN surfaces
    immediately (readable) so completion is never delayed.
    """
    if on_wait_tick is None:
        return _read_available(raw, read_size)
    try:
        from gateway.transport import _transport_socket as _tsock
        sock = _tsock(raw)
    except Exception:
        sock = None
    if sock is not None:
        try:
            sock.fileno()
        except Exception:
            sock = None
    if sock is None:
        return _read_available(raw, read_size)

    def _has_pending(s: Any) -> bool:
        pending = getattr(s, "pending", None)
        if not callable(pending):
            return False
        try:
            return bool(pending())
        except Exception:
            return False

    try:
        sock_timeout = sock.gettimeout()
        idle_cap = (None if sock_timeout is None
                    else max(0.0, float(sock_timeout)))
    except Exception:
        idle_cap = None
    import select as _select
    import time as _time
    quiet_since = _time.monotonic()
    while True:
        if cancel_check is not None:
            try:
                if cancel_check():
                    raise PumpWaitAborted("cancelled by downstream")
            except PumpWaitAborted:
                raise
            except Exception:
                pass
        # Buffered bytes are served immediately and never starve behind
        # the readiness poll: the accounted reader (installed by
        # _finish_stream) reports them through pending(), and a direct
        # read serves them without touching the socket timeout (which
        # must never be shortened: a timed-out SocketIO is unusable).
        if _has_pending(sock):
            return _read_available(raw, read_size)
        remaining = None
        if idle_cap is not None:
            remaining = max(
                0.0, idle_cap - (_time.monotonic() - quiet_since))
            if remaining <= 0:
                return _read_available(raw, read_size)
        try:
            readable, _, _ = _select.select(
                [sock], [], [],
                (min(0.25, remaining)
                 if remaining is not None else 0.25))
        except (OSError, ValueError):
            return _read_available(raw, read_size)
        if readable:
            return _read_available(raw, read_size)
        try:
            keep = on_wait_tick()
        except PumpWaitAborted:
            raise
        except Exception:
            keep = True
        if keep is False:
            raise PumpWaitAborted("precommit wait aborted")


def _read_available(raw: Any, size: int) -> bytes:
    """Read up to ``size`` bytes, returning as soon as any arrive.

    Handles exposing ``read1()`` (the accounted upstream reader,
    ``http.client`` buffered responses) return promptly with whatever
    is buffered instead of waiting to fill ``size``; handles without
    it keep plain ``read()`` semantics. A failed ``read1`` falls back
    to ``read`` rather than failing the stream.
    """
    read1 = getattr(raw, "read1", None)
    if callable(read1):
        try:
            return read1(size)
        except Exception:
            pass
    return raw.read(size)


def _pump_chunks(raw: Any, box: _PumpBox, *, on_chunk: Any,
                 cancel_check: Any = None,
                 byte_budget: Any = None, budget_timeout: Any = None,
                 max_bytes: int, chunk_size: int = 16384,
                 max_chunks: Any = None,
                 initial_quantum: int = 1,
                 initial_quantum_bytes: int = 0,
                 on_wait_tick: Any = None) -> Any:
    """Lazily yield upstream chunks as the consumer pulls.

    This is the pump_stream read loop as a generator: bounds, budget
    leases (released per chunk), cancel discipline and close-on-every-
    exit are identical, but bytes flow only as fast as the downstream
    iterator consumes them. The outcome lands in ``box`` when the
    generator exhausts or is closed; the upstream handle is closed in
    every case, including early consumer abandonment.
    """
    prefix_remaining = max(0, int(initial_quantum_bytes or 0))
    try:
        while True:
            if cancel_check is not None and cancel_check():
                box.outcome, box.error = "cancelled", \
                    "cancelled by downstream"
                return
            in_prefix = prefix_remaining > 0
            if in_prefix:
                # First-available-data prefix: request up to the
                # remaining prompt budget (bounded by chunk_size)
                # via read1 semantics, so one ready read coalesces
                # the bytes the old 1-byte reads split apart.
                # Promptness is preserved (read1 returns with what is
                # available) and the prefix bound still limits
                # prompt-mode reads. ``initial_quantum`` stays as a
                # compatibility floor.
                read_size = max(int(initial_quantum or 1), min(
                    prefix_remaining, chunk_size))
            else:
                read_size = chunk_size
            try:
                chunk = _read_with_tick(
                    raw, read_size, on_wait_tick=on_wait_tick,
                    cancel_check=cancel_check)
            except PumpWaitAborted as exc:
                box.outcome, box.error = "cancelled", str(exc)
                return
            except (urllib.error.URLError, OSError, TimeoutError) as exc:
                box.outcome, box.error = "read_error", \
                    ("stream read failed%s: %s" % (
                        transport_diagnostic_suffix(exc), exc))
                return
            except Exception as exc:  # noqa: BLE - boundary normalizes
                box.outcome, box.error = "read_error", \
                    ("stream read failed%s: %s" % (
                        transport_diagnostic_suffix(exc), exc))
                return
            if not chunk:
                return
            if len(chunk) + box.bytes_read > max_bytes:
                box.outcome, box.error = "over_budget", \
                    "stream exceeded %d buffered bytes" % (max_bytes,)
                return
            # Prefix reads are exempt from max_chunks enforcement:
            # the prefix is already bounded by initial_quantum_bytes.
            if (max_chunks is not None and not in_prefix
                    and box.chunks >= max_chunks):
                box.outcome, box.error = "over_budget", \
                    "stream exceeded %d buffered chunks" % (max_chunks,)
                return
            lease = None
            if byte_budget is not None:
                try:
                    lease = byte_budget.acquire(
                        len(chunk), timeout=budget_timeout)
                except (TimeoutError, ValueError) as exc:
                    box.outcome, box.error = "over_budget", "%s" % (exc,)
                    return
            box.bytes_read += len(chunk)
            box.chunks += 1
            if in_prefix:
                prefix_remaining = max(0, prefix_remaining - len(chunk))
            try:
                keep_going = on_chunk(chunk)
            except Exception as exc:  # noqa: BLE - consumer fault
                box.outcome, box.error = "cancelled", \
                    "downstream consumer failed: %s" % (exc,)
                return
            finally:
                # The chunk is consumed: release its lease now instead
                # of holding every lease to EOF (a break above still
                # runs this finally before leaving the loop).
                if lease is not None:
                    try:
                        lease.release()
                    except Exception:
                        pass
            if keep_going is False:
                box.outcome, box.error = "cancelled", \
                    "cancelled by downstream"
                return
            yield chunk
    finally:
        try:
            raw.close()
        except Exception:
            pass


def pump_stream(raw: Any, *, on_chunk: Any, cancel_check: Any = None,
                byte_budget: Any = None, budget_timeout: Any = None,
                max_bytes: int, chunk_size: int = 16384,
                max_chunks: Any = None,
                initial_quantum: int = 1,
                initial_quantum_bytes: int = 0,
                on_wait_tick: Any = None) -> StreamPumpResult:
    """Relay an upstream byte stream incrementally.

    Reads ``raw`` chunk by chunk, acquiring each chunk from
    ``byte_budget`` (process-wide backpressure) when given, and calls
    ``on_chunk(chunk)`` as bytes arrive -- the consumer observes the
    first byte without waiting for the last, and returning ``False``
    (or ``cancel_check()`` going true) stops the relay. Ordering and
    boundaries are preserved: chunks pass through untouched, in read
    order. Each budget lease is released as its chunk is consumed, so
    the held budget never exceeds one chunk instead of accumulating to
    EOF. ``max_bytes``/``max_chunks`` bound per-request accumulation;
    exceeding them, a read failure, or cancellation all close the
    handle, release the budget, and report a terminal outcome.

    ``initial_quantum_bytes`` enables a prompt-delivery prefix: the
    first that many bytes are read first-available-data style (up to
    the remaining prefix budget per read, ``read1`` when the handle
    exposes it) so the consumer observes early bytes -- and early
    downstream disconnects -- without waiting for the upstream to
    fill a full buffer, and without the 1-byte-read waste that used
    to split the prefix into one chunk per byte. Prefix reads are
    bounded by ``initial_quantum_bytes`` (so they cannot loop
    forever) and exempt from ``max_chunks`` enforcement (they count
    toward it but cannot trip it). Defaults (0) preserve plain
    read-granularity passthrough.

    The loop lives in :func:`_pump_chunks`; this wrapper only drains
    it so every exit path (and its tests) keeps identical semantics.
    """
    box = _PumpBox()
    for _chunk in _pump_chunks(
            raw, box, on_chunk=on_chunk, cancel_check=cancel_check,
            byte_budget=byte_budget, budget_timeout=budget_timeout,
            max_bytes=max_bytes, chunk_size=chunk_size,
            max_chunks=max_chunks, initial_quantum=initial_quantum,
            initial_quantum_bytes=initial_quantum_bytes,
            on_wait_tick=on_wait_tick):
        pass
    return StreamPumpResult(outcome=box.outcome, bytes_read=box.bytes_read,
                            chunks=box.chunks, error=box.error)


class _IncrementalLegacyVerdict:
    """Frame-by-frame legacy SSE terminal verdict with O(frame) memory.

    Applies the same ``_sse_terminal_result`` rule the whole-byte
    ``_legacy_stream_verdict`` applies, but consumes pumped chunks as
    they arrive instead of retaining the stream: memory stays at one
    incomplete frame plus two flags, however long the stream grows. A
    randomized split-parity test pins equivalence with the whole-byte
    replay over every chunking. Oversized frames and framing faults
    resolve exactly like the whole-byte path: the verdict so far
    stands, never a crash, never silent success.
    """

    def __init__(self, endpoint_path: str, max_event_size: int) -> None:
        from gateway.streaming import _sse_terminal_result

        self._terminal_result = _sse_terminal_result
        self._endpoint = endpoint_path
        self._max_event_size = max_event_size
        self._pending = bytearray()
        self._dead = False
        self.done = False
        self.bad = False

    def feed(self, chunk: bytes) -> None:
        """Absorb one pumped chunk; never raises (mirrors the whole-byte
        outer catch: on any framing fault the verdict so far stands)."""
        if self._dead:
            return
        try:
            self._pending.extend(chunk or b"")
            while True:
                boundary = self._pending.find(b"\n\n")
                crlf = self._pending.find(b"\r\n\r\n")
                if crlf >= 0 and (boundary < 0 or crlf < boundary):
                    boundary, separator = crlf, 4
                elif boundary >= 0:
                    separator = 2
                else:
                    if len(self._pending) > self._max_event_size:
                        raise StreamFrameTooLarge(
                            "upstream SSE event exceeded %d bytes"
                            % (self._max_event_size,))
                    return
                if boundary + separator > self._max_event_size:
                    raise StreamFrameTooLarge(
                        "upstream SSE event exceeded %d bytes"
                        % (self._max_event_size,))
                event = bytes(self._pending[:boundary + separator])
                del self._pending[:boundary + separator]
                if not event:
                    continue
                try:
                    done, bad = self._terminal_result(
                        event, self._endpoint)
                except Exception:
                    continue
                if done:
                    self.done = True
                if bad:
                    self.bad = True
        except Exception:
            # Whole-byte parity: a transport framing failure here never
            # fails the attempt by itself; the verdict so far stands and
            # the adapter verdict below still applies.
            self._dead = True


def _legacy_stream_verdict(chunks: Iterable[bytes], endpoint_path: str,
                           max_event_size: int) -> Tuple[bool, bool]:
    """Legacy terminal verdict over collected stream bytes.

    Replays the pre-cutover relay rule (``streaming._sse_terminal_result``)
    per SSE event: returns ``(completed, failed)``. A transport framing
    failure here never fails the attempt by itself; the adapter verdict
    below still applies.
    """
    from gateway.streaming import _iter_sse_events as iter_sse_events
    from gateway.streaming import _sse_terminal_result

    completed = False
    failed = False
    try:
        for event in iter_sse_events(iter(chunks), max_event_size):
            try:
                done, bad = _sse_terminal_result(event, endpoint_path)
            except Exception:
                continue
            if done:
                completed = True
            if bad:
                failed = True
    except Exception:
        pass
    return completed, failed


def _finish_stream(adapter: Any, target: ProviderTarget,
                   provider_request: ProviderRequest,
                   response: ProviderResponse, execution: Any,
                   max_events: int, max_bytes: int,
                   on_stream_chunk: Any = None,
                   adapter_terminal_detection: bool = False,
                   legacy_endpoint: str = "",
                   expect_terminal: bool = True,
                   on_wait_tick: Any = None) -> AttemptResult:
    # Two intake modes share the terminal verdict below. Whole-byte
    # mode accumulates the (bounded) stream, then interprets: it serves
    # non-2xx error-body relay, which replays the whole bounded body.
    # Incremental mode chains the pump directly into the adapter
    # interpreter for every 2xx stream, so bytes are never materialized
    # as a full list: memory stays at one chunk plus bounded parser
    # state, and capped interpretation stops pulling early instead of
    # draining the socket first. The legacy SSE terminal rule scans
    # frames incrementally as they are pumped (one incomplete frame of
    # parser state, never the whole stream); the early terminal break
    # only fires when the adapter itself already recognized the end
    # marker.
    raw = response.stream
    # Pending-visible buffering (P0-02): http.client parses headers
    # through an 8 KiB BufferedReader that opportunistically over-reads
    # body bytes into user space, where a select()-gated pump cannot see
    # them. Install the accounted reader (same as the legacy normalize
    # path) so buffered bytes stay visible through pending() and the
    # wait-tick readiness poll never starves while data is waiting.
    # No-op for fake/test streams without the stdlib reader shape.
    try:
        from gateway.transport import (
            _install_accounted_upstream_reader as _install_reader,
        )
        _install_reader(raw)
    except Exception:
        pass
    stream_2xx = 200 <= response.status < 300
    lazy_pull = stream_2xx
    # The legacy verdict replays raw SSE frames, so it needs the whole
    # byte sequence whenever it may run (terminal expected but adapter
    # vocabulary not authoritative).
    keep_whole_bytes = expect_terminal and not adapter_terminal_detection
    events: list = []
    read_error: Optional[str] = None
    pump_outcome = "completed"
    event_cap_hit = False
    legacy_verdict = None
    if lazy_pull:
        box = _PumpBox()
        retained_window = bytearray()
        # C2-02: the legacy terminal verdict scans frames incrementally
        # as they are pumped (O(frame) parser state) instead of
        # retaining the whole stream for a post-hoc replay.
        if keep_whole_bytes:
            legacy_verdict = _IncrementalLegacyVerdict(
                legacy_endpoint, max_bytes)

        def _relay(chunk: bytes) -> Any:
            # Tap a bounded diagnostic prefix while relaying: error
            # responses carry a window, never a second full copy.
            if len(retained_window) < MAX_RETAINED_STREAM_BYTES:
                retained_window.extend(
                    chunk[:MAX_RETAINED_STREAM_BYTES - len(retained_window)])
            if legacy_verdict is not None:
                legacy_verdict.feed(chunk)
            if on_stream_chunk is not None:
                return on_stream_chunk(chunk)
            return None

        chunk_iter = _pump_chunks(
            raw, box, on_chunk=_relay, max_bytes=max_bytes,
            # Legacy allowed max_events * 4 + 1 chunks before
            # breaking; keep the bound exact.
            max_chunks=max_events * 4 + 1,
            # Prompt-delivery prefix, same as the buffered path.
            initial_quantum=1, initial_quantum_bytes=1024,
            on_wait_tick=on_wait_tick)
        event_stream = adapter.interpret_stream(chunk_iter)
        try:
            event_iter = iter(event_stream)
            for event in event_iter:
                events.append(event)
                if event.kind.name == "TERMINAL":
                    # The terminal marker ends interpretation: stop
                    # pulling instead of draining the socket to a bound.
                    # Checked before the cap so a terminal arriving
                    # exactly at the limit still counts as complete.
                    break
                if len(events) >= max_events:
                    # P1-01: the cap stopped the pull. Prove whether
                    # the stream could continue with exactly one more
                    # probe: an exhausted source ending precisely at
                    # the cap is a clean EOF, anything else is an
                    # explicit unfinished verdict, never a clean EOF.
                    # A non-terminal probe event is dropped (never
                    # retained past the cap); a TERMINAL probe is kept
                    # so an end marker at cap+1 still completes. The
                    # finally below closes the upstream immediately
                    # either way.
                    try:
                        extra = next(event_iter)
                    except StopIteration:
                        break
                    if extra.kind.name != "TERMINAL":
                        event_cap_hit = True
                        break
                    events.append(extra)
                    break
        except StreamFrameTooLarge as exc:
            events.append(
                StreamEvent(
                    kind=StreamEventKind.ERROR,
                    error=ProviderError(
                        kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                        message=str(exc),
                    ),
                )
            )
        finally:
            for gen in (event_stream, chunk_iter):
                close_gen = getattr(gen, "close", None)
                if callable(close_gen):
                    try:
                        close_gen()
                    except Exception:
                        pass
        pump_outcome = box.outcome
        if box.outcome != "completed":
            read_error = box.error or "stream %s" % (box.outcome,)
    else:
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
            max_chunks=max_events * 4 + 1,
            # Prompt-delivery prefix: the first kilobyte relays
            # first-available-data so early upstream bytes -- and
            # early downstream disconnects -- are observed without
            # waiting for full buffers. Bounded (1024 bytes max) and
            # byte-bound as usual.
            initial_quantum=1, initial_quantum_bytes=1024,
            on_wait_tick=on_wait_tick)
        pump_outcome = pumped.outcome
        if pumped.outcome != "completed":
            read_error = pumped.error or "stream %s" % (pumped.outcome,)
        # Incremental with an explicit cap: never materialize the
        # unbounded event generator before applying the limit, so a very
        # long stream costs at most max_events events of memory. A single
        # frame over the bound is a rejection, not a crash: it lands as
        # one bounded ERROR event in the adapter's own vocabulary.
        event_stream = adapter.interpret_stream(iter(chunks))
        try:
            event_iter = iter(event_stream)
            for event in event_iter:
                events.append(event)
                if event.kind.name == "TERMINAL":
                    break
                if len(events) >= max_events:
                    # P1-01: one probe distinguishes a source ending
                    # exactly at the cap (clean) from a still-longer
                    # stream (unfinished, never a clean EOF). A
                    # non-terminal probe is dropped, never retained
                    # past the cap.
                    try:
                        extra = next(event_iter)
                    except StopIteration:
                        break
                    if extra.kind.name != "TERMINAL":
                        event_cap_hit = True
                        break
                    events.append(extra)
                    break
        except StreamFrameTooLarge as exc:
            events.append(
                StreamEvent(
                    kind=StreamEventKind.ERROR,
                    error=ProviderError(
                        kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                        message=str(exc),
                    ),
                )
            )
        finally:
            close_events = getattr(event_stream, "close", None)
            if callable(close_events):
                try:
                    close_events()
                except Exception:
                    pass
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
        terminal_event = events[-1]
        if (terminal_incomplete
                and terminal_event.terminal_kind == "response.incomplete"
                and error is None):
            detail = str(terminal_event.detail or "").strip()
            error = ProviderError(
                kind=ProviderErrorKind.INCOMPLETE_RESPONSE,
                message=("upstream response incomplete"
                         + (": " + detail if detail else "")),
                status=response.status,
                provider_code=detail or "response.incomplete",
            )
    explicit_incomplete_terminal = bool(
        events
        and events[-1].kind.name == "TERMINAL"
        and events[-1].terminal_kind == "response.incomplete"
        and terminal_incomplete
    )
    if event_cap_hit:
        # P1-01: interpretation stopped at the event cap while the
        # stream could continue (no TERMINAL seen): unfinished, never
        # a clean EOF -- even for expect_terminal=False bodies, where
        # dropped tail events would otherwise pass as success. The
        # upstream is already closed by the finally above; report a
        # typed incomplete result with the bounded diagnostic window.
        terminal_incomplete = True
        if error is None:
            error = ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message=("event limit exceeded "
                         "(max_events=%d)") % (max_events,),
                status=response.status,
            )
    if read_error is not None:
        terminal_incomplete = True
        if error is None:
            # A downstream cancel is a delivery outcome, not a provider
            # failure: kind it distinctly so health attribution (and only
            # it) can tell the two apart. Adapter-reported event errors
            # above keep their own kinds.
            kind = (ProviderErrorKind.CLIENT_DISCONNECTED
                    if pump_outcome == "cancelled"
                    else ProviderErrorKind.UPSTREAM_OUTAGE)
            error = ProviderError(
                kind=kind,
                message=read_error,
                status=response.status,
            )
    elif terminal_incomplete and error is None:
        if not expect_terminal:
            # Non-streaming body over unknown length: EOF is the
            # terminal signal. A clean pump to EOF is complete even
            # though no SSE terminal marker exists (there is no SSE
            # vocabulary for plain bodies); adapter ERROR events above
            # still fail the attempt.
            terminal_incomplete = False
        elif (not adapter_terminal_detection
                and 200 <= response.status < 300):
            # Legacy authority: the pre-cutover relay decided terminal
            # per SSE frame ([DONE] / finish_reason / message_stop by
            # endpoint family), not per adapter vocabulary. Reproduce
            # that verdict so an opted-out stream that legacy called
            # clean stays clean (success telemetry, no spurious error).
            # C2-02: the incremental scan already ran while pumping, so
            # no whole-byte replay is needed here; the whole-byte
            # implementation above stays as the parity-test oracle.
            if legacy_verdict is not None:
                legacy_done, legacy_bad = (
                    legacy_verdict.done, legacy_verdict.bad)
            else:
                legacy_done, legacy_bad = _legacy_stream_verdict(
                    chunks, legacy_endpoint, max_bytes)
            if legacy_bad:
                error = ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="upstream stream reported failure",
                    status=response.status,
                )
            elif legacy_done:
                terminal_incomplete = False
            else:
                error = ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="stream ended without the provider terminal marker",
                    status=response.status,
                )
        else:
            error = ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message="stream ended without the provider terminal marker",
                status=response.status,
            )
    # Headers were accepted from the upstream, so the attempt reached the
    # provider even when the body later truncated: UNKNOWN (never NOT_SENT)
    # unless the failure itself proves non-dispatch, which a post-header
    # read failure cannot.
    #
    # Non-success stream bytes are retained (bounded by the stream byte
    # bound above) so the terminal error response relays the actual
    # upstream body with its status, exactly like the buffered path.
    # Clean 2xx streams keep no copy: their bytes were already relayed
    # incrementally during the pump and retaining them would double the
    # per-request footprint.
    retained = b""
    # Clean 2xx streams keep no copy: their bytes already flowed
    # downstream through the relay. Failed or truncated 2xx streams
    # relay the bounded diagnostic window tapped during the pull;
    # whole-byte mode relays the bounded body for error responses
    # exactly like the buffered path.
    if (response.status < 200 or response.status >= 300
            or terminal_incomplete or error is not None):
        if lazy_pull:
            retained = bytes(retained_window)
        else:
            retained = b"".join(chunks)
    return AttemptResult(
        adapter_name=adapter.name,
        target=target,
        request=provider_request,
        status=response.status,
        headers=dict(response.headers or {}),
        body=retained,
        events=tuple(events),
        terminal_incomplete=terminal_incomplete,
        error=error,
        usage=usage,
        evidence=(OutcomeEvidence.NOT_EXECUTED
        if response.status == 429 else OutcomeEvidence.EXECUTED
        if (explicit_incomplete_terminal
            or (not terminal_incomplete and error is None))
        else OutcomeEvidence.UNKNOWN),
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


def response_is_sse(response: Any) -> bool:
    """Whether an upstream response declares an SSE body.

    Legacy parity: ``_forward`` keyed SSE terminal handling off the
    response content-type, not the request's ``stream`` flag. An
    SSE-speaking upstream on a non-stream request still needs terminal
    detection -- otherwise a truncation (or a clean EOF with no
    terminal marker) presents as a clean completion. Case-insensitive
    on both the header name and value.
    """
    try:
        headers = dict(getattr(response, "headers", None) or {})
    except Exception:
        return False
    for key, value in headers.items():
        if str(key).lower() == "content-type":
            return "text/event-stream" in str(value).lower()
    return False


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
