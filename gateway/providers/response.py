"""Normalize buffered and streamed provider responses into attempt results."""
from __future__ import annotations

from typing import Any, Iterable, Optional, Tuple

from gateway.providers.attempt_result import AttemptResult
from gateway.providers.base import (
    CanonicalRequest, ProviderCredential, ProviderError, ProviderErrorKind,
    ProviderRequest, ProviderResponse, ProviderTarget, StreamEvent,
    StreamEventKind, StreamFrameTooLarge,
)
from gateway.providers.stream_pump import (
    PumpWaitAborted, StreamPumpResult, _PumpBox, _pump_chunks, pump_stream,
)
from gateway.transport import (
    DownstreamClientDisconnected, OutcomeEvidence, _iter_bytes,
    transport_diagnostic_suffix,
)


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
MAX_RETAINED_STREAM_BYTES = 64 * 1024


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


