"""Finalize streamed upstream responses with bounded incremental pumping."""
from __future__ import annotations

from dataclasses import replace
from typing import Any, Iterable, Optional, Tuple

from gateway.providers.attempt_result import AttemptResult
from gateway.providers.base import (
    ProviderError, ProviderErrorKind, ProviderResponse, ProviderTarget,
    ProviderUsage, StreamEvent, StreamEventKind, StreamFrameTooLarge,
    UsageProvenance,
)
from gateway.providers.response_io import MAX_RETAINED_STREAM_BYTES
from gateway.providers.stream_pump import (
    _PumpBox, _pump_chunks, pump_stream,
)
from gateway.transport import OutcomeEvidence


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
            from gateway.streaming_sse import _find_sse_boundary
            self._pending.extend(chunk or b"")
            while True:
                found = _find_sse_boundary(self._pending, 0)
                if found is None:
                    if len(self._pending) > self._max_event_size:
                        raise StreamFrameTooLarge(
                            "upstream SSE event exceeded %d bytes"
                            % (self._max_event_size,))
                    return
                boundary, separator = found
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

    def finalize(self) -> None:
        """End-of-stream flush mirroring the whole-byte oracle's EOF scan.

        Applies the shared boundary rule with ``eof=True`` to the
        bytes already read but never framed (a trailing lone CR can no
        longer be half of a split CRLF): a terminal marker completed
        only by the final boundary counts, exactly like the replay.
        Genuinely unterminated tail data is discarded, never an event.
        Never raises; on any fault the verdict so far stands.
        """
        if self._dead:
            return
        try:
            from gateway.streaming_sse import _find_sse_boundary
            pending = self._pending
            consumed = 0
            scan_from = 0
            while scan_from < len(pending):
                found = _find_sse_boundary(pending, scan_from, eof=True)
                if found is None:
                    break
                boundary, separator = found
                end = boundary + separator
                if end - consumed > self._max_event_size:
                    self._dead = True
                    return
                event = bytes(pending[consumed:end])
                consumed = end
                scan_from = end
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
            del pending[:]
        except Exception:
            self._dead = True


def _merge_stream_usage(previous: Optional[ProviderUsage],
                        current: ProviderUsage) -> ProviderUsage:
    """Accumulate partial usage events without losing reported evidence.

    Some protocols publish input counts early and output/billing at the
    terminal usage event. Later reported values win; an estimated or absent
    field cannot erase an earlier reported value.
    """
    if previous is None:
        return current

    def token(name: str):
        latest = getattr(current, name, None)
        earlier = getattr(previous, name, None)
        if (latest is not None
                and latest.provenance is UsageProvenance.REPORTED):
            return latest
        if (earlier is not None
                and earlier.provenance is UsageProvenance.REPORTED):
            return earlier
        return latest if latest is not None else earlier

    latest_cache = current.cache_telemetry
    earlier_cache = previous.cache_telemetry
    cache = (latest_cache if latest_cache.observation_state != "UNKNOWN"
             or earlier_cache.observation_state == "UNKNOWN"
             else earlier_cache)
    return replace(
        current,
        input_tokens=token("input_tokens"),
        output_tokens=token("output_tokens"),
        cached_input_tokens=token("cached_input_tokens"),
        cache_read_tokens=token("cache_read_tokens"),
        cache_write_tokens=token("cache_write_tokens"),
        cache_telemetry=cache,
        model=current.model or previous.model,
        opencode_cost_usd=(current.opencode_cost_usd
                           if current.opencode_cost_usd is not None
                           else previous.opencode_cost_usd),
        opencode_list_cost_usd=(
            current.opencode_list_cost_usd
            if current.opencode_list_cost_usd is not None
            else previous.opencode_list_cost_usd),
        opencode_billing_source=(current.opencode_billing_source
                                 or previous.opencode_billing_source),
        opencode_cost_estimated=(
            current.opencode_cost_estimated
            if current.opencode_cost_estimated is not None
            else previous.opencode_cost_estimated),
        opencode_allowance_usd=(
            current.opencode_allowance_usd
            if current.opencode_allowance_usd is not None
            else previous.opencode_allowance_usd),
    )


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


def _last_event_label(events: Any) -> str:
    """A content-free label of the LAST interpreted event.

    The classification above runs only when no terminal marker was seen,
    so the last event's KIND, its incomplete flag and its terminal kind
    say whether the interpreter stopped on its own end-of-stream verdict
    or was stopped some other way. Identifiers only, never content.
    """
    if not events:
        return "none"
    last = events[-1]
    detail = str(getattr(last, "detail", "") or "")[:60]
    return "%s/incomplete=%s/kind=%s%s" % (
        getattr(last.kind, "name", "?"),
        bool(getattr(last, "incomplete", False)),
        str(getattr(last, "terminal_kind", "") or "") or "-",
        ("/" + detail) if detail else "",
    )


def _finish_stream(adapter: Any, target: ProviderTarget,
                   provider_request: ProviderRequest,
                   response: ProviderResponse, execution: Any,
                   max_events: int, max_bytes: int,
                   on_stream_chunk: Any = None,
                   on_first_byte: Any = None,
                   adapter_terminal_detection: bool = False,
                   legacy_endpoint: str = "",
                   expect_terminal: bool = True,
                   on_wait_tick: Any = None,
                   on_wait_capability: Any = None,
                   first_byte_timeout: Optional[float] = None,
                   read_idle_timeout: Optional[float] = None,
                   stream_read_size: Optional[int] = None) -> AttemptResult:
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
    # WHICH reader instance answers the pump's reads: the raw handle's
    # own type, and the type actually installed as its file object. When
    # a live stream ends as a clean end, this says whether the falsy
    # read came from the accounted reader (whose would-block handling is
    # fixed) or from the stdlib reader underneath it.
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
            _transport_socket as _transport_socket,
        )
        _install_reader(raw)
        transport_socket = _transport_socket(raw)
    except Exception:
        transport_socket = None
    # WHICH reader instance answers the pump's reads: the raw handle's
    # own type, and the type actually installed as its file object. This
    # is read AFTER the install, so it names the reader that will really
    # serve the pump -- the accounted reader (whose would-block handling
    # is fixed) or the stdlib reader underneath it.
    read_label = "%s/fp=%s" % (
        type(raw).__name__, type(getattr(raw, "fp", None)).__name__)
    previous_socket_timeout = None
    first_byte_deadline_armed = False
    first_byte_notified = False
    if transport_socket is not None:
        try:
            previous_socket_timeout = transport_socket.gettimeout()
            if first_byte_timeout is not None:
                transport_socket.settimeout(max(
                    0.001, float(first_byte_timeout)))
                first_byte_deadline_armed = True
        except Exception:
            # Keep the adapter's existing transport timeout when the
            # response object does not expose a mutable socket deadline.
            transport_socket = None

    def _mark_first_byte_received() -> None:
        nonlocal first_byte_deadline_armed, first_byte_notified
        if not first_byte_notified:
            first_byte_notified = True
            if on_first_byte is not None:
                try:
                    on_first_byte()
                except Exception:
                    # Telemetry must not alter stream delivery.
                    pass
        if first_byte_deadline_armed and transport_socket is not None:
            try:
                timeout = (read_idle_timeout if read_idle_timeout is not None
                           else previous_socket_timeout)
                transport_socket.settimeout(
                    None if timeout is None else max(0.001, float(timeout)))
            except Exception:
                pass
            first_byte_deadline_armed = False

    def _restore_socket_timeout() -> None:
        if transport_socket is None:
            return
        try:
            transport_socket.settimeout(previous_socket_timeout)
        except Exception:
            pass
    stream_2xx = 200 <= response.status < 300
    lazy_pull = stream_2xx
    try:
        chunk_size = max(1, min(int(stream_read_size), 16 * 1024))
    except (TypeError, ValueError):
        chunk_size = 16 * 1024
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
            # The pump invokes this immediately after a successful read.
            # Timestamp/reset the first-byte deadline before parsing or
            # downstream precommit work can add latency to the metric.
            _mark_first_byte_received()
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
            chunk_size=chunk_size,
            # Legacy allowed max_events * 4 + 1 chunks before
            # breaking; keep the bound exact.
            max_chunks=max_events * 4 + 1,
            # Prompt-delivery prefix, same as the buffered path.
            initial_quantum=1, initial_quantum_bytes=1024,
            on_wait_tick=on_wait_tick,
            on_wait_capability=on_wait_capability)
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
            else:
                # The pull ran to upstream EOF without a terminal break
                # or a cap stop: flush the incremental legacy verdict
                # through the same end-of-stream scan the whole-byte
                # oracle applies, so a terminal marker completed only by
                # the final boundary (e.g. a trailing lone CR) agrees
                # with a replay. Skipped on any early stop or read
                # fault: the verdict so far stands there, as before.
                if (box.outcome == "completed"
                        and legacy_verdict is not None):
                    legacy_verdict.finalize()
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
            _restore_socket_timeout()
        pump_outcome = box.outcome
        if box.outcome != "completed":
            read_error = box.error or "stream %s" % (box.outcome,)
    else:
        chunks: list[bytes] = []

        def _collect_and_relay(chunk: bytes) -> Any:
            _mark_first_byte_received()
            chunks.append(chunk)
            if on_stream_chunk is not None:
                return on_stream_chunk(chunk)
            return None

        pumped = pump_stream(
            raw, on_chunk=_collect_and_relay, max_bytes=max_bytes,
            chunk_size=chunk_size,
            # Legacy allowed max_events * 4 + 1 chunks before breaking;
            # keep the bound exact.
            max_chunks=max_events * 4 + 1,
            # Prompt-delivery prefix: the first kilobyte relays
            # first-available-data so early upstream bytes -- and
            # early downstream disconnects -- are observed without
            # waiting for full buffers. Bounded (1024 bytes max) and
            # byte-bound as usual.
            initial_quantum=1, initial_quantum_bytes=1024,
            on_wait_tick=on_wait_tick,
            on_wait_capability=on_wait_capability)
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
            _restore_socket_timeout()
    terminal_incomplete = True
    usage: Optional[ProviderUsage] = None
    error: Optional[ProviderError] = None
    for event in events:
        if event.usage is not None:
            usage = _merge_stream_usage(usage, event.usage)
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
        if getattr(response, "deadline_aborted", False):
            # The GATEWAY ended this stream: the end-to-end request
            # deadline expired mid-relay and the deadline timer shut the
            # upstream socket down. A shutdown(SHUT_RD) makes THIS
            # process's own reads return a clean end of stream, so
            # without this mark the attempt would classify the gateway's
            # own abort as a provider truncation -- and a slow (not
            # broken) provider would be reported as one that ended its
            # stream without a terminal marker. The attempt still
            # settles UNCERTAIN: the provider may have executed.
            error = ProviderError(
                kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                message=("the gateway aborted the stream at its "
                         "end-to-end request deadline (pump=%s, read=%s)"
                         % (pump_outcome, read_label)),
                status=response.status,
            )
        elif not expect_terminal:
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
                    message=("stream ended without the provider terminal "
                             "marker (pump=%s, read=%s, last_event=%s)"
                             % (pump_outcome, read_label,
                                _last_event_label(events))),
                    status=response.status,
                )
        else:
            error = ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message=("stream ended without the provider terminal "
                         "marker (pump=%s, read=%s, last_event=%s)"
                         % (pump_outcome, read_label,
                            _last_event_label(events))),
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
        # HTTP 429 alone is not execution evidence: an intermediary can
        # return or relay it after the inference request has crossed the
        # provider boundary. Do not authorize replay without an
        # adapter-specific guarantee.
        evidence=(OutcomeEvidence.UNKNOWN
        if response.status == 429 else OutcomeEvidence.EXECUTED
        if (explicit_incomplete_terminal
            or (not terminal_incomplete and error is None))
        else OutcomeEvidence.UNKNOWN),
    )
