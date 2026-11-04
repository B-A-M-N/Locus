"""Stream chunk classification and fail-closed precommit relay."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any


@dataclass
class StreamChunkContext:
    handler: Any
    wire_writer: Any
    arm_precommit_watchdog: Any
    classify_terminal_event: Any
    evidence: Any
    fail_gate_closed: Any
    gate: Any
    gate_endpoint: Any
    gate_input_tokens: Any
    rearm_precommit_watchdog: Any
    release_precommit_live: Any
    send_downstream_headers: Any
    redactor: Any
    state: Any
    hold_grace_seconds: float
    window_bytes: int


def record_first_upstream_byte(state: Any) -> None:
    """Timestamp the raw first body read before parsing or relay work."""
    if state.get("first_upstream_byte_monotonic") is not None:
        return
    observed = time.monotonic()
    state["first_upstream_byte_monotonic"] = observed
    started = float(state.get("attempt_started_monotonic", 0.0) or 0.0)
    if started:
        latency = max(0.0, observed - started) * 1000
        state["first_upstream_byte_latency_ms"] = latency
        # Compatibility field historically described the first chunk.
        state["first_event_latency_ms"] = latency


def relay_stream_chunk(context: StreamChunkContext, chunk: bytes) -> Any:
    H = context.handler
    _arm_precommit_watchdog = context.arm_precommit_watchdog
    _classify_terminal_event = context.classify_terminal_event
    _evidence = context.evidence
    _fail_gate_closed = context.fail_gate_closed
    _gate = context.gate
    _gate_endpoint = context.gate_endpoint
    _gate_input_tokens = context.gate_input_tokens
    _rearm_precommit_watchdog = context.rearm_precommit_watchdog
    _release_precommit_live = context.release_precommit_live
    _send_downstream_headers = context.send_downstream_headers
    redactor = context.redactor
    state = context.state
    PRECOMMIT_HOLD_GRACE_S = context.hold_grace_seconds
    PRECOMMIT_WINDOW_BYTES = context.window_bytes
    observed = time.monotonic()
    previous_chunk = state.get("last_stream_chunk_monotonic")
    if previous_chunk is None:
        state["first_upstream_chunk_monotonic"] = observed
    else:
        gap_ms = max(0.0, observed - float(previous_chunk)) * 1000
        previous_max = state.get("max_upstream_chunk_gap_ms")
        state["max_upstream_chunk_gap_ms"] = max(
            gap_ms, float(previous_max or 0.0))
    state["last_stream_chunk_monotonic"] = observed
    record_first_upstream_byte(state)
    state["stream_chunk_count"] = int(
        state.get("stream_chunk_count", 0) or 0) + 1
    state["upstream_bytes"] += len(chunk)
    state["attempt_upstream_bytes"] += len(chunk)
    if not 200 <= state["headers_status"] < 300:
        # Non-2xx stream bytes are classified, never relayed here;
        # the terminal error relays (or synthesizes) post-loop.
        return True
    if state["precommit_released"] and state["upstream_is_sse"]:
        # Precommit policy stops controlling the stream after its first
        # commitment, but stream diagnostics still need to observe later
        # semantic and terminal frames. The evidence collector is bounded
        # and this observation does not change the already-made gate verdict.
        ev = _evidence()
        if ev is not None:
            parse_started = time.perf_counter()
            try:
                ev.feed_chunk(
                    chunk, endpoint=_gate_endpoint(),
                    adapter=getattr(H, "_route_adapter", lambda: None)(),
                )
            except Exception:
                pass
            finally:
                state["gateway_parse_cpu_ms"] = float(
                    state.get("gateway_parse_cpu_ms", 0.0) or 0.0) + max(
                        0.0, time.perf_counter() - parse_started) * 1000
            started = float(
                state.get("attempt_started_monotonic", 0.0) or 0.0)
            first_reasoning = getattr(
                ev, "first_reasoning_monotonic", None)
            if started and first_reasoning is not None and state.get(
                    "first_reasoning_latency_ms") is None:
                state["first_reasoning_latency_ms"] = max(
                    0.0, float(first_reasoning) - started) * 1000
            first_output = getattr(
                ev, "first_answer_or_tool_monotonic", None)
            if started and first_output is not None and state.get(
                    "first_answer_or_tool_latency_ms") is None:
                state["first_answer_or_tool_latency_ms"] = max(
                    0.0, float(first_output) - started) * 1000
    if (not state["precommit_released"]
            and state["upstream_is_sse"]):
        # Bounded fail-closed precommit window (P0-01/P0-02/P0-03):
        # hold 2xx SSE bytes until a terminal event is fully
        # buffered (classify before commitment) or genuine
        # progress releases the stream. A stall deadline or the
        # byte ceiling WITHOUT trustworthy classification fails
        # closed (no commit). Best-effort opt-in alone may
        # forward early, and then makes no stub-suppression claim.
        gate = _gate()
        gate_endpoint = _gate_endpoint()
        # Deterministic disconnect-vs-deadline ordering: observe
        # the client first, so a disconnect racing the deadline
        # records downstream (never a provider failure), while a
        # live client with a fired deadline fails closed below.
        try:
            if H._client_is_disconnected():
                state["downstream_disconnected"] = True
                return False
        except Exception as exc:
            return _fail_gate_closed(
                "disconnect_check: %s: %s"
                % (type(exc).__name__, exc))
        # Append under the gate lock without copying the growing window.
        try:
            if gate is not None:
                held_size, stalled, stall_reason = gate.append_chunk(
                    chunk, grace_s=PRECOMMIT_HOLD_GRACE_S)
                held_bytes = state["precommit_held"]
            else:
                held = state["precommit_held"]
                if not isinstance(held, bytearray):
                    held = bytearray(held or b"")
                    state["precommit_held"] = held
                held.extend(chunk)
                held_bytes = held
                held_size = len(held)
                stalled = False
                stall_reason = ""
        except Exception as exc:
            return _fail_gate_closed(
                "precommit_append: %s: %s"
                % (type(exc).__name__, exc))
        # The upstream is provably alive (bytes just arrived):
        # restart the stall clock. Silence still fails closed.
        _rearm_precommit_watchdog()
        # A fired stall deadline observed on this chunk fails
        # closed BEFORE any classification or commit -- a timeout
        # is never evidence of successful generation. Best-effort
        # opt-in alone may still forward (documented, no stub
        # guarantee).
        if stalled:
            reason = (stall_reason or "precommit_stall_timeout")
            if (reason != "interactive_no_answer_deadline"
                    and gate is not None and bool(getattr(
                        gate, "best_effort", False))):
                try:
                    _release_precommit_live()
                except Exception as exc:
                    return _fail_gate_closed(
                        "best_effort_commit: %s: %s"
                        % (type(exc).__name__, exc))
                return True
            return _fail_gate_closed(reason)
        # Bounded memory: the byte ceiling never implicitly
        # declares success. Without trustworthy classification it
        # applies the explicit overflow policy (fail-closed unless
        # best-effort opt-in).
        try:
            window = int(state["precommit_window"])
        except Exception:
            window = PRECOMMIT_WINDOW_BYTES
        if held_size > window:
            if gate is not None and bool(getattr(
                    gate, "best_effort", False)):
                try:
                    _release_precommit_live()
                except Exception as exc:
                    return _fail_gate_closed(
                        "best_effort_overflow_commit: %s: %s"
                        % (type(exc).__name__, exc))
                return True
            if gate is not None:
                try:
                    gate.signal_overflow()
                except Exception:
                    pass
            return _fail_gate_closed("precommit_window_overflow")
        # Consume only newly arrived bytes. The incremental parser owns
        # terminal and progress evidence; commit/classification snapshots
        # the raw held window only when needed.
        ev = _evidence()
        if ev is not None:
            parse_started = time.perf_counter()
            try:
                ev.feed_chunk(chunk, endpoint=gate_endpoint)
            except Exception as exc:
                return _fail_gate_closed(
                    "precommit_evidence_error: %s: %s"
                    % (type(exc).__name__, exc))
            finally:
                state["gateway_parse_cpu_ms"] = float(
                    state.get("gateway_parse_cpu_ms", 0.0) or 0.0) + max(
                        0.0, time.perf_counter() - parse_started) * 1000
        if ev is None:
            return _fail_gate_closed("precommit_evidence_unavailable")
        started = float(state.get("attempt_started_monotonic", 0.0) or 0.0)
        if started:
            first_reasoning = getattr(
                ev, "first_reasoning_monotonic", None)
            if first_reasoning is not None and state.get(
                    "first_reasoning_latency_ms") is None:
                state["first_reasoning_latency_ms"] = max(
                    0.0, float(first_reasoning) - started) * 1000
            first_output = getattr(
                ev, "first_answer_or_tool_monotonic", None)
            if first_output is not None and state.get(
                    "first_answer_or_tool_latency_ms") is None:
                state["first_answer_or_tool_latency_ms"] = max(
                    0.0, float(first_output) - started) * 1000
        state["precommit_scanned_frames"] = int(
            getattr(ev, "complete_frame_count", 0) or 0)
        terminal_event = getattr(ev, "first_terminal_event", None)
        progress = bool(getattr(ev, "progress_seen", False))
        try:
            if ev is not None and bool(
                    getattr(ev, "frame_error", False)):
                return _fail_gate_closed(
                    "precommit_frame_too_large")
        except Exception:
            pass
        try:
            if ev is not None and bool(
                    getattr(ev, "error_seen", False)):
                return _fail_gate_closed(
                    "precommit_upstream_error")
        except Exception:
            pass
        if terminal_event is not None:
            verdict = _classify_terminal_event(
                terminal_event, _gate_input_tokens(),
                held=bytes(held_bytes))
            try:
                from gateway.streaming import guard_outcome_of
                outcome = guard_outcome_of(verdict)
            except Exception:
                outcome = "classification_error"
            if outcome in ("stub", "incomplete",
                           "classification_error"):
                # Withhold: nothing committed, so the coordinator
                # may retry an uncommitted stub, while a
                # classification error is NOT retried as a clean
                # stub -- delivery maps it to a typed
                # upstream-incomplete (EXECUTED evidence: headers
                # arrived, the upstream provably ran; spend stays
                # uncertain liability, never proven non-execution).
                with state["gate_lock"]:
                    state["withheld_guard_verdict"] = verdict
                    gate_open = bool(
                        state["precommit_released"])
                try:
                    if gate is not None:
                        gate.publish_verdict(verdict)
                        gate.mark_stub_rejected()
                except Exception:
                    pass
                if not gate_open:
                    return False
                # Headers already committed (post-commit race):
                # wire truth wins -- relay this chunk, keep the
                # verdict as telemetry, close the connection and
                # report incomplete delivery downstream. A
                # post-commit 503 is impossible.
                try:
                    if gate is not None and bool(getattr(
                            gate, "committed", False)):
                        pass
                except Exception:
                    pass
                return True
            # Legitimate terminal (positively legitimate):
            # commit exactly once.
            try:
                if gate is not None:
                    gate.mark_progress()
                _release_precommit_live()
            except Exception as exc:
                return _fail_gate_closed(
                    "precommit_commit: %s: %s"
                    % (type(exc).__name__, exc))
            return True
        # Release only on positive evidence (P1-C/P2). None of
        # the following ever releases here: two complete frames,
        # heartbeats/metadata, a lone short text delta, an
        # incomplete warmup phrase, or grace expiry. Release needs
        # one of:
        # - tool-call evidence (stubs never carry tool calls);
        # - exonerated text: a quoted/code-fenced match or
        #   substantively diverse prose (strict and best-effort);
        # - best-effort opt-in: matcher-clear progress (documented
        #   as carrying no suppression guarantee).
        # A matched-but-unexonerated stream holds for the terminal
        # verdict instead of committing a placeholder as HTTP 200;
        # short genuine text holds too, and its terminal (or the
        # EOF flush, or the stall/overflow policy) resolves it.
        # The frame count alone never releases: metadata-only
        # prefixes hold until a verdict exists.
        release = False
        try:
            if ev is not None and int(
                    getattr(ev, "tool_calls", 0) or 0) > 0:
                release = True
            elif (ev is not None
                  and bool(getattr(ev, "responses_started", False))
                  and not bool(getattr(ev, "matched", False))):
                # A fully validated response.created (response id plus
                # in_progress status) means the provider accepted and
                # started this long-running generation. Commit the
                # stream so the local precommit grace cannot turn a
                # healthy silent generation into HTTP 504. This flag
                # never marks completion, and a matched warmup phrase
                # still stays withheld for terminal classification.
                release = True
            elif progress and ev is not None and bool(
                    ev.exonerated()):
                release = True
            elif (progress and gate is not None and bool(
                    getattr(gate, "best_effort", False))):
                try:
                    _matched = bool(ev.matched) if ev is not None \
                        else True
                except Exception:
                    _matched = True
                try:
                    _partial = bool(
                        ev.partial_phrase_pending()
                    ) if ev is not None else True
                except Exception:
                    _partial = True
                if not _matched and not _partial:
                    release = True
        except Exception:
            release = False
        if release:
            try:
                if gate is not None:
                    gate.mark_progress()
                _release_precommit_live()
            except Exception as exc:
                return _fail_gate_closed(
                    "precommit_commit: %s: %s"
                    % (type(exc).__name__, exc))
            return True
        # Hold: headers uncommitted, nothing relayed; the pump
        # still yields this chunk to the interpreter. Arm the
        # stall watchdog so a quiet upstream cannot deadlock the
        # client waiting for these headers.
        _arm_precommit_watchdog()
        return True
    if not state["headers_sent"]:
        _send_downstream_headers(state["headers_status"])
    try:
        out = redactor.feed(chunk)
        # Apply tool-name translation after secret redaction
        if out:
            adapter = getattr(H, "_route_adapter", lambda: None)()
            if adapter is not None:
                get_translator = getattr(
                    adapter, "current_tool_name_translator", None)
                translator = (get_translator()
                              if callable(get_translator) else None)
                if translator is not None:
                    # Lazy-create the streaming tool-name translator
                    stream_translator = state.get("_tool_name_stream_translator")
                    if stream_translator is None:
                        from gateway.providers.tool_name_streaming import StreamingToolNameTranslator
                        stream_translator = StreamingToolNameTranslator(translator)
                        state["_tool_name_stream_translator"] = stream_translator
                    out = stream_translator.feed(out)
        if out and not context.wire_writer.write_stream_bytes(out):
            return False
    except (BrokenPipeError, ConnectionResetError,
            ConnectionAbortedError):
        state["write_failed"] = True
        state["downstream_disconnected"] = True
        return False
    # Raw incremental relay: no Content-Length or chunk framing goes
    # out, so only connection close can delimit this response.
    if out:
        state["streamed_raw"] = True
    try:
        disconnected = H._client_is_disconnected()
    except Exception:
        disconnected = True
    if disconnected:
        state["downstream_disconnected"] = True
        return False
    return True
