"""Stream chunk classification and fail-closed precommit relay."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any


@dataclass
class StreamChunkContext:
    handler: Any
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


def relay_stream_chunk(context: StreamChunkContext, chunk: bytes) -> Any:
    H = context.handler
    _arm_precommit_watchdog = context._arm_precommit_watchdog
    _classify_terminal_event = context._classify_terminal_event
    _evidence = context._evidence
    _fail_gate_closed = context._fail_gate_closed
    _gate = context._gate
    _gate_endpoint = context._gate_endpoint
    _gate_input_tokens = context._gate_input_tokens
    _rearm_precommit_watchdog = context._rearm_precommit_watchdog
    _release_precommit_live = context._release_precommit_live
    _send_downstream_headers = context._send_downstream_headers
    redactor = context.redactor
    state = context.state
    PRECOMMIT_HOLD_GRACE_S = context.hold_grace_seconds
    PRECOMMIT_WINDOW_BYTES = context.window_bytes
    state["last_stream_chunk_monotonic"] = time.monotonic()
    state["stream_chunk_count"] = int(
        state.get("stream_chunk_count", 0) or 0) + 1
    if not state.get("first_event_latency_ms"):
        started = float(
            state.get("attempt_started_monotonic", 0.0) or 0.0)
        if started:
            state["first_event_latency_ms"] = max(
                0.0, time.monotonic() - started) * 1000
    state["upstream_bytes"] += len(chunk)
    state["attempt_upstream_bytes"] += len(chunk)
    if not 200 <= state["headers_status"] < 300:
        # Non-2xx stream bytes are classified, never relayed here;
        # the terminal error relays (or synthesizes) post-loop.
        return True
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
        # Append under the gate lock; snapshot outside IO.
        try:
            if gate is not None:
                held_bytes, stalled, stall_reason = gate.append(
                    chunk, grace_s=PRECOMMIT_HOLD_GRACE_S)
                # gate.append already snapshots the window: the
                # immutable bytes need no second copy here.
                state["precommit_held"] = held_bytes
            else:
                held = state["precommit_held"]
                if not isinstance(held, bytearray):
                    held = bytearray(held or b"")
                    state["precommit_held"] = held
                held.extend(chunk)
                held_bytes = bytes(held)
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
            if gate is not None and bool(getattr(
                    gate, "best_effort", False)):
                try:
                    _release_precommit_live()
                except Exception as exc:
                    return _fail_gate_closed(
                        "best_effort_commit: %s: %s"
                        % (type(exc).__name__, exc))
                return True
            return _fail_gate_closed(
                stall_reason or "precommit_stall_timeout")
        # Bounded memory: the byte ceiling never implicitly
        # declares success. Without trustworthy classification it
        # applies the explicit overflow policy (fail-closed unless
        # best-effort opt-in).
        try:
            window = int(state["precommit_window"])
        except Exception:
            window = PRECOMMIT_WINDOW_BYTES
        if len(held_bytes) > window:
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
        # Fold new bytes into the attempt's incremental evidence
        # first (delta-only framing under the hood; the evidence
        # shares the scan's terminal vocabulary, so the two
        # cannot disagree on what a terminal is). The expensive
        # whole-window scan below runs only when new complete
        # frame(s) arrived since the last scan: the window only
        # grows by appending frames, so a cached (terminal,
        # progress) pair stays valid while the evidence frame
        # count is unchanged. A scan failure is
        # CLASSIFICATION_ERROR: fail closed, never release, never
        # treat as progress. Scans run OUTSIDE the gate lock
        # (bounded CPU over bounded bytes; never a network read).
        ev = _evidence()
        if ev is not None:
            try:
                ev.feed_held(bytes(held_bytes),
                             endpoint=gate_endpoint)
            except Exception:
                pass
        try:
            frames_now = int(
                getattr(ev, "complete_frame_count", 0) or 0) \
                if ev is not None else -1
        except Exception:
            frames_now = -1
        scanned_at = state.get("precommit_scanned_frames")
        if ev is None or scanned_at is None or (
                frames_now >= 0 and frames_now > scanned_at):
            try:
                from gateway.streaming import (
                    scan_precommit_window,
                )
                terminal_event, progress, frame_count = (
                    scan_precommit_window(
                        bytes(held_bytes), endpoint=gate_endpoint))
            except Exception as exc:
                try:
                    from gateway.streaming import TerminalGuardVerdict
                    verdict = TerminalGuardVerdict(
                        no_progress=True,
                        classification_error=True,
                        classification_error_reason=(
                            "scan: %s: %s"
                            % (type(exc).__name__, exc)),
                        detector="scan_precommit_window",
                        guard_reason="precommit scan failure")
                except Exception:
                    verdict = None
                return _fail_gate_closed(
                    "precommit_scan_error", verdict)
            state["precommit_scanned_frames"] = (
                frames_now if frames_now >= 0 else frame_count)
            state["precommit_scan_terminal"] = terminal_event
            state["precommit_scan_progress"] = bool(progress)
        else:
            terminal_event = state.get("precommit_scan_terminal")
            progress = bool(
                state.get("precommit_scan_progress", False))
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
        if out:
            H.wfile.write(out)
            state["bytes_relayed"] += len(out)
            state["bytes_committed"] += len(out)
            # Raw incremental relay: no Content-Length or chunk
            # framing goes out, so only connection close can
            # delimit this response (legacy closed streamed
            # responses too). Record that termination needs close.
            state["streamed_raw"] = True
    except (BrokenPipeError, ConnectionResetError,
            ConnectionAbortedError):
        state["write_failed"] = True
        state["downstream_disconnected"] = True
        return False
    if H._client_is_disconnected():
        state["downstream_disconnected"] = True
        return False
    return True
