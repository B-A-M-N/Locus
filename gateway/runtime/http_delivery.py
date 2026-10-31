"""Downstream response delivery and terminal outcome handling."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any


@dataclass
class DeliveryContext:
    handler: Any
    apply_usage_to_log_entry: Any
    classify_terminal_event: Any
    controller_reports: Any
    disarm_precommit_watchdog: Any
    gate_input_tokens: Any
    observe_delivery_completion: Any
    observe_upstream_completion: Any
    propagate_upstream_identity: Any
    relay_buffered: Any
    release_precommit_live: Any
    usage_provenance_fields: Any
    intent: Any
    log_entry: Any
    redactor: Any
    state: Any
    views: Any
    wants_stream: bool
    observe: Any
    terminal_event_present: Any
    upstream_body_finished: Any


def deliver_attempt_response(context: DeliveryContext, *, attempt_id: str,
                             attempt_number: int, result: Any) -> Any:
    H = context.handler
    _apply_usage_to_log_entry = context.apply_usage_to_log_entry
    _classify_terminal_event = context.classify_terminal_event
    _controller_reports = context.controller_reports
    _disarm_precommit_watchdog = context.disarm_precommit_watchdog
    _gate_input_tokens = context.gate_input_tokens
    _observe_delivery_completion = context.observe_delivery_completion
    _observe_upstream_completion = context.observe_upstream_completion
    _propagate_upstream_identity = context.propagate_upstream_identity
    _relay_buffered = context.relay_buffered
    _release_precommit_live = context.release_precommit_live
    _usage_provenance_fields = context.usage_provenance_fields
    intent = context.intent
    log_entry = context.log_entry
    redactor = context.redactor
    state = context.state
    views = context.views
    wants_stream = context.wants_stream
    _observe = context.observe
    _terminal_event_present = context.terminal_event_present
    _upstream_body_finished = context.upstream_body_finished
    state["attempt_no"] = attempt_number
    # The pump is done: pin the gate before settling. A racing
    # watchdog fire either fully precedes (settle sees the stall
    # event) or fully follows (disarmed: the fire is a no-op).
    _disarm_precommit_watchdog()
    attempt_started = float(
        state.get("attempt_started_monotonic", 0.0) or 0.0)
    service_seconds = (
        max(0.0, time.monotonic() - attempt_started)
        if attempt_started else 0.0
    )
    state["attempt_service_seconds"] = service_seconds
    # Fail-closed stall settle (P0-01): a fired deadline or an
    # overflow/classifier/redactor failure observed pre-commit
    # terminates with a typed upstream-incomplete outcome BEFORE
    # headers commit -- never as success. Execution evidence stays
    # EXECUTED (headers arrived, so the upstream provably ran);
    # spend stays uncertain liability, never proven non-execution.
    # Retry sees an uncommitted, explicitly rejected attempt (never
    # an ambiguous possibly-executed one) via the attached verdict.
    try:
        _gate_obj = state.get("precommit_gate")
        _stalled = bool(
            getattr(_gate_obj, "stalled", None) is not None
            and _gate_obj.is_stalled()) if _gate_obj is not None \
            else False
        _gate_reason = str(getattr(
            _gate_obj, "stall_reason", "") or "") \
            if _gate_obj is not None else ""
        _merr = str(state.get("precommit_error") or "")
        _withheld = state.get("withheld_guard_verdict")
        _uncommitted = not bool(state.get("headers_sent"))
        # Deterministic disconnect-vs-deadline ordering (P0-02.10):
        # a downstream disconnect observed live always wins over a
        # coincident stall signal. The disconnect path owns the
        # outcome (no 504 synthesis, no stub amendment of a gone
        # client); the stall signal stays as gate telemetry only.
        # The live check runs here -- not just the cached flag --
        # so a disconnect racing the deadline is still observed.
        try:
            _gone = bool(state.get("downstream_disconnected"))
            if not _gone:
                _gone = bool(H._client_is_disconnected())
        except Exception:
            _gone = bool(state.get("downstream_disconnected"))
        if _gone:
            state["downstream_disconnected"] = True
        if (not _gone) and (_stalled or _merr or (
                _withheld is not None and bool(getattr(
                    _withheld, "classification_error",
                    False)))) and _uncommitted:
            if _withheld is None:
                try:
                    from gateway.streaming import (
                        TerminalGuardVerdict as _TGV,
                    )
                    _reason = (_merr or _gate_reason
                               or "precommit_stall_timeout")
                    _withheld = _TGV(
                        no_progress=True,
                        classification_error=bool(_merr),
                        classification_error_reason=_reason,
                        detector="precommit_gate",
                        guard_reason=_reason)
                    state["withheld_guard_verdict"] = _withheld
                except Exception:
                    _withheld = None
            try:
                import dataclasses as _dc_stall
                from gateway.providers.base import (
                    ProviderError, ProviderErrorKind,
                )
                from gateway.transport import OutcomeEvidence
                _msg = (_merr or _gate_reason
                        or "precommit stall: upstream incomplete")
                # Sanitized: reason token only -- no prompt text,
                # secrets, or bodies.
                _safe_reason = "".join(
                    ch for ch in str(_msg or "")
                    if ch.isalnum() or ch in " _:.-")[:160]
                result = _dc_stall.replace(
                    result,
                    guard_verdict=(_withheld if _withheld
                                  is not None else getattr(
                                      result, "guard_verdict",
                                      None)),
                    error=ProviderError(
                        kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                        message=(
                            "upstream incomplete before commit "
                            "(%s)" % (_safe_reason or
                                      "precommit_stall")),
                        status=int(
                            getattr(result, "status", 0) or 0),
                    ),
                    evidence=OutcomeEvidence.EXECUTED,
                )
            except Exception:
                pass
    except Exception:
        pass
    try:
        from gateway.routing import retry_after_from_headers
        state["retry_after"] = retry_after_from_headers(
            dict(getattr(result, "headers", None) or {}))
    except Exception:
        state["retry_after"] = None
    # P0-01: the precommit gate withholds stub bodies (nothing
    # committed downstream). Attach the withheld verdict -- and,
    # when the gate's scan missed a terminal the adapter found,
    # classify the complete held body now, still pre-commit --
    # so the coordinator retries instead of delivering a
    # placeholder as success. Evidence is EXECUTED (headers
    # arrived: the upstream provably ran, spend stays uncertain
    # liability, never proven non-execution).
    try:
        verdict = state.get("withheld_guard_verdict")
        held = bytes(state.get("precommit_held") or b"")
        if verdict is None and held and (
                getattr(result, "error", None) is None
                and 200 <= int(result.status or 0) < 300
                and not bool(getattr(
                    result, "terminal_incomplete", False))):
            from gateway.streaming import scan_precommit_window
            try:
                terminal_event, _progress, _frames = (
                    scan_precommit_window(
                        held, endpoint=(intent or "")))
            except Exception as exc:
                # Settle-time scan failure is CLASSIFICATION_ERROR:
                # fail closed (never commit held bytes as success).
                try:
                    from gateway.streaming import (
                        TerminalGuardVerdict as _TGV2,
                    )
                    verdict = _TGV2(
                        no_progress=True,
                        classification_error=True,
                        classification_error_reason=(
                            "scan: %s: %s"
                            % (type(exc).__name__, exc)),
                        detector="scan_precommit_window",
                        guard_reason="precommit scan failure")
                    state["withheld_guard_verdict"] = verdict
                except Exception:
                    pass
                terminal_event = None
            if terminal_event is not None:
                input_tokens = _gate_input_tokens()
                try:
                    usage_now = getattr(result, "usage", None)
                    token = getattr(usage_now, "input_tokens",
                                    None)
                    value = getattr(token, "value", None)
                    if (isinstance(value, int)
                            and not isinstance(value, bool)
                            and value >= 0):
                        input_tokens = value
                except Exception:
                    pass
                verdict = _classify_terminal_event(
                    terminal_event, input_tokens,
                    held=bytes(held))
        try:
            _gone2 = bool(state.get("downstream_disconnected"))
            if not _gone2:
                _gone2 = bool(H._client_is_disconnected())
        except Exception:
            _gone2 = bool(state.get("downstream_disconnected"))
        if _gone2:
            state["downstream_disconnected"] = True
        if (verdict is not None and not _gone2 and bool(
                getattr(verdict, "no_progress", False))):
            # AttemptResult is frozen: amend by copy. The
            # coordinator consumes the returned object.
            try:
                import dataclasses as _dataclasses
                from gateway.providers.base import (
                    ProviderError, ProviderErrorKind,
                )
                from gateway.transport import OutcomeEvidence
                result = _dataclasses.replace(
                    result,
                    guard_verdict=verdict,
                    error=ProviderError(
                        kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                        message=(
                            "upstream returned non-progressing "
                            "completion (%s)" % (
                                getattr(verdict, "stub_reason",
                                        "")
                                or "no_progress")),
                        status=int(result.status or 0),
                    ),
                    evidence=OutcomeEvidence.EXECUTED,
                )
            except Exception:
                pass
    except Exception:
        pass
    # P0-01 EOF-held flush: the gate never released (no terminal,
    # no multi-event progress) and the pump drained cleanly. With
    # nothing committed downstream, the fully withheld bytes are
    # the legacy observable of a complete response -- commit them
    # once here instead of stranding an empty body. A clean
    # marker error (exact literal, read-error free by
    # construction) is amended to success: the bytes are complete
    # and undamaged, only the terminal vocabulary went
    # unrecognized. Anything else (read error, truncation,
    # no-progress verdict, or a gate withhold) keeps its failure
    # and falls through to the terminal error branch.
    try:
        withheld_now = state.get("withheld_guard_verdict")
        held_now = bytes(state.get("precommit_held") or b"")
        err_now = getattr(result, "error", None)
        err_message = getattr(err_now, "message", None)
        if err_message is None:
            err_message = str(err_now or "")
        uncommitted = held_now and not state["headers_sent"]
        two_xx = (result.status is not None
                  and 200 <= int(result.status or 0) < 300)
        clean_marker = (
            uncommitted and two_xx and withheld_now is None
            and bool(getattr(
                result, "terminal_incomplete", False))
            and str(err_message or "") == (
                "stream ended without the provider "
                "terminal marker"))
        terminated_marker = False
        if clean_marker:
            # Terminated-with-marker vs unterminated: the pump
            # cannot tell a complete-but-unrecognized stream
            # (clean server close after a proper terminal frame)
            # from a truncation (connection died mid-stream with
            # no terminal) -- both drain cleanly with no terminal
            # the adapter credits. Scan the withheld bytes under
            # every recognized family: a proper terminal marker
            # means the provider finished the stream even though
            # the serving adapter has no vocabulary for it
            # (cross-family serving), so relaying it as the
            # complete response is faithful. No marker anywhere
            # means genuinely unterminated: still emit the
            # legacy 200-with-prefix wire observable below, but
            # keep the failure so telemetry, accounting, and
            # retry policy see an incomplete stream, never a
            # recorded success.
            try:
                from gateway.streaming import (
                    scan_precommit_window as _scan_held,
                )
                for _ep in ("/v1/messages",
                            "/v1/chat/completions", ""):
                    _term, _, _ = _scan_held(
                        held, endpoint=_ep)
                    if _term is not None:
                        terminated_marker = True
                        break
            except Exception:
                terminated_marker = False
        legitimate = (
            uncommitted and two_xx and withheld_now is None
            and err_now is None
            and not bool(getattr(
                result, "terminal_incomplete", False)))
        # P1/P2: consult the attempt evidence before flushing held
        # bytes at EOF. A CONFIRMED stub that never produced a
        # scan-classified terminal (clean close, adapter/gateway
        # terminal-vocabulary gap) must withhold here, never flush
        # as a verified success; a frame error fails closed the
        # same way. SUSPECTED stays releasable (terminal policy).
        try:
            _ev = state.get("precommit_evidence")
            _ev_level = ""
            _ev_frame_error = False
            if _ev is not None and int(
                    getattr(_ev, "events_seen", 0) or 0) > 0:
                _ev_frame_error = bool(
                    getattr(_ev, "frame_error", False))
                try:
                    _ev_level = str(_ev.stub_evidence() or "")
                except Exception:
                    _ev_level = ""
            if withheld_now is None and (
                    _ev_frame_error or _ev_level == "confirmed"):
                from gateway.streaming import (
                    TerminalGuardVerdict as _TGV3,
                )
                withheld_now = _TGV3(
                    no_progress=True,
                    classification_error=bool(_ev_frame_error),
                    classification_error_reason=(
                        "precommit_evidence_frame_error"
                        if _ev_frame_error else ""),
                    stub_reason=(
                        "" if _ev_frame_error else "model_warming"),
                    detector="stream_evidence",
                    guard_reason=(
                        "precommit evidence frame error"
                        if _ev_frame_error
                        else "held bytes match stub phrase"))
                state["withheld_guard_verdict"] = withheld_now
                # Amend the attempt result like the scan-classify
                # path does: EXECUTED evidence (the upstream
                # provably ran), a typed non-progressing error, and
                # the verdict for the coordinator's stub-budget and
                # fuse logic. Without this the withheld bytes would
                # settle as a verified success.
                try:
                    import dataclasses as _dataclasses_eof
                    from gateway.providers.base import (
                        ProviderError as _PEOF,
                        ProviderErrorKind as _PEKOF,
                    )
                    from gateway.transport import (
                        OutcomeEvidence as _OEOF,
                    )
                    result = _dataclasses_eof.replace(
                        result,
                        guard_verdict=withheld_now,
                        error=_PEOF(
                            kind=_PEKOF.UPSTREAM_OUTAGE,
                            message=(
                                "upstream returned non-progressing "
                                "completion (%s)" % (
                                    getattr(withheld_now,
                                            "stub_reason", "")
                                    or "no_progress")),
                            status=int(result.status or 0),
                        ),
                        evidence=_OEOF.EXECUTED,
                    )
                except Exception:
                    pass
        except Exception:
            pass
        # Interrupted-stream prefix flush (legacy parity): the
        # upstream died (error or truncation) while matcher-clear,
        # non-partial bytes were held. A dead stream cannot
        # complete a stub phrase, and the held bytes contain none,
        # so relaying them is not a stub release -- it preserves
        # the legacy observable (200 + genuine prefix + explicit
        # truncation marker; the outcome stays failed and the
        # marker, appended by the committed-wire paths below,
        # keeps it from presenting as a verified success).
        # Matcher/partial/frame-error holds stay withheld.
        def _flush_precommit_settle() -> bool:
            # Settle-time commit that never lets a redactor/header
            # failure masquerade as success: True only when bytes
            # are committed to the wire. Pre-commit failures record
            # the typed error, amend the attempt result to a typed
            # upstream-incomplete (EXECUTED: the upstream provably
            # ran), publish a fail-closed verdict so no later
            # branch can commit the drained window as success, and
            # return False; when headers already went out, wire
            # truth stands and True is returned.
            nonlocal result
            try:
                return bool(_release_precommit_live())
            except Exception as _flush_exc:
                try:
                    if state.get("headers_sent"):
                        return True
                    _flush_reason = (
                        "settle_commit: %s: %s"
                        % (type(_flush_exc).__name__, _flush_exc))
                    state["precommit_error"] = _flush_reason
                    state["precommit_flush_failed"] = True
                except Exception:
                    pass
                try:
                    from gateway.streaming import (
                        TerminalGuardVerdict as _TGVflush,
                    )
                    from gateway.providers.base import (
                        ProviderError as _PEFlush,
                        ProviderErrorKind as _PEKFlush,
                    )
                    from gateway.transport import (
                        OutcomeEvidence as _OEFlush,
                    )
                    import dataclasses as _dc_flush
                    _flush_verdict = _TGVflush(
                        no_progress=True,
                        classification_error=True,
                        classification_error_reason=_flush_reason,
                        detector="precommit_gate",
                        guard_reason=_flush_reason)
                    state["withheld_guard_verdict"] = _flush_verdict
                    _safe_flush_reason = "".join(
                        ch for ch in str(_flush_reason or "")
                        if ch.isalnum() or ch in " _:.-")[:160]
                    result = _dc_flush.replace(
                        result,
                        guard_verdict=_flush_verdict,
                        error=_PEFlush(
                            kind=_PEKFlush.UPSTREAM_OUTAGE,
                            message=(
                                "upstream incomplete before commit "
                                "(%s)" % (_safe_flush_reason or
                                          "settle_commit")),
                            status=int(
                                getattr(result, "status", 0) or 0),
                        ),
                        evidence=_OEFlush.EXECUTED,
                        terminal_incomplete=True,
                    )
                except Exception:
                    pass
                return False

        try:
            _interrupted = (
                withheld_now is None
                and state.get("withheld_guard_verdict") is None
                and not bool(state.get("precommit_released"))
                and not bool(state.get("headers_sent")))
            _held_now = bytes(state.get("precommit_held") or b"")
            _err_now = getattr(result, "error", None)
            _truncated = bool(getattr(
                result, "terminal_incomplete", False))
            _ev2 = state.get("precommit_evidence")
            _ev_ok = False
            if _ev2 is not None and int(
                    getattr(_ev2, "events_seen", 0) or 0) > 0:
                try:
                    _ev_ok = (
                        not bool(getattr(
                            _ev2, "frame_error", False))
                        and not bool(getattr(
                            _ev2, "error_seen", False))
                        and not bool(_ev2.matched)
                        and not bool(
                            _ev2.partial_phrase_pending()))
                except Exception:
                    _ev_ok = False
            try:
                _down_alive = (
                    not bool(state.get("downstream_disconnected"))
                    and not bool(H._client_is_disconnected()))
            except Exception:
                _down_alive = not bool(
                    state.get("downstream_disconnected"))
            if (_interrupted and _held_now and _ev_ok and _down_alive
                    and (_err_now is not None or _truncated)
                    and 200 <= int(result.status or 0) < 300):
                if _flush_precommit_settle():
                    import dataclasses as _dataclasses_intr
                    result = _dataclasses_intr.replace(
                        result, body=b"")
        except Exception:
            pass
        if ((clean_marker or legitimate)
                and withheld_now is None
                and state.get("withheld_guard_verdict") is None
                and not state.get("precommit_flush_failed")):
            import dataclasses as _dataclasses_flush
            if _flush_precommit_settle():
                # result.body already carries these bytes:
                # blank it so the relay branch below cannot
                # send them twice.
                result = _dataclasses_flush.replace(
                    result, body=b"")
                if clean_marker and terminated_marker:
                    result = _dataclasses_flush.replace(
                        result, error=None,
                        terminal_incomplete=False)
    except Exception:
        pass
    # Upstream completion is observed first: a failed attempt
    # delivers nothing, so its terminal telemetry is final now. A
    # successful attempt claims nothing yet -- the delivery
    # observation below runs only after the bytes actually land.
    upstream_ok = _observe_upstream_completion(attempt_id, result)
    _controller_reports(result)
    identity_metadata = _propagate_upstream_identity(result)
    status = int(result.status or 0)
    # One record per physical attempt under the stable physical
    # attempt ID shared by headers-phase and terminal telemetry
    # (no secrets, no headers, no bodies -- only statuses, the
    # error summary, and usage numbers with provenance). The final
    # downstream outcome is filled in at settle, when the terminal
    # branch reports its views.
    try:
        # Buffered responses never fire the chunk hook, so their
        # body would otherwise count zero upstream bytes. A stream
        # already accumulated its chunks above; only fill the gap
        # when the hooks saw nothing, never double-counting.
        attempt_bytes = state["attempt_upstream_bytes"]
        if attempt_bytes == 0:
            attempt_bytes = len(bytes(result.body or b""))
            state["upstream_bytes"] += attempt_bytes
        record: Dict[str, Any] = {
            "attempt": attempt_number,
            "request_id": attempt_id,
            "upstream_status": status,
            "upstream_bytes": attempt_bytes,
            "upstream_service_ms": service_seconds * 1000,
            "header_latency_ms": float(
                state.get("header_latency_ms", 0.0) or 0.0),
            "first_event_latency_ms": float(
                state.get("first_event_latency_ms", 0.0) or 0.0),
            "stream_chunk_count": int(
                state.get("stream_chunk_count", 0) or 0),
            "terminal_event_present": (
                _terminal_event_present(result)
                if state.get("upstream_is_sse") else None
            ),
            "body_finished": _upstream_body_finished(result),
            "downstream_status": None,
            "downstream_bytes": None,
            "error": (result.error.message
                      if result is not None
                      and result.error is not None else ""),
            "gateway_error_code": "",
            "retry_decision": "",
            "upstream_request_id": str(
                identity_metadata.get(
                    "upstream_request_id", "")),
            "route_disable_generation": int(
                getattr(result, "route_disable_generation", 0)
                or 0),
        }
        transport_diagnostic = getattr(
            result, "transport_diagnostic", None)
        if isinstance(transport_diagnostic, dict):
            # The execution boundary already allowlists these values;
            # validate again before persistence so no exception detail
            # can enter request logs through a custom adapter.
            phase = str(transport_diagnostic.get("phase", "unknown"))
            if phase not in {
                    "connect_tls", "response_headers", "mid_body",
                    "unknown"}:
                phase = "unknown"
            category = str(
                transport_diagnostic.get("category", "unknown"))
            if category not in {
                    "dns", "refused", "timeout", "tls",
                    "transport_reset", "http_protocol", "unknown"}:
                category = "unknown"
            record["transport_diagnostic"] = {
                "phase": phase,
                "category": category,
                "reused": bool(
                    transport_diagnostic.get("reused", False)),
            }
            if category == "timeout":
                log_entry.timeout_phase = phase
        record.update(_usage_provenance_fields(result))
        try:
            guard_verdict = getattr(result, "guard_verdict", None)
            if guard_verdict is not None:
                record["stub_reason"] = str(
                    getattr(guard_verdict, "stub_reason", "")
                    or "")
                record["guard_disposition"] = str(
                    getattr(guard_verdict, "disposition", "")
                    or "")
                record["guard_detector"] = str(
                    getattr(guard_verdict, "detector", "") or "")
                record["guard_fingerprint"] = str(
                    getattr(guard_verdict, "fingerprint", "")
                    or "")
        except Exception:
            pass
        _apply_usage_to_log_entry(result)
        log_entry.physical_attempts.append(record)
        log_entry.physical_attempt_count = len(
            log_entry.physical_attempts)
    except Exception:
        pass
    # Relay only terminal-certain 2xx bodies here: the coordinator
    # always completes on success, so no second status can follow.
    # (Streams already relayed incrementally via _on_chunk.) A 2xx
    # carrying an error or a terminal-incomplete flag (truncated
    # body) must never commit downstream as success -- it falls
    # through to the terminal error branch below.
    if (200 <= status < 300 and not state["headers_sent"]
            and not wants_stream
            and getattr(result, "error", None) is None
            and not getattr(result, "terminal_incomplete", False)):
        _relay_buffered(status, bytes(result.body or b""))
    if views is not None and state["stream_view_id"]:
        _observe(
            views.record_stream_closed, state["stream_view_id"])
        state["stream_view_id"] = ""
    tail = redactor.flush()
    if tail and state["headers_sent"]:
        try:
            H.wfile.write(tail)
            state["bytes_relayed"] += len(tail)
            state["bytes_committed"] += len(tail)
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError):
            state["write_failed"] = True
            state["downstream_disconnected"] = True
            pass
    if upstream_ok:
        _observe_delivery_completion(attempt_id, result)
    log_entry.upstream_service_ms = service_seconds * 1000
    log_entry.header_latency_ms = float(
        state.get("header_latency_ms", 0.0) or 0.0)
    log_entry.first_event_latency_ms = float(
        state.get("first_event_latency_ms", 0.0) or 0.0)
    log_entry.terminal_event_present = (
        _terminal_event_present(result)
        if state.get("upstream_is_sse") else None
    )
    log_entry.body_finished = _upstream_body_finished(result)
    log_entry.stream_diagnostics = {
        "chunk_count": int(state.get("stream_chunk_count", 0) or 0),
        "upstream_bytes": int(state.get("attempt_upstream_bytes", 0) or 0),
        "terminal_event_present": log_entry.terminal_event_present,
        "body_finished": log_entry.body_finished,
    }
    evidence = state.get("precommit_evidence")
    log_entry.stream_diagnostics["event_type_counts"] = dict(
        getattr(evidence, "event_type_counts", {}) or {})
    log_entry.stream_diagnostics["semantic_event_count"] = int(
        getattr(evidence, "events_seen", 0) or 0)
    log_entry.stream_diagnostics["tool_event_count"] = int(
        getattr(evidence, "tool_calls", 0) or 0)
    # Record only the validated-start predicate, never the provider's
    # response ID or event payload. This distinguishes a start event
    # that actually released precommit from a similarly named but
    # malformed event when diagnosing upstream-200/precommit failures.
    log_entry.stream_diagnostics["response_start_validated"] = bool(
        getattr(evidence, "responses_started", False))
    last_chunk = float(state.get("last_stream_chunk_monotonic", 0.0) or 0.0)
    log_entry.stream_diagnostics["last_chunk_age_ms"] = (
        max(0.0, time.monotonic() - last_chunk) * 1000 if last_chunk else None)
    gate = state.get("precommit_gate")
    if gate is not None:
        with gate.lock:
            log_entry.stream_diagnostics["gate_transitions"] = list(gate.transitions)
            log_entry.stream_diagnostics["gate_policy"] = gate.policy.value
    return result
