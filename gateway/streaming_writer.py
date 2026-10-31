"""Downstream streaming response writer and route terminal dispatch."""
from __future__ import annotations

import time
from typing import Any, Dict, Optional

from gateway.transport import DownstreamClientDisconnected
from gateway.streaming_sse import _parse_sse_event
from gateway.streaming_semantics import (
    _extract_output_text, _sse_has_assistant_output, _sse_terminal_result,
)
from gateway.streaming_usage import JSONUsageCollector, _provider_usage
from gateway.streaming_outcomes import (
    _legacy_classify_terminal, _legacy_non_progressing,
)


class StreamResponseWriter:
    """Writes one upstream response to the downstream client.

    Owner: ``gateway.streaming_writer``. The streaming PRIMITIVES (SSE framing,
    terminal-event detection, usage collection, diagnostics) already lived
    here; this class adds the part that was still in the HTTP layer --
    actually writing the response to the client, committing headers,
    relaying the body incrementally, and reporting what happened.

    It is a MIXIN: the host object supplies the HTTP response surface
    (``send_response``, ``send_header``, ``end_headers``, ``wfile``,
    ``connection``, ``close_connection``), plus ``config`` and the optional
    ``guard_bridge``. Keeping the surface explicit means this module never
    depends on the HTTP handler, and the handler never has to own the
    streaming rules.

    Behaviour is preserved byte-for-byte from the previous in-handler
    implementation; this is a move, not a rewrite.
    """

    def _send_stream_response(self, status: int, headers: Dict[str, str], body_iter,
                              endpoint: str = "", expect_sse_terminal: bool = False,
                              estimated_input_tokens: int = 0):
        stub_input_tokens = max(0, int(estimated_input_tokens or 0))
        metrics = {
            "headers_committed": False, "body_finished": False, "bytes_sent": 0,
            "first_event_latency_ms": 0.0, "last_event_at": 0.0,
            "terminal_event_present": None, "terminal_failure": False,
            "cancellation_cause": "", "stub_reason": "", "stub_text_length": 0,
            "suppressed_terminal": False, "pre_commit_no_progress": False,
            # Shared-guard telemetry (see runaway_guard.compat).
            "guard_disposition": "", "guard_detector": "", "guard_fingerprint": "",
            "guard_tripped": False, "guard_retry": False,
            "guard_wasted_tokens": 0, "guard_reason": "",
            "actual_input_tokens": -1, "actual_output_tokens": -1,
            "cached_input_tokens": -1, "raw_cached_input_tokens": -1,
            "cache_usage_anomaly": "",
            "usage_observation": "pending",
            "stream_has_assistant_output": False,
            "protocol_error_emitted": False,
            "stream_diagnostics": {},
        }
        metrics["usage_observation"] = "sse_events" if expect_sse_terminal else "pending"
        stream_error = None
        client_disconnected = False
        terminal_seen = False
        started = time.monotonic()
        usage_collector = JSONUsageCollector(self.config.max_usage_json_bytes)

        def apply_usage(usage: Dict[str, Any]):
            for name in (
                "actual_input_tokens", "actual_output_tokens", "cached_input_tokens",
                "raw_cached_input_tokens",
            ):
                if name in usage:
                    metrics[name] = usage[name]
            if usage.get("cache_usage_anomaly"):
                metrics["cache_usage_anomaly"] = usage["cache_usage_anomaly"]

        def note_stub(chunk: bytes, reason: str):
            metrics["stub_reason"] = reason
            metrics["stub_text_length"] = len(_extract_output_text(
                _parse_sse_event(chunk)["json"]).strip())

        classification_cache: Dict[bytes, str] = {}

        def classify(chunk: bytes) -> Optional[str]:
            """
            Ask the shared guard whether this terminal event represents real
            work. Returns a no-progress reason, or None to forward it.

            When the reusable package is unavailable this falls back to the
            legacy inline behaviour so the gateway still protects itself.
            """
            if not expect_sse_terminal:
                return None
            cached = classification_cache.get(chunk)
            if cached is not None:
                return None if cached == "__valid__" else cached
            # Preserve output evidence observed in preceding content_block_delta
            # or content_block_start frames before asking the terminal-only guard:
            # a long real response ends in a content-free ``message_stop`` whose
            # terminal frame alone cannot establish emptiness, so once earlier
            # frames already carried assistant output we forward without asking.
            #
            # A terminal event that carries its OWN output is NOT exempt. A
            # provider warmup stub is delivered as a single ``response.completed``
            # that embeds boilerplate ``output_text`` ("the model is starting up");
            # forwarding it on output-presence alone leaked the stub to the client
            # as a success, so such a terminal must still be classified.
            if metrics["stream_has_assistant_output"]:
                classification_cache[chunk] = "__valid__"
                return None
            bridge = getattr(self, "guard_bridge", None)
            if bridge is not None:
                verdict = bridge.classify(
                    chunk, input_tokens=stub_input_tokens,
                    http_status=status or None, endpoint=endpoint)
                metrics["guard_disposition"] = verdict.disposition
                metrics["guard_detector"] = verdict.detector
                metrics["guard_fingerprint"] = verdict.fingerprint
                metrics["guard_tripped"] = verdict.tripped
                metrics["guard_retry"] = verdict.retry
                metrics["guard_wasted_tokens"] = verdict.wasted_tokens
                if verdict.tripped:
                    metrics["guard_reason"] = verdict.reason
                result = verdict.reason if verdict.is_no_progress else None
            else:
                result = _legacy_classify_terminal(
                    chunk, endpoint, self.config, stub_input_tokens
                )
            classification_cache[chunk] = result or "__valid__"
            return result

        def write_chunk(chunk: bytes):
            if expect_sse_terminal and _sse_has_assistant_output(chunk):
                metrics["stream_has_assistant_output"] = True
            if expect_sse_terminal:
                apply_usage(_provider_usage(chunk, True))
            else:
                usage_collector.observe(chunk)
            self.wfile.write(("%X\r\n" % len(chunk)).encode("ascii"))
            self.wfile.write(chunk)
            # Count the payload the moment its write SUCCEEDS, before the
            # trailing CRLF / flush: with an unbuffered wfile each write is a
            # separate sendall, and a client that already sent a TCP RST
            # (mid-stream disconnect) makes the trailing-CRLF write raise.
            # The payload bytes were actually committed downstream by then,
            # so the counter must already include them — counting only after
            # the CRLF lost those bytes (downstream_bytes == 0 about half the
            # time in the check_upstream_bytes disconnect scenario).
            metrics["bytes_sent"] += len(chunk)
            self.wfile.write(b"\r\n")
            self.wfile.flush()
            if metrics["first_event_latency_ms"] == 0:
                metrics["first_event_latency_ms"] = (time.monotonic() - started) * 1000
            metrics["last_event_at"] = time.time()
            if expect_sse_terminal:
                completed, failed = _classify_terminal(self, chunk, endpoint)
                if completed:
                    metrics["terminal_event_present"] = True
                if failed:
                    metrics["terminal_failure"] = True

        def write_terminal(chunk: bytes):
            """Classify a terminal event *before* forwarding it.

            A stub must never reach the client: a forwarded
            ``response.completed`` is indistinguishable from real work, and the
            Codex goal loop treats it as a successful turn and continues. When
            headers are already committed the terminal event is suppressed so
            the client observes a truncated stream (a failure) rather than a
            success it would act on.
            """
            reason = classify(chunk)
            if not reason:
                write_chunk(chunk)
                return
            note_stub(chunk, reason)
            metrics["suppressed_terminal"] = True
            metrics["pre_commit_no_progress"] = True
            raise RuntimeError(
                f"upstream returned non-progressing completion ({reason})")

        try:
            first_chunk = None
            if not expect_sse_terminal:
                try:
                    first_chunk = next(body_iter, None)
                except Exception as exc:
                    stream_error = exc
            else:
                # Pre-commit gate. Providers commonly answer a warmup stub as a
                # single terminal event, so classify the first chunk BEFORE any
                # header is sent. This keeps headers_committed False, which is
                # what makes a same-logical-turn retry possible.
                try:
                    first_chunk = next(body_iter, None)
                except Exception as exc:
                    stream_error = exc
                if stream_error is None and first_chunk is not None:
                    pre_reason = classify(first_chunk)
                    legacy_may_speak = (
                        getattr(self, "guard_bridge", None) is None
                        and _classify_terminal(self, first_chunk, endpoint)[0] is not None
                    )
                    if (not pre_reason and legacy_may_speak
                            and _legacy_non_progressing(first_chunk, self.config)):
                        # Unrecognised no-progress shape: withhold the
                        # completion (the client must not act on it) but leave
                        # stub_reason empty so the fuse tier, not the stub tier,
                        # is what bounds it.
                        metrics["pre_commit_no_progress"] = True
                        metrics["stub_text_length"] = len(_extract_output_text(
                            _parse_sse_event(first_chunk)["json"]).strip())
                        stream_error = RuntimeError(
                            "upstream returned a non-progressing completion")
                        first_chunk = None
                    elif pre_reason:
                        note_stub(first_chunk, pre_reason)
                        metrics["pre_commit_no_progress"] = True
                        stream_error = RuntimeError(
                            "upstream returned non-progressing completion "
                            f"({pre_reason})")
                        first_chunk = None
            if stream_error is None:
                try:
                    # Request parsing uses a bounded socket timeout. Restore the
                    # normal blocking mode before a potentially long response.
                    self.connection.settimeout(None)
                    self.send_response(status if status > 0 else 502)
                    for key, value in headers.items():
                        if key.lower() in (
                            "connection", "transfer-encoding", "content-length", "content-encoding"
                        ):
                            continue
                        self.send_header(key, value)
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    metrics["headers_committed"] = True
                    if first_chunk:
                        try:
                            if expect_sse_terminal and _classify_terminal(
                                    self, first_chunk, endpoint)[0]:
                                write_terminal(first_chunk)
                                terminal_seen = True
                            else:
                                write_chunk(first_chunk)
                        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                            client_disconnected = True
                            metrics["cancellation_cause"] = "client_disconnected"
                    if not client_disconnected:
                        try:
                            if not terminal_seen:
                                for chunk in body_iter:
                                    if not chunk:
                                        continue
                                    terminal = (
                                        _classify_terminal(self, chunk, endpoint)[0]
                                        if expect_sse_terminal else None
                                    )
                                    if terminal:
                                        write_terminal(chunk)
                                        terminal_seen = True
                                        break
                                    write_chunk(chunk)
                            if not expect_sse_terminal:
                                usage, observation = usage_collector.finish()
                                apply_usage(usage)
                                metrics["usage_observation"] = observation
                            # A stub detected mid-stream already raised in
                            # write_terminal; reaching here means the stream
                            # was clean.
                            if expect_sse_terminal:
                                if metrics["terminal_failure"]:
                                    raise RuntimeError("upstream SSE terminal failure event received")
                                if not metrics["terminal_event_present"]:
                                    raise RuntimeError("HTTP body ended without required SSE terminal event")
                            self.wfile.write(b"0\r\n\r\n")
                            self.wfile.flush()
                            metrics["body_finished"] = True
                        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                            client_disconnected = True
                            metrics["cancellation_cause"] = "client_disconnected"
                        except Exception as exc:
                            stream_error = exc
                            metrics["cancellation_cause"] = type(exc).__name__
                            if not expect_sse_terminal:
                                metrics["usage_observation"] = (
                                    "unobservable_size_limit" if usage_collector.overflowed
                                    else "incomplete"
                                )
                            content_type = next(
                                (value for key, value in headers.items()
                                 if key.lower() == "content-type"),
                                "",
                            )
                            if ("text/event-stream" in str(content_type).lower()
                                    and not metrics["terminal_event_present"]
                                    and not metrics["terminal_failure"]):
                                error_event = (
                                    b'event: error\ndata: '
                                    b'{"error":{"message":"upstream_stream_interrupted","type":"server_error","code":"upstream_stream_interrupted"}}\n\n'
                                )
                                try:
                                    self.wfile.write(("%X\r\n" % len(error_event)).encode("ascii"))
                                    self.wfile.write(error_event + b"\r\n0\r\n\r\n")
                                    self.wfile.flush()
                                    metrics["protocol_error_emitted"] = True
                                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                                    client_disconnected = True
                                    metrics["cancellation_cause"] = "client_disconnected"
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    client_disconnected = True
                    metrics["cancellation_cause"] = "client_disconnected"
                except Exception as exc:
                    stream_error = exc
                    metrics["cancellation_cause"] = type(exc).__name__
        finally:
            try:
                close = getattr(body_iter, "close", None)
                if close:
                    close()
            except Exception:
                pass
            self.close_connection = True
        if isinstance(stream_error, DownstreamClientDisconnected):
            client_disconnected = True
            metrics["cancellation_cause"] = "client_disconnected"
        diagnostics = getattr(self, "_current_stream_diagnostics", None)
        if diagnostics is not None:
            diagnostics.record_termination(
                terminal_event_present=bool(metrics["terminal_event_present"])
            )
            metrics["stream_diagnostics"] = diagnostics.as_dict()
        return metrics, stream_error, client_disconnected


def _classify_terminal(handler, chunk: bytes, endpoint: str):
    """Terminal DECISION for one raw SSE frame (legacy or adapter-owned).

    Module-level with defensive getattr so test doubles (and any legacy
    consumer) that do not carry the GatewayHandler methods still resolve:
    with ``adapter_terminal_detection`` off or no adapter carrying
    ``terminal_result`` this IS the legacy ``_sse_terminal_result`` — the
    same code path, byte-for-byte. When the opt-in is on, the adapter's own
    vocabulary decides; the raw chunk stays with the caller either way, so
    write_terminal's stub-suppression keeps seeing the exact bytes.
    """
    if getattr(handler, "adapter_terminal_detection", False):
        # The ROUTE's adapter decides, not the process-wide binding: with a
        # per-environment map each environment's stream vocabulary is its own.
        adapter = _resolve_route_adapter(handler)
        method = getattr(adapter, "terminal_result", None) if adapter else None
        if method is not None:
            try:
                return method(chunk, endpoint)
            except Exception:
                pass
    return _sse_terminal_result(chunk, endpoint)


def _resolve_route_adapter(handler):
    """The provider adapter for one handler-like object's route.

    Module-level so ``_classify_terminal`` (which receives the handler as
    an argument) and ``GatewayHandler._route_adapter`` resolve the SAME
    chain: the request route's own adapter from the per-environment map
    (``GatewayHandler.environment_adapters``, built once at startup), then
    the global FI_GW_PROVIDER_ADAPTER binding, then None. Defensive
    getattr throughout (test doubles may carry none of these attributes);
    never raises.
    """
    route = getattr(handler, "route", None)
    environment = getattr(route, "environment", None)
    adapters = getattr(handler, "environment_adapters", None) or {}
    if environment:
        try:
            adapter = adapters.get(environment)
        except Exception:
            adapter = None
        if adapter is not None:
            return adapter
    return getattr(handler, "provider_adapter", None)
