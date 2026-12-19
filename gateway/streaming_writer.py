"""Downstream streaming response writer and route terminal dispatch."""
from __future__ import annotations

from typing import Dict

from gateway.transport import DownstreamClientDisconnected
from gateway.streaming_sse import _parse_sse_event
from gateway.streaming_semantics import _extract_output_text, _sse_terminal_result
from gateway.streaming_outcomes import _legacy_non_progressing
from gateway.streaming_write_session import StreamWriteSession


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
                              estimated_input_tokens: int = 0,
                              *, terminal_policy=None):
        if terminal_policy is None:
            classify_terminal = _classify_terminal
        else:
            terminal_detection, route_adapter = terminal_policy

            def classify_terminal(handler, chunk, stream_endpoint):
                return _classify_terminal(
                    handler, chunk, stream_endpoint,
                    adapter_terminal_detection=terminal_detection,
                    route_adapter=route_adapter,
                )

        session = StreamWriteSession(
            self, status=status, endpoint=endpoint,
            expect_sse_terminal=expect_sse_terminal,
            estimated_input_tokens=estimated_input_tokens,
            classify_terminal=classify_terminal,
        )
        metrics = session.metrics
        usage_collector = session.usage_collector
        apply_usage = session.apply_usage
        note_stub = session.note_stub
        classify = session.classify
        write_chunk = session.write_chunk
        write_terminal = session.write_terminal
        stream_error = None
        client_disconnected = False
        terminal_seen = False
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


def _classify_terminal(
    handler, chunk: bytes, endpoint: str, *,
    adapter_terminal_detection=None, route_adapter=None,
):
    """Terminal DECISION for one raw SSE frame (legacy or adapter-owned).

    Module-level with defensive getattr so test doubles (and any legacy
    consumer) that do not carry the GatewayHandler methods still resolve:
    with ``adapter_terminal_detection`` off or no adapter carrying
    ``terminal_result`` this IS the legacy ``_sse_terminal_result`` — the
    same code path, byte-for-byte. When the opt-in is on, the adapter's own
    vocabulary decides; the raw chunk stays with the caller either way, so
    write_terminal's stub-suppression keeps seeing the exact bytes.
    """
    if adapter_terminal_detection is None:
        generation = getattr(handler, "_request_generation", None)
        terminal_detection = (
            getattr(generation, "adapter_terminal_detection", False)
            if generation is not None else
            getattr(handler, "adapter_terminal_detection", False)
        )
    else:
        terminal_detection = bool(adapter_terminal_detection)
    if terminal_detection:
        # The ROUTE's adapter decides, not the process-wide binding: with a
        # per-environment map each environment's stream vocabulary is its own.
        adapter = (route_adapter if adapter_terminal_detection is not None
                   else _resolve_route_adapter(handler))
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
    pinned generation's route-specific adapter, then that generation's
    global adapter; legacy handler fields are used only without a pinned
    generation. Defensive
    getattr throughout (test doubles may carry none of these attributes);
    never raises.
    """
    route = getattr(handler, "route", None)
    environment = getattr(route, "environment", None)
    generation = getattr(handler, "_request_generation", None)
    if generation is not None:
        try:
            return generation.route_adapter(environment or "")
        except Exception:
            return None
    adapters = getattr(handler, "environment_adapters", None) or {}
    if environment:
        try:
            adapter = adapters.get(environment)
        except Exception:
            adapter = None
        if adapter is not None:
            return adapter
    return getattr(handler, "provider_adapter", None)
