"""Semantic stream inspection, guard classification, and body lifecycle.

SSE framing, provider usage extraction, and content-free diagnostics live in
the ``streaming_sse``, ``streaming_usage``, and ``streaming_diagnostics``
modules. This module owns upstream body lifecycle and response delivery.
"""
from __future__ import annotations

import time
import zlib

from typing import Any, Dict, Optional

from gateway.transport import DownstreamClientDisconnected, _iter_read
from gateway.streaming_diagnostics import StreamDiagnostics
from gateway.streaming_writer import (
    StreamResponseWriter, _classify_terminal, _resolve_route_adapter,
)
from gateway.streaming_usage import JSONUsageCollector, _provider_usage
from gateway.streaming_guard import (
    GuardOutcome, IncrementalPhraseMatcher, IncrementalStreamEvidence,
    StubEvidence, TerminalGuardVerdict, accumulated_output_text,
    accumulated_stub_match, classify_terminal_guard, guard_outcome_of,
    is_local_precommit_failure, scan_precommit_window, stub_evidence_for,
    _legacy_classify_terminal, _legacy_non_progressing,
    _accumulated_stub_reason, _match_is_quoted, _terminal_stub_level,
)
from gateway.streaming_sse import (
    SSEFrameTooLarge, _find_sse_boundary, _iter_sse_events,
    _parse_sse_event,
)
from gateway.streaming_semantics import (
    _extract_output_text, _payload_has_tool, _sse_has_assistant_output,
    _sse_is_responses_start, _sse_terminal_result,
)

# Backward-compatible diagnostic seam used by the bridgeless fallback tests.
from gateway.guard import _RG


def _upstream_body(resp, encoding: str, expected_length: Optional[int] = None,
                   buffer_until_complete: bool = False,
                   stream_deadline: Optional[float] = None,
                   first_byte_timeout: Optional[float] = None,
                   read_idle_timeout: Optional[float] = None,
                   sse_aware: bool = False, disconnect_check=None,
                   sse_read_size: int = 16 * 1024,
                   max_sse_event_size: int = 1024 * 1024,
                   raw_chunk_observer=None, sse_frame_observer=None,
):
    """Yield body chunks, validating completion before buffered responses."""
    bytes_read = 0
    buffered = []

    def read_chunks():
        nonlocal bytes_read
        chunks = _iter_read(
            resp, sse_read_size, stream_deadline,
            first_byte_timeout, read_idle_timeout, disconnect_check,
            raw_chunk_observer=raw_chunk_observer,
        )
        if sse_aware:
            chunks = _iter_sse_events(chunks, max_sse_event_size)
        for chunk in chunks:
            if sse_aware and sse_frame_observer is not None:
                try:
                    sse_frame_observer(chunk)
                except Exception:
                    pass
            bytes_read += len(chunk)
            yield chunk

    def validate_length():
        if expected_length is not None and bytes_read != expected_length:
            raise ValueError(
                f"response body length mismatch: expected {expected_length}, "
                f"received {bytes_read}"
            )

    try:
        if encoding in ("gzip", "x-gzip"):
            d = zlib.decompressobj(16 + zlib.MAX_WBITS)  # gzip wrapper
            for chunk in read_chunks():
                out = d.decompress(chunk)
                if out:
                    if buffer_until_complete:
                        buffered.append(out)
                    else:
                        yield out
            if not d.eof:
                raise ValueError("incomplete gzip response body")
            validate_length()
            tail = d.flush()
            if tail:
                if buffer_until_complete:
                    buffered.append(tail)
                else:
                    yield tail
        elif encoding == "deflate":
            d = zlib.decompressobj()  # zlib wrapper
            for chunk in read_chunks():
                out = d.decompress(chunk)
                if out:
                    if buffer_until_complete:
                        buffered.append(out)
                    else:
                        yield out
            if not d.eof:
                raise ValueError("incomplete deflate response body")
            validate_length()
            tail = d.flush()
            if tail:
                if buffer_until_complete:
                    buffered.append(tail)
                else:
                    yield tail
        else:
            for chunk in read_chunks():
                if buffer_until_complete:
                    buffered.append(chunk)
                else:
                    yield chunk
            validate_length()
        if buffer_until_complete:
            payload = b"".join(buffered)
            if payload:
                yield payload
    finally:
        try:
            resp.close()
        except Exception:
            pass


def normalize_upstream_open(status: int, headers: Any, raw_stream: Any = None,
                            prebuffered_body: Any = None, *,
                            max_body_size: int,
                            stream_overall_timeout: float,
                            upstream_timeout: float,
                            first_byte_timeout: Any = None,
                            read_idle_timeout: Any = None,
                            client_timeout: Any = None,
                            sse_read_size: int = 16 * 1024,
                            max_sse_event_size: int = 1024 * 1024,
                            disconnect_check: Any = None) -> Any:
    """Normalize one opened upstream exchange to the handler 4-tuple shape.

    Shared by the legacy ``_forward`` and the adapter-executed bridge so
    both paths classify, bound, and wrap the upstream response identically:
    returns ``(status, headers, body_iter, error, diagnostics)`` where
    ``error`` is ``""`` on a success-shaped exchange, the legacy
    ``upstream_redirect_rejected`` / ``unsupported_content_encoding``
    tokens, or ``classify_failure(...)`` for an error-status body.
    A redirect closes the handle and yields no body; an error status with
    a prebuffered body is returned bounded (never re-read); anything else
    is wrapped in the accounted reader + ``_upstream_body`` with the same
    buffer/timeout/SSE policy the live path has always used.
    """
    from gateway.routing import classify_failure
    from gateway.transport import (
        _install_accounted_upstream_reader,
        _iter_bytes,
    )

    if 300 <= status < 400:
        # Do not read an upstream redirect body or retain its Location.
        # Its only effect is the bounded diagnostic status; no second
        # request is made.
        if raw_stream is not None:
            try:
                raw_stream.close()
            except Exception:
                pass
        return status, {}, _iter_bytes(b""), \
            "upstream_redirect_rejected", None
    normalized = {str(k).lower(): v for k, v in dict(headers or {}).items()}
    if prebuffered_body is not None:
        # Error-status branch: the legacy path returns these headers
        # untouched (no framing-header surgery, no encoding check) with
        # a bounded body and a classified error. Preserved exactly.
        raw = bytes(prebuffered_body)
        detail = raw[:8192].decode("utf-8", errors="replace")
        return status, normalized, _iter_bytes(raw), \
            classify_failure(status, detail, normalized), None
    encoding = (normalized.get("content-encoding") or "").lower()
    content_type = (normalized.get("content-type") or "").lower()
    try:
        expected_length = int(normalized.get("content-length", ""))
    except (TypeError, ValueError):
        expected_length = None
    for key in ("content-length", "transfer-encoding", "connection"):
        normalized.pop(key, None)
    if encoding not in ("", "identity"):
        # We request identity, but never claim to decode unsupported
        # encodings.
        normalized["content-encoding"] = encoding
        return status, normalized, raw_stream, \
            "unsupported_content_encoding", None
    normalized.pop("content-encoding", None)
    is_sse = "text/event-stream" in content_type
    overall = min(stream_overall_timeout, upstream_timeout)
    diagnostics = StreamDiagnostics(time.monotonic()) if is_sse else None
    # Swap in a reader whose over-read bytes stay visible to the
    # transport readiness poll; without this the select()-gated relay
    # can sit on an empty kernel buffer while decoded body bytes are
    # already buffered, delaying the first downstream write until more
    # upstream bytes arrive (whole-body buffering of the response).
    wrapped = _install_accounted_upstream_reader(raw_stream)
    return status, normalized, _upstream_body(
        wrapped,
        encoding,
        expected_length,
        buffer_until_complete=(
            expected_length is not None
            and expected_length <= max_body_size
            and not is_sse
        ),
        stream_deadline=time.monotonic() + (
            overall if is_sse else upstream_timeout),
        first_byte_timeout=first_byte_timeout if is_sse else None,
        read_idle_timeout=(read_idle_timeout or client_timeout)
        if is_sse else None,
        sse_aware=is_sse,
        disconnect_check=disconnect_check,
        sse_read_size=sse_read_size,
        max_sse_event_size=max_sse_event_size,
        raw_chunk_observer=(
            diagnostics.observe_raw_chunk if diagnostics else None),
        sse_frame_observer=(
            diagnostics.observe_sse_frame if diagnostics else None),
    ), "", diagnostics
