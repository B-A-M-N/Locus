"""Shared provider stream framing and terminal-event rules."""
from __future__ import annotations

import json
from typing import Any, Dict, Generator, Iterable, Iterator

from gateway.streaming import (
    SSEFrameTooLarge as StreamFrameTooLarge, _iter_sse_events as iter_sse_events,
    _parse_sse_event, _sse_data_has_structured_json_error,
)
from gateway.providers.types import (
    ProviderError, ProviderErrorKind, StreamEvent, StreamEventKind,
)
from gateway.providers.transport_policy import TransportPolicy


def iter_ndjson(chunks: Iterable[bytes], max_line_size: int = 1024 * 1024) -> Iterator[Dict[str, Any]]:
    """Yield parsed JSON objects from an NDJSON stream (one object per line)."""
    if max_line_size <= 0:
        raise ValueError("max_line_size must be positive")
    pending = bytearray()
    for chunk in chunks:
        pending.extend(chunk)
        while True:
            newline = pending.find(b"\n")
            if newline < 0:
                if len(pending) > max_line_size:
                    raise StreamFrameTooLarge(
                        f"upstream NDJSON line exceeded {max_line_size} bytes"
                    )
                break
            line = bytes(pending[:newline])
            del pending[: newline + 1]
            stripped = line.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped.decode("utf-8", errors="strict"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise StreamFrameTooLarge(
                    "upstream NDJSON line is not valid JSON"
                ) from exc
            if not isinstance(obj, dict):
                raise StreamFrameTooLarge("upstream NDJSON line is not a JSON object")
            yield obj


class FramedStreamMixin:
    """Shared stream machinery: framing strategy + terminal/incomplete rule.

    Subclasses implement ``_frame_chunks`` / ``_decode_frame`` for their wire
    format (SSE or NDJSON) and ``_interpret_frame`` for their event schema.
    """

    max_frame_bytes: int = 1024 * 1024

    def transport_policy(self) -> TransportPolicy:
        return TransportPolicy()

    def _frame_chunks(self, chunks: Iterable[bytes]) -> Iterator[Any]:
        yield from iter_sse_events(chunks, self.max_frame_bytes)

    def _decode_frame(self, frame: Any) -> Dict[str, Any]:
        return frame if isinstance(frame, dict) else _parse_sse_event(frame)

    def _interpret_frame(
        self, decoded: Dict[str, Any], state: Dict[str, Any]
    ) -> Iterator[StreamEvent]:
        raise NotImplementedError  # pragma: no cover - abstract

    def interpret_stream(self, chunks: Iterable[bytes]) -> Generator[StreamEvent, None, None]:
        state: Dict[str, Any] = {}
        terminal = False
        error_seen = False
        for frame in self._frame_chunks(chunks):
            try:
                decoded = self._decode_frame(frame)
            except StreamFrameTooLarge as exc:
                yield StreamEvent(
                    kind=StreamEventKind.ERROR,
                    error=ProviderError(
                        kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                        message=str(exc),
                    ),
                )
                return
            # All adapters using this framed SSE base consume structured
            # JSON event objects. The shared parser intentionally retains
            # non-JSON `data:` as text for compatibility, but silently
            # ignoring such a frame lets a later [DONE] make malformed
            # provider output look like a clean completion.
            data = decoded.get("data")
            payload = decoded.get("json")
            if _sse_data_has_structured_json_error(data, payload):
                yield StreamEvent(
                    kind=StreamEventKind.ERROR,
                    error=ProviderError(
                        kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                        message="upstream SSE data is not a JSON object",
                    ),
                )
                return
            for event in self._interpret_frame(decoded, state):
                # Both completed and explicitly incomplete terminal events
                # end the provider event stream. Continuing after an
                # incomplete terminal can otherwise let a later generic
                # marker (for example [DONE]) overwrite provider truth.
                if event.kind is StreamEventKind.TERMINAL:
                    terminal = True
                elif event.kind is StreamEventKind.ERROR:
                    error_seen = True
                yield event
                if terminal:
                    return
        if not terminal and not error_seen:
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                incomplete=True,
                terminal_kind="",
                detail="no_terminal_event",
            )
