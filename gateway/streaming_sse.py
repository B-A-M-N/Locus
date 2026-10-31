"""Bounded Server-Sent Events parsing and frame boundaries."""
from __future__ import annotations

import json
from typing import Any, Dict, List


class SSEFrameTooLarge(ValueError):
    """An upstream SSE event exceeded the configured bounded frame size."""


def _parse_sse_event(event: bytes) -> Dict[str, Any]:
    event_type = ""
    data_lines: List[str] = []
    # Normalize all SSE line endings (CRLF, CR, LF) before splitting:
    # a standalone CR is a line break per spec, not content.
    normalized = event.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    for raw_line in normalized.split(b"\n"):
        line = raw_line.decode("utf-8", errors="replace")
        if not line or line.startswith(":"):
            continue
        field, separator, value = line.partition(":")
        if not separator:
            value = ""
        elif value.startswith(" "):
            value = value[1:]
        if field == "event":
            event_type = value
        elif field == "data":
            data_lines.append(value)
    data = "\n".join(data_lines)
    parsed: Any = data
    if data and data != "[DONE]":
        try:
            parsed = json.loads(data)
        except json.JSONDecodeError:
            pass
    return {"event": event_type, "data": data, "json": parsed}


def _find_sse_boundary(buf: bytes, start: int = 0, eof: bool = False) -> tuple[int, int] | None:
    """Locate the first blank-line SSE event boundary in ``buf``.

    Recognizes CR, LF, and CRLF line endings independently per line
    (SSE allows any of the three, mixed freely), so ``\\r\\r``,
    ``\\n\\r\\n``, and ``\\r\\n\\n`` delimit events exactly like
    ``\\n\\n`` and ``\\r\\n\\r\\n``. Returns ``(event_end, sep_len)``
    where the event is ``buf[:event_end]`` and the separator is
    ``buf[event_end:event_end + sep_len]``. A trailing lone ``\\r``
    at the buffer end is NOT a boundary (it may be half of ``\\r\\n``
    split across chunks): returns None so the caller waits for more
    data. Pass ``eof=True`` when no more data can arrive; the trailing
    ``\\r`` then completes the blank line it terminates instead of
    stranding the event before it. Never raises.
    """
    try:
        length = len(buf)
        pos = max(0, start)
        while pos < length:
            cr = buf.find(b"\r", pos)
            lf = buf.find(b"\n", pos)
            if cr < 0 and lf < 0:
                return None
            if cr >= 0 and (lf < 0 or cr < lf):
                if cr + 1 >= length:
                    if eof and cr == pos:
                        # At EOF nothing more can arrive: this lone CR
                        # completes the blank line it terminates (the
                        # line starting at pos is empty).
                        return (cr, 1)
                    return None
                if buf[cr + 1] == 10:
                    term_len = 2
                else:
                    term_len = 1
                at = cr
            else:
                term_len = 1
                at = lf
            if at == pos:
                return (pos, term_len)
            pos = at + term_len
        return None
    except Exception:
        return None


def _iter_sse_events(chunks, max_event_size: int = 1024 * 1024):
    """Yield complete events immediately; discard incomplete terminal data.

    Boundary rules are CR/LF/CRLF aware (see _find_sse_boundary);
    unterminated trailing data at EOF is incomplete, never an event.
    """
    if max_event_size <= 0:
        raise ValueError("max_event_size must be positive")
    pending = bytearray()
    for chunk in chunks:
        pending.extend(chunk)
        while True:
            found = _find_sse_boundary(bytes(pending))
            if found is None:
                if len(pending) > max_event_size:
                    raise SSEFrameTooLarge(
                        f"upstream SSE event exceeded {max_event_size} bytes"
                    )
                break
            boundary, separator_size = found
            if boundary + separator_size > max_event_size:
                raise SSEFrameTooLarge(
                    f"upstream SSE event exceeded {max_event_size} bytes"
                )
            event = bytes(pending[:boundary + separator_size])
            del pending[:boundary + separator_size]
            if event:
                yield event
    # Stream end: a trailing lone CR can no longer be half of a split
    # CRLF, so resolve it as a terminator instead of stranding the
    # complete event before it. Genuinely unterminated tail data is
    # still discarded, never yielded as an event.
    while pending:
        found = _find_sse_boundary(bytes(pending), eof=True)
        if found is None:
            break
        boundary, separator_size = found
        if boundary + separator_size > max_event_size:
            raise SSEFrameTooLarge(
                f"upstream SSE event exceeded {max_event_size} bytes"
            )
        event = bytes(pending[:boundary + separator_size])
        del pending[:boundary + separator_size]
        if event:
            yield event
