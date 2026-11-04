"""Byte-faithful tool-name translation over raw JSON and SSE bytes.

WHY THIS EXISTS: tool-name translation must change exactly one string value
and leave every other byte untouched -- original whitespace/formatting,
key ordering, escape style, non-ASCII bytes, SSE ``id:``/``retry:``/comment
lines, multiple ``data:`` lines, the ``event:`` line, and line terminators.
Parsing with ``json.loads`` and re-serializing (or rebuilding an SSE frame
from parsed fields) silently rewrites all of that, which is a wire-fidelity
regression for a passthrough gateway.

APPROACH: a small structural scanner walks the raw bytes and records the
byte span of each JSON string token that denotes a tool-function name. The
replacement is spliced into the original buffer; everything outside those
spans is copied verbatim. Response shapes covered (provider-agnostic):

- OpenAI chat.completions, buffered and streamed:
  ``choices[].message.tool_calls[].function.name``,
  ``choices[].delta.tool_calls[].function.name``,
  ``delta.tool_calls[].function.name``
- OpenAI Responses, buffered and streamed:
  ``output[].name``, ``response.output[].name``,
  ``item.name`` (``response.output_item.added``)
- Anthropic messages: ``content[].name``, ``content_block.name``,
  ``delta``/``message`` containers

A ``name`` is only rewritten when the object is a tool-call/tool-use item.
An object that explicitly declares a non-tool ``type`` (``message``,
``text``, ``reasoning`` ...) is never rewritten. An object with no ``type``
field at all is treated as the tool object its container implies (the
committed streaming tests rely on that shape for ``output[]`` entries).

The scanner never raises: truncated or malformed input yields no spans and
the caller passes the original bytes through unchanged.
"""
from __future__ import annotations

import json
from bisect import bisect_right
from typing import Any, Dict, List, Tuple

from gateway.providers.tool_names import ToolNameTranslator

#: Object ``type`` values whose ``name`` field is a tool-function name.
_TOOL_CALL_TYPES = frozenset({
    "function_call",
    "custom_tool_call",
    "tool_call",
    "mcp_call",
    "tool_use",
    "server_tool_use",
})

_QUOTE = 0x22
_BACKSLASH = 0x5C
_WS = b" \t\r\n"

Span = Tuple[int, int, bytes]


class _Truncated(Exception):
    """The buffer ended before the structure did (or is malformed)."""


def _skip_ws(buf: bytes, i: int) -> int:
    n = len(buf)
    while i < n and buf[i] in _WS:
        i += 1
    return i


def _scan_string(buf: bytes, i: int) -> Tuple[int, str]:
    """Scan a JSON string starting at ``i``; return (end, decoded value)."""
    n = len(buf)
    if i >= n or buf[i] != _QUOTE:
        raise _Truncated()
    j = i + 1
    while j < n:
        byte = buf[j]
        if byte == _BACKSLASH:
            j += 2
            continue
        if byte == _QUOTE:
            token = buf[i:j + 1]
            try:
                value = json.loads(token.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                raise _Truncated()
            if not isinstance(value, str):
                raise _Truncated()
            return j + 1, value
        j += 1
    raise _Truncated()


def _skip_value(buf: bytes, i: int) -> int:
    """Skip one JSON value starting at ``i``."""
    n = len(buf)
    i = _skip_ws(buf, i)
    if i >= n:
        raise _Truncated()
    byte = buf[i]
    if byte == _QUOTE:
        return _scan_string(buf, i)[0]
    if byte in (0x7B, 0x5B):  # { or [
        depth = 0
        j = i
        while j < n:
            current = buf[j]
            if current == _QUOTE:
                j = _scan_string(buf, j)[0]
                continue
            if current in (0x7B, 0x5B):
                depth += 1
            elif current in (0x7D, 0x5D):
                depth -= 1
                if depth == 0:
                    return j + 1
            j += 1
        raise _Truncated()
    # number / true / false / null
    j = i
    while j < n and buf[j] not in b",}] \t\r\n":
        j += 1
    if j == i:
        raise _Truncated()
    return j


def _scan_object_value(buf: bytes, i: int, on_key) -> int:
    """Walk one object, calling ``on_key(key, value_pos) -> new_pos``.

    ``on_key`` must return the position after the value it consumed.
    """
    n = len(buf)
    i = _skip_ws(buf, i)
    if i >= n or buf[i] != 0x7B:
        raise _Truncated()
    i = _skip_ws(buf, i + 1)
    if i < n and buf[i] == 0x7D:
        return i + 1
    while True:
        key_end, key = _scan_string(buf, i)
        i = _skip_ws(buf, key_end)
        if i >= n or buf[i] != 0x3A:
            raise _Truncated()
        i = _skip_ws(buf, i + 1)
        i = on_key(key, i)
        i = _skip_ws(buf, i)
        if i >= n:
            raise _Truncated()
        if buf[i] == 0x2C:
            i = _skip_ws(buf, i + 1)
            continue
        if buf[i] == 0x7D:
            return i + 1
        raise _Truncated()


def _scan_array(buf: bytes, i: int, on_item) -> int:
    """Walk one array, calling ``on_item(value_pos) -> new_pos``."""
    n = len(buf)
    i = _skip_ws(buf, i)
    if i >= n or buf[i] != 0x5B:
        raise _Truncated()
    i = _skip_ws(buf, i + 1)
    if i < n and buf[i] == 0x5D:
        return i + 1
    while True:
        i = on_item(i)
        i = _skip_ws(buf, i)
        if i >= n:
            raise _Truncated()
        if buf[i] == 0x2C:
            i = _skip_ws(buf, i + 1)
            continue
        if buf[i] == 0x5D:
            return i + 1
        raise _Truncated()


class _SpanCollector:
    """Collect name-token spans for tool-call objects in raw JSON bytes."""

    def __init__(self, buf: bytes, translator: ToolNameTranslator) -> None:
        self.buf = buf
        self.translator = translator
        self.spans: List[Span] = []

    # -- generic helpers --------------------------------------------------
    def _record(self, start: int, end: int, value: str) -> None:
        canonical = self.translator.get_canonical(value)
        if canonical == value or not isinstance(canonical, str):
            return
        replacement = json.dumps(canonical, ensure_ascii=False).encode("utf-8")
        self.spans.append((start, end, replacement))

    def _named_tool_object(self, i: int) -> int:
        """Object that may carry ``type`` + ``name`` (tool call / tool use)."""
        buf = self.buf
        state: Dict[str, Any] = {"type": None, "name": None}

        def on_key(key: str, pos: int) -> int:
            if key == "type":
                end, value = _scan_string(buf, pos)
                state["type"] = value
                return end
            if key == "name":
                end, value = _scan_string(buf, pos)
                state["name"] = (pos, end, value)
                return end
            return _skip_value(buf, pos)

        end = _scan_object_value(buf, i, on_key)
        name = state["name"]
        kind = state["type"]
        if name is not None and (kind is None or kind in _TOOL_CALL_TYPES):
            self._record(*name)
        return end

    def _named_tool_list(self, i: int) -> int:
        return _scan_array(self.buf, i, self._named_tool_object)

    def _function_object(self, i: int) -> int:
        """chat.completions ``function`` object: only ``name`` is translated."""
        buf = self.buf

        def on_key(key: str, pos: int) -> int:
            if key == "name":
                end, value = _scan_string(buf, pos)
                self._record(pos, end, value)
                return end
            return _skip_value(buf, pos)

        return _scan_object_value(buf, i, on_key)

    def _tool_call_object(self, i: int) -> int:
        """One ``tool_calls[]`` entry."""
        buf = self.buf

        def on_key(key: str, pos: int) -> int:
            if key == "function":
                return self._function_object(pos)
            if key == "name":
                end, value = _scan_string(buf, pos)
                self._record(pos, end, value)
                return end
            return _skip_value(buf, pos)

        return _scan_object_value(buf, i, on_key)

    def _tool_call_list(self, i: int) -> int:
        return _scan_array(self.buf, i, self._tool_call_object)

    def _delta_object(self, i: int) -> int:
        buf = self.buf

        def on_key(key: str, pos: int) -> int:
            if key == "tool_calls":
                return self._tool_call_list(pos)
            return _skip_value(buf, pos)

        return _scan_object_value(buf, i, on_key)

    def _message_object(self, i: int) -> int:
        buf = self.buf

        def on_key(key: str, pos: int) -> int:
            if key == "tool_calls":
                return self._tool_call_list(pos)
            if key == "content":
                return self._named_tool_list(pos)
            if key == "delta":
                return self._delta_object(pos)
            return _skip_value(buf, pos)

        return _scan_object_value(buf, i, on_key)

    def _choice_object(self, i: int) -> int:
        buf = self.buf

        def on_key(key: str, pos: int) -> int:
            if key in ("message", "delta"):
                return self._message_object(pos)
            if key == "content":
                return self._named_tool_list(pos)
            return _skip_value(buf, pos)

        return _scan_object_value(buf, i, on_key)

    def _choice_list(self, i: int) -> int:
        return _scan_array(self.buf, i, self._choice_object)

    def _item_object(self, i: int) -> int:
        """One Responses ``output[]`` entry or a streamed ``item``."""
        return self._named_tool_object(i)

    def _root(self, i: int) -> int:
        buf = self.buf

        def on_key(key: str, pos: int) -> int:
            if key == "output":
                return self._named_tool_list(pos)
            if key == "item":
                return self._item_object(pos)
            if key == "response":
                return self._root(pos)
            if key == "choices":
                return self._choice_list(pos)
            if key == "delta":
                return self._delta_object(pos)
            if key == "content":
                return self._named_tool_list(pos)
            if key == "content_block":
                return self._named_tool_object(pos)
            if key == "message":
                return self._message_object(pos)
            return _skip_value(buf, pos)

        return _scan_object_value(buf, i, on_key)

    def collect(self) -> List[Span]:
        try:
            self._root(0)
        except _Truncated:
            return []
        except (ValueError, RecursionError):
            return []
        if not self.spans:
            return []
        # Structural scan validates syntax; a semantic check catches the
        # pathological case of a scan that stopped early yet recorded spans.
        return sorted(self.spans)


def tool_name_spans(
    buf: bytes, translator: ToolNameTranslator
) -> List[Span]:
    """Return ``(start, end, replacement)`` spans of alias name tokens."""
    if not buf:
        return []
    try:
        if json.loads(buf) is None:
            return []
    except (ValueError, UnicodeDecodeError, RecursionError):
        # Not a complete JSON document (yet): do not touch a partial buffer.
        return []
    return _SpanCollector(buf, translator).collect()


def translate_json_bytes(
    body: bytes, translator: ToolNameTranslator
) -> bytes:
    """Translate tool-name tokens in a complete JSON body, byte-faithfully."""
    if not body or not translator.has_translations():
        return body
    spans = tool_name_spans(body, translator)
    if not spans:
        return body
    out = bytearray()
    last = 0
    for start, end, replacement in spans:
        out += body[last:start]
        out += replacement
        last = end
    out += body[last:]
    return bytes(out)


def _sse_data_segments(frame: bytes) -> List[Tuple[int, int]]:
    """Return the (start, end) byte ranges of every ``data:`` payload."""
    segments: List[Tuple[int, int]] = []
    n = len(frame)
    i = 0
    while i < n:
        j = i
        while j < n and frame[j] not in (0x0A, 0x0D):
            j += 1
        line_start = i
        # terminator
        if j < n:
            if frame[j] == 0x0D and j + 1 < n and frame[j + 1] == 0x0A:
                i = j + 2
            else:
                i = j + 1
        else:
            i = n
        if frame.startswith(b"data:", line_start):
            value_start = line_start + 5
            if value_start < j and frame[value_start] == 0x20:
                value_start += 1
            segments.append((value_start, j))
    return segments


def translate_sse_frame_bytes(
    frame: bytes, translator: ToolNameTranslator
) -> bytes:
    """Translate tool names inside one SSE frame, preserving all framing.

    Only the tool-name string tokens inside ``data:`` payloads change.
    ``id:``/``retry:``/comment lines, the ``event:`` line, extra ``data:``
    lines, whitespace, and CRLF/LF/CR terminators are copied verbatim.
    """
    if not frame or not translator.has_translations():
        return frame
    segments = _sse_data_segments(frame)
    if not segments:
        return frame
    if len(segments) == 1:
        start, end = segments[0]
        payload = frame[start:end]
        translated = translate_json_bytes(payload, translator)
        if translated is payload or translated == payload:
            return frame
        return frame[:start] + translated + frame[end:]

    # Multi-line data: JSON allows the value to be split across data lines
    # only after SSE joins them with "\n". Translate the joined view, then
    # map each span back to its owning line when the span lies entirely
    # inside that line; otherwise leave the frame untouched.
    joined = b"\n".join(frame[s:e] for s, e in segments)
    spans = tool_name_spans(joined, translator)
    if not spans:
        return frame
    starts: List[int] = []
    position = 0
    for start, end in segments:
        starts.append(position)
        position += (end - start) + 1
    rewrites: List[Tuple[int, int, bytes]] = []
    for span_start, span_end, replacement in spans:
        index = bisect_right(starts, span_start) - 1
        if index < 0:
            return frame
        line_start, line_end = segments[index]
        offset = span_start - starts[index]
        length = span_end - span_start
        if offset + length > (line_end - line_start):
            return frame
        rewrites.append(
            (line_start + offset, line_start + offset + length, replacement))
    out = bytearray()
    last = 0
    for start, end, replacement in rewrites:
        out += frame[last:start]
        out += replacement
        last = end
    out += frame[last:]
    return bytes(out)


__all__ = [
    "tool_name_spans",
    "translate_json_bytes",
    "translate_sse_frame_bytes",
]
