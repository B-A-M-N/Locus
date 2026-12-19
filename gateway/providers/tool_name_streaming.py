"""Streaming tool-name translation for SSE responses.

Tool names can be split across SSE chunk boundaries. This module provides
incremental translation that buffers only whole-frame boundaries, exactly
like ``gateway/security/secrets.py::StreamingRedactor``, and rewrites only
the tool-name string tokens inside ``data:`` payloads.

Byte fidelity is a hard requirement: SSE ``id:``/``retry:``/comment lines,
the ``event:`` line, extra ``data:`` lines, whitespace, non-ASCII bytes, and
CRLF/LF/CR terminators are all copied through untouched. See
gateway/providers/tool_name_bytes.py.
"""
from __future__ import annotations

from typing import Any, Optional

from gateway.streaming_sse import _find_sse_boundary
from gateway.providers.tool_name_bytes import translate_sse_frame_bytes
from gateway.providers.tool_names import ToolNameTranslator


class StreamingToolNameTranslator:
    """Incremental tool-name translation for chunked SSE streams.

    Usage (mirrors StreamingRedactor):
        translator = StreamingToolNameTranslator(name_map)
        for chunk in upstream_chunks:
            translated = translator.feed(chunk)
            write_downstream(translated)
        trailing = translator.flush()
        write_downstream(trailing)

    Incomplete events stay in the carry buffer until the next feed().
    """

    def __init__(self, name_translator: ToolNameTranslator) -> None:
        self.name_translator = name_translator
        self._carry = b""

    def feed(self, chunk: bytes) -> bytes:
        """Process one chunk and return translated complete SSE events.

        Incomplete events are buffered until the next feed() call.
        """
        if not chunk:
            return b""

        # Append to carry from previous chunk
        buffered = self._carry + chunk

        # Drain every complete event. A chunk can contain several frames; the
        # SSE boundary helper returns the first boundary, so a single call
        # would leave later complete events in carry until another read (or
        # flush them untranslated at EOF).
        output = bytearray()
        pos = 0
        while pos < len(buffered):
            boundary_result = _find_sse_boundary(buffered, start=pos)
            if boundary_result is None:
                break
            event_end, sep_len = boundary_result
            boundary = event_end + sep_len
            output.extend(self._translate_sse_bytes(buffered[pos:boundary]))
            pos = boundary
        self._carry = buffered[pos:]
        return bytes(output)

    def flush(self) -> bytes:
        """Return the buffered tail with every safely-translatable name fixed.

        The tail is normally an unterminated final event. Its ``data:`` JSON
        is often complete even though the closing blank line never arrived,
        so it must not be emitted with the alias intact. A tail whose JSON is
        incomplete (a name split mid-token) is passed through unchanged: a
        partial token cannot be rewritten without guessing.
        """
        trailing = self._carry
        self._carry = b""
        if not trailing:
            return trailing
        return self._translate_sse_bytes(trailing)

    def _translate_sse_bytes(self, sse_bytes: bytes) -> bytes:
        """Translate tool names in complete (and possibly truncated) events."""
        if not sse_bytes or not self.name_translator.has_translations():
            return sse_bytes

        output = bytearray()
        pos = 0
        while pos < len(sse_bytes):
            boundary_result = _find_sse_boundary(sse_bytes, start=pos)
            if boundary_result is None:
                # Whatever remains has no frame terminator. It is either the
                # tail of a truncated stream or a frame that arrived whole
                # without its blank line; translating it is safe because
                # translate_sse_frame_bytes refuses incomplete JSON.
                output.extend(
                    translate_sse_frame_bytes(
                        sse_bytes[pos:], self.name_translator))
                break
            event_end, sep_len = boundary_result
            frame = sse_bytes[pos:event_end + sep_len]
            output.extend(
                translate_sse_frame_bytes(frame, self.name_translator))
            pos = event_end + sep_len

        return bytes(output)


def streaming_translator_for(
    adapter: Any, state: Any
) -> Optional[StreamingToolNameTranslator]:
    """Return the request-scoped streaming translator, or None.

    One instance per attempt: it owns the SSE carry buffer, so every byte
    path that reaches the client (the live relay, the precommit release
    flush, and the end-of-stream flush) must feed this same object. Writes
    are request-thread only, matching the precommit gate's threading rule.
    """
    if adapter is None:
        return None
    get_translator = getattr(adapter, "current_tool_name_translator", None)
    translator: Optional[ToolNameTranslator] = None
    if callable(get_translator):
        candidate = get_translator()
        if isinstance(candidate, ToolNameTranslator):
            translator = candidate
    if translator is None or not translator.has_translations():
        return None
    get_owned = getattr(state, "tool_name_stream_translator", None)
    if callable(get_owned):
        existing = get_owned()
    else:
        existing = state.get("_tool_name_stream_translator")
    if existing is not None:
        return existing
    stream_translator = StreamingToolNameTranslator(translator)
    set_owned = getattr(state, "set_tool_name_stream_translator", None)
    if callable(set_owned):
        set_owned(stream_translator)
    else:
        state["_tool_name_stream_translator"] = stream_translator
    return stream_translator


__all__ = ["StreamingToolNameTranslator", "streaming_translator_for"]
