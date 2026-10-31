"""Raw SSE framing and frame-level evidence accounting."""
from __future__ import annotations

import time
from typing import Any, Dict

from gateway.streaming_sse import _find_sse_boundary, _parse_sse_event
from gateway.streaming_semantics import (
    _extract_output_text, _payload_has_tool, _sse_has_assistant_output,
    _payload_has_reasoning, _sse_is_responses_start,
    _sse_terminal_result,
)


class FramedEvidenceMixin:
    """Consume the held SSE window once and record frame-level evidence."""

    def feed_held(self, held: Any, *, endpoint: str = "",
                  adapter: Any = None) -> None:
        """Fold newly arrived held bytes into the evidence, once each.

        ``held`` is the gate's full withheld window; only bytes past
        the consumed offset are framed, so the accumulated body is
        never re-read or reclassified per chunk. Framing reuses the
        shared SSE boundary rules; terminal detection reuses the
        adapter's own ``terminal_result`` when one is supplied, else
        the shared legacy rule -- never a new parallel vocabulary.
        Never raises.
        """
        try:
            data = bytes(held or b"")
        except Exception:
            return
        try:
            if len(data) < int(getattr(
                    self, "_legacy_held_offset", 0) or 0):
                # Window replaced under us (new attempt reusing a stale
                # object): restart rather than double-count.
                self.reset()
            offset = int(getattr(self, "_legacy_held_offset", 0) or 0)
            if len(data) < offset:
                self.reset()
                offset = 0
            if offset >= len(data):
                return
            self._legacy_held_offset = len(data)
            self.feed_chunk(data[offset:], endpoint=endpoint, adapter=adapter)
        except Exception:
            pass

    def feed_chunk(self, chunk: Any, *, endpoint: str = "",
                   adapter: Any = None) -> None:
        """Consume only newly received bytes with a bounded incremental tail."""
        try:
            part = bytes(chunk or b"")
            if not part:
                return
            pending = self._stream_pending
            pending.extend(part)
            total = int(self._held_bytes_total) + len(part)
            self._held_bytes_total = total
            self._last_chunk_at = time.monotonic()
            self.incomplete_frame_bytes = len(pending)
            search_from = int(self._stream_scan_from)
            consumed = 0
            while search_from < len(pending):
                found = _find_sse_boundary(pending, search_from)
                if found is None:
                    break
                boundary, sep = found
                frame_end = boundary + sep
                if frame_end - consumed > self._max_pending:
                    self.frame_error = True
                    self.frame_error_reason = "sse_frame_too_large"
                else:
                    self._observe_frame(bytes(pending[consumed:frame_end]),
                                        endpoint=endpoint, adapter=adapter)
                consumed = frame_end
                search_from = frame_end
            if consumed:
                # Compact once after the chunk. Deleting per frame shifts
                # the remaining tail repeatedly when one read contains many
                # SSE events, recreating quadratic work for coalesced input.
                del pending[:consumed]
                self._framed_offset += consumed
                self.delimiter_observed = True
                self._bytes_at_last_frame = self._framed_offset
            if len(pending) > self._max_pending:
                self.frame_error = True
                self.frame_error_reason = "sse_frame_too_large"
                pending.clear()
            self.incomplete_frame_bytes = len(pending)
            # A CR/LF delimiter can span four bytes. Retain that overlap
            # so a split CRLFCRLF separator is never skipped.
            self._stream_scan_from = max(0, len(pending) - 4)
        except Exception:
            pass

    def framing_snapshot(self) -> Dict[str, Any]:
        """Content-free framing/progress clocks for stall diagnosis.

        Distinguishes transport progress (bytes arriving), parser
        progress (complete frames), and semantic progress (usable
        output elsewhere in this object). Ages are milliseconds since
        the last observed event, or None when never observed. Never
        includes payload, prompt, or credential content -- only
        counts, timing, and approved event-type labels.
        """
        try:
            now = time.monotonic()
        except Exception:
            now = 0.0
        try:
            last_frame_age = (
                (now - self._last_frame_at) * 1000.0
                if self._last_frame_at is not None else None)
            last_chunk_age = (
                (now - self._last_chunk_at) * 1000.0
                if self._last_chunk_at is not None else None)
            return {
                "complete_frame_count": int(self.complete_frame_count),
                "incomplete_frame_bytes": int(self.incomplete_frame_bytes),
                "delimiter_observed": bool(self.delimiter_observed),
                "last_event_type": str(self.last_event_type or ""),
                "last_complete_frame_age_ms": last_frame_age,
                "bytes_since_last_frame": int(
                    max(0, self._held_bytes_total - self._bytes_at_last_frame)),
                "last_chunk_age_ms": last_chunk_age,
                "terminal_seen": bool(self.terminal_seen),
            }
        except Exception:
            return {}

    def _observe_frame(self, frame: bytes, *, endpoint: str = "",
                       adapter: Any = None) -> None:
        """Classify one complete SSE frame into the evidence counters."""
        self.events_seen += 1
        self.complete_frame_count += 1
        try:
            self._last_frame_at = time.monotonic()
        except Exception:
            pass
        if self.events_seen > self._max_events:
            # Event-ceiling backstop: keep draining (offset still
            # advances, memory stays bounded) but stop decoding, and
            # force hold-till-terminal below. Never a release.
            self.saturated = True
            return
        try:
            stripped = frame.strip()
        except Exception:
            return
        if not stripped or stripped.startswith(b":"):
            self.heartbeats += 1
            return
        try:
            parsed = _parse_sse_event(frame)
        except Exception:
            return
        payload = parsed.get("json")
        if _sse_is_responses_start(frame):
            self.responses_started = True
        try:
            assistant_or_tool = _sse_has_assistant_output(frame)
            if assistant_or_tool:
                self.progress_seen = True
                if self.first_answer_or_tool_monotonic is None:
                    self.first_answer_or_tool_monotonic = time.monotonic()
        except Exception:
            assistant_or_tool = False
        if self.responses_started:
            self.progress_seen = True
        # Protocol vocabulary only: arbitrary provider strings must never
        # become log fields, even when a malformed type contains content.
        known_types = {
            "response.created", "response.in_progress", "response.completed",
            "response.failed", "response.incomplete", "response.output_item.added",
            "response.output_item.done", "response.content_part.added",
            "response.content_part.done", "response.output_text.delta",
            "response.output_text.done", "response.function_call_arguments.delta",
            "response.function_call_arguments.done", "response.reasoning.delta",
            "response.reasoning_summary_text.delta", "message_start",
            "message_delta", "message_stop", "content_block_start",
            "content_block_delta", "content_block_stop", "ping", "error",
        }
        raw_type = (payload.get("type") if isinstance(payload, dict) else None) or parsed.get("event")
        event_type = raw_type if isinstance(raw_type, str) and raw_type in known_types else "unknown"
        if isinstance(payload, dict) and isinstance(payload.get("choices"), list):
            event_type = "chat.choices"
        elif parsed.get("data") == "[DONE]":
            event_type = "done"
        self.event_type_counts[event_type] = self.event_type_counts.get(event_type, 0) + 1
        self.last_event_type = event_type
        try:
            if adapter is not None:
                completed, failed = adapter.terminal_result(
                    bytes(frame), endpoint or "")
            else:
                completed, failed = _sse_terminal_result(
                    bytes(frame), endpoint or "")
        except Exception:
            completed, failed = None, None
        if failed:
            self.error_seen = True
            if not self.error_message:
                self.error_message = "in_stream_failure"
        if completed:
            self.terminal_seen = True
            self.terminal_kind = str(completed or "")
            if not failed and not self.first_terminal_event:
                self.first_terminal_event = bytes(frame)
        text = ""
        try:
            if _payload_has_reasoning(payload):
                self.reasoning_deltas += 1
                if self.first_reasoning_monotonic is None:
                    self.first_reasoning_monotonic = time.monotonic()
        except Exception:
            pass
        try:
            if isinstance(payload, dict):
                text = _extract_output_text(payload) or ""
            elif isinstance(payload, str):
                text = payload if payload != "[DONE]" else ""
        except Exception:
            text = ""
        if text:
            self._observe_text(text)
        try:
            if isinstance(payload, dict) and _payload_has_tool(payload):
                self.tool_calls += 1
        except Exception:
            pass
