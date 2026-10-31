"""Content-free per-stream counters for runtime observability."""
from __future__ import annotations

import json
from typing import Any, Dict


class StreamDiagnostics:
    """Purely observational stream diagnostics collector.

    Counts heartbeats, content deltas, finish reasons and terminal markers
    without ever retaining assistant output text. It holds no control
    authority: it never decides whether a request succeeds, retries, or
    fails, so it can be wired into the read loop without coupling
    measurements to scheduling decisions.

    This is the seed for ``gateway/streaming.py`` in the planned
    decomposition; it lives here only until that extraction lands.
    """

    def __init__(self, start_time: float) -> None:
        self._start_time = start_time
        self._raw_chunks = 0
        self._raw_bytes = 0
        self._heartbeat_count = 0
        self._content_delta_count = 0
        self._finish_reason = ""
        self._terminal_marker = ""
        self._termination_reason = ""

    def observe_raw_chunk(self, chunk: bytes) -> None:
        """Record a transport chunk without interpreting it."""
        self._raw_chunks += 1
        if chunk:
            self._raw_bytes += len(chunk)

    def observe_sse_frame(self, chunk: bytes, path: str = "") -> None:
        """Classify one complete SSE frame.

        Comment/heartbeat lines, the OpenAI ``[DONE]`` sentinel, content
        deltas and finish reasons are counted; the text itself is discarded.
        """
        frame = chunk.strip()
        if not frame:
            return
        # Comment / keepalive line (": keepalive", ping, etc.)
        if frame.startswith(b":"):
            self._heartbeat_count += 1
            return
        if frame == b"data: [DONE]":
            self._terminal_marker = "done"
            return
        if not frame.startswith(b"data:"):
            return
        payload = frame[5:].strip()
        try:
            data = json.loads(payload)
        except (ValueError, TypeError):
            return
        if not isinstance(data, dict):
            return
        choices = data.get("choices")
        if isinstance(choices, list):
            for choice in choices:
                if not isinstance(choice, dict):
                    continue
                delta = choice.get("delta")
                if isinstance(delta, dict) and (
                    delta.get("content") or delta.get("reasoning_content")
                ):
                    self._content_delta_count += 1
                reason = choice.get("finish_reason")
                if reason:
                    self._finish_reason = str(reason)
            return
        if data.get("type") in {
            "response.output_text.delta",
            "response.content_part.done",
            "response.completed",
            "response.incomplete",
            "response.failed",
        }:
            self._content_delta_count += 1
        reason = data.get("finish_reason") or data.get("response", {}).get(
            "finish_reason"
        ) if isinstance(data.get("response"), dict) else data.get("finish_reason")
        if reason:
            self._finish_reason = str(reason)

    def record_termination(self, terminal_event_present: bool) -> None:
        """Record how the stream ended, without retaining its content."""
        self._termination_reason = (
            "terminal_event" if terminal_event_present else "no_terminal_event"
        )

    def as_dict(self) -> Dict[str, Any]:
        """Serialize counters only; assistant output is never included."""
        return {
            "heartbeat_count": self._heartbeat_count,
            "content_delta_count": self._content_delta_count,
            "finish_reason": self._finish_reason,
            "terminal_marker": self._terminal_marker,
            "termination_reason": self._termination_reason,
            "raw_chunks": self._raw_chunks,
            "raw_bytes": self._raw_bytes,
        }
