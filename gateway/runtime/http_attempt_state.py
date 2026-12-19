"""F03: typed HTTP attempt state behind the existing dict adapter.

``HTTPAttemptSession`` used to hold one ~55-key mutable dict shared by
the precommit, wire-delivery, stream-parse and timing modules. Any
module could grow it with an untyped key and no owner, and nothing
recorded which section owned which field. This module replaces that
dict with FOUR typed sections -- AttemptTiming, StreamParseState,
PrecommitState, WireCommitState -- plus the gate coordination lock,
while preserving the dict access adapter for declared fields: every
production ``state["key"]``, ``state.get("key", default)`` and
``"key" in state`` site keeps working unchanged. Unknown keys are rejected;
plain dictionaries remain supported by direct fixtures.

The adapter's contract is deliberately dict-shaped, not stricter:

- known keys map to their owning section's field (declared owner per
  key, so the state bag can no longer grow silently unowned);
- unknown keys raise ``KeyError`` rather than creating unowned state;
  formerly dynamic keys promoted into typed sections retain lazy
  membership until their first assignment.

Values are not type-coerced at runtime -- same as the dict it replaces;
the dataclasses document the intended types and defaults.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass, field, fields
from typing import Any, Dict, Optional


@dataclass
class AttemptTiming:
    """Per-attempt timing and byte accounting."""

    attempt_upstream_bytes: int = 0
    attempt_started_monotonic: float = 0.0
    proxy_entry_to_first_attempt_start_ms: Optional[float] = None
    attempt_service_seconds: float = 0.0
    header_latency_ms: float = 0.0
    first_upstream_byte_latency_ms: float = 0.0
    first_upstream_byte_monotonic: Optional[float] = None
    upstream_bytes: int = 0
    retry_delay_ms: float = 0.0
    attempt_no: int = 0
    retry_after: Optional[float] = None
    request_deadline_exceeded: bool = False


@dataclass
class StreamParseState:
    """Semantic stream parse evidence and chunk-gap accounting."""

    # One request-scoped translator instance is carried by the streaming
    # path and reset when the next physical attempt begins.
    _tool_name_stream_translator: Any = None
    stream_chunk_count: int = 0
    stream_view_id: str = ""
    gateway_parse_cpu_ms: float = 0.0
    first_event_latency_ms: float = 0.0
    first_reasoning_latency_ms: Optional[float] = None
    first_answer_or_tool_latency_ms: Optional[float] = None
    first_upstream_chunk_monotonic: Optional[float] = None
    last_stream_chunk_monotonic: Optional[float] = None
    max_upstream_chunk_gap_ms: Optional[float] = None


@dataclass
class PrecommitState:
    """The precommit hold window, scan evidence and one-shot watchdog."""

    upstream_is_sse: bool = False
    # Gate identity and generation coordinate the one-shot lifecycle across
    # header classification, watchdog, and response delivery.
    precommit_gate: Any = None
    precommit_generation: int = 0
    precommit_error: str = ""
    precommit_stall_reason: str = ""
    precommit_flush_failed: bool = False
    # Bound the precommit inspection window. Bytes remain held until
    # terminal/progress evidence releases them or the window fills.
    precommit_held: bytearray = field(default_factory=bytearray)
    precommit_released: bool = False
    precommit_window: int = 0
    precommit_max_uncommitted_seconds: Optional[float] = None
    precommit_hold_ms: Optional[float] = None
    withheld_guard_verdict: Any = None
    # Fresh per physical attempt; the coordinator owns fuse history.
    precommit_evidence: Any = None
    precommit_scanned_frames: Optional[int] = None
    precommit_scan_terminal: Any = None
    precommit_scan_progress: bool = False
    # One-shot stall watchdog and gate transition state.
    precommit_timer: Any = None
    precommit_timer_token: int = 0
    precommit_timer_pending: bool = False
    precommit_disarmed: bool = False


@dataclass
class WireCommitState:
    """Downstream wire commitment: headers, writes, disconnection."""

    headers_sent: bool = False
    headers_status: int = 0
    headers: Dict[Any, Any] = field(default_factory=dict)
    bytes_relayed: int = 0
    header_committed: bool = False
    bytes_committed: int = 0
    write_failed: bool = False
    downstream_disconnected: bool = False
    downstream_write_block_ms: float = 0.0
    downstream_write_count: int = 0
    downstream_write_attempt_bytes: int = 0
    downstream_first_write_monotonic: Optional[float] = None
    downstream_last_write_monotonic: Optional[float] = None
    first_downstream_commit_latency_ms: Optional[float] = None
    downstream_disconnect_detected_by_wait_poll: bool = False
    downstream_disconnect_detected_monotonic: Optional[float] = None
    downstream_disconnect_probe_failed: bool = False
    upstream_wait_poll_mode: str = "unknown"
    upstream_wait_poll_count: int = 0
    streamed_raw: bool = False
    # Incremental downstream SSE framing state owned by the wire writer.
    sse_wire_pending: Any = None
    sse_wire_scan_from: int = 0
    sse_wire_frame_cap_bytes: Optional[int] = None
    sse_wire_frame_too_large: Any = None


_STATE_SECTION_BY_KEY = {
    field.name: section_name
    for section_name, section_type in (
        ("timing", AttemptTiming), ("stream", StreamParseState),
        ("precommit", PrecommitState), ("wire", WireCommitState),
    )
    for field in fields(section_type)
}


class HTTPAttemptState:
    """The four typed sections behind the exact dict adapter the
    precommit/wire/stream modules already use."""

    def __init__(self, *, window_bytes: int = 0,
                 max_uncommitted_seconds: Any = None) -> None:
        self.timing = AttemptTiming()
        self.stream = StreamParseState()
        self.precommit = PrecommitState(
            precommit_window=window_bytes,
            precommit_max_uncommitted_seconds=max_uncommitted_seconds,
        )
        self.wire = WireCommitState()
        self.gate_lock = threading.Lock()
        self._present_dynamic_fields: set[str] = set()

    _DYNAMIC_TYPED_KEYS = frozenset({
        "precommit_gate", "precommit_generation", "precommit_error",
        "precommit_stall_reason", "precommit_flush_failed",
        "_tool_name_stream_translator",
        "sse_wire_pending", "sse_wire_scan_from",
        "sse_wire_frame_cap_bytes", "sse_wire_frame_too_large",
        "request_deadline_exceeded", "streamed_raw",
    })

    def _owner(self, key: str) -> Any:
        section_name = _STATE_SECTION_BY_KEY.get(key)
        if section_name is not None:
            return getattr(self, section_name)
        if key == "gate_lock":
            return self
        return None

    def __getitem__(self, key: str) -> Any:
        owner = self._owner(key)
        if owner is self:
            return self.gate_lock
        if owner is not None:
            if (key in self._DYNAMIC_TYPED_KEYS
                    and key not in self._present_dynamic_fields):
                raise KeyError(key)
            return getattr(owner, key)
        raise KeyError(key)

    def __setitem__(self, key: str, value: Any) -> None:
        owner = self._owner(key)
        if owner is self:
            self.gate_lock = value
        elif owner is not None:
            setattr(owner, key, value)
            if key in self._DYNAMIC_TYPED_KEYS:
                self._present_dynamic_fields.add(key)
        else:
            raise KeyError(key)

    def get(self, key: str, default: Any = None) -> Any:
        try:
            return self[key]
        except KeyError:
            return default

    def __contains__(self, key: object) -> bool:
        if not isinstance(key, str):
            return False
        if key in self._DYNAMIC_TYPED_KEYS:
            return key in self._present_dynamic_fields
        return self._owner(key) is not None

    def tool_name_stream_translator(self) -> Any:
        """Return the stream parser's carried tool-name translator."""
        return self.stream._tool_name_stream_translator

    def set_tool_name_stream_translator(self, translator: Any) -> None:
        """Install or reset the stream parser's carried translator."""
        self.stream._tool_name_stream_translator = translator
        # Assignment of None still creates a key in the original dict
        # adapter. Preserve that membership contract on attempt reset.
        self._present_dynamic_fields.add("_tool_name_stream_translator")

    def record_downstream_header_commit(
        self, committed_at: float, *, stream_view_id: Optional[str] = None,
    ) -> None:
        """Record one successful header commit across its typed sections."""
        self.wire.headers_sent = True
        self.wire.header_committed = True
        started = float(self.timing.attempt_started_monotonic or 0.0)
        if started:
            self.wire.first_downstream_commit_latency_ms = max(
                0.0, float(committed_at) - started) * 1000
        first_byte = self.timing.first_upstream_byte_monotonic
        if first_byte is not None:
            self.precommit.precommit_hold_ms = max(
                0.0, float(committed_at) - float(first_byte)) * 1000
        if stream_view_id is not None:
            self.stream.stream_view_id = stream_view_id
