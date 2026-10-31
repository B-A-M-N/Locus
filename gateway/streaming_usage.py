"""Bounded extraction of provider reported usage from response bodies."""
from __future__ import annotations

import json
from typing import Any, Dict, Tuple

from gateway.streaming_sse import _parse_sse_event
from gateway.usage import _cache_evidence


def _provider_usage(chunk: bytes, is_sse: bool) -> Dict[str, Any]:
    """Read only numeric usage counters from one JSON body or SSE event."""
    try:
        payload = (
            _parse_sse_event(chunk)["json"] if is_sse
            else json.loads(chunk.decode("utf-8", errors="strict"))
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        return {}
    if not isinstance(payload, dict):
        return {}
    candidates = [payload]
    for key in ("response", "data"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            candidates.append(nested)
    usage = next((node.get("usage") for node in candidates
                  if isinstance(node.get("usage"), dict)), None)
    if not isinstance(usage, dict):
        return {}
    input_tokens = usage.get("input_tokens", usage.get("prompt_tokens"))
    output_tokens = usage.get("output_tokens", usage.get("completion_tokens"))
    result = {}
    if isinstance(input_tokens, int) and not isinstance(input_tokens, bool) and input_tokens >= 0:
        result["actual_input_tokens"] = input_tokens
    if isinstance(output_tokens, int) and not isinstance(output_tokens, bool) and output_tokens >= 0:
        result["actual_output_tokens"] = output_tokens
    evidence = _cache_evidence(usage)
    if evidence.authoritative is not None:
        result["cached_input_tokens"] = evidence.authoritative
    if evidence.raw is not None and evidence.raw != evidence.authoritative:
        result["raw_cached_input_tokens"] = evidence.raw
    if evidence.anomaly:
        result["cache_usage_anomaly"] = evidence.anomaly
    return result


class JSONUsageCollector:
    """Collect usage from fragmented JSON responses within a fixed bound."""

    def __init__(self, max_bytes: int = 4 * 1024 * 1024) -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self.max_bytes = max_bytes
        self._buffer = bytearray()
        self._overflow = False

    def observe(self, chunk: bytes) -> None:
        if self._overflow or not chunk:
            return
        if len(self._buffer) + len(chunk) > self.max_bytes:
            self._buffer.clear()
            self._overflow = True
            return
        self._buffer.extend(chunk)

    @property
    def overflowed(self) -> bool:
        return self._overflow

    def finish(self) -> Tuple[Dict[str, Any], str]:
        if self._overflow:
            return {}, "unobservable_size_limit"
        try:
            payload = json.loads(self._buffer.decode("utf-8", errors="strict"))
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
            return {}, "unobservable_invalid_json"
        if not isinstance(payload, dict):
            return {}, "unobservable_invalid_json"
        has_usage = isinstance(payload.get("usage"), dict) or any(
            isinstance(payload.get(key), dict)
            and isinstance(payload[key].get("usage"), dict)
            for key in ("response", "data")
        )
        if not has_usage:
            return {}, "absent"
        return _provider_usage(bytes(self._buffer), False), "complete"

