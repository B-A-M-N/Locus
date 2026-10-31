"""Per-response metrics, terminal classification, and chunk writes."""
from __future__ import annotations

import time
from typing import Any, Dict, Optional

from gateway.streaming_sse import _parse_sse_event
from gateway.streaming_semantics import (
    _extract_output_text, _sse_has_assistant_output,
)
from gateway.streaming_usage import JSONUsageCollector, _provider_usage
from gateway.streaming_outcomes import _legacy_classify_terminal


class StreamWriteSession:
    """Own stateful bookkeeping and primitive writes for one response."""

    def __init__(
        self, writer, *, status: int, endpoint: str,
        expect_sse_terminal: bool, estimated_input_tokens: int,
        classify_terminal,
    ):
        self.writer = writer
        self.status = status
        self.endpoint = endpoint
        self.expect_sse_terminal = expect_sse_terminal
        self.stub_input_tokens = max(0, int(estimated_input_tokens or 0))
        self.classify_terminal = classify_terminal
        self.started = time.monotonic()
        self.usage_collector = JSONUsageCollector(
            writer.config.max_usage_json_bytes)
        self.classification_cache: Dict[bytes, str] = {}
        self.metrics: Dict[str, Any] = {
            "headers_committed": False, "body_finished": False, "bytes_sent": 0,
            "first_event_latency_ms": 0.0, "last_event_at": 0.0,
            "terminal_event_present": None, "terminal_failure": False,
            "cancellation_cause": "", "stub_reason": "", "stub_text_length": 0,
            "suppressed_terminal": False, "pre_commit_no_progress": False,
            "guard_disposition": "", "guard_detector": "", "guard_fingerprint": "",
            "guard_tripped": False, "guard_retry": False,
            "guard_wasted_tokens": 0, "guard_reason": "",
            "actual_input_tokens": -1, "actual_output_tokens": -1,
            "cached_input_tokens": -1, "raw_cached_input_tokens": -1,
            "cache_usage_anomaly": "",
            "usage_observation": (
                "sse_events" if expect_sse_terminal else "pending"),
            "stream_has_assistant_output": False,
            "protocol_error_emitted": False,
            "stream_diagnostics": {},
        }

    def apply_usage(self, usage: Dict[str, Any]) -> None:
        for name in (
            "actual_input_tokens", "actual_output_tokens", "cached_input_tokens",
            "raw_cached_input_tokens",
        ):
            if name in usage:
                self.metrics[name] = usage[name]
        if usage.get("cache_usage_anomaly"):
            self.metrics["cache_usage_anomaly"] = usage["cache_usage_anomaly"]

    def note_stub(self, chunk: bytes, reason: str) -> None:
        self.metrics["stub_reason"] = reason
        self.metrics["stub_text_length"] = len(_extract_output_text(
            _parse_sse_event(chunk)["json"]).strip())

    def classify(self, chunk: bytes) -> Optional[str]:
        """Return a no-progress reason or None when the terminal may pass."""
        if not self.expect_sse_terminal:
            return None
        cached = self.classification_cache.get(chunk)
        if cached is not None:
            return None if cached == "__valid__" else cached
        if self.metrics["stream_has_assistant_output"]:
            self.classification_cache[chunk] = "__valid__"
            return None
        bridge = getattr(self.writer, "guard_bridge", None)
        if bridge is not None:
            verdict = bridge.classify(
                chunk, input_tokens=self.stub_input_tokens,
                http_status=self.status or None, endpoint=self.endpoint)
            for name in (
                "disposition", "detector", "fingerprint", "tripped", "retry",
                "wasted_tokens",
            ):
                metric = {
                    "disposition": "guard_disposition",
                    "detector": "guard_detector",
                    "fingerprint": "guard_fingerprint",
                    "tripped": "guard_tripped",
                    "retry": "guard_retry",
                    "wasted_tokens": "guard_wasted_tokens",
                }[name]
                self.metrics[metric] = getattr(verdict, name)
            if verdict.tripped:
                self.metrics["guard_reason"] = verdict.reason
            result = verdict.reason if verdict.is_no_progress else None
        else:
            result = _legacy_classify_terminal(
                chunk, self.endpoint, self.writer.config, self.stub_input_tokens)
        self.classification_cache[chunk] = result or "__valid__"
        return result

    def write_chunk(self, chunk: bytes) -> None:
        writer = self.writer
        if self.expect_sse_terminal and _sse_has_assistant_output(chunk):
            self.metrics["stream_has_assistant_output"] = True
        if self.expect_sse_terminal:
            self.apply_usage(_provider_usage(chunk, True))
        else:
            self.usage_collector.observe(chunk)
        writer.wfile.write(("%X\r\n" % len(chunk)).encode("ascii"))
        writer.wfile.write(chunk)
        self.metrics["bytes_sent"] += len(chunk)
        writer.wfile.write(b"\r\n")
        writer.wfile.flush()
        if self.metrics["first_event_latency_ms"] == 0:
            self.metrics["first_event_latency_ms"] = (
                time.monotonic() - self.started) * 1000
        self.metrics["last_event_at"] = time.time()
        if self.expect_sse_terminal:
            completed, failed = self.classify_terminal(
                writer, chunk, self.endpoint)
            if completed:
                self.metrics["terminal_event_present"] = True
            if failed:
                self.metrics["terminal_failure"] = True

    def write_terminal(self, chunk: bytes) -> None:
        """Suppress a terminal completion classified as non-progressing."""
        reason = self.classify(chunk)
        if not reason:
            self.write_chunk(chunk)
            return
        self.note_stub(chunk, reason)
        self.metrics["suppressed_terminal"] = True
        self.metrics["pre_commit_no_progress"] = True
        raise RuntimeError(
            f"upstream returned non-progressing completion ({reason})")
