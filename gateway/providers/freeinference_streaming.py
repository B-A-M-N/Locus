"""FreeInference-specific SSE protocol and warmup signal handling."""
from __future__ import annotations

from typing import Any, Dict, Iterator, Optional, Tuple

from gateway.providers.base import (
    ProviderError, ProviderErrorKind, ProviderUsage, StreamEvent,
    StreamEventKind, TokenCount, UsageProvenance,
)
from gateway.providers.openai_compatible import _nested_cached_tokens
from gateway.streaming import _parse_sse_event

DONE_SENTINEL = "data: [DONE]"
ANTHROPIC_TERMINAL = "message_stop"

STUB_WARMUP_PHRASES: Tuple[str, ...] = (
    "the model is starting up",
    "model is starting up",
    "model is warming up",
    "warming up the model",
    "model is loading, please wait",
    "loading the model, please wait",
)


def _reported_or_none(value: Any) -> Optional[TokenCount]:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
        return None
    return TokenCount(int(value), UsageProvenance.REPORTED)


class FreeInferenceStreamingMixin:
    def stream_terminal_kinds(self) -> Tuple[str, ...]:
        return (
            DONE_SENTINEL,
            ANTHROPIC_TERMINAL,
            "response.completed",
            "response.incomplete",
            "response.failed",
        )

    def terminal_result(
        self, chunk: bytes, endpoint: str = ""
    ) -> Tuple[Optional[str], Optional[str]]:
        """FI-owned terminal DECISION for one raw SSE frame.

        The gateway keeps iterating RAW bytes (the runaway-guard
        stub-suppression path needs the frame itself); only the terminal
        DECISION is delegated here. This is the FI adapter's declared
        vocabulary (``stream_terminal_kinds``: ``data: [DONE]`` and
        ``message_stop``) extended to the Responses family, so it is a
        SUPERSET of the gateway's legacy ``_sse_terminal_result`` for the FI
        provider EXCEPT one deliberate difference: a chat-completions frame
        carrying only a ``finish_reason`` is NOT terminal here. FI's own
        streams always end in the explicit ``data: [DONE]`` sentinel, so
        requiring it is behaviour-preserving for FI and stricter against a
        truncated stream. When the gateway delegates (adapter configured),
        this answer wins; unconfigured, the legacy classifier stays.

        Returns ``("completed", None)`` / ``(None, "failed")`` /
        ``(None, None)`` following the legacy tuple convention.
        """
        try:
            parsed = _parse_sse_event(chunk)
        except Exception:
            return None, None
        names = {parsed["event"]} if parsed["event"] else set()
        payload = parsed["json"]
        if isinstance(payload, dict):
            kind = payload.get("type") or payload.get("event")
            if kind:
                names.add(str(kind))
            response = payload.get("response")
            if isinstance(response, dict) and (
                response.get("status") or response.get("type")
            ):
                names.add(str(response.get("status") or response.get("type")))
        short = {name.split(".", 1)[-1] for name in names}
        failed = bool({"failed", "error"} & short) or (
            isinstance(payload, dict) and payload.get("error") is not None
        )
        # FI terminal vocabulary: explicit DONE, Anthropic message_stop, and
        # Responses-family terminal statuses. A finish_reason-only frame is
        # deliberately NOT in this set.
        completed = (
            parsed["data"] == "[DONE]"
            or "message_stop" in names
            or bool({"completed", "complete", "incomplete"} & short)
        )
        return ("completed" if completed else None, "failed" if failed else None)

    def _interpret_frame(
        self, decoded: Dict[str, Any], state: Dict[str, Any]
    ) -> Iterator[StreamEvent]:
        # OpenAI family: data: [DONE]
        if decoded.get("data") == "[DONE]":
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                terminal_kind=DONE_SENTINEL,
                finish_reason=str(state.get("finish_reason") or ""),
            )
            return
        payload = decoded.get("json", decoded)
        if not isinstance(payload, dict):
            return
        event_type = str(payload.get("type") or decoded.get("event") or "")
        # Anthropic family: message_stop
        if event_type == ANTHROPIC_TERMINAL:
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                terminal_kind=ANTHROPIC_TERMINAL,
                finish_reason=str(state.get("stop_reason") or ""),
            )
            return
        # Responses-family terminal frames must be represented in the parsed
        # event stream as well as recognized by the raw-frame classifier.
        # This keeps AttemptResult completion evidence aligned with the wire.
        if event_type in {
                "response.completed", "response.incomplete",
                "response.failed"}:
            response = payload.get("response")
            finish = (str(response.get("status") or "")
                      if isinstance(response, dict) else "")
            detail = ""
            if event_type == "response.incomplete":
                incomplete_details = (
                    response.get("incomplete_details")
                    if isinstance(response, dict) else None)
                reason = (incomplete_details.get("reason")
                          if isinstance(incomplete_details, dict) else "")
                detail = (str(reason) if reason in {
                    "max_output_tokens", "content_filter"} else "unknown")
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                terminal_kind=event_type,
                finish_reason=finish or event_type,
                incomplete=event_type in {
                    "response.incomplete", "response.failed"},
                detail=detail,
            )
            return
        if event_type == "error" or payload.get("error") is not None:
            error = payload.get("error")
            message = str(error.get("message") or "") if isinstance(error, dict) else (
                str(payload.get("error")) if payload.get("error") is not None else event_type
            )
            yield StreamEvent(
                kind=StreamEventKind.ERROR,
                error=ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message=message or "in-stream error event",
                ),
            )
            return
        # ---- FI stub detection (observational signal, FI-specific) ----
        if not event_type or event_type == "ping":
            pass
        if payload.get("type") in {"response.completed", "response.incomplete"}:
            state["finish_reason"] = str(
                payload.get("response", {}).get("status") or "completed"
            ) if isinstance(payload.get("response"), dict) else "completed"
        usage = payload.get("usage")
        if isinstance(usage, dict):
            input_value = usage.get("input_tokens", usage.get("prompt_tokens"))
            output_value = usage.get("output_tokens", usage.get("completion_tokens"))
            from gateway.usage import normalize_cache_telemetry
            cache = normalize_cache_telemetry(usage, provider="freeinference")
            cached = cache.read_tokens
            yield StreamEvent(
                kind=StreamEventKind.USAGE,
                usage=ProviderUsage(
                    input_tokens=_reported_or_none(input_value),
                    output_tokens=_reported_or_none(output_value),
                    cached_input_tokens=(
                        TokenCount(cached, UsageProvenance.REPORTED)
                        if cached is not None else None
                    ),
                    cache_read_tokens=(
                        TokenCount(cached, UsageProvenance.REPORTED)
                        if cached is not None else None
                    ),
                    cache_write_tokens=(
                        TokenCount(cache.write_tokens, UsageProvenance.REPORTED)
                        if cache.write_tokens is not None else None
                    ),
                    cache_telemetry=cache,
                    raw=dict(usage),
                ),
            )
        # OpenAI-family delta frames
        choices = payload.get("choices")
        if isinstance(choices, list):
            for choice in choices:
                if not isinstance(choice, dict):
                    continue
                delta = choice.get("delta")
                if isinstance(delta, dict):
                    reasoning = delta.get("reasoning_content") or delta.get("reasoning")
                    if isinstance(reasoning, str) and reasoning:
                        yield StreamEvent(
                            kind=StreamEventKind.REASONING_DELTA, text=reasoning
                        )
                    content = delta.get("content")
                    if isinstance(content, str) and content:
                        self._observe_text(content)
                        yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=content)
                    for call in delta.get("tool_calls") or []:
                        if isinstance(call, dict):
                            function = call.get("function") or {}
                            yield StreamEvent(
                                kind=StreamEventKind.TOOL_CALL_DELTA,
                                tool_name=str(function.get("name") or ""),
                                tool_arguments=str(function.get("arguments") or ""),
                            )
                reason = choice.get("finish_reason")
                if reason:
                    state["finish_reason"] = str(reason)
            return
        # Anthropic-family frames
        if event_type == "content_block_delta":
            delta = payload.get("delta")
            if isinstance(delta, dict):
                delta_type = str(delta.get("type") or "")
                if delta_type == "text_delta" and isinstance(delta.get("text"), str):
                    self._observe_text(delta["text"])
                    yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=delta["text"])
                elif delta_type == "thinking_delta" and isinstance(delta.get("thinking"), str):
                    yield StreamEvent(
                        kind=StreamEventKind.REASONING_DELTA, text=delta["thinking"]
                    )
                elif delta_type == "input_json_delta":
                    yield StreamEvent(
                        kind=StreamEventKind.TOOL_CALL_DELTA,
                        tool_name=str(state.get("pending_tool_name") or ""),
                        tool_arguments=str(delta.get("partial_json") or ""),
                    )
            return
        if event_type == "content_block_start":
            block = payload.get("content_block")
            if isinstance(block, dict) and block.get("type") == "tool_use":
                state["pending_tool_name"] = str(block.get("name") or "")
            return
        if event_type == "message_delta":
            delta = payload.get("delta")
            if isinstance(delta, dict) and delta.get("stop_reason"):
                state["stop_reason"] = str(delta["stop_reason"])
            return
        # Responses-family typed events
        if event_type == "response.output_text.delta":
            delta = payload.get("delta")
            if isinstance(delta, str) and delta:
                self._observe_text(delta)
                yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=delta)
            return
        if event_type == "response.output_item.added":
            item = payload.get("item")
            if isinstance(item, dict) and item.get("type") in {
                    "function_call", "custom_tool_call"}:
                item_id = str(item.get("id") or "")
                name = str(item.get("name") or "")
                if item_id:
                    state.setdefault("response_function_names", {})[
                        item_id] = name
                yield StreamEvent(
                    kind=StreamEventKind.TOOL_CALL_DELTA,
                    tool_name=name,
                    tool_arguments=str(item.get("arguments") or ""),
                )
            return
        if event_type == "response.function_call_arguments.delta":
            item_id = str(payload.get("item_id") or "")
            names = state.get("response_function_names") or {}
            yield StreamEvent(
                kind=StreamEventKind.TOOL_CALL_DELTA,
                tool_name=str(names.get(item_id) or ""),
                tool_arguments=str(payload.get("delta") or ""),
            )

    def _observe_text(self, text: str) -> None:
        lowered = text.lower()
        for phrase in STUB_WARMUP_PHRASES:
            if phrase in lowered:
                self.adaptive_signals.stub_warmup_detected = True
                self.adaptive_signals.stub_text_length += len(text)
                return

    def adaptive_signal_snapshot(self) -> Dict[str, Any]:
        """FI-only: read the adaptive-concurrency signals collected so far."""
        signals = self.adaptive_signals
        return {
            "stub_warmup_detected": signals.stub_warmup_detected,
            "stub_text_length": signals.stub_text_length,
            "route_exhausted": signals.route_exhausted,
            "edge_rejection": signals.edge_rejection,
            "rate_limit_scope": signals.rate_limit_scope,
        }

    def is_warmup_stub_text(self, text: str) -> bool:
        """FI-only: whether a completed output is a warmup stub phrase."""
        lowered = (text or "").lower()
        return any(phrase in lowered for phrase in STUB_WARMUP_PHRASES)

    def stub_evidence_of(self, text: str, *, tool_calls: int = 0,
                         provider_startup_signal: bool = False) -> str:
        """FI-only: evidence level for a completed output text.

        Delegates to the gateway's shared structural classifier over
        FI's own phrase list, so the adapter and the gateway cannot
        drift on what counts as a placeholder versus a quotation:
        CONFIRMED (bare/short/unquoted/low-diversity), SUSPECTED
        (quoted, code-fenced, diverse, or tool-bearing), or NONE.
        Observational only -- never control authority here.
        """
        try:
            from gateway.streaming import stub_evidence_for
            return stub_evidence_for(
                text, tool_calls=tool_calls,
                provider_startup_signal=provider_startup_signal,
                phrases=STUB_WARMUP_PHRASES)
        except Exception:
            lowered = str(text or "").lower()
            if any(phrase in lowered for phrase in STUB_WARMUP_PHRASES):
                return "suspected"
            return "none"
