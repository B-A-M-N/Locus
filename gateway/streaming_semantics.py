"""Provider-neutral SSE event semantics and output shape inspection."""
from __future__ import annotations

from typing import Any, List, Optional, Tuple

from gateway.guard import _RG
from gateway.streaming_sse import (
    _parse_sse_event, _sse_data_has_structured_json_error,
)


def _sse_terminal_result(event: bytes, endpoint: str) -> Tuple[Optional[str], Optional[str]]:
    parsed = _parse_sse_event(event)
    names = {parsed["event"]} if parsed["event"] else set()
    payload = parsed["json"]
    data = parsed["data"]
    # These provider endpoints use JSON objects for every SSE data event;
    # chat completions additionally allow the literal [DONE] sentinel.
    # Preserve framing of valid event-only/comment frames, but classify
    # malformed JSON and scalar/array JSON as protocol failure so a later
    # terminal marker cannot turn a corrupt stream into clean completion.
    structured_sse = any(path in endpoint for path in (
        "/v1/messages", "/v1/chat/completions", "/v1/responses",
    ))
    malformed_data = bool(
        structured_sse and _sse_data_has_structured_json_error(data, payload)
    )
    if isinstance(payload, dict):
        kind = payload.get("type") or payload.get("event")
        if kind:
            names.add(str(kind))
        response = payload.get("response")
        if isinstance(response, dict) and (response.get("status") or response.get("type")):
            names.add(str(response.get("status") or response.get("type")))
    short = {name.split(".", 1)[-1] for name in names}
    failed = bool({"failed", "error"} & short) or malformed_data
    completed = bool({"completed", "complete"} & short)
    if "/v1/messages" in endpoint:
        completed = completed or "message_stop" in names
        failed = failed or "error" in names
    if "/v1/chat/completions" in endpoint:
        completed = completed or parsed["data"] == "[DONE]" or (
            isinstance(payload, dict) and payload.get("finish_reason") is not None
        )
        failed = failed or isinstance(payload, dict) and payload.get("error") is not None
    return ("completed" if completed else None, "failed" if failed else None)


def _extract_output_text(payload: Any) -> str:
    """
    Assistant-visible text for a provider payload.

    Delegates to the shared adapter so gateway and library cannot drift on how
    provider output is located.
    """
    if isinstance(payload, dict):
        kind = str(payload.get("type") or "")
        delta = payload.get("delta")
        delta_kind = str(delta.get("type") or "") if isinstance(delta, dict) else ""
        if (kind.startswith("response.reasoning")
                or kind in {"reasoning", "reasoning_delta", "thinking", "thinking_delta"}
                or delta_kind in {"thinking_delta", "reasoning_delta", "signature_delta"}):
            return ""
    if _RG is not None:
        from runaway_guard.adapters.sse import extract_output_text as _extract
        return _extract(payload)
    texts: List[str] = []

    def walk(node: Any, depth: int = 0) -> None:
        if depth > 8:
            return
        if isinstance(node, str):
            texts.append(node)
            return
        if isinstance(node, list):
            for item in node:
                walk(item, depth + 1)
            return
        if not isinstance(node, dict):
            return
        direct = node.get("output_text")
        if isinstance(direct, str):
            texts.append(direct)
        # Text-carrying blocks (``{"type": "text_delta", "text": ...}``,
        # FI ``{"type": "output_text", "text": ...}``). The bridge reads
        # these when present; the fallback must see the same text or a
        # bridgeless deployment silently misses nested assistant
        # output (and nested warmup placeholders).
        value = node.get("text")
        if isinstance(value, str) and value:
            texts.append(value)
        for key in ("content", "output"):
            content = node.get(key)
            if isinstance(content, str) and content:
                texts.append(content)
            if isinstance(content, list):
                for block in content:
                    # Recurse: message blocks nest their text under a
                    # further ``content`` list (FI
                    # ``output[].content[].text``); a shallow
                    # ``block["text"]`` read alone misses it.
                    walk(block, depth + 1)
        for key in ("delta", "message", "response", "choices", "items"):
            if key in node:
                walk(node[key], depth + 1)

    walk(payload)
    return "\n".join(texts)


def _sse_has_assistant_output(event: bytes) -> bool:
    """Recognize output carried across provider SSE frames.

    Anthropic streams put text/tool blocks in earlier events and finish with a
    content-free ``message_stop``. The terminal frame alone therefore cannot
    establish that a long-context response was empty.
    """
    try:
        payload = _parse_sse_event(event)["json"]
    except Exception:
        return False
    if _extract_output_text(payload).strip():
        return True

    def has_text_delta(node: Any, depth: int = 0) -> bool:
        if depth > 8:
            return False
        if isinstance(node, list):
            return any(has_text_delta(item, depth + 1) for item in node)
        if not isinstance(node, dict):
            return False
        if (node.get("type") in {"text_delta", "output_text_delta"}
                and isinstance(node.get("text"), str)
                and bool(node["text"].strip())):
            return True
        return any(has_text_delta(value, depth + 1) for key, value in node.items()
                   if key in {"content", "content_block", "delta", "message",
                              "output", "response", "choices"})

    if has_text_delta(payload):
        return True

    return _payload_has_tool(payload)


def _sse_is_responses_start(event: bytes) -> bool:
    """Recognize a real, nonterminal OpenAI Responses start frame.

    Long-context providers can take a while before their first answer delta.
    A valid ``response.created`` event lets the client begin waiting for that
    answer without treating the start event as completed work.
    """
    try:
        payload = _parse_sse_event(event)["json"]
        response = payload.get("response")
        return (
            isinstance(payload, dict)
            and payload.get("type") == "response.created"
            and isinstance(response, dict)
            and bool(response.get("id"))
            and response.get("status") == "in_progress"
        )
    except Exception:
        return False


def _payload_has_tool(payload: Any) -> bool:
    """Whether a decoded SSE payload carries tool-call content.

    Shared by :func:`_sse_has_assistant_output` and the incremental
    stream evidence: one tool rule, not two that can drift.
    """

    def has_tool(node: Any, depth: int = 0) -> bool:
        if depth > 8:
            return False
        if isinstance(node, list):
            return any(has_tool(item, depth + 1) for item in node)
        if not isinstance(node, dict):
            return False
        if node.get("type") in {
                "tool_use", "function_call", "tool_call", "custom_tool_call",
                "response.function_call_arguments.delta",
                "response.function_call_arguments.done"}:
            return True
        if node.get("tool_calls"):
            return True
        return any(has_tool(value, depth + 1) for key, value in node.items()
                   if key in {"content", "content_block", "delta", "message",
                              "item", "output", "response", "choices"})

    try:
        return bool(has_tool(payload))
    except Exception:
        return False


def _payload_has_reasoning(payload: Any) -> bool:
    """Whether one provider frame contains a reasoning-only delta.

    This reports presence only; it never returns or retains reasoning text.
    """
    def has_reasoning(node: Any, depth: int = 0) -> bool:
        if depth > 8:
            return False
        if isinstance(node, list):
            return any(has_reasoning(item, depth + 1) for item in node)
        if not isinstance(node, dict):
            return False
        kind = str(node.get("type") or "").lower()
        if kind in {"reasoning", "reasoning_delta", "thinking",
                    "thinking_delta", "signature_delta"}:
            return True
        for key in ("reasoning_content", "reasoning"):
            value = node.get(key)
            if isinstance(value, str) and value:
                return True
        return any(has_reasoning(value, depth + 1)
                   for key, value in node.items()
                   if key in {"choices", "delta", "message", "content",
                              "response", "output", "items"})

    try:
        return has_reasoning(payload)
    except Exception:
        return False
