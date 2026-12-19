"""OpenCode Console endpoint and protocol integration.

The Console selects the upstream protocol from the endpoint path. Locus keeps
the inbound wire format intact and delegates OpenAI Chat, Responses, and
Anthropic parsing to their existing adapters. Gemini uses native model-in-path
dispatch and usage mapping.
"""
from __future__ import annotations

from dataclasses import replace
from typing import Any, Dict, Iterable, Iterator
from urllib.parse import quote

from gateway.providers.base import (
    AdapterCapabilitiesError,
    CanonicalRequest,
    FramedStreamAdapter,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    check_feature_request,
    decode_json_body,
    extract_retry_after,
    resolve_outbound_credential_headers,
    serialize_json,
)
from gateway.providers.anthropic import AnthropicAdapter
from gateway.providers.opencode_usage import (
    attach_opencode_usage as _attach_opencode_usage,
    gemini_stream_usage,
    parse_opencode_usage,
    protocol_parsers as _parsers,
    with_opencode_cache as _with_opencode_cache,
)
from gateway.providers.types import StreamEvent, StreamEventKind

_PATHS = {
    "chat": "/openai/v1/chat/completions",
    "embeddings": "/openai/v1/embeddings",
    "responses": "/openai/v1/responses",
    "messages": "/anthropic/v1/messages",
    "gemini": "/google/v1beta/models/",
    "models": "/v1/models",
    "systemone": "/systemone/v1/systemone",
    "decisions": "/openai/v1/decisions",
}
_LEGACY_PATHS = {
    "chat": "/chat/completions",
    "responses": "/responses",
    "messages": "/messages",
    "models": "/models",
}
OPENCODE_TERMINAL_KINDS = (
    "[DONE]", "response.completed", "response.incomplete",
    "response.failed", "message_stop", "gemini.completed",
    "gemini.incomplete",
)
_LOCUS_USER_AGENT = "Locus/1.0.0"


def endpoint_url(request: CanonicalRequest, base_url: str) -> str:
    """Build a Console URL, retaining explicitly configured legacy profiles."""
    endpoint = str(request.endpoint or "")
    normalized = base_url.rstrip("/")
    legacy_profile = normalized in {
        "https://opencode.ai/zen/v1",
        "https://opencode.ai/zen/go/v1",
    }
    if endpoint == "gemini":
        if legacy_profile:
            raise AdapterCapabilitiesError(
                "OpenCode Gemini requires the current Console endpoint profile")
        model = str(request.model or "")
        if not model or len(model) > 256:
            raise AdapterCapabilitiesError(
                "OpenCode Gemini requires a bounded model identity")
        method = "streamGenerateContent" if request.stream else "generateContent"
        return (normalized + _PATHS["gemini"] + quote(model, safe="-._")
                + ":" + method)
    paths = _LEGACY_PATHS if legacy_profile else _PATHS
    path = paths.get(endpoint)
    if path is None:
        raise AdapterCapabilitiesError(
            f"OpenCode: unsupported endpoint intent {endpoint!r}")
    return base_url.rstrip("/") + path


def build_opencode_request(adapter, request, target, credential):
    """Serialize one native endpoint request and attach managed Bearer auth."""
    check_feature_request(adapter.capabilities(), request)
    if request.endpoint not in _PATHS:
        raise AdapterCapabilitiesError(
            f"{adapter.name}: unsupported endpoint intent {request.endpoint!r}")
    payload = dict(request.payload or {})
    if request.endpoint == "models":
        method, body = "GET", b""
    else:
        if request.endpoint == "embeddings" and request.stream:
            raise AdapterCapabilitiesError(
                f"{adapter.name}: embeddings do not support streaming")
        if not payload:
            raise AdapterCapabilitiesError(
                f"{adapter.name}: request carries no serializable payload")
        if request.endpoint != "gemini" and request.model and "model" not in payload:
            payload["model"] = request.model
        if request.stream and request.endpoint != "gemini":
            payload["stream"] = True
        if request.tools and "tools" not in payload:
            payload["tools"] = [dict(tool) for tool in request.tools]
        if request.response_format and request.endpoint in {"chat", "completion"}:
            payload.setdefault("response_format", dict(request.response_format))
        body = serialize_json(payload)
        method = "POST"

    headers = resolve_outbound_credential_headers(
        scheme="bearer",
        client_headers=request.client_headers,
        credential_secret=credential.secret,
        body_length=len(body),
        extra_headers=target.extra_headers,
        adapter_name=adapter.name,
        managed_route=getattr(credential, "managed_route", False),
        endpoint_credential_policy=getattr(
            credential, "endpoint_credential_policy", None),
    )
    if not any(str(name).lower() == "user-agent" for name in headers):
        headers["User-Agent"] = _LOCUS_USER_AGENT
    headers["Accept"] = "text/event-stream" if request.stream else "application/json"
    if request.endpoint == "messages":
        headers["anthropic-version"] = AnthropicAdapter().anthropic_version
    else:
        headers["Content-Type"] = "application/json"

    extra = getattr(request, "extra", None) or {}
    session_id = str(extra.get("opencode_session_id") or "")
    if (adapter.name == "opencode_go"
            and request.endpoint not in {
                "models", "embeddings", "decisions", "systemone",
            }
            and not session_id):
        raise AdapterCapabilitiesError(
            "opencode_go requires a validated session identity")
    if session_id:
        headers["x-opencode-session"] = session_id
    return ProviderRequest(
        method, endpoint_url(request, adapter._effective_base(target)),
        headers, body)


def _is_success_shape(response: ProviderResponse) -> bool:
    if response.is_sse or response.stream is not None:
        return True
    payload = decode_json_body(response)
    if not isinstance(payload, dict):
        return False
    if payload.get("type") == "message" and isinstance(payload.get("content"), list):
        return True
    if ("choices" in payload or "data" in payload or "usage" in payload
            or "candidates" in payload or "usageMetadata" in payload
            or "output" in payload or str(payload.get("object", "")).startswith("response")):
        return True
    return False


def classify_opencode_response(adapter, response: ProviderResponse):
    """Normalize mixed Console responses without assuming one wire protocol."""
    status = response.status
    if 200 <= status < 300:
        if _is_success_shape(response):
            return None
        return ProviderError(
            kind=ProviderErrorKind.PROTOCOL_VIOLATION,
            message=f"{adapter.name} returned an unknown success shape",
            status=status,
        )
    compat, _, _ = _parsers()
    error = compat.classify_error(response)
    if error is not None and status == 403:
        # An entitlement denial is terminal for this selected account. It is
        # never a signal to switch from Go to pay-as-you-go.
        return ProviderError(
            kind=ProviderErrorKind.INVALID_REQUEST,
            message=error.message or "OpenCode account is not entitled to this model",
            status=status,
            provider_code=error.provider_code,
            raw=error.raw,
            retry_after=extract_retry_after(response.headers),
        )
    return error


def _augment_opencode_cache_usage(decoded: Dict[str, Any]) -> Dict[str, Any]:
    """Expose Console cache counters to existing protocol usage parsers."""
    payload = decoded.get("json")
    if not isinstance(payload, dict):
        return decoded
    payload = dict(payload)
    usage = payload.get("usage")
    if usage is None and isinstance(payload.get("response"), dict):
        response = dict(payload["response"])
        usage = response.get("usage")
        if isinstance(usage, dict):
            response["usage"] = _with_opencode_cache(dict(usage))
            payload["response"] = response
    elif isinstance(usage, dict):
        payload["usage"] = _with_opencode_cache(dict(usage))
    result = dict(decoded)
    result["json"] = payload
    return result


def interpret_opencode_stream(chunks: Iterable[bytes]) -> Iterator[StreamEvent]:
    """Statelessly dispatch each SSE frame by its native event vocabulary."""
    dispatcher = _OpenCodeStreamDispatcher()
    yield from dispatcher.interpret_stream(chunks)


def _interpret_gemini_frame(payload: Dict[str, Any], state: Dict[str, Any]):
    """Map native Gemini candidate parts and terminal usage to shared events."""
    report = gemini_stream_usage(payload)
    if report is not None:
        yield StreamEvent(
            kind=StreamEventKind.USAGE,
            usage=_attach_opencode_usage(report, report.raw),
        )

    candidates = payload.get("candidates")
    if isinstance(candidates, list):
        for candidate in candidates:
            if not isinstance(candidate, dict):
                continue
            content = candidate.get("content")
            parts = content.get("parts") if isinstance(content, dict) else None
            if isinstance(parts, list):
                for part in parts:
                    if not isinstance(part, dict):
                        continue
                    text = part.get("text")
                    if isinstance(text, str) and text:
                        yield StreamEvent(
                            kind=(StreamEventKind.REASONING_DELTA
                                  if part.get("thought") is True
                                  else StreamEventKind.TEXT_DELTA),
                            text=text,
                        )
                    call = part.get("functionCall")
                    if isinstance(call, dict):
                        arguments = call.get("args")
                        if arguments is None:
                            arguments = {}
                        if not isinstance(arguments, dict):
                            yield StreamEvent(
                                kind=StreamEventKind.ERROR,
                                error=ProviderError(
                                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                                    message=("OpenCode Gemini functionCall.args "
                                             "must be an object"),
                                ),
                            )
                            return
                        try:
                            serialized = serialize_json(arguments)
                        except (TypeError, ValueError):
                            yield StreamEvent(
                                kind=StreamEventKind.ERROR,
                                error=ProviderError(
                                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                                    message=("OpenCode Gemini functionCall.args "
                                             "is not JSON serializable"),
                                ),
                            )
                            return
                        yield StreamEvent(
                            kind=StreamEventKind.TOOL_CALL_DELTA,
                            tool_name=str(call.get("name") or ""),
                            tool_arguments=serialized.decode("utf-8"),
                        )
            reason = str(candidate.get("finishReason") or "")
            if reason:
                state["finish_reason"] = reason
                complete = reason == "STOP"
                yield StreamEvent(
                    kind=StreamEventKind.TERMINAL,
                    terminal_kind=("gemini.completed" if complete
                                   else "gemini.incomplete"),
                    finish_reason=reason,
                    incomplete=not complete,
                )


class _OpenCodeStreamDispatcher(FramedStreamAdapter):
    """SSE dispatcher; protocol choice lives in each frame, never on an adapter."""

    def __init__(self):
        self._chat, self._responses, self._messages = _parsers()

    def capabilities(self):  # pragma: no cover - stream helper only
        return self._chat.capabilities()

    def build_request(self, request, target, credential):  # pragma: no cover
        raise NotImplementedError

    def classify_error(self, response):  # pragma: no cover
        raise NotImplementedError

    def parse_usage(self, response, *, request=None, request_body=b""):  # pragma: no cover
        raise NotImplementedError

    def stream_terminal_kinds(self):
        return OPENCODE_TERMINAL_KINDS

    def _interpret_frame(self, decoded: Dict[str, Any], state: Dict[str, Any]):
        decoded = _augment_opencode_cache_usage(decoded)
        event = str(decoded.get("event") or "")
        payload = decoded.get("json")
        kind = ""
        if isinstance(payload, dict):
            kind = str(payload.get("type") or "")
            if "candidates" in payload or "usageMetadata" in payload:
                yield from _interpret_gemini_frame(payload, state)
                return
        if event.startswith("response.") or kind.startswith("response."):
            parser = self._responses
        elif event in {"message_start", "content_block_start", "content_block_delta",
                       "content_block_stop", "message_delta", "message_stop", "error"} \
                or kind in {"message_start", "content_block_start", "content_block_delta",
                            "content_block_stop", "message_delta", "message_stop"}:
            parser = self._messages
        else:
            parser = self._chat
        for stream_event in parser._interpret_frame(decoded, state):
            usage = stream_event.usage
            if usage is not None:
                stream_event = replace(
                    stream_event, usage=_attach_opencode_usage(usage, usage.raw))
            yield stream_event
