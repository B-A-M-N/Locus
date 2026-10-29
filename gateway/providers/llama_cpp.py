"""llama.cpp server adapter.

The llama.cpp ``server`` speaks OpenAI-compatible-shaped endpoints
(``/v1/chat/completions``, ``/v1/completions``, ``/v1/models``) with its own
quirks, which this adapter owns rather than inheriting:

  - NO auth header: the server is local and rejects/ignores credentials; an
    adapter that forwarded ``Authorization: Bearer`` would be wrong;
  - its error shape is a plain JSON object ``{"error": {"message": ...,
    "type": "..."}}`` (older builds emit a bare string ``{"error": ...}``) --
    not OpenAI's nested ``error.code`` taxonomy;
  - llama.cpp's slot/save-state and generation settings are extras; features
    it lacks (structured output via ``response_format`` on many builds,
    multimodal input) are refused, not silently dropped;
  - the stream is OpenAI-style SSE terminated by ``data: [DONE]``.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterator, Mapping, Optional, Tuple

from gateway.providers.base import (
    FEATURE_MULTIMODAL,
    FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT,
    FEATURE_TOOLS,
    FEATURE_USAGE_IN_STREAM,
    AdapterCapabilitiesError,
    AuthScheme,
    CanonicalRequest,
    FramedStreamAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    ProviderUsage,
    StreamEvent,
    StreamEventKind,
    TokenCount,
    TranslationMode,
    UsageProvenance,
    check_feature_request,
    decode_json_body,
    join_upstream_url,
    sanitize_client_headers,
    serialize_json,
    usage_block_from,
)

CHAT_COMPLETIONS_PATH = "/v1/chat/completions"
COMPLETIONS_PATH = "/v1/completions"
MODELS_PATH = "/v1/models"
DONE_SENTINEL = "data: [DONE]"


@dataclass(frozen=True)
class LlamaCppConfig:
    supports_tools: bool = True
    supports_structured_output: bool = True
    context_window: Optional[int] = None


class LlamaCppAdapter(FramedStreamAdapter):
    """llama.cpp server: OpenAI-shaped endpoints, no auth, llama.cpp errors."""

    name = "llama_cpp"

    def __init__(self, config: Optional[LlamaCppConfig] = None) -> None:
        self.config = config or LlamaCppConfig()

    # -- capabilities -------------------------------------------------------

    def capabilities(self) -> ProviderCapabilities:
        cfg = self.config
        features = {FEATURE_STREAMING, FEATURE_USAGE_IN_STREAM}
        if cfg.supports_tools:
            features.add(FEATURE_TOOLS)
        if cfg.supports_structured_output:
            features.add(FEATURE_STRUCTURED_OUTPUT)
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="llamacpp-openai-shape",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.NONE,
            features=frozenset(features),
            stream_terminal_kinds=(DONE_SENTINEL,),
            context_window=cfg.context_window,
            extras={
                "endpoint_path": CHAT_COMPLETIONS_PATH,
                "quirks": ("no-auth", "llamacpp-error-shape"),
            },
        )

    # -- request -------------------------------------------------------------

    def build_request(
        self,
        request: CanonicalRequest,
        target: ProviderTarget,
        credential: ProviderCredential,
    ) -> ProviderRequest:
        check_feature_request(self.capabilities(), request)
        if request.endpoint == "models":
            return ProviderRequest(
                "GET", join_upstream_url(target.base_url, MODELS_PATH),
                self._headers(), b"",
            )
        if request.endpoint not in {"chat", "completion"}:
            raise AdapterCapabilitiesError(
                f"llama_cpp: unsupported endpoint intent {request.endpoint!r}"
            )
        payload = dict(request.payload)
        if not payload:
            raise AdapterCapabilitiesError(
                "llama_cpp: chat request carries no serializable payload"
            )
        if request.model and "model" not in payload:
            payload["model"] = request.model
        if request.stream:
            payload["stream"] = True
        if request.reasoning:
            raise AdapterCapabilitiesError(
                "llama_cpp: cannot preserve reasoning metadata",
                feature="reasoning",
            )
        body = serialize_json(payload)
        url = join_upstream_url(
            target.base_url,
            COMPLETIONS_PATH if request.endpoint == "completion" else CHAT_COMPLETIONS_PATH,
        )
        return ProviderRequest("POST", url, self._headers(len(body)), body)

    @staticmethod
    def _headers(body_length: int = 0) -> Dict[str, str]:
        # No Authorization and no x-api-key: llama.cpp is a local server.
        headers = sanitize_client_headers({})
        headers["Content-Type"] = "application/json"
        if body_length:
            headers["Content-Length"] = str(body_length)
        return headers

    # -- errors ---------------------------------------------------------------

    def classify_error(self, response: ProviderResponse) -> Optional[ProviderError]:
        status = response.status
        if 200 <= status < 300:
            if response.is_sse or response.stream is not None:
                return None
            payload = decode_json_body(response)
            if not isinstance(payload, dict):
                return ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="llama.cpp 200 body is not a JSON object",
                    status=status,
                )
            if (
                "choices" not in payload and "content" not in payload
                and "data" not in payload and "usage" not in payload
            ):
                return ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="llama.cpp 200 body does not match its declared shape",
                    status=status,
                    raw=payload,
                )
            return None
        message = ""
        code = ""
        raw: Any = None
        payload = decode_json_body(response)
        if isinstance(payload, dict):
            raw = payload
            error = payload.get("error")
            if isinstance(error, dict):
                message = str(error.get("message") or "")
                code = str(error.get("type") or "")
            elif error is not None:
                # Older llama.cpp builds emit a bare-string error.
                message = str(error)
            elif "message" in payload:
                message = str(payload.get("message") or "")
        common = {
            "status": status, "provider_code": code, "message": message, "raw": raw,
        }
        if status == 429 or "rate limit" in message.lower():
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED, **common)
        if status == 503:
            # llama.cpp reports slot exhaustion / loading models as 503.
            return ProviderError(kind=ProviderErrorKind.OVERLOAD, **common)
        if status in (500, 502, 504):
            return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE, **common)
        if status == 404 and "model" in message.lower():
            return ProviderError(kind=ProviderErrorKind.INVALID_REQUEST, **common)
        if 400 <= status < 500:
            return ProviderError(kind=ProviderErrorKind.INVALID_REQUEST, **common)
        return ProviderError(kind=ProviderErrorKind.UNKNOWN, **common)

    # -- usage ----------------------------------------------------------------

    def parse_usage(
        self,
        response: ProviderResponse,
        *,
        request: Optional[CanonicalRequest] = None,
        request_body: bytes = b"",
    ) -> ProviderUsage:
        usage = usage_block_from(response)
        if usage is None:
            return ProviderUsage(
                input_tokens=TokenCount(
                    (max(1, len(request_body) // 4) if request_body else 0),
                    UsageProvenance.ESTIMATED,
                ),
                output_tokens=TokenCount(0, UsageProvenance.ESTIMATED),
                model=(request.model if request else ""),
                raw={},
            )
        input_value = usage.get("prompt_tokens")
        output_value = usage.get("completion_tokens")
        input_count = input_value if isinstance(input_value, int) else None
        output_count = output_value if isinstance(output_value, int) else None
        return ProviderUsage(
            input_tokens=TokenCount(
                input_count if input_count is not None else (
                    max(1, len(request_body) // 4) if request_body else 0
                ),
                UsageProvenance.REPORTED if input_count is not None else UsageProvenance.ESTIMATED,
            ),
            output_tokens=TokenCount(
                output_count if output_count is not None else 0,
                UsageProvenance.REPORTED if output_count is not None else UsageProvenance.ESTIMATED,
            ),
            model=(request.model if request else ""),
            raw=dict(usage),
        )

    # -- streaming -------------------------------------------------------------

    def stream_terminal_kinds(self) -> Tuple[str, ...]:
        return (DONE_SENTINEL,)

    def _interpret_frame(
        self, decoded: Dict[str, Any], state: Dict[str, Any]
    ) -> Iterator[StreamEvent]:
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
        if payload.get("error") is not None:
            error = payload["error"]
            message = str(error.get("message") or "") if isinstance(error, dict) else str(error)
            yield StreamEvent(
                kind=StreamEventKind.ERROR,
                error=ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message=message or "in-stream error event",
                ),
            )
            return
        if payload.get("stopped_eos") or payload.get("stopped_word"):
            state["finish_reason"] = "stop"
        content = payload.get("content")
        if isinstance(content, str) and content:
            yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=content)
        choices = payload.get("choices")
        if not isinstance(choices, list):
            return
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            delta = choice.get("delta")
            if isinstance(delta, dict):
                text = delta.get("content")
                if isinstance(text, str) and text:
                    yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=text)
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

