"""Native OpenAI adapter.

Distinct from the generic compatible adapter in three ways:

1. It speaks OpenAI's OWN current surfaces: ``/v1/responses`` for chat-shaped
   work (with ``/v1/chat/completions`` available as an explicit fallback
   mode) and ``/v1/models`` -- never a third-party approximation of them.
2. Its stream vocabulary is OpenAI Responses' typed events
   (``response.output_text.delta``, ``response.completed``, ...) with the
   chat-completions ``data: [DONE]`` sentinel recognized ONLY in
   chat-completions mode. Terminal detection is mode-owned.
3. Usage is OpenAI's own shape, including ``prompt_tokens_details.cached_tokens``
   and the Responses API's ``input_tokens``/``output_tokens`` forms.

Auth is always ``Authorization: Bearer <secret>``.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Generator, Iterable, Iterator, Mapping, Optional, Tuple

from gateway.providers.base import (
    FEATURE_MULTIMODAL,
    FEATURE_REASONING,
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
    extract_retry_after,
    join_upstream_url,
    resolve_outbound_credential_headers,
    serialize_json,
    usage_block_from,
)
from gateway.providers.openai_compatible import _nested_cached_tokens
from gateway.providers.types import FEATURE_NATIVE_BATCH

RESPONSES_PATH = "/v1/responses"
CHAT_COMPLETIONS_PATH = "/v1/chat/completions"
MODELS_PATH = "/v1/models"
DONE_SENTINEL = "data: [DONE]"

RESPONSES_TERMINAL_EVENTS = (
    "response.completed",
    "response.incomplete",
    "response.failed",
)


@dataclass(frozen=True)
class OpenAINativeConfig:
    """``surface`` selects the protocol variant this adapter instance speaks."""

    surface: str = "responses"          # "responses" | "chat_completions"
    context_window: Optional[int] = None
    supports_reasoning: bool = True


class OpenAIAdapter(FramedStreamAdapter):
    """Native OpenAI: Bearer auth, Responses/ChatCompletions surfaces, typed
    Responses stream events."""

    name = "openai"

    def __init__(self, config: Optional[OpenAINativeConfig] = None) -> None:
        self.config = config or OpenAINativeConfig()
        if self.config.surface not in {"responses", "chat_completions"}:
            raise ValueError(
                f"openai: unknown surface {self.config.surface!r}; "
                "expected 'responses' or 'chat_completions'"
            )
        if self.config.surface == "chat_completions":
            # Delegate frame interpretation to the shared chat-completions
            # parser, but keep this adapter's identity and auth ownership.
            from gateway.providers.openai_compatible import OpenAICompatibleAdapter
            self._chat = OpenAICompatibleAdapter()
        else:
            self._chat = None

    # -- capabilities -------------------------------------------------------

    def capabilities(self) -> ProviderCapabilities:
        if self._chat is not None:
            caps = self._chat.capabilities()
            return ProviderCapabilities(
                provider=self.name,
                protocol_family="openai-chat-completions",
                translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
                auth_scheme=AuthScheme.BEARER,
                features=frozenset(set(caps.features) | {FEATURE_NATIVE_BATCH}),
                stream_terminal_kinds=(DONE_SENTINEL,),
                context_window=self.config.context_window,
                extras={"surface": "chat_completions"},
            )
        features = {
            FEATURE_TOOLS,
            FEATURE_STRUCTURED_OUTPUT,
            FEATURE_STREAMING,
            FEATURE_MULTIMODAL,
            FEATURE_USAGE_IN_STREAM,
            FEATURE_NATIVE_BATCH,
        }
        if self.config.supports_reasoning:
            features.add(FEATURE_REASONING)
        # Native batch delegation IS declared (FEATURE_NATIVE_BATCH): the
        # OpenAI native batch executor (Files -> Batches) is capability-gated
        # here and remains default-off until the operator allowlists the
        # provider and an executor is explicitly constructed.
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="openai-responses",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(features),
            stream_terminal_kinds=RESPONSES_TERMINAL_EVENTS,
            context_window=self.config.context_window,
            extras={"surface": "responses"},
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
            url = join_upstream_url(target.base_url, MODELS_PATH)
            return ProviderRequest(
                "GET",
                url,
                self._headers(target, credential, client_headers=request.client_headers),
                b"",
            )
        if self._chat is not None:
            return self._chat.build_request(request, target, credential)
        if request.endpoint not in {"chat", "completion", "responses"}:
            raise AdapterCapabilitiesError(
                f"openai: unsupported endpoint intent {request.endpoint!r}"
            )
        url = join_upstream_url(target.base_url, RESPONSES_PATH)
        payload = dict(request.payload)
        if not payload:
            raise AdapterCapabilitiesError(
                "openai: responses request carries no serializable payload"
            )
        if request.model and "model" not in payload:
            payload["model"] = request.model
        if request.stream:
            payload["stream"] = True
        if request.reasoning and "reasoning" not in payload:
            payload["reasoning"] = dict(request.reasoning)
        if request.response_format:
            self._apply_response_format(payload, request.response_format)
        body = serialize_json(payload)
        return ProviderRequest(
            "POST",
            url,
            self._headers(target, credential, body, client_headers=request.client_headers),
            body,
        )

    @staticmethod
    def _apply_response_format(payload: Dict[str, Any], response_format: Mapping[str, Any]) -> None:
        # Responses API: text.format replaces chat-completions' response_format.
        text = payload.get("text")
        text = dict(text) if isinstance(text, dict) else {}
        text["format"] = dict(response_format)
        payload["text"] = text

    def _headers(
        self,
        target: ProviderTarget,
        credential: ProviderCredential,
        body: bytes = b"",
        client_headers: Optional[Mapping[str, str]] = None,
    ) -> Dict[str, str]:
        # Endpoint registry credential policy enforces that only
        # registered inference endpoints may carry a provider credential.
        headers = resolve_outbound_credential_headers(
            scheme="bearer",
            client_headers=client_headers,
            credential_secret=credential.secret,
            body_length=len(body),
            adapter_name="openai",
            managed_route=getattr(credential, "managed_route", False),
            endpoint_credential_policy=getattr(credential, "endpoint_credential_policy", None),
        )
        headers["Content-Type"] = "application/json"
        return headers

    # -- errors ---------------------------------------------------------------

    def classify_error(self, response: ProviderResponse) -> Optional[ProviderError]:
        if self._chat is not None:
            return self._chat.classify_error(response)
        status = response.status
        if 200 <= status < 300:
            if response.is_sse or response.stream is not None:
                return None
            payload = decode_json_body(response)
            if not isinstance(payload, dict) or (
                "object" not in payload
                and "output" not in payload
                and "data" not in payload
                and "usage" not in payload
            ):
                return ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="OpenAI 200 body does not match the Responses API shape",
                    status=status,
                )
            return None
        payload = decode_json_body(response)
        code = ""
        message = ""
        if isinstance(payload, dict):
            error = payload.get("error")
            if isinstance(error, dict):
                code = str(error.get("code") or error.get("type") or "")
                message = str(error.get("message") or "")
        lowered = (code + " " + message).lower()
        common = {
            "status": status,
            "provider_code": code,
            "raw": payload if isinstance(payload, dict) else None,
            "retry_after": extract_retry_after(response.headers),
        }
        if status == 401 or "invalid_api_key" in lowered or "incorrect api key" in lowered:
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE, message=message, **common)
        if ("insufficient_quota" in lowered or "quota" in lowered and "exceed" in lowered
                or status == 402 or "billing" in lowered or "credit balance" in lowered
                or "spend limit" in lowered):
            return ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED, message=message, **common)
        if status == 429 or "rate limit" in lowered:
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED, message=message, **common)
        if status == 529 or "overloaded" in lowered:
            return ProviderError(kind=ProviderErrorKind.OVERLOAD, message=message, **common)
        if status in (500, 502, 503, 504):
            return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE, message=message, **common)
        if 400 <= status < 500:
            return ProviderError(kind=ProviderErrorKind.INVALID_REQUEST, message=message, **common)
        return ProviderError(kind=ProviderErrorKind.UNKNOWN, message=message, **common)

    # -- usage ----------------------------------------------------------------

    def parse_usage(
        self,
        response: ProviderResponse,
        *,
        request: Optional[CanonicalRequest] = None,
        request_body: bytes = b"",
    ) -> ProviderUsage:
        if self._chat is not None:
            return self._chat.parse_usage(response, request=request, request_body=request_body)
        usage = usage_block_from(response)
        if usage is None:
            return ProviderUsage(
                input_tokens=TokenCount(self._estimate(request_body), UsageProvenance.ESTIMATED),
                output_tokens=TokenCount(0, UsageProvenance.ESTIMATED),
                model=(request.model if request else ""),
                raw={},
            )
        input_value = usage.get("input_tokens", usage.get("prompt_tokens"))
        output_value = usage.get("output_tokens", usage.get("completion_tokens"))
        input_count = input_value if isinstance(input_value, int) else None
        output_count = output_value if isinstance(output_value, int) else None
        from gateway.usage import normalize_cache_telemetry
        cache = normalize_cache_telemetry(usage, provider=self.name)
        cached = cache.read_tokens
        return ProviderUsage(
            input_tokens=TokenCount(
                input_count if input_count is not None else self._estimate(request_body),
                UsageProvenance.REPORTED if input_count is not None else UsageProvenance.ESTIMATED,
            ),
            output_tokens=TokenCount(
                output_count if output_count is not None else 0,
                UsageProvenance.REPORTED if output_count is not None else UsageProvenance.ESTIMATED,
            ),
            cached_input_tokens=(
                TokenCount(cached, UsageProvenance.REPORTED) if cached is not None else None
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
            model=(request.model if request else ""),
            raw=dict(usage),
        )

    @staticmethod
    def _estimate(request_body: bytes) -> int:
        if not request_body:
            return 0
        return max(1, len(request_body) // 4)

    # -- streaming -------------------------------------------------------------

    def stream_terminal_kinds(self) -> Tuple[str, ...]:
        if self._chat is not None:
            return (DONE_SENTINEL,)
        return RESPONSES_TERMINAL_EVENTS

    def _interpret_frame(
        self, decoded: Dict[str, Any], state: Dict[str, Any]
    ) -> Iterator[StreamEvent]:
        if self._chat is not None:
            yield from self._chat._interpret_frame(decoded, state)
            return
        payload = decoded.get("json", decoded)
        if not isinstance(payload, dict):
            return
        event_type = str(payload.get("type") or decoded.get("event") or "")
        if event_type in RESPONSES_TERMINAL_EVENTS:
            response = payload.get("response")
            usage = None
            finish = ""
            incomplete_reason = ""
            if isinstance(response, dict):
                usage = self._usage_from(response.get("usage"))
                status = str(response.get("status") or "")
                finish = "incomplete" if event_type == "response.incomplete" else status
                if event_type == "response.incomplete":
                    incomplete_details = response.get("incomplete_details")
                    reason = (incomplete_details.get("reason")
                              if isinstance(incomplete_details, dict) else "")
                    incomplete_reason = (
                        str(reason) if reason in {
                            "max_output_tokens", "content_filter"}
                        else "unknown")
            if usage is None:
                usage = self._usage_from(payload.get("usage"))
            if usage is not None:
                yield StreamEvent(kind=StreamEventKind.USAGE, usage=usage)
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                terminal_kind=event_type,
                finish_reason=finish,
                incomplete=(event_type in {
                    "response.failed", "response.incomplete"}),
                detail=incomplete_reason,
            )
            return
        if event_type == "response.output_text.delta":
            delta = payload.get("delta")
            if isinstance(delta, str) and delta:
                yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=delta)
            return
        if event_type == "response.reasoning_summary_text.delta":
            delta = payload.get("delta")
            if isinstance(delta, str) and delta:
                yield StreamEvent(kind=StreamEventKind.REASONING_DELTA, text=delta)
            return
        if event_type == "response.output_item.added":
            item = payload.get("item")
            if isinstance(item, dict) and item.get("type") in {
                "function_call", "custom_tool_call"
            }:
                yield StreamEvent(
                    kind=StreamEventKind.TOOL_CALL_DELTA,
                    tool_name=str(item.get("name") or ""),
                    tool_arguments=str(item.get("arguments") or ""),
                )
            return
        if event_type == "error" or payload.get("error") is not None:
            error = payload.get("error")
            message = str(error.get("message") or "") if isinstance(error, dict) else event_type
            yield StreamEvent(
                kind=StreamEventKind.ERROR,
                error=ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message=message or "in-stream error event",
                ),
            )
            return
        if event_type == "response.output_text.annotation.added":
            return  # annotations carry no text/tool/terminal semantics here
        if not event_type:
            # A data frame with no type field and no recognized payload is not
            # part of the declared Responses shape.
            yield StreamEvent(
                kind=StreamEventKind.ERROR,
                error=ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="SSE frame without a Responses event type",
                ),
            )

    @staticmethod
    def _usage_from(node: Any) -> Optional[ProviderUsage]:
        if not isinstance(node, dict):
            return None
        input_value = node.get("input_tokens", node.get("prompt_tokens"))
        output_value = node.get("output_tokens", node.get("completion_tokens"))
        from gateway.usage import normalize_cache_telemetry
        cache = normalize_cache_telemetry(node, provider="openai")
        cached = cache.read_tokens
        return ProviderUsage(
            input_tokens=(
                TokenCount(int(input_value), UsageProvenance.REPORTED)
                if isinstance(input_value, int) and not isinstance(input_value, bool)
                else None
            ),
            output_tokens=(
                TokenCount(int(output_value), UsageProvenance.REPORTED)
                if isinstance(output_value, int) and not isinstance(output_value, bool)
                else None
            ),
            cached_input_tokens=(
                TokenCount(cached, UsageProvenance.REPORTED) if cached is not None else None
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
            raw=dict(node),
        )
