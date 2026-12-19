"""Native Anthropic adapter.

Owns Anthropic's Messages API specifics:
  - ``x-api-key`` auth plus the REQUIRED ``anthropic-version`` header;
  - the ``/v1/messages`` surface (``/v1/models`` for listing);
  - the Anthropic SSE vocabulary: ``message_start``, ``content_block_start``,
    ``content_block_delta`` (``text_delta`` / ``input_json_delta`` /
    ``thinking_delta``), ``content_block_stop``, ``message_delta`` (carries
    ``stop_reason`` and cumulative usage), ``message_stop`` -- the TERMINAL
    event -- and ``error`` events;
  - Anthropic's distinct usage shape: ``input_tokens``, ``output_tokens``,
    ``cache_read_input_tokens``, ``cache_creation_input_tokens``.

The terminal rule is Anthropic's own: a stream is complete only when a
``message_stop`` event arrives (or an ``error`` event fails it).
"""
from __future__ import annotations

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

from gateway.providers.types import FEATURE_NATIVE_BATCH

MESSAGES_PATH = "/v1/messages"
MODELS_PATH = "/v1/models"
ANTHROPIC_VERSION = "2023-06-01"
TERMINAL_EVENT = "message_stop"


class AnthropicAdapter(FramedStreamAdapter):
    """Native Anthropic Messages API adapter."""

    name = "anthropic"

    def __init__(
        self,
        *,
        anthropic_version: str = ANTHROPIC_VERSION,
        context_window: Optional[int] = None,
    ) -> None:
        self.anthropic_version = anthropic_version
        self._context_window = context_window

    # -- capabilities -------------------------------------------------------

    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="anthropic-messages",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.X_API_KEY,
            features=frozenset({
                FEATURE_TOOLS,
                FEATURE_STRUCTURED_OUTPUT,
                FEATURE_STREAMING,
                FEATURE_MULTIMODAL,
                FEATURE_REASONING,
                FEATURE_USAGE_IN_STREAM,
                FEATURE_NATIVE_BATCH,
            }),
            stream_terminal_kinds=(TERMINAL_EVENT,),
            context_window=self._context_window,
            extras={
                "anthropic_version": self.anthropic_version,
                "endpoint_path": MESSAGES_PATH,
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
                "GET",
                join_upstream_url(target.base_url, MODELS_PATH),
                self._headers(target, credential, client_headers=request.client_headers),
                b"",
            )
        if request.endpoint not in {"messages", "chat", "completion"}:
            raise AdapterCapabilitiesError(
                f"anthropic: unsupported endpoint intent {request.endpoint!r}"
            )
        payload = dict(request.payload)
        if not payload:
            raise AdapterCapabilitiesError(
                "anthropic: messages request carries no serializable payload"
            )
        if request.model and "model" not in payload:
            payload["model"] = request.model
        if request.stream:
            payload["stream"] = True
        if request.tools and "tools" not in payload:
            payload["tools"] = [dict(tool) for tool in request.tools]
        if request.response_format and "response_format" not in payload:
            # Anthropic has no response_format field; only a directly
            # expressible form may pass through untouched.
            fmt = request.response_format
            if not (isinstance(fmt, Mapping) and fmt.get("type") == "json_object"):
                raise AdapterCapabilitiesError(
                    "anthropic: cannot preserve this response_format shape; "
                    "Messages API has no equivalent field",
                    feature=FEATURE_STRUCTURED_OUTPUT,
                )
        body = serialize_json(payload)
        url = join_upstream_url(target.base_url, MESSAGES_PATH)
        return ProviderRequest(
            "POST",
            url,
            self._headers(target, credential, body, client_headers=request.client_headers),
            body,
        )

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
            scheme="x-api-key",
            client_headers=client_headers,
            credential_secret=credential.secret,
            body_length=len(body),
            adapter_name="anthropic",
            managed_route=getattr(credential, "managed_route", False),
            endpoint_credential_policy=getattr(credential, "endpoint_credential_policy", None),
        )
        headers["anthropic-version"] = self.anthropic_version
        headers["Content-Type"] = "application/json"
        return headers

    # -- errors ---------------------------------------------------------------

    def classify_error(self, response: ProviderResponse) -> Optional[ProviderError]:
        status = response.status
        if 200 <= status < 300:
            return self._classify_success_shape(response)
        return self._classify_error_body(status, response)

    def _classify_success_shape(
        self, response: ProviderResponse
    ) -> Optional[ProviderError]:
        if response.is_sse or response.stream is not None:
            return None
        payload = decode_json_body(response)
        if not isinstance(payload, dict):
            return ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message="Anthropic 200 body is not a JSON object",
                status=response.status,
            )
        if payload.get("type") != "message" or not isinstance(payload.get("content"), list):
            return ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message="Anthropic 200 body is not a Messages API message",
                status=response.status,
                raw=payload,
            )
        return None

    def _classify_error_body(
        self, status: int, response: ProviderResponse
    ) -> ProviderError:
        payload = decode_json_body(response)
        code = ""
        message = ""
        if isinstance(payload, dict):
            error = payload.get("error")
            if isinstance(error, dict):
                code = str(error.get("type") or "")
                message = str(error.get("message") or "")
        lowered = (code + " " + message).lower()
        common = {
            "status": status,
            "provider_code": code,
            "raw": payload if isinstance(payload, dict) else None,
            "retry_after": extract_retry_after(response.headers),
        }
        if code == "overloaded_error" or status == 529:
            return ProviderError(kind=ProviderErrorKind.OVERLOAD, message=message, **common)
        if status == 401 or code == "authentication_error" or "invalid x-api-key" in lowered:
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE, message=message, **common)
        if code == "permission_error":
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE, message=message, **common)
        if (code == "billing_error" or "insufficient_quota" in lowered
                or "quota" in lowered and "exceed" in lowered
                or "credit balance" in lowered
                or "spend limit" in lowered or status == 402):
            # Account spend exhaustion (Bifrost `quota`, LiteLLM billing):
            # explicit quota signal wins over a generic 429 so a spent
            # account suppresses its credential instead of riding the
            # rate-limit cooldown. Anthropic reports an empty credit
            # balance as a 400 and spend limits as 402/429.
            return ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED, message=message, **common)
        if status == 429 or code == "rate_limit_error" or "rate limit" in lowered:
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED, message=message, **common)
        if status == 529 or "overloaded" in lowered:
            return ProviderError(kind=ProviderErrorKind.OVERLOAD, message=message, **common)
        if status in (500, 502, 503, 504) or code == "api_error":
            return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE, message=message, **common)
        if 400 <= status < 500 or code in {"invalid_request_error", "not_found_error"}:
            return ProviderError(kind=ProviderErrorKind.INVALID_REQUEST, message=message, **common)
        return ProviderError(kind=ProviderErrorKind.UNKNOWN, message=message, **common)

    # -- usage ----------------------------------------------------------------

    @staticmethod
    def _estimate(request_body: bytes) -> int:
        if not request_body:
            return 0
        return max(1, len(request_body) // 4)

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
                input_tokens=TokenCount(self._estimate(request_body), UsageProvenance.ESTIMATED),
                output_tokens=TokenCount(0, UsageProvenance.ESTIMATED),
                model=(request.model if request else ""),
                raw={},
            )
        return self._usage_from_block(usage, request=request, request_body=request_body)

    @staticmethod
    def _usage_from_block(
        usage: Mapping[str, Any],
        *,
        request: Optional[CanonicalRequest] = None,
        request_body: bytes = b"",
    ) -> ProviderUsage:
        input_value = usage.get("input_tokens")
        output_value = usage.get("output_tokens")
        cache_read = usage.get("cache_read_input_tokens")
        cache_write = usage.get("cache_creation_input_tokens")
        input_count = input_value if isinstance(input_value, int) else None
        output_count = output_value if isinstance(output_value, int) else None
        estimate = max(1, len(request_body) // 4) if request_body else 0
        from gateway.usage import normalize_cache_telemetry
        cache = normalize_cache_telemetry(dict(usage), provider="anthropic")
        cache_read = cache.read_tokens
        cache_write = cache.write_tokens
        return ProviderUsage(
            input_tokens=TokenCount(
                input_count if input_count is not None else estimate,
                UsageProvenance.REPORTED if input_count is not None else UsageProvenance.ESTIMATED,
            ),
            output_tokens=TokenCount(
                output_count if output_count is not None else 0,
                UsageProvenance.REPORTED if output_count is not None else UsageProvenance.ESTIMATED,
            ),
            cached_input_tokens=(
                TokenCount(int(cache_read), UsageProvenance.REPORTED)
                if cache_read is not None else None
            ),
            cache_read_tokens=(
                TokenCount(int(cache_read), UsageProvenance.REPORTED)
                if cache_read is not None
                else None
            ),
            cache_write_tokens=(
                TokenCount(int(cache_write), UsageProvenance.REPORTED)
                if isinstance(cache_write, int) and not isinstance(cache_write, bool) and cache_write >= 0
                else None
            ),
            cache_telemetry=cache,
            model=(request.model if request else ""),
            raw=dict(usage),
        )

    # -- streaming -------------------------------------------------------------

    def stream_terminal_kinds(self) -> Tuple[str, ...]:
        return (TERMINAL_EVENT,)

    def _interpret_frame(
        self, decoded: Dict[str, Any], state: Dict[str, Any]
    ) -> Iterator[StreamEvent]:
        payload = decoded.get("json", decoded)
        if isinstance(payload, str):
            if payload.strip() == "event: message_stop":
                yield StreamEvent(kind=StreamEventKind.TERMINAL, terminal_kind=TERMINAL_EVENT)
            return
        if not isinstance(payload, dict):
            return
        event_type = str(payload.get("type") or decoded.get("event") or "")

        if event_type == TERMINAL_EVENT:
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                terminal_kind=TERMINAL_EVENT,
                finish_reason=str(state.get("stop_reason") or ""),
            )
            return
        if event_type == "error":
            error = payload.get("error")
            code = str(error.get("type") or "") if isinstance(error, dict) else ""
            message = str(error.get("message") or "") if isinstance(error, dict) else ""
            yield StreamEvent(
                kind=StreamEventKind.ERROR,
                error=ProviderError(
                    kind=(
                        ProviderErrorKind.OVERLOAD if code == "overloaded_error"
                        else ProviderErrorKind.PROTOCOL_VIOLATION
                    ),
                    message=message or "in-stream error event",
                    provider_code=code,
                ),
            )
            return
        if event_type == "message_start":
            message = payload.get("message")
            if isinstance(message, dict) and isinstance(message.get("usage"), dict):
                usage = self._usage_from_block(message["usage"])
                if usage.input_tokens is not None or usage.cached_input_tokens is not None:
                    yield StreamEvent(kind=StreamEventKind.USAGE, usage=usage)
            return
        if event_type == "content_block_delta":
            delta = payload.get("delta")
            if not isinstance(delta, dict):
                return
            delta_type = str(delta.get("type") or "")
            if delta_type == "text_delta" and isinstance(delta.get("text"), str):
                yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=delta["text"])
            elif delta_type == "thinking_delta" and isinstance(delta.get("thinking"), str):
                yield StreamEvent(kind=StreamEventKind.REASONING_DELTA, text=delta["thinking"])
            elif delta_type == "input_json_delta" and isinstance(delta.get("partial_json"), str):
                yield StreamEvent(
                    kind=StreamEventKind.TOOL_CALL_DELTA,
                    tool_name=str(state.get("pending_tool_name") or ""),
                    tool_arguments=delta["partial_json"],
                )
            return
        if event_type == "content_block_start":
            block = payload.get("content_block")
            if isinstance(block, dict) and block.get("type") == "tool_use":
                state["pending_tool_name"] = str(block.get("name") or "")
                yield StreamEvent(
                    kind=StreamEventKind.TOOL_CALL_DELTA,
                    tool_name=str(block.get("name") or ""),
                    tool_arguments="",
                )
            return
        if event_type == "content_block_stop":
            state.pop("pending_tool_name", None)
            return
        if event_type == "message_delta":
            delta = payload.get("delta")
            if isinstance(delta, dict) and delta.get("stop_reason"):
                state["stop_reason"] = str(delta["stop_reason"])
            if isinstance(payload.get("usage"), dict):
                yield StreamEvent(
                    kind=StreamEventKind.USAGE,
                    usage=self._usage_from_block(payload["usage"]),
                )
            return
        if event_type == "ping":
            return
        if not event_type:
            yield StreamEvent(
                kind=StreamEventKind.ERROR,
                error=ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="SSE frame without an Anthropic event type",
                ),
            )
