"""Generic OpenAI-compatible adapter (OpenAI, Groq, Together, vLLM, LM Studio,
and any other server speaking the ``/v1/chat/completions`` surface).

Configurable:
  - ``base_url`` (the target carries the root; this adapter appends the path);
  - auth scheme: ``Authorization: Bearer`` by default, switchable to
    ``x-api-key`` for deployments that use that scheme;
  - feature set, because compatible servers disagree on tools / structured
    output / reasoning.

Streaming uses the OpenAI SSE vocabulary: ``data: {...}`` delta frames with
``choices[].delta`` and ``choices[].finish_reason``, terminated by the
``data: [DONE]`` sentinel -- which THIS adapter owns as its terminal rule, not
a universal heuristic.
"""
from __future__ import annotations

import json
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
    sanitize_client_headers,
    serialize_json,
    usage_block_from,
)

CHAT_COMPLETIONS_PATH = "/v1/chat/completions"
DONE_SENTINEL = "data: [DONE]"


@dataclass(frozen=True)
class OpenAICompatibleConfig:
    """Per-deployment knobs for generic OpenAI-compatible servers."""

    supports_tools: bool = True
    supports_structured_output: bool = True
    supports_streaming: bool = True
    supports_multimodal: bool = True
    supports_reasoning: bool = False
    auth_scheme: AuthScheme = AuthScheme.BEARER
    context_window: Optional[int] = None
    protocol_family: str = "openai-chat-completions"


class OpenAICompatibleAdapter(FramedStreamAdapter):
    """The generic OpenAI-compatible surface with explicit capability refusal."""

    name = "openai_compatible"

    def __init__(self, config: Optional[OpenAICompatibleConfig] = None) -> None:
        self.config = config or OpenAICompatibleConfig()

    # -- capabilities -------------------------------------------------------

    def capabilities(self) -> ProviderCapabilities:
        cfg = self.config
        features = set()
        if cfg.supports_tools:
            features.add(FEATURE_TOOLS)
        if cfg.supports_structured_output:
            features.add(FEATURE_STRUCTURED_OUTPUT)
        if cfg.supports_streaming:
            features.add(FEATURE_STREAMING)
        if cfg.supports_multimodal:
            features.add(FEATURE_MULTIMODAL)
        if cfg.supports_reasoning:
            features.add(FEATURE_REASONING)
        features.add(FEATURE_USAGE_IN_STREAM)
        return ProviderCapabilities(
            provider=self.name,
            protocol_family=cfg.protocol_family,
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=cfg.auth_scheme,
            features=frozenset(features),
            stream_terminal_kinds=("data: [DONE]",),
            context_window=cfg.context_window,
            extras={"endpoint_path": CHAT_COMPLETIONS_PATH},
        )

    # -- auth ----------------------------------------------------------------

    def auth_headers(self, credential: ProviderCredential) -> Dict[str, str]:
        scheme = self.config.auth_scheme
        if scheme is AuthScheme.NONE:
            return {}
        if not credential.secret:
            raise AdapterCapabilitiesError(
                f"{self.name}: provider requires a credential but none was supplied"
            )
        if scheme is AuthScheme.X_API_KEY:
            return {"x-api-key": credential.secret}
        return {"Authorization": f"Bearer {credential.secret}"}

    # -- request -------------------------------------------------------------

    def build_request(
        self,
        request: CanonicalRequest,
        target: ProviderTarget,
        credential: ProviderCredential,
    ) -> ProviderRequest:
        check_feature_request(self.capabilities(), request)
        payload = dict(request.payload)
        if request.endpoint == "models":
            url = join_upstream_url(target.base_url, "/v1/models")
            headers = self._headers(
                target, credential, body=b"", client_headers=request.client_headers
            )
            return ProviderRequest("GET", url, headers, b"")
        if request.endpoint not in {"chat", "completion"}:
            raise AdapterCapabilitiesError(
                f"{self.name}: unsupported endpoint intent {request.endpoint!r}"
            )
        url = join_upstream_url(target.base_url, CHAT_COMPLETIONS_PATH)
        if not payload:
            raise AdapterCapabilitiesError(
                f"{self.name}: chat request carries no serializable payload"
            )
        if request.model and "model" not in payload:
            payload["model"] = request.model
        if request.stream:
            payload["stream"] = True
        if request.tools and not self.config.supports_tools:
            raise AdapterCapabilitiesError(
                f"{self.name}: cannot preserve tool calling", feature=FEATURE_TOOLS
            )
        if request.response_format and "response_format" not in payload:
            payload["response_format"] = dict(request.response_format)
        body = serialize_json(payload)
        headers = self._headers(
            target, credential, body=body, client_headers=request.client_headers
        )
        return ProviderRequest("POST", url, headers, body)

    def _headers(
        self,
        target: ProviderTarget,
        credential: ProviderCredential,
        body: bytes = b"",
        client_headers: Optional[Mapping[str, str]] = None,
    ) -> Dict[str, str]:
        if self.config.auth_scheme is AuthScheme.NONE:
            # Local engines: no auth header at all; client headers stay
            # stripped, exactly as before.
            headers = sanitize_client_headers(target.extra_headers)
        else:
            # Managed secret wins over client credentials; absent a
            # managed secret the client credential rides along verbatim
            # (pass-through execution). Target extras win over client.
            # Endpoint registry credential policy enforces that only
            # registered inference endpoints may carry a provider credential.
            headers = resolve_outbound_credential_headers(
                scheme=self.config.auth_scheme.value,
                client_headers=client_headers,
                credential_secret=credential.secret,
                body_length=len(body),
                extra_headers=sanitize_client_headers(target.extra_headers),
                adapter_name=self.name,
                managed_route=getattr(credential, "managed_route", False),
                endpoint_credential_policy=getattr(credential, "endpoint_credential_policy", None),
            )
        headers["Content-Type"] = "application/json"
        headers["Accept"] = "text/event-stream" if self.config.supports_streaming else "application/json"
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
            return None  # stream shape is validated by interpret_stream
        payload = decode_json_body(response)
        if not isinstance(payload, dict):
            return ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message="OpenAI-compatible 200 body is not a JSON object",
                status=response.status,
            )
        if "choices" not in payload and "data" not in payload and "usage" not in payload:
            return ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message="OpenAI-compatible 200 body lacks choices/data/usage",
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
                code = str(error.get("code") or error.get("type") or "")
                message = str(error.get("message") or "")
            elif error is not None:
                code = str(error)
            if not code:
                code = str(payload.get("code") or payload.get("type") or "")
            if not message:
                message = str(payload.get("message") or "")
        lowered = (code + " " + message).lower()
        common = {
            "status": status,
            "provider_code": code,
            "raw": payload if isinstance(payload, dict) else None,
            "retry_after": extract_retry_after(response.headers),
        }
        if status == 401 or "invalid_api_key" in lowered or "invalid_api_key" in code:
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE,
                                 message=message, **common)
        if "insufficient_quota" in lowered or "quota" in lowered and "exceed" in lowered:
            return ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED,
                                 message=message, **common)
        if status == 402 or "billing" in lowered or "credit balance" in lowered or "spend limit" in lowered:
            return ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED,
                                 message=message, **common)
        if status == 429 or "rate limit" in lowered:
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED,
                                 message=message, **common)
        if status == 408 or "timeout" in lowered:
            return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                                 message=message, **common)
        if (status in (500, 502, 503, 504) or status == 529
                or "overloaded" in lowered):
            # The OpenAI-compatible family treats any 5xx as provider-side
            # saturation (Bifrost-parity "transient"): same retry
            # treatment as an outage, one health signal. First-party
            # adapters split 529/overloaded (OVERLOAD) from other 5xx
            # (UPSTREAM_OUTAGE); both stay retryable transients.
            return ProviderError(kind=ProviderErrorKind.OVERLOAD,
                                 message=message, **common)
        if status == 403 and ("key limit" in lowered or "daily limit" in lowered):
            # Provider-confirmed key/account spend exhaustion (OpenRouter
            # documents "Key limit exceeded (daily limit)" as a 403):
            # the KEY is spent, not the request malformed.
            return ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED,
                                 message=message, **common)
        if status == 404 and "model" in lowered:
            return ProviderError(kind=ProviderErrorKind.INVALID_REQUEST,
                                 message=message, **common)
        if 400 <= status < 500:
            return ProviderError(kind=ProviderErrorKind.INVALID_REQUEST,
                                 message=message, **common)
        return ProviderError(kind=ProviderErrorKind.UNKNOWN, message=message, **common)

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
            estimated = self._estimate(request_body)
            return ProviderUsage(
                input_tokens=TokenCount(estimated, UsageProvenance.ESTIMATED),
                output_tokens=TokenCount(0, UsageProvenance.ESTIMATED),
                model=(request.model if request else ""),
                raw={},
            )
        raw_value = usage.get("prompt_tokens")
        input_count = raw_value if isinstance(raw_value, int) else None
        raw_out = usage.get("completion_tokens")
        output_count = raw_out if isinstance(raw_out, int) else None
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
            model=(request.model if request else str(usage.get("model") or "")),
            raw=dict(usage),
        )

    @staticmethod
    def _estimate(request_body: bytes) -> int:
        if not request_body:
            return 0
        return max(1, len(request_body) // 4)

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
        usage = payload.get("usage")
        if isinstance(usage, dict):
            from gateway.usage import normalize_cache_telemetry
            cache = normalize_cache_telemetry(usage, provider=self.name)
            cached = cache.read_tokens
            yield StreamEvent(
                kind=StreamEventKind.USAGE,
                usage=ProviderUsage(
                    input_tokens=_reported_or_none(usage.get("prompt_tokens")),
                    output_tokens=_reported_or_none(usage.get("completion_tokens")),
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
        choices = payload.get("choices")
        if not isinstance(choices, list):
            return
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
                    yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=content)
                for call in delta.get("tool_calls") or []:
                    if not isinstance(call, dict):
                        continue
                    function = call.get("function") or {}
                    yield StreamEvent(
                        kind=StreamEventKind.TOOL_CALL_DELTA,
                        tool_name=str(function.get("name") or ""),
                        tool_arguments=str(function.get("arguments") or ""),
                    )
            reason = choice.get("finish_reason")
            if reason:
                state["finish_reason"] = str(reason)


def _reported_or_none(value: Any) -> Optional[TokenCount]:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
        return None
    return TokenCount(int(value), UsageProvenance.REPORTED)


def _nested_cached_tokens(usage: Mapping[str, Any]) -> Optional[int]:
    from gateway.usage import normalize_cache_telemetry
    return normalize_cache_telemetry(dict(usage)).read_tokens
