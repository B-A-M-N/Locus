"""FreeInference adapter: the incumbent provider's behaviour, FI-specific by
construction.

Everything here is FI's OWN surface and must stay FI-specific (audit rule 3):
it is reachable through this adapter's capability-aware surface, never smeared
across all adapters.

FI specifics owned here:
  - BOTH protocol families on one upstream: OpenAI-compatible paths
    (``/v1/chat/completions``, ``/v1/responses``, ``/v1/models``) AND
    Anthropic-compatible paths (``/v1/messages``), selected by the request's
    endpoint intent;
  - ``Authorization: Bearer`` for both families (FI is the incumbent and
    accepts Bearer on both);
  - FI's edge/WAF rejection interpretation: a 403 from Cloudflare is an
    ``edge_rejection`` -- the credential was never evaluated -- NOT an auth
    failure. This classification exists ONLY on this adapter;
  - FI's rate-limit scope headers and provider-route-exhausted body markers
    (``AllCircuitsOpenError``, ``KeyPoolExhausted``);
  - FI's stub/warmup-detection signals (warming-up phrases, large-prompt
    empty completions) exposed as adaptive-concurrency signals via
    ``adaptive_signals`` -- observational, never control authority here;
  - the OpenAI ``data: [DONE]`` / Anthropic ``message_stop`` terminal rules,
    selected per protocol family.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Generator, Iterable, Iterator, List, Mapping, Optional, Tuple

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
from gateway.providers.openai_compatible import _nested_cached_tokens
from gateway.routing import EDGE_REJECTION_MARKERS
from gateway.streaming import _parse_sse_event

ANTHROPIC_MESSAGES_PATH = "/v1/messages"
CHAT_COMPLETIONS_PATH = "/v1/chat/completions"
RESPONSES_PATH = "/v1/responses"
MODELS_PATH = "/v1/models"
DONE_SENTINEL = "data: [DONE]"
ANTHROPIC_TERMINAL = "message_stop"

#: FI's provider-route exhaustion markers: the pool, not the key, is out.
ROUTE_EXHAUSTED_MARKERS: Tuple[str, ...] = (
    "allcircuitsopenerror",
    "all provider circuits",
    "keypoolexhausted",
)

#: FI warmup-stub phrases (observational signals only; same list as the
#: gateway's stub detector, kept local so this adapter has no scheduling
#: dependency).
STUB_WARMUP_PHRASES: Tuple[str, ...] = (
    "the model is starting up",
    "model is starting up",
    "model is warming up",
    "warming up the model",
    "model is loading, please wait",
    "loading the model, please wait",
)

OPENAI_FAMILY_ENDPOINTS = {
    "chat": CHAT_COMPLETIONS_PATH,
    "completion": CHAT_COMPLETIONS_PATH,
    "responses": RESPONSES_PATH,
    "models": MODELS_PATH,
}
ANTHROPIC_FAMILY_ENDPOINTS = {
    "messages": ANTHROPIC_MESSAGES_PATH,
    "models": MODELS_PATH,
}


@dataclass
class FIAdaptiveSignals:
    """FI-specific adaptive-concurrency signals, observational only.

    The gateway's admission layer interprets these; the adapter only produces
    them so the FI-specific policy lives behind the FI adapter.
    """

    stub_warmup_detected: bool = False
    stub_text_length: int = 0
    route_exhausted: bool = False
    edge_rejection: bool = False
    rate_limit_scope: str = ""


@dataclass(frozen=True)
class FIConfig:
    supports_reasoning: bool = True
    large_prompt_tokens: int = 32_000
    # The generic urllib User-Agent is rejected by the FreeInference edge
    # (Cloudflare 1010). Identify this provider client explicitly instead.
    user_agent: str = "FI-Gateway/1.0 (BAMNLABS GATEWAY)"
    extra_default_headers: Mapping[str, str] = field(default_factory=dict)


class FreeInferenceAdapter(FramedStreamAdapter):
    """The FI adapter: dual-family passthrough with FI-owned error/stream
    interpretation."""

    name = "freeinference"

    def __init__(self, config: Optional[FIConfig] = None) -> None:
        self.config = config or FIConfig()
        self.adaptive_signals = FIAdaptiveSignals()

    def outbound_extra_headers(self) -> Dict[str, str]:
        """Identify FI traffic on adapter and verbatim passthrough paths."""
        configured = next(
            (value for name, value in self.config.extra_default_headers.items()
             if name.lower() == "user-agent"),
            self.config.user_agent,
        )
        return {"User-Agent": configured}

    # -- capabilities -------------------------------------------------------

    def capabilities(self) -> ProviderCapabilities:
        features = {
            FEATURE_TOOLS,
            FEATURE_STRUCTURED_OUTPUT,
            FEATURE_STREAMING,
            FEATURE_MULTIMODAL,
            FEATURE_USAGE_IN_STREAM,
        }
        if self.config.supports_reasoning:
            features.add(FEATURE_REASONING)
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="fi-dual-family",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(features),
            # Terminal rule is family-selected: OpenAI [DONE] or Anthropic
            # message_stop; the frame carries which one applied.
            stream_terminal_kinds=(DONE_SENTINEL, ANTHROPIC_TERMINAL),
            extras={
                "families": ("openai-compatible", "anthropic-compatible"),
                "adaptive_signals": sorted(vars(FIAdaptiveSignals())),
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
            url = join_upstream_url(target.base_url, MODELS_PATH)
            return ProviderRequest(
                "GET", url,
                self._headers(target, credential,
                              client_headers=request.client_headers), b""
            )
        if request.endpoint in OPENAI_FAMILY_ENDPOINTS:
            path = OPENAI_FAMILY_ENDPOINTS[request.endpoint]
            payload = dict(request.payload)
            if not payload:
                raise AdapterCapabilitiesError(
                    "freeinference: openai-family request carries no payload"
                )
            if request.model and "model" not in payload:
                payload["model"] = request.model
            if request.stream:
                payload["stream"] = True
            if request.response_format and "response_format" not in payload:
                payload["response_format"] = dict(request.response_format)
            body = serialize_json(payload)
            return ProviderRequest(
                "POST", join_upstream_url(target.base_url, path),
                self._headers(target, credential, len(body),
                              client_headers=request.client_headers), body,
            )
        if request.endpoint in ANTHROPIC_FAMILY_ENDPOINTS:
            path = ANTHROPIC_FAMILY_ENDPOINTS[request.endpoint]
            payload = dict(request.payload)
            if not payload:
                raise AdapterCapabilitiesError(
                    "freeinference: anthropic-family request carries no payload"
                )
            if request.model and "model" not in payload:
                payload["model"] = request.model
            if request.stream:
                payload["stream"] = True
            if request.tools and "tools" not in payload:
                payload["tools"] = [dict(tool) for tool in request.tools]
            body = serialize_json(payload)
            return ProviderRequest(
                "POST", join_upstream_url(target.base_url, path),
                self._headers(target, credential, len(body),
                              client_headers=request.client_headers), body,
            )
        raise AdapterCapabilitiesError(
            f"freeinference: unsupported endpoint intent {request.endpoint!r}"
        )

    def _headers(
        self,
        target: ProviderTarget,
        credential: ProviderCredential,
        body_length: int = 0,
        client_headers: Mapping[str, str] = {},
    ) -> Dict[str, str]:
        # Managed secret wins over client credentials; absent a managed
        # secret the client credential rides along verbatim (pass-through).
        # Target extras win over client headers per the shared builder.
        headers = resolve_outbound_credential_headers(
            scheme="bearer", client_headers=client_headers,
            credential_secret=credential.secret, body_length=body_length,
            extra_headers=sanitize_client_headers(target.extra_headers),
            adapter_name="freeinference",
            managed_route=getattr(credential, "managed_route", False),
        )
        headers["Content-Type"] = "application/json"
        headers["Accept-Encoding"] = "identity"
        headers.update(self.outbound_extra_headers())
        for name, value in self.config.extra_default_headers.items():
            if name.lower() != "user-agent":
                headers.setdefault(name, value)
        return headers

    # -- errors: FI-specific interpretation ------------------------------------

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
                message="FI 200 body is not a JSON object",
                status=response.status,
            )
        if (
            "choices" not in payload and "data" not in payload
            and "usage" not in payload and payload.get("type") != "message"
            and "content" not in payload
        ):
            return ProviderError(
                kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                message="FI 200 body matches neither supported protocol family",
                status=response.status,
                raw=payload,
            )
        return None

    def _classify_error_body(
        self, status: int, response: ProviderResponse
    ) -> ProviderError:
        detail = response.body[:8192].decode("utf-8", errors="replace")
        payload = decode_json_body(response)
        code = ""
        message = detail
        scope = ""
        if isinstance(payload, dict):
            error = payload.get("error")
            if isinstance(error, dict):
                code = str(error.get("code") or error.get("type") or "")
                message = str(error.get("message") or detail)
                scope = str(error.get("scope") or payload.get("scope") or "")
            elif error is not None:
                code = str(error)
        lowered = (code + " " + message).lower()
        normalized_headers = {
            str(k).lower(): str(v) for k, v in (response.headers or {}).items()
        }
        common = {
            "status": status,
            "provider_code": code,
            "raw": payload if isinstance(payload, dict) else None,
            "retry_after": extract_retry_after(response.headers),
            "rate_limit_scope": scope,
        }
        # --- FI edge rejection: Cloudflare/WAF refused before the origin ---
        if status in (401, 403):
            for marker in EDGE_REJECTION_MARKERS:
                if marker in lowered:
                    self.adaptive_signals.edge_rejection = True
                    return ProviderError(
                        kind=ProviderErrorKind.EDGE_REJECTION, message=message, **common
                    )
            if "cf-ray" in normalized_headers or "cf-mitigated" in normalized_headers:
                self.adaptive_signals.edge_rejection = True
                return ProviderError(
                    kind=ProviderErrorKind.EDGE_REJECTION, message=message, **common
                )
            if normalized_headers.get("server", "").lower().startswith("cloudflare"):
                self.adaptive_signals.edge_rejection = True
                return ProviderError(
                    kind=ProviderErrorKind.EDGE_REJECTION, message=message, **common
                )
        # --- FI pool exhaustion: the provider route, not this key ---
        if any(marker in lowered for marker in ROUTE_EXHAUSTED_MARKERS):
            self.adaptive_signals.route_exhausted = True
            return ProviderError(
                kind=ProviderErrorKind.OVERLOAD, message=message, **common
            )
        if status == 429 or "rate limit" in lowered:
            self.adaptive_signals.rate_limit_scope = scope or "unknown"
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED, message=message, **common)
        if status == 401 or "authentication" in lowered or "unauthorized" in lowered:
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE, message=message, **common)
        if "insufficient" in lowered and ("quota" in lowered or "credit" in lowered):
            return ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED, message=message, **common)
        if status in (500, 502, 503, 504) or "overloaded" in lowered:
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
        input_value = usage.get("input_tokens", usage.get("prompt_tokens"))
        output_value = usage.get("output_tokens", usage.get("completion_tokens"))
        cache_read = usage.get("cache_read_input_tokens")
        input_count = input_value if isinstance(input_value, int) else None
        output_count = output_value if isinstance(output_value, int) else None
        cached = _nested_cached_tokens(usage)
        if cached is None and isinstance(cache_read, int) and not isinstance(cache_read, bool):
            cached = cache_read if cache_read >= 0 else None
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
            cached_input_tokens=(
                TokenCount(cached, UsageProvenance.REPORTED) if cached is not None else None
            ),
            model=(request.model if request else ""),
            raw=dict(usage),
        )

    # -- streaming: family-aware -----------------------------------------------

    def stream_terminal_kinds(self) -> Tuple[str, ...]:
        return (DONE_SENTINEL, ANTHROPIC_TERMINAL)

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
        # FI terminal vocabulary: the explicit DONE sentinel, the Anthropic
        # message_stop, and Responses-family completed statuses. A
        # finish_reason-only frame is deliberately NOT in this set.
        completed = (
            parsed["data"] == "[DONE]"
            or "message_stop" in names
            or bool({"completed", "complete"} & short)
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
            yield StreamEvent(
                kind=StreamEventKind.USAGE,
                usage=ProviderUsage(
                    input_tokens=_reported_or_none(input_value),
                    output_tokens=_reported_or_none(output_value),
                    cached_input_tokens=(
                        TokenCount(c, UsageProvenance.REPORTED)
                        if (c := _nested_cached_tokens(usage)) is not None else None
                    ),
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

    def _observe_text(self, text: str) -> None:
        lowered = text.lower()
        for phrase in STUB_WARMUP_PHRASES:
            if phrase in lowered:
                self.adaptive_signals.stub_warmup_detected = True
                self.adaptive_signals.stub_text_length += len(text)
                return

    # -- FI-specific adaptive-concurrency surface --------------------------------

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


def _reported_or_none(value: Any) -> Optional[TokenCount]:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
        return None
    return TokenCount(int(value), UsageProvenance.REPORTED)
