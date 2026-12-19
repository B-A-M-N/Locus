"""OpenRouter adapter: OpenAI-compatible chat-completions surface at
``https://openrouter.ai/api/v1``.

Protocol facts (verified against the sources below on 2026-10-28):

- Chat completions base URL: ``https://openrouter.ai/api/v1`` (EU in-region
  for Business/Enterprise: ``https://eu.openrouter.ai/api/v1``);
  chat endpoint ``POST <base>/chat/completions``, models listing
  ``GET <base>/models``.
  Source: https://openrouter.ai/docs/quickstart.md
- Auth: ``Authorization: Bearer <OPENROUTER_API_KEY>`` (AuthScheme.BEARER).
- OPTIONAL attribution headers, used only for openrouter.ai leaderboards:
  ``HTTP-Referer`` (site URL) and ``X-OpenRouter-Title`` (site title -- note
  the header name is X-OpenRouter-Title, NOT X-Title). These come from the
  adapter CONFIG only, never from client headers.
- Error body shape: ``{"error": {"code": <int>, "message": <str>,
  "metadata": {...}}}``. 402 -> insufficient credits / in-flight spending
  budget exhausted; 403 -> budget limit exceeded (guardrail / workspace /
  key limit); 429 -> rate limited with
  ``metadata.error_type == "rate_limit_exceeded"``; a 429 may originate at
  OpenRouter OR at the upstream provider that served the request
  (``metadata.provider_code`` carries the provider's own code when present).
  Rate-limit responses carry X-RateLimit-Limit / X-RateLimit-Remaining /
  X-RateLimit-Reset and ``Retry-After`` when every attempted provider gave a
  retry hint.
  Source: https://openrouter.ai/docs/api-reference/limits
- MID-STREAM rate limit: the HTTP status was already 200, so the error
  arrives as an SSE frame with ``choices[].finish_reason == "error"`` and an
  ``error`` object in the payload. The shared framed-stream machinery in
  ``gateway/providers/base.py::FramedStreamAdapter`` already surfaces any
  payload with an ``error`` object as an ERROR event (never a completed
  stream), so no extra code is needed here.
- Model ids are provider-prefixed, e.g. ``openai/gpt-...``,
  ``anthropic/claude-...``, and may carry routing/variant suffixes such as
  ``:free``; the catalog is listed at ``GET /api/v1/models``.
"""
from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from typing import Dict, Iterator, Mapping, Optional, Tuple

from urllib.parse import urlsplit as _urlsplit

from gateway.providers.types import FEATURE_NATIVE_BATCH
from gateway.providers.base import (
    AdapterCapabilitiesError,
    AuthScheme,
    CanonicalRequest,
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
    UsageProvenance,
    check_feature_request,
    decode_json_body,
    extract_retry_after,
    join_upstream_url,
    serialize_json,
    usage_block_from,
)
from gateway.providers.openai_compatible import (
    OpenAICompatibleAdapter,
    OpenAICompatibleConfig,
)
from gateway.security.headers import provider_extra_headers_allowed

#: Suffix the OpenRouter catalog uses for its free-variant model ids
#: (e.g. ``openai/gpt-...:free``). It is a NAMING convention only: a suffix
#: match alone never proves a target is free, so free-only enforcement
#: always consults the approved list below, never the suffix.
FREE_MODEL_ID_SUFFIX = ":free"

CHAT_COMPLETIONS_PATH = "/chat/completions"
RESPONSES_PATH = "/responses"
MODELS_PATH = "/models"
API_VERSION_SEGMENT = "/api/v1"
DECISIONS_PATH = "/api/alpha/decisions"
JEV_MODELS = frozenset({"typesafe/jev-1.14", "typesafe/jev-latest"})

#: Responses-family terminal events (OpenAI Responses SSE vocabulary).
#: OpenRouter serves native Responses at POST /api/v1/responses; the chat
#: surface terminates on the shared ``data: [DONE]`` sentinel instead. Both
#: vocabularies are declared together (dual family, as the FreeInference
#: adapter does) so chat and responses streams each terminate on their own
#: marker without either waiting for the other's.
RESPONSES_TERMINAL_EVENTS = (
    "response.completed",
    "response.incomplete",
    "response.failed",
)


def _normalize_jev_questions(raw):
    """Convert the gateway slot's correlated question list to Jev's wire map."""
    if isinstance(raw, dict):
        questions = raw
    elif isinstance(raw, list):
        questions = {}
        for item in raw:
            if not isinstance(item, dict):
                raise AdapterCapabilitiesError(
                    "openrouter: each Jev question must be an object", feature="payload"
                )
            question_id = item.get("id")
            if not isinstance(question_id, str) or not question_id.strip():
                raise AdapterCapabilitiesError(
                    "openrouter: each Jev question needs a non-empty id", feature="payload"
                )
            question_id = question_id.strip()
            if question_id in questions:
                raise AdapterCapabilitiesError(
                    f"openrouter: duplicate Jev question id {question_id!r}", feature="payload"
                )
            question = {key: value for key, value in item.items() if key != "id"}
            if question.get("type") not in {"choice", "noul", "score", "box"}:
                raise AdapterCapabilitiesError(
                    f"openrouter: unsupported Jev question type for {question_id!r}", feature="payload"
                )
            questions[question_id] = question
    else:
        raise AdapterCapabilitiesError(
            "openrouter: Jev questions must be a question-id object or identified list",
            feature="payload",
        )
    if not questions:
        raise AdapterCapabilitiesError(
            "openrouter: Jev decisions require non-empty questions", feature="payload"
        )
    for question_id, question in questions.items():
        if not isinstance(question_id, str) or not question_id.strip() or not isinstance(question, dict):
            raise AdapterCapabilitiesError(
                "openrouter: Jev questions must map non-empty ids to question objects",
                feature="payload",
            )
        if question.get("type") not in {"choice", "noul", "score", "box"}:
            raise AdapterCapabilitiesError(
                f"openrouter: unsupported Jev question type for {question_id!r}", feature="payload"
            )
    return questions


@dataclass(frozen=True)
class OpenRouterConfig(OpenAICompatibleConfig):
    """Per-deployment knobs for the OpenRouter surface."""

    base_url: str = "https://openrouter.ai/api/v1"
    http_referer: str = ""
    title: str = ""
    supports_tools: bool = True
    supports_structured_output: bool = True
    supports_streaming: bool = True
    supports_multimodal: bool = True
    supports_reasoning: bool = True
    auth_scheme: AuthScheme = AuthScheme.BEARER
    context_window: Optional[int] = None
    protocol_family: str = "openai-chat-completions"
    #: Explicit free-only usage policy. Off by default: the adapter NEVER
    #: assumes every target is free. When True, `build_request` refuses any
    #: model that is not provably free (see `check_free_only_policy`).
    free_only: bool = False
    #: Approved free model ids for the free-only policy. This is the
    #: deployment's explicit allowlist (from the OpenRouter catalog / price
    #: information), NOT a suffix guess: membership here is what proves a
    #: target is free.
    allowed_free_models: Tuple[str, ...] = ()


class OpenRouterAdapter(OpenAICompatibleAdapter):
    """The OpenRouter surface with adapter-owned URL composition.

    The parent's ``build_request`` hardcodes ``/v1/chat/completions`` and
    ``/v1/models`` against the target base URL, which is wrong when the base
    is a genuine OpenRouter origin ending in ``/api/v1``. OpenRouter owns
    its own composition here: genuine ``openrouter.ai`` origins are
    normalized to end in ``/api/v1`` and use ``/chat/completions`` and
    ``/models``. Explicit non-OpenRouter bases (mocks, proxies, compatible
    upstreams) are used verbatim with the parent ``/v1/...`` paths, so an
    operator-declared destination is never rewritten.
    """

    name = "openrouter"

    def __init__(self, config: Optional[OpenRouterConfig] = None) -> None:
        self.config = config or OpenRouterConfig()

    # -- URL composition -----------------------------------------------------

    @staticmethod
    def _normalized_base(base_url: str) -> str:
        """Strip a trailing slash and append /api/v1 unless already present."""
        base = (base_url or "").rstrip("/")
        if base.endswith(API_VERSION_SEGMENT):
            return base
        if base.endswith("/api"):
            return base + "/v1"
        return base + API_VERSION_SEGMENT

    @staticmethod
    def _is_openrouter_origin(base_url: str) -> bool:
        """True only for genuine OpenRouter origins.

        Operator-declared compatibility bases (mocks, proxies, alternate
        OpenAI-compatible upstreams) must be used verbatim: forcing
        ``/api/v1`` onto them rewrites an explicitly validated destination.
        """
        try:
            host = (_urlsplit(base_url or "").hostname or "").lower()
        except Exception:
            return False
        return host == "openrouter.ai" or host.endswith(".openrouter.ai")

    def _effective_base(self, target: ProviderTarget) -> str:
        raw = target.base_url if target.base_url else self.config.base_url
        if self._is_openrouter_origin(raw):
            return self._normalized_base(raw)
        return (raw or "").rstrip("/")

    def _endpoint_paths(self, target: ProviderTarget) -> Tuple[str, str, str]:
        """Return (chat_path, models_path, responses_path) for the target.

        Genuine OpenRouter origins use ``/chat/completions`` + ``/models`` +
        ``/responses`` against the normalized ``.../api/v1`` base.
        Compatibility bases use the parent OpenAI-compatible ``/v1/...``
        paths against the base verbatim.
        """
        raw = target.base_url if target.base_url else self.config.base_url
        if self._is_openrouter_origin(raw):
            return (CHAT_COMPLETIONS_PATH, MODELS_PATH, RESPONSES_PATH)
        return ("/v1/chat/completions", "/v1/models", "/v1/responses")

    # -- capabilities ----------------------------------------------------------

    def capabilities(self):
        caps = super().capabilities()
        # dataclasses.replace produces the same record with this adapter's
        # endpoint path and context window (None: OpenRouter's window varies
        # per model, so no provider-level window is advertised). Terminal
        # kinds are dual-family: chat ends on [DONE], responses ends on its
        # typed terminal events; each stream terminates on its own marker.
        return dataclasses.replace(
            caps,
            provider=self.name,
            features=frozenset(set(caps.features) | {FEATURE_NATIVE_BATCH}),
            context_window=self.config.context_window,
            stream_terminal_kinds=("data: [DONE]", *RESPONSES_TERMINAL_EVENTS),
            extras={
                "endpoint_path": CHAT_COMPLETIONS_PATH,
                "responses_path": RESPONSES_PATH,
            },
        )

    def stream_terminal_kinds(self) -> Tuple[str, ...]:
        return ("data: [DONE]", *RESPONSES_TERMINAL_EVENTS)

    # -- attribution -------------------------------------------------------------

    def outbound_extra_headers(self) -> Dict[str, str]:
        """OpenRouter leaderboard attribution headers, config-owned only.

        A client can NEVER assert its own leaderboard identity: these values
        come from the adapter configuration, never from request headers.
        """
        headers: Dict[str, str] = {}
        if self.config.http_referer:
            headers["HTTP-Referer"] = self.config.http_referer
        if self.config.title:
            headers["X-OpenRouter-Title"] = self.config.title
        return headers

    def _headers(
        self,
        target: ProviderTarget,
        credential: ProviderCredential,
        body: bytes = b"",
        client_headers: Optional[Mapping[str, str]] = None,
        session_id: str = "",
    ) -> Dict[str, str]:
        headers = super()._headers(
            target, credential, body=body, client_headers=client_headers
        )
        # Config-owned attribution applied LAST so it wins over any
        # client-supplied value in target.extra_headers. Empty config values
        # leave the header absent entirely.
        for name, value in self.outbound_extra_headers().items():
            if provider_extra_headers_allowed(name):
                headers[name] = value
        # Provider sticky routing: the gateway-computed, principal-bound
        # session id (CanonicalRequest.extra["openrouter_session_id"]) is
        # the ONLY x-session-id the gateway ever emits. Raw client headers
        # are never forwarded (deny-by-default allowlist), and the derived
        # value cannot be influenced by another principal's label.
        if session_id:
            headers["x-session-id"] = session_id
        return headers

    # -- free-only policy ------------------------------------------------------------

    def check_free_only_policy(
        self,
        model: str,
        approved_free_models: Tuple[str, ...] = (),
        model_prices: Optional[Mapping[str, float]] = None,
    ) -> None:
        """Enforce the explicit free-only usage policy for one model id.

        No-op unless `free_only` is configured. When it is, the model is
        allowed ONLY when it is provably free: either it appears in the
        approved free-model information (the config's `allowed_free_models`
        plus any caller-supplied `approved_free_models`, e.g. from the live
        ``GET /models`` catalog) or `model_prices` carries an explicit zero
        price for it. A ``:free`` SUFFIX ALONE never approves a model — the
        suffix is a naming convention, not price information — and an empty
        or unpriced model id is refused (fail closed). Violations raise
        `AdapterCapabilitiesError` before any bytes are serialized or sent.
        """
        if not self.config.free_only:
            return
        approved = set(self.config.allowed_free_models) | set(
            approved_free_models or ()
        )
        if model and model in approved:
            return
        if model and model_prices is not None:
            price = model_prices.get(model)
            if price is not None and price == 0:
                return
        raise AdapterCapabilitiesError(
            f"{self.name}: free-only usage policy refuses model "
            f"{model!r}: not an approved free model",
            feature="free-only",
        )

    # -- request -------------------------------------------------------------------

    def build_request(
        self,
        request: CanonicalRequest,
        target: ProviderTarget,
        credential: ProviderCredential,
    ) -> ProviderRequest:
        check_feature_request(self.capabilities(), request)
        payload = dict(request.payload)
        base = self._effective_base(target)
        chat_path, models_path, responses_path = self._endpoint_paths(target)
        if request.endpoint == "models":
            url = join_upstream_url(base, models_path)
            headers = self._headers(
                target, credential, body=b"",
                client_headers=request.client_headers,
            )
            return ProviderRequest("GET", url, headers, b"")
        if request.endpoint == "decisions":
            if request.stream:
                raise AdapterCapabilitiesError(
                    "openrouter: Jev decisions do not support streaming",
                    feature="streaming",
                )
            model = str(payload.get("model", "") or request.model or "")
            if model not in JEV_MODELS:
                raise AdapterCapabilitiesError(
                    "openrouter: Jev route requires an approved TypeSafe Jev model",
                    feature="model",
                )
            if set(payload) != {"model", "state", "questions"}:
                raise AdapterCapabilitiesError(
                    "openrouter: Jev decisions require exactly model, state, and questions",
                    feature="payload",
                )
            if not isinstance(payload.get("state"), dict):
                raise AdapterCapabilitiesError(
                    "openrouter: Jev decisions require an object state",
                    feature="payload",
                )
            payload["questions"] = _normalize_jev_questions(payload.get("questions"))
            payload["model"] = (
                "~typesafe/jev-latest"
                if model == "typesafe/jev-latest"
                else model
            )
            body = serialize_json(payload)
            headers = self._headers(
                target, credential, body=body,
                client_headers=request.client_headers,
            )
            decisions_base = (target.base_url or self.config.base_url).rstrip("/")
            if self._is_openrouter_origin(decisions_base) and decisions_base.endswith(
                API_VERSION_SEGMENT
            ):
                decisions_base = decisions_base[:-len(API_VERSION_SEGMENT)]
            return ProviderRequest(
                "POST", join_upstream_url(decisions_base, DECISIONS_PATH),
                headers, body,
            )
        if request.endpoint == "responses":
            # Native Responses passthrough: OpenRouter serves
            # POST /api/v1/responses with the OpenAI Responses payload
            # verbatim. No chat translation is performed; the caller's
            # input/tools/stream fields ride through unchanged.
            if not payload:
                raise AdapterCapabilitiesError(
                    f"{self.name}: responses request carries no serializable payload"
                )
            self.check_free_only_policy(
                str(payload.get("model", "") or request.model or "")
            )
            if request.model and "model" not in payload:
                payload["model"] = request.model
            if request.stream:
                payload["stream"] = True
            if request.tools and not self.config.supports_tools:
                raise AdapterCapabilitiesError(
                    f"{self.name}: cannot preserve tool calling", feature="tools"
                )
            if request.response_format and "text" not in payload:
                # Responses shape: text.format replaces chat response_format.
                payload["text"] = {"format": dict(request.response_format)}
            body = serialize_json(payload)
            headers = self._headers(
                target, credential, body=body,
                client_headers=request.client_headers,
                session_id=str((getattr(request, "extra", None) or {}).get("openrouter_session_id") or ""),
            )
            return ProviderRequest(
                "POST", join_upstream_url(base, responses_path), headers, body
            )
        if request.endpoint not in {"chat", "completion"}:
            raise AdapterCapabilitiesError(
                f"{self.name}: unsupported endpoint intent {request.endpoint!r}"
            )
        url = join_upstream_url(base, chat_path)
        if not payload:
            raise AdapterCapabilitiesError(
                f"{self.name}: chat request carries no serializable payload"
            )
        # Explicit free-only enforcement on the effective model id: never
        # assume the target is free just because the deployment talks to
        # OpenRouter. No-op unless `free_only` is configured.
        self.check_free_only_policy(
            str(payload.get("model", "") or request.model or "")
        )
        if request.model and "model" not in payload:
            payload["model"] = request.model
        if request.stream:
            payload["stream"] = True
        if request.tools and not self.config.supports_tools:
            raise AdapterCapabilitiesError(
                f"{self.name}: cannot preserve tool calling", feature="tools"
            )
        if request.response_format and "response_format" not in payload:
            payload["response_format"] = dict(request.response_format)
        body = serialize_json(payload)
        headers = self._headers(
            target, credential, body=body,
            client_headers=request.client_headers,
            session_id=str((getattr(request, "extra", None) or {}).get("openrouter_session_id") or ""),
        )
        return ProviderRequest("POST", url, headers, body)

    # -- streaming -----------------------------------------------------------

    def _interpret_frame(
        self, decoded: Dict, state: Dict
    ) -> Iterator[StreamEvent]:
        """Dual-family frame interpretation.

        Responses frames (typed ``response.*`` events) are interpreted with
        the Responses vocabulary; everything else delegates to the parent
        chat-completions parser. Raw bytes are relayed by the gateway
        regardless — this only drives terminal/usage/tool evidence.
        """
        payload = decoded.get("json", decoded)
        event_type = ""
        if isinstance(payload, dict):
            event_type = str(payload.get("type") or decoded.get("event") or "")
        is_responses = (
            event_type.startswith("response.")
            or bool(decoded.get("event"))
            and str(decoded.get("event") or "").startswith("response.")
        )
        if not is_responses:
            yield from super()._interpret_frame(decoded, state)
            return
        if event_type in RESPONSES_TERMINAL_EVENTS:
            response = payload.get("response") if isinstance(payload, dict) else None
            usage = None
            finish = ""
            incomplete_reason = ""
            if isinstance(response, dict):
                usage_node = response.get("usage")
                if isinstance(usage_node, dict):
                    usage = self._responses_usage(usage_node)
                status = str(response.get("status") or "")
                finish = "incomplete" if event_type == "response.incomplete" else status
                if event_type == "response.incomplete":
                    details = response.get("incomplete_details")
                    reason = details.get("reason") if isinstance(details, dict) else ""
                    incomplete_reason = (
                        str(reason)
                        if reason in {"max_output_tokens", "content_filter"}
                        else "unknown"
                    )
            if usage is not None:
                yield StreamEvent(kind=StreamEventKind.USAGE, usage=usage)
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                terminal_kind=event_type,
                finish_reason=finish,
                incomplete=(event_type in {"response.failed", "response.incomplete"}),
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
        if event_type == "error" or (isinstance(payload, dict) and payload.get("error") is not None):
            error = payload.get("error")
            message = str(error.get("message") or "") if isinstance(error, dict) else event_type
            yield StreamEvent(
                kind=StreamEventKind.ERROR,
                error=ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message=message or "in-stream error event",
                ),
            )

    @staticmethod
    def _responses_usage(node: Dict) -> Optional[ProviderUsage]:
        input_value = node.get("input_tokens", node.get("prompt_tokens"))
        output_value = node.get("output_tokens", node.get("completion_tokens"))
        if not isinstance(input_value, int) and not isinstance(output_value, int):
            return None
        from gateway.usage import normalize_cache_telemetry

        cache = normalize_cache_telemetry(node, provider="openrouter")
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
                TokenCount(cached, UsageProvenance.REPORTED) if cached is not None else None
            ),
            cache_write_tokens=(
                TokenCount(cache.write_tokens, UsageProvenance.REPORTED)
                if cache.write_tokens is not None else None
            ),
            cache_telemetry=cache,
            raw=dict(node),
        )

    def parse_usage(
        self,
        response: ProviderResponse,
        *,
        request: Optional[CanonicalRequest] = None,
        request_body: bytes = b"",
    ) -> ProviderUsage:
        # Responses usage uses input/output_tokens; chat uses
        # prompt/completion_tokens. Parent handles chat; Responses-shaped
        # usage is reported natively here instead of estimated.
        usage = usage_block_from(response)
        if isinstance(usage, dict) and (
            "input_tokens" in usage or "output_tokens" in usage
        ):
            parsed = self._responses_usage(usage)
            if parsed is not None:
                return parsed
        return super().parse_usage(
            response, request=request, request_body=request_body
        )

    # -- errors -----------------------------------------------------------------------

    def _classify_error_body(
        self, status: int, response: ProviderResponse
    ) -> ProviderError:
        """Refine the parent's classification with OpenRouter error metadata.

        The parent already handles 401/402/429/5xx generically and preserves
        ``retry_after=extract_retry_after(response.headers)``; this refinement
        only reads ``error.metadata`` for OpenRouter-specific signal.
        """
        error = super()._classify_error_body(status, response)
        payload = decode_json_body(response)
        metadata = {}
        code = ""
        raw = error.raw
        if isinstance(payload, dict):
            body_error = payload.get("error")
            if isinstance(body_error, dict):
                raw_metadata = body_error.get("metadata")
                if isinstance(raw_metadata, dict):
                    metadata = raw_metadata
                raw_code = body_error.get("code")
                if raw_code is not None:
                    code = str(raw_code)
        # The body's error.code is the authoritative provider code when present.
        provider_code = code or error.provider_code
        # Surface the OpenRouter error OBJECT itself (not the whole payload) so
        # raw["metadata"], raw["code"], and raw["message"] are reachable.
        if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
            raw = payload["error"]
        if metadata.get("error_type") == "rate_limit_exceeded":
            kind = ProviderErrorKind.RATE_LIMITED
        elif metadata.get("limit_source"):
            kind = ProviderErrorKind.QUOTA_EXHAUSTED
        elif status == 403 and (
                "key limit" in (code + " " + error.message).lower()
                or "daily limit" in (code + " " + error.message).lower()):
            # Provider-confirmed key daily-limit exhaustion (e.g.
            # "Key limit exceeded (daily limit)."): the KEY is spent,
            # not the request malformed. Typed quota exhaustion so
            # dispatch suppression can block this credential.
            kind = ProviderErrorKind.QUOTA_EXHAUSTED
        elif status == 402:
            kind = ProviderErrorKind.QUOTA_EXHAUSTED
        elif status == 403 and metadata:
            kind = ProviderErrorKind.QUOTA_EXHAUSTED
        else:
            kind = error.kind
        return ProviderError(
            kind=kind,
            message=error.message,
            status=error.status,
            provider_code=provider_code,
            raw=raw,
            retry_after=error.retry_after,
        )

    # -- usage (inherited; the OpenAI usage block is OpenRouter's too) -----------------


class OpenRouterJevAdapter(OpenRouterAdapter):
    """Jev's dedicated OpenRouter account as a distinct provider identity."""

    name = "openrouter_jev"
