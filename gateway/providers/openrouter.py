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
from typing import Dict, Mapping, Optional, Tuple

from urllib.parse import urlsplit as _urlsplit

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
    check_feature_request,
    decode_json_body,
    extract_retry_after,
    join_upstream_url,
    serialize_json,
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
MODELS_PATH = "/models"
API_VERSION_SEGMENT = "/api/v1"
DECISIONS_PATH = "/api/alpha/decisions"
JEV_MODELS = frozenset({"typesafe/jev-1.14", "typesafe/jev-latest"})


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

    def _endpoint_paths(self, target: ProviderTarget) -> Tuple[str, str]:
        """Return (chat_path, models_path) for the target's origin.

        Genuine OpenRouter origins use ``/chat/completions`` + ``/models``
        against the normalized ``.../api/v1`` base. Compatibility bases use
        the parent OpenAI-compatible ``/v1/...`` paths against the base
        verbatim.
        """
        raw = target.base_url if target.base_url else self.config.base_url
        if self._is_openrouter_origin(raw):
            return (CHAT_COMPLETIONS_PATH, MODELS_PATH)
        return ("/v1/chat/completions", "/v1/models")

    # -- capabilities ----------------------------------------------------------

    def capabilities(self):
        caps = super().capabilities()
        # dataclasses.replace produces the same record with this adapter's
        # endpoint path and context window (None: OpenRouter's window varies
        # per model, so no provider-level window is advertised).
        return dataclasses.replace(
            caps,
            provider=self.name,
            context_window=self.config.context_window,
            extras={"endpoint_path": CHAT_COMPLETIONS_PATH},
        )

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
        chat_path, models_path = self._endpoint_paths(target)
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
            payload["model"] = model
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
        )
        return ProviderRequest("POST", url, headers, body)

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
