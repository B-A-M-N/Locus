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
from typing import Dict, Optional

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
    serialize_json,
)
from gateway.providers.openai_compatible import (
    OpenAICompatibleAdapter,
    OpenAICompatibleConfig,
)

CHAT_COMPLETIONS_PATH = "/chat/completions"
MODELS_PATH = "/models"
API_VERSION_SEGMENT = "/api/v1"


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


class OpenRouterAdapter(OpenAICompatibleAdapter):
    """The OpenRouter surface with adapter-owned URL composition.

    The parent's ``build_request`` hardcodes ``/v1/chat/completions`` and
    ``/v1/models`` against the target base URL, which is wrong when the base
    already ends in ``/api/v1``. OpenRouter owns its own composition here:
    the effective base is normalized to end in ``/api/v1`` and the paths are
    ``/chat/completions`` and ``/models``.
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

    def _effective_base(self, target: ProviderTarget) -> str:
        return self._normalized_base(
            target.base_url if target.base_url else self.config.base_url
        )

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
    ) -> Dict[str, str]:
        headers = super()._headers(target, credential, body=body)
        # Config-owned attribution applied LAST so it wins over any
        # client-supplied value in target.extra_headers. Empty config values
        # leave the header absent entirely.
        headers.update(self.outbound_extra_headers())
        return headers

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
        if request.endpoint == "models":
            url = base + MODELS_PATH
            headers = self._headers(target, credential, body=b"")
            return ProviderRequest("GET", url, headers, b"")
        if request.endpoint not in {"chat", "completion"}:
            raise AdapterCapabilitiesError(
                f"{self.name}: unsupported endpoint intent {request.endpoint!r}"
            )
        url = base + CHAT_COMPLETIONS_PATH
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
                f"{self.name}: cannot preserve tool calling", feature="tools"
            )
        if request.response_format and "response_format" not in payload:
            payload["response_format"] = dict(request.response_format)
        body = serialize_json(payload)
        headers = self._headers(target, credential, body=body)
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
