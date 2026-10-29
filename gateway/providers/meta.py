"""Meta Llama API adapter: OpenAI-compatible chat-completions surface at
``https://api.llama.com/v1``.

Protocol facts (verified against the sources below on 2026-10-28):

- Hosted Llama API base URL: ``https://api.llama.com/v1``; chat endpoint
  ``POST <base>/chat/completions``, models listing ``GET <base>/models`` and
  ``GET <base>/models/{model}``.
  Source: https://llama.developer.meta.com/docs/api/models
  Source: https://llama.developer.meta.com/docs/api/chat
- Auth: ``Authorization: Bearer <LLAMA_API_KEY>`` (AuthScheme.BEARER). Llama
  API keys are bearer keys sent with the Bearer scheme, and they are formatted
  with PIPE characters (for example ``LLM|607358788850350|nx9.....LJY``), so
  the secret is forwarded VERBATIM (a pipe is a legal HTTP header value) and
  must be redacted from logs and public output.
  Source: https://llama.developer.meta.com/docs/api-keys
- An OpenAI-compatibility endpoint base ``https://api.llama.com/compat/v1``
  serves the same surface. The operator chooses the base URL through the
  gateway's per-environment upstream setting; this adapter's default is only
  a fallback, and URL composition normalizes any of the four base forms
  (bare host, trailing slash, ``/v1``-suffixed, ``/compat/v1``-suffixed) to
  the correct endpoint URL.
  Source: https://llama.developer.meta.com/docs/sdks
- Status codes and their error semantics, from the official Python client
  (meta-llama/llama-api-python): 400 -> BadRequestError, 401 ->
  AuthenticationError, 403 -> PermissionDeniedError, 404 -> NotFoundError,
  422 -> UnprocessableEntityError, 429 -> RateLimitError, >=500 ->
  InternalServerError. The generic classification in
  ``gateway/providers/openai_compatible.py`` already covers these (401 ->
  AUTH_FAILURE, 429 -> RATE_LIMITED, 5xx -> OVERLOAD, other 4xx ->
  INVALID_REQUEST), so this adapter does NOT invent an OpenRouter-style
  error envelope -- the Llama API does not document one.
  Source: https://github.com/meta-llama/llama-api-python
- Rate limits are per TEAM, aggregated across the team's API keys, and are
  enforced as requests-per-minute and tokens-per-minute; a breach returns 429
  (classified as RATE_LIMITED by the inherited generic rules).
- Model ids are NOT publisher-prefixed, for example
  ``Llama-4-Maverick-17B-128E-Instruct-FP8``,
  ``Llama-4-Scout-17B-16E-Instruct-FP8``, ``Llama-3.3-70B-Instruct``,
  ``Llama-3.3-8B-Instruct``.
- The API is documented as a PREVIEW release with ongoing changes to
  endpoints, parameters and models; this adapter targets the documented
  surface as of the verification date above.
- SIBLING SURFACE (NOT implemented here): Meta also publishes a newer
  "Meta Model API" at ``https://api.meta.ai/v1`` with a Responses API and a
  different key variable. This adapter targets the Llama API only.
- ``context_window`` stays None: Llama's window varies per model (Llama 4 is
  128k, other models differ), so the provider-level capability record does
  not advertise one.
- No attribution headers exist for Meta: the base
  ``ProviderAdapter.outbound_extra_headers`` default (``{}``) is inherited.
"""
from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from typing import Optional

from gateway.providers.base import (
    AdapterCapabilitiesError,
    AuthScheme,
    CanonicalRequest,
    ProviderCredential,
    ProviderRequest,
    ProviderTarget,
    check_feature_request,
    serialize_json,
)
from gateway.providers.openai_compatible import (
    OpenAICompatibleAdapter,
    OpenAICompatibleConfig,
)

CHAT_COMPLETIONS_PATH = "/chat/completions"
MODELS_PATH = "/models"
VERSION_SEGMENT = "/v1"


@dataclass(frozen=True)
class MetaConfig(OpenAICompatibleConfig):
    """Per-deployment knobs for the Meta Llama API surface."""

    base_url: str = "https://api.llama.com/v1"
    supports_tools: bool = True
    supports_structured_output: bool = True
    supports_streaming: bool = True
    supports_multimodal: bool = True
    supports_reasoning: bool = False
    auth_scheme: AuthScheme = AuthScheme.BEARER
    context_window: Optional[int] = None
    protocol_family: str = "openai-chat-completions"


class MetaAdapter(OpenAICompatibleAdapter):
    """The Meta Llama API surface with owned URL composition.

    The parent's ``build_request`` hardcodes ``/v1/chat/completions`` against
    the target base URL, which would produce ``.../v1/v1/chat/completions``
    for a base that already ends in ``/v1``. Meta's base INCLUDES the version
    segment, so this adapter normalizes the effective base to end in ``/v1``
    and appends ``/chat/completions`` and ``/models`` itself.
    """

    name = "meta"

    def __init__(self, config: Optional[MetaConfig] = None) -> None:
        self.config = config or MetaConfig()

    # -- URL composition -----------------------------------------------------

    @staticmethod
    def _normalized_base(base_url: str) -> str:
        """Strip a trailing slash and append /v1 unless already present."""
        base = (base_url or "").rstrip("/")
        if not base.endswith(VERSION_SEGMENT):
            base += VERSION_SEGMENT
        return base

    def _effective_base(self, target: ProviderTarget) -> str:
        return self._normalized_base(
            target.base_url if target.base_url else self.config.base_url
        )

    # -- capabilities ----------------------------------------------------------

    def capabilities(self):
        caps = super().capabilities()
        # dataclasses.replace produces the same record with this adapter's
        # endpoint path. context_window stays None (Llama's window varies per
        # model, so no provider-level window is advertised).
        return dataclasses.replace(
            caps,
            provider=self.name,
            context_window=self.config.context_window,
            extras={"endpoint_path": CHAT_COMPLETIONS_PATH},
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
        if request.endpoint == "models":
            url = base + MODELS_PATH
            headers = self._headers(
                target, credential, body=b"",
                client_headers=request.client_headers)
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
        headers = self._headers(
            target, credential, body,
            client_headers=request.client_headers)
        return ProviderRequest("POST", url, headers, body)

    # -- errors / usage / streaming: inherited from the OpenAI-compatible parent ---
