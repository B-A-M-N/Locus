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
  - OpenAI-family ``namespace`` tool containers are flattened to dotted flat
    function tools (``muse`` + ``write_file`` -> ``muse.write_file``) before
    serialization; a duplicate final name or a non-function inner entry is
    refused pre-dispatch instead of being silently converted.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Tuple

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
from gateway.routing import EDGE_REJECTION_MARKERS
from gateway.providers.openai_compatible import _nested_cached_tokens
from gateway.security.headers import provider_extra_headers_allowed

ANTHROPIC_MESSAGES_PATH = "/v1/messages"
CHAT_COMPLETIONS_PATH = "/v1/chat/completions"
RESPONSES_PATH = "/v1/responses"
MODELS_PATH = "/v1/models"

#: FI's provider-route exhaustion markers: the pool, not the key, is out.
ROUTE_EXHAUSTED_MARKERS: Tuple[str, ...] = (
    "allcircuitsopenerror",
    "all provider circuits",
    "keypoolexhausted",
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


def schema_incompatibility_reason(body: bytes) -> Optional[str]:
    """Return a refusal reason when the body uses regex constructs the
    FreeInference validator rejects, else ``None``.

    The FI validator rejects Unicode property escapes (``\\p{...}`` /
    ``\\P{...}``) in tool-schema ``pattern`` values, and no equivalent
    translation preserves the caller's validation semantics — rewriting
    ``\\p{L}+`` to ``+`` changes what the pattern accepts. The adapter
    therefore owns this incompatibility explicitly: callers get a typed
    refusal naming the offending schema locations instead of a silently
    weakened request.
    """
    from gateway.runtime.schema import find_unsupported_schema_patterns
    locations = find_unsupported_schema_patterns(body)
    if not locations:
        return None
    shown = ", ".join(locations[:3])
    extra = "" if len(locations) <= 3 else f" (+{len(locations) - 3} more)"
    return (
        "tool schema `pattern` uses Unicode property escapes unsupported "
        f"by the FreeInference validator at {shown}{extra}; "
        "no semantics-preserving translation exists"
    )


def flatten_namespace_tools(tools: List[Any]) -> List[Any]:
    """Flatten OpenAI-Responses ``namespace`` tool containers for FI upstream.

    The FreeInference upstream does not implement the ``namespace``
    container: a request forwarded verbatim leaves the model with no usable
    tool binding. Each inner tool of a namespace container therefore becomes
    its own flat tool -- the inner tool's own fields are kept verbatim and
    only ``name`` is set to the dotted canonical id formed by joining every
    enclosing namespace segment and the inner tool name with a dot
    (``muse`` containing ``write_file`` -> ``muse.write_file``). Order is
    preserved and non-namespace tools pass through unchanged and in place.
    Namespaces nest: a namespace inside a namespace joins every enclosing
    segment. An empty namespace container contributes no tools.

    Refusals (fail-closed, pre-dispatch -- no upstream socket is opened):

    - a duplicate final name (e.g. a flat ``muse.write_file`` alongside a
      ``muse`` namespace containing ``write_file``) raises
      :class:`AdapterCapabilitiesError` naming the duplicate instead of
      sending an ambiguous request;
    - a namespace inner entry whose ``type`` is present and is not
      ``function`` raises :class:`AdapterCapabilitiesError` naming the
      offending type instead of silently converting it (conversion would
      change its semantics).

    When no namespace container is present the tools are returned with
    equal content, so flat requests are never rewritten.
    """
    if not any(
        isinstance(entry, dict) and entry.get("type") == "namespace"
        for entry in tools
    ):
        return list(tools)
    flattened: List[Any] = []
    seen: set = set()
    _flatten_namespace_entries(
        list(tools), "", flattened, seen, inside_namespace=False
    )
    return flattened


def _flatten_namespace_entries(
    entries: List[Any],
    prefix: str,
    out: List[Any],
    seen: set,
    *,
    inside_namespace: bool,
) -> None:
    """Recursive worker for :func:`flatten_namespace_tools`."""
    for entry in entries:
        if not isinstance(entry, dict):
            if inside_namespace:
                raise AdapterCapabilitiesError(
                    "freeinference: namespace tool container holds a "
                    f"non-object entry {entry!r}; "
                    "no semantics-preserving translation exists",
                    feature="tools",
                )
            out.append(entry)
            continue
        entry_type = entry.get("type")
        if entry_type == "namespace":
            segment = entry.get("name")
            segment = segment if isinstance(segment, str) and segment else ""
            if prefix and segment:
                child = f"{prefix}.{segment}"
            else:
                child = segment or prefix
            inner = entry.get("tools")
            if inner is None:
                inner = []
            if not isinstance(inner, list):
                raise AdapterCapabilitiesError(
                    "freeinference: namespace tool container "
                    f"{segment!r} holds a malformed inner tools value "
                    f"{inner!r}; refusing instead of silently dropping it",
                    feature="tools",
                )
            _flatten_namespace_entries(
                inner, child, out, seen, inside_namespace=True
            )
            continue
        if inside_namespace:
            if entry_type is not None and entry_type != "function":
                raise AdapterCapabilitiesError(
                    "freeinference: namespace tool container "
                    f"{prefix!r} contains non-function inner tool "
                    f"type {entry_type!r}; "
                    "no semantics-preserving translation exists",
                    feature="tools",
                )
            base = entry.get("name")
            base = base if isinstance(base, str) and base else ""
            if prefix and base:
                dotted = f"{prefix}.{base}"
            else:
                dotted = base or prefix
            flat = dict(entry)
            flat["name"] = dotted
            if isinstance(dotted, str) and dotted:
                if dotted in seen:
                    raise AdapterCapabilitiesError(
                        "freeinference: namespace tool flattening would "
                        f"produce duplicate tool name {dotted!r}; "
                        "refusing ambiguous request",
                        feature="tools",
                    )
                seen.add(dotted)
            out.append(flat)
            continue
        name = entry.get("name")
        if isinstance(name, str) and name:
            if name in seen:
                raise AdapterCapabilitiesError(
                    "freeinference: namespace tool flattening would "
                    f"produce duplicate tool name {name!r}; "
                    "refusing ambiguous request",
                    feature="tools",
                )
            seen.add(name)
        out.append(entry)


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
    user_agent: str = "Locus/1.0 (BAMNLABS GATEWAY)"
    extra_default_headers: Mapping[str, str] = field(default_factory=dict)
    translate_tool_names: bool = False


from gateway.providers.freeinference_streaming import (
    ANTHROPIC_TERMINAL, DONE_SENTINEL, STUB_WARMUP_PHRASES,
    FreeInferenceStreamingMixin, _reported_or_none,
)


class FreeInferenceAdapter(FreeInferenceStreamingMixin, FramedStreamAdapter):
    """The FI adapter: dual-family passthrough with FI-owned error/stream
    interpretation."""

    name = "freeinference"
    # FI inference requests are not declared replay-safe. The lifecycle may
    # retry only when transport evidence proves that dispatch did not happen.
    supports_retry = False

    def __init__(self, config: Optional[FIConfig] = None) -> None:
        self.config = config or FIConfig()
        self.adaptive_signals = FIAdaptiveSignals()
        # Provider adapters are shared across concurrent requests. Keep the
        # response mapping in request-thread-local state; never put per-request
        # data on the shared adapter instance.
        self._request_context = threading.local()

    def current_tool_name_translator(self):
        return getattr(self._request_context, "tool_name_translator", None)

    def outbound_extra_headers(self) -> Dict[str, str]:
        """Identify FI traffic on adapter and verbatim passthrough paths."""
        configured = next(
            (value for name, value in self.config.extra_default_headers.items()
             if name.lower() == "user-agent"),
            self.config.user_agent,
        )
        return {"User-Agent": configured}

    def schema_incompatibility_reason(self, body: bytes) -> Optional[str]:
        """The FI validator's own refusal reason for this body.

        The adapter owns this knowledge: a caller asks the bound adapter
        instead of naming a provider, so the check cannot drift onto an
        adapter that never declared the constraint.
        """
        return schema_incompatibility_reason(body)

    # -- capabilities -------------------------------------------------------

    def capabilities(self) -> ProviderCapabilities:
        features = {
            FEATURE_TOOLS,
            FEATURE_STRUCTURED_OUTPUT,
            FEATURE_STREAMING,
            FEATURE_MULTIMODAL,
            FEATURE_USAGE_IN_STREAM,
        }
        # Native batch delegation is intentionally NOT declared (FEATURE_NATIVE_BATCH
        # is absent). FreeInference's documented /v1/batches endpoint returns 404
        # on this gateway deployment, so native delegation must never be attempted;
        # batch jobs against FreeInference resolve to the gateway-managed strategy.
        if self.config.supports_reasoning:
            features.add(FEATURE_REASONING)
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="fi-dual-family",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(features),
            # Terminal rule is family-selected: OpenAI [DONE]/Responses
            # terminal events or Anthropic message_stop.
            stream_terminal_kinds=(
                DONE_SENTINEL, ANTHROPIC_TERMINAL,
                "response.completed", "response.incomplete",
                "response.failed",
            ),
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
        self._request_context.tool_name_translator = None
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
            tools = payload.get("tools")
            if isinstance(tools, list) and any(
                isinstance(item, dict) and item.get("type") == "namespace"
                for item in tools
            ):
                # FI-specific provider-boundary translation: the FI upstream
                # does not implement namespace containers, so flatten them to
                # dotted flat function tools here. Refusals raise
                # AdapterCapabilitiesError pre-dispatch (no socket opened).
                # Flat requests fall through untouched.
                payload["tools"] = flatten_namespace_tools(tools)
            # Apply bidirectional tool-name translation after flattening.
            # Dotted canonical names (muse.write_file) become provider-legal
            # aliases (muse_write_file) upstream, and responses are translated
            # back so the client-visible contract is unchanged.
            if self.config.translate_tool_names:
                payload, translator = self._apply_tool_name_translation(payload)
                self._request_context.tool_name_translator = translator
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
        # Endpoint registry credential policy (from ProviderCredential) enforces
        # that only registered inference endpoints may carry a provider credential.
        headers = resolve_outbound_credential_headers(
            scheme="bearer", client_headers=client_headers,
            credential_secret=credential.secret, body_length=body_length,
            extra_headers=sanitize_client_headers(target.extra_headers),
            adapter_name="freeinference",
            managed_route=getattr(credential, "managed_route", False),
            endpoint_credential_policy=getattr(credential, "endpoint_credential_policy", None),
        )
        headers["Content-Type"] = "application/json"
        headers["Accept-Encoding"] = "identity"
        headers.update(self.outbound_extra_headers())
        for name, value in self.config.extra_default_headers.items():
            if name.lower() != "user-agent" and provider_extra_headers_allowed(name):
                headers.setdefault(name, value)
        return headers

    # -- tool name translation ------------------------------------------------

    def _apply_tool_name_translation(
        self, payload: Dict[str, Any]
    ) -> Tuple[Dict[str, Any], Optional[Any]]:
        """Apply provider-safe aliases at the FI request boundary.

        A tool definition's function name lives in one of two places: the flat
        shape (Responses-style, ``tools[].name``) or the chat.completions
        nested shape (``tools[].function.name``). Both are registered and
        aliased.

        A flattened namespace entry that carries NO ``type`` field is still a
        function definition whose name must be legalized: flattening
        deliberately preserves the absence of ``type``, so requiring
        ``type == "function"`` would forward the dotted name to a strict
        upstream and get a guaranteed HTTP 400 with no error surfaced.
        Entries that are already provider-legal and declare no type keep their
        exact spelling on the wire.
        """
        from gateway.providers.tool_names import ToolNameTranslator

        translator = ToolNameTranslator()

        def definition_name_slots(tool: Any):
            """Return (container, name) pairs for a tool definition's names.

            Returns an empty tuple for non-function tool containers (built-in
            tools such as web_search or file_search carry no function name).
            """
            if not isinstance(tool, dict):
                return ()
            kind = tool.get("type")
            if kind not in (None, "function"):
                return ()
            slots = []
            func = tool.get("function")
            if isinstance(func, dict) and isinstance(func.get("name"), str):
                slots.append(("function", func["name"]))
            if isinstance(tool.get("name"), str):
                slots.append(("name", tool["name"]))
            return tuple(slots)

        tools = payload.get("tools")
        if isinstance(tools, list):
            for tool in tools:
                for _container, name in definition_name_slots(tool):
                    # Register every function name, including an
                    # already-legal typeless one: the identity mapping emits
                    # the same bytes but keeps collision detection honest
                    # when another tool aliases onto that spelling.
                    # Empty names raise inside add_canonical (fail closed).
                    translator.add_canonical(name)
        # Register every other function-name slot that will be aliased below
        # so alias() never forwards an unvalidated dotted/empty/illegal name:
        # tool_choice, conversation history, and Responses input items.
        tool_choice_names: list = []
        tool_choice = payload.get("tool_choice")
        if isinstance(tool_choice, dict) and tool_choice.get("type") == "function":
            func = tool_choice.get("function")
            if isinstance(func, dict) and isinstance(func.get("name"), str):
                tool_choice_names.append(func["name"])
            if isinstance(tool_choice.get("name"), str):
                tool_choice_names.append(tool_choice["name"])
        history_names: list = []
        messages = payload.get("messages")
        if isinstance(messages, list):
            for msg in messages:
                if not isinstance(msg, dict):
                    continue
                if (isinstance(msg.get("name"), str)
                        and msg.get("role") in ("tool", "function")):
                    history_names.append(msg["name"])
                tool_calls = msg.get("tool_calls")
                if isinstance(tool_calls, list):
                    for call in tool_calls:
                        if (isinstance(call, dict)
                                and isinstance(call.get("function"), dict)
                                and isinstance(call["function"].get("name"), str)):
                            history_names.append(call["function"]["name"])
        input_items = payload.get("input")
        if isinstance(input_items, list):
            for item in input_items:
                if (isinstance(item, dict)
                        and item.get("type") in ("function_call", "custom_tool_call")
                        and isinstance(item.get("name"), str)):
                    history_names.append(item["name"])
        for name in tool_choice_names + history_names:
            translator.add_canonical(name)
        if not translator.has_translations():
            return payload, None

        def alias(name):
            return translator.get_alias(name) if isinstance(name, str) else name

        def translate_definition(tool: Any) -> Any:
            if not isinstance(tool, dict):
                return tool
            if tool.get("type") not in (None, "function"):
                return tool
            updated = dict(tool)
            func = tool.get("function")
            if isinstance(func, dict) and isinstance(func.get("name"), str):
                updated["function"] = {**func, "name": alias(func["name"])}
            if isinstance(tool.get("name"), str):
                updated["name"] = alias(tool["name"])
            return updated

        result = dict(payload)
        if isinstance(tools, list):
            result["tools"] = [translate_definition(tool) for tool in tools]

        tool_choice = payload.get("tool_choice")
        if isinstance(tool_choice, dict) and tool_choice.get("type") == "function":
            func = tool_choice.get("function")
            if isinstance(func, dict) and "name" in func:
                result["tool_choice"] = {
                    **tool_choice,
                    "function": {**func, "name": alias(func["name"])},
                }
            elif isinstance(tool_choice.get("name"), str):
                result["tool_choice"] = {
                    **tool_choice, "name": alias(tool_choice["name"]),
                }

        messages = payload.get("messages")
        if isinstance(messages, list):
            new_messages = []
            for msg in messages:
                if isinstance(msg, dict):
                    mapped = dict(msg)
                    # A chat message's "name" is a participant/display name
                    # for every role except "tool"/"function", where it
                    # denotes the tool function the message answers. Only
                    # the latter may be aliased: a user display name that
                    # happens to equal an alias is not a tool name.
                    if (isinstance(msg.get("name"), str)
                            and msg.get("role") in ("tool", "function")):
                        mapped["name"] = alias(msg["name"])
                    tool_calls = msg.get("tool_calls")
                    if isinstance(tool_calls, list):
                        mapped["tool_calls"] = [
                            ({**call, "function": {
                                **call["function"],
                                "name": alias(call["function"].get("name")),
                            }} if isinstance(call, dict)
                                and isinstance(call.get("function"), dict)
                                else call)
                            for call in tool_calls
                        ]
                    new_messages.append(mapped)
                else:
                    new_messages.append(msg)
            result["messages"] = new_messages

        input_items = payload.get("input")
        if isinstance(input_items, list):
            result["input"] = [
                ({**item, "name": alias(item.get("name"))}
                 if isinstance(item, dict)
                 and item.get("type") in ("function_call", "custom_tool_call")
                 and isinstance(item.get("name"), str)
                 else item)
                for item in input_items
            ]

        return result, translator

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
        if (status != 401 and (status == 402 or "billing" in lowered or "credit balance" in lowered
                or "spend limit" in lowered or "insufficient_quota" in lowered
                or ("insufficient" in lowered and ("quota" in lowered or "credit" in lowered)))):
            # Explicit account-spend signal wins over a generic 429: a
            # spent account (OpenAI's insufficient_quota arrives as a
            # 429) suppresses its credential instead of riding the
            # rate-limit cooldown. An explicit 401 status still means
            # credential rejection whatever the body says.
            return ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED, message=message, **common)
        if status == 429 or "rate limit" in lowered:
            self.adaptive_signals.rate_limit_scope = scope or "unknown"
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED, message=message, **common)
        if status == 403 and (
                "key limit" in lowered or "daily limit" in lowered):
            # Provider-confirmed key/account spend exhaustion (mirrors the
            # OpenRouter refinement): the KEY is spent, not the request
            # malformed. Typed quota exhaustion so credential suppression
            # can block this credential instead of retrying it as a
            # client error.
            return ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED, message=message, **common)
        if status == 401 or "authentication" in lowered or "unauthorized" in lowered:
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE, message=message, **common)
        if status == 529 or "overloaded" in lowered:
            # Overload is its own kind (same retry treatment as an
            # outage, distinct health signal): the provider is up but
            # saturated. Every other 5xx stays UPSTREAM_OUTAGE.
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
        input_count = input_value if isinstance(input_value, int) else None
        output_count = output_value if isinstance(output_value, int) else None
        from gateway.usage import normalize_cache_telemetry
        cache = normalize_cache_telemetry(usage, provider=self.name)
        cached = cache.read_tokens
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

    # -- streaming: family-aware -----------------------------------------------





    # -- FI-specific adaptive-concurrency surface --------------------------------


class FreeInferenceStagingAdapter(FreeInferenceAdapter):
    """FreeInference staging as a distinct provider/accounting identity.

    The transport and protocol are identical to FreeInference production,
    while the provider identity is intentionally separate so policy,
    health,
    admission limits, and route evidence cannot collapse the two deployments.
    """

    name = "freeinference_staging"
