"""Translate incoming HTTP request shapes into provider-owned requests."""
from __future__ import annotations

import json
import hashlib
import re
from dataclasses import dataclass
from typing import Any, Optional

from gateway.providers import CanonicalRequest
from gateway.providers.execution import intent_for
from gateway.providers.types import PreDispatchValidationError
from gateway.providers.passthrough import PassthroughAdapter, passthrough_request
from gateway.router.adapter_selection import select_adapter_for_target
from gateway.routing import join_upstream_url
from gateway.security.endpoint_policy import (
    EndpointPolicy, gemini_endpoint_from_path,
)


class SessionIsolationError(PreDispatchValidationError):
    """OpenRouter session isolation could not be established; nothing sent."""


class OpenCodeRequestValidationError(PreDispatchValidationError):
    """OpenCode Console request cannot be mapped safely; nothing sent."""


def _single_session_header(handler: Any) -> dict:
    """The sole ``x-session-id`` header, or ``{}`` when absent or repeated."""
    from gateway.security.http_framing import header_values
    values = header_values(getattr(handler, "headers", None), "x-session-id")
    return {"x-session-id": values[0]} if len(values) == 1 else {}


def isolate_openrouter_session(
    *, handler: Any, payload: dict, body: bytes, intent: Optional[str],
    adapter: Any, target: Any, target_provider: str, principal_name: str,
    model: str,
) -> tuple:
    """Return ``(payload, body, derived_session_id)`` with no raw session.

    ``body`` is rewritten only on the verbatim path and only when the client
    body actually carried a ``session_id`` key.
    """
    from gateway.router.affinity import (
        derive_openrouter_session_id, extract_client_session_id,
    )
    body_has_session = "session_id" in payload
    raw_session = extract_client_session_id(
        payload, _single_session_header(handler))
    derived = ""
    if raw_session:
        try:
            derived = derive_openrouter_session_id(
                principal_name=principal_name or "",
                provider=target_provider,
                account=getattr(target, "account", "") or "",
                model=model,
                client_session_id=raw_session,
            )
        except Exception as exc:
            raise SessionIsolationError(
                "session isolation derivation failed") from exc
        if not derived:
            raise SessionIsolationError(
                "session isolation derivation produced no identifier")
    verbatim = intent is None or adapter is None
    scoped_body_intent = intent in {"chat", "completion", "responses"}
    if not body_has_session and not (derived and scoped_body_intent):
        return payload, body, derived
    rewritten = dict(payload)
    if derived and scoped_body_intent:
        rewritten["session_id"] = derived
    else:
        # Invalid/unusable value, or an intent that carries no body session.
        rewritten.pop("session_id", None)
    if verbatim and body_has_session:
        body = json.dumps(rewritten, ensure_ascii=False).encode("utf-8")
    return rewritten, body, derived


def derive_opencode_session_id(
    *, handler: Any, payload: dict, principal_name: str,
    target_provider: str, target: Any,
) -> str:
    """Return a stable, bounded provider-account-scoped OpenCode session.

    Explicit session metadata is treated as an untrusted label. It is never
    sent directly to OpenCode; only the namespaced digest leaves the gateway.
    The caller must supply a session for Go. A per-request fallback would
    split one conversation across retries/turns, while a caller-wide fallback
    would collapse unrelated conversations into one affinity key.
    """
    from gateway.security.http_framing import header_values

    headers = getattr(handler, "headers", None)
    raw = ""

    def usable(value: Any) -> bool:
        return (isinstance(value, str) and bool(value)
                and len(value) <= 256
                and bool(re.fullmatch(r"[A-Za-z0-9._:-]{1,256}", value)))

    # Ordered, explicit signal list: OpenCode's documented native header,
    # common OpenAI session headers, Claude Code's native header, then the
    # stable session metadata Codex places in Responses requests.
    for name in ("x-opencode-session", "x-session-id",
                 "x-claude-code-session-id", "session-id", "session_id"):
        values = header_values(headers, name)
        if len(values) == 1 and usable(values[0]):
            raw = values[0]
            break
    if not raw:
        body_value = payload.get("session_id")
        metadata = payload.get("client_metadata")
        if isinstance(metadata, dict):
            body_value = metadata.get("session_id") or metadata.get("thread_id") or body_value
        if usable(body_value):
            raw = body_value
    if not raw:
        return ""
    account = str(getattr(target, "account", "") or "")
    scope = "\0".join(("opencode-session-v1", principal_name or "",
                         target_provider or "", account, raw))
    return "locus-" + hashlib.sha256(scope.encode("utf-8")).hexdigest()[:40]


@dataclass(frozen=True)
class HTTPRequestShape:
    effective_path: str
    intent: Optional[str]
    target_provider: str
    upstream_root: str
    base_url: str
    model: str
    wants_stream: bool
    provider_headers: Any
    verbatim: bool
    adapter: Any
    payload: Any
    canonical: Any
    is_metadata: bool = False
    endpoint_policy: Optional[EndpointPolicy] = None


def build_http_request_shape(
    *,
    handler: Any,
    generation: Any,
    route: Any,
    target: Any,
    method: str,
    body: bytes,
    route_model: str,
    route_model_resolved: str,
    principal_name: str = "",
    client_session_id: str = "",
    plan: Any = None,
) -> HTTPRequestShape:
    """Select the adapter and build translated or byte-preserving input."""
    effective_path = (
        (getattr(target, "forwarded_path", "") or "")
        or getattr(route, "forwarded_path", "")
        or handler.path
    )
    intent = intent_for(method, effective_path)
    try:
        payload = json.loads(body.decode("utf-8")) if body else None
    except (ValueError, UnicodeDecodeError):
        payload = None
    # Catalog adapters own the upstream catalog path even though the gateway
    # GET /v1/models request has no JSON body.
    if intent == "models" and method == "GET" and not body:
        payload = {}
    if not isinstance(payload, dict):
        payload = None

    env = getattr(route, "environment", "") or ""
    target_provider = (
        getattr(target, "provider", "")
        or getattr(plan, "target_provider", "")
        or getattr(plan, "route_provider", "")
        or getattr(route, "provider", "")
    )
    if not target_provider and env:
        config = (getattr(generation, "config", None)
                  or getattr(handler, "config", None))
        if config is not None:
            try:
                from gateway.config import route_provider as _resolve_route_provider
                target_provider = _resolve_route_provider(config, env)
            except Exception:
                pass
    target_provider = target_provider or ""
    intent = intent_for(method, effective_path, provider=target_provider)
    # One authoritative selector shared with routing validation: the
    # adapter that executes the request is the one whose capabilities
    # authorized it.
    adapter = select_adapter_for_target(
        generation, target_provider, env)

    if target_provider in {"opencode_zen", "opencode_go"}:
        if intent not in {"chat", "responses", "messages", "gemini", "models",
                          "embeddings", "systemone", "decisions"}:
            raise OpenCodeRequestValidationError(
                "OpenCode Console does not support this endpoint intent")
        if payload is None:
            raise OpenCodeRequestValidationError(
                "OpenCode Console requires a JSON object request body")
        if intent == "embeddings" and payload.get("stream") is True:
            raise OpenCodeRequestValidationError(
                "OpenCode Console embeddings do not support streaming")
        if intent == "embeddings":
            capabilities_for_target = getattr(
                adapter, "capabilities_for_target", None)
            capabilities = (capabilities_for_target(target)
                            if callable(capabilities_for_target)
                            else adapter.capabilities())
            protocols = tuple(
                (getattr(capabilities, "extras", {}) or {}).get("protocols", ()))
            if "openai_embeddings" not in protocols:
                raise OpenCodeRequestValidationError(
                    "the configured OpenCode profile does not support embeddings")
        if intent in {"systemone", "decisions"}:
            if payload.get("stream") is True:
                raise OpenCodeRequestValidationError(
                    "OpenCode Console decision endpoints do not support streaming")
            capabilities_for_target = getattr(
                adapter, "capabilities_for_target", None)
            capabilities = (capabilities_for_target(target)
                            if callable(capabilities_for_target)
                            else adapter.capabilities())
            protocols = tuple(
                (getattr(capabilities, "extras", {}) or {}).get("protocols", ()))
            required_protocol = (
                "system_one" if intent == "systemone" else "openai_decisions")
            if required_protocol not in protocols:
                raise OpenCodeRequestValidationError(
                    "the configured OpenCode profile does not support this decision endpoint")

    # --- OpenRouter provider session isolation (cache affinity) ---
    # For OpenRouter targets the upstream NEVER receives a client-supplied
    # session identifier. A valid client value is replaced by an HMAC-derived
    # one bound to principal/provider/account/model; an invalid, oversized,
    # malformed, ambiguous (duplicate header) or non-string value is removed
    # from the payload. A request with no session is left untouched so
    # message-hash / prompt_cache_key behavior is preserved. Derivation
    # failure is a typed pre-dispatch error, never a silent passthrough.
    derived_session_id = ""
    opencode_session_id = ""
    if payload is not None and target_provider in {"openrouter", "openrouter_jev"}:
        payload, body, derived_session_id = isolate_openrouter_session(
            handler=handler, payload=payload, body=body, intent=intent,
            adapter=adapter, target=target, target_provider=target_provider,
            principal_name=principal_name,
            model=(route_model_resolved or route_model),
        )
    if payload is not None and target_provider in {"opencode_zen", "opencode_go"}:
        opencode_session_id = derive_opencode_session_id(
            handler=handler, payload=payload, principal_name=principal_name,
            target_provider=target_provider, target=target,
        )
        if "session_id" in payload:
            payload = dict(payload)
            payload.pop("session_id", None)
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        if isinstance(payload.get("client_metadata"), dict):
            metadata = dict(payload["client_metadata"])
            had_session_metadata = (
                "session_id" in metadata or "thread_id" in metadata)
            if had_session_metadata:
                payload = dict(payload)
                metadata.pop("session_id", None)
                metadata.pop("thread_id", None)
                if metadata:
                    payload["client_metadata"] = metadata
                else:
                    payload.pop("client_metadata", None)
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    upstream_root = (
        (getattr(target, "upstream_root", "") or "")
        or getattr(route, "upstream_root", ""))
    # Translating adapters append their own endpoint path to this root.
    base_url = upstream_root
    model = (route_model if intent == "gemini"
             else route_model_resolved or route_model)
    gemini_endpoint = gemini_endpoint_from_path(effective_path)
    if (gemini_endpoint is not None
            and target_provider in {"opencode_zen", "opencode_go"}):
        path_stream = gemini_endpoint[1] == "streamGenerateContent"
        body_stream = (payload or {}).get("stream")
        if body_stream is not None and (
                not isinstance(body_stream, bool) or body_stream != path_stream):
            raise OpenCodeRequestValidationError(
                "Gemini stream operation must match the endpoint path")
    wants_stream = (
        (gemini_endpoint[1] == "streamGenerateContent")
        if gemini_endpoint is not None
        else (payload or {}).get("stream") is True
    )
    # Preserve the selected adapter's provider headers for passthrough too.
    provider_headers = (
        adapter.outbound_extra_headers() if adapter is not None else {})
    verbatim = intent is None or adapter is None or payload is None
    # Verbatim OpenRouter traffic still gets the derived sticky header when
    # a session was supplied. The body cannot be rewritten without violating
    # verbatim forwarding, so only the header carries affinity here; the
    # body session_id (if any) on this path is a documented limitation.
    if verbatim and derived_session_id:
        _ph = dict(provider_headers or {})
        _ph["x-session-id"] = derived_session_id
        provider_headers = _ph
    if verbatim:
        adapter = PassthroughAdapter()
        canonical = passthrough_request(
            method=method,
            url=join_upstream_url(upstream_root, effective_path),
            client_headers=dict(handler.headers.items()),
            body=body,
            stream=wants_stream,
            provider_headers=provider_headers,
        )
    else:
        canonical = CanonicalRequest(
            endpoint=intent,
            model=model,
            stream=wants_stream,
            payload=payload,
            client_headers=dict(handler.headers.items()),
            extra=({
                **({"openrouter_session_id": derived_session_id}
                   if derived_session_id else {}),
                **({"opencode_session_id": opencode_session_id}
                   if opencode_session_id else {}),
            }),
        )
    from gateway.providers.execution import is_non_billable_metadata_request
    is_metadata = is_non_billable_metadata_request(method, effective_path, body)
    # Endpoint policy from the immutable request plan (set in _proxy)
    endpoint_policy = getattr(plan, "endpoint_policy", None)

    return HTTPRequestShape(
        effective_path=effective_path,
        intent=intent,
        target_provider=target_provider,
        upstream_root=upstream_root,
        base_url=base_url,
        model=model,
        wants_stream=wants_stream,
        provider_headers=provider_headers,
        verbatim=verbatim,
        adapter=adapter,
        payload=payload,
        canonical=canonical,
        is_metadata=is_metadata,
        endpoint_policy=endpoint_policy,
    )
