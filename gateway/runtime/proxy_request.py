"""Pure request-body preparation for the gateway proxy boundary."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Union

from gateway.routing import _safe_provider_identifier, canonical_model_id
from gateway.security.http_framing import HttpFramingError, inspect_framing


@dataclass(frozen=True)
class ProxyRequestBodyUnavailable:
    """The handler could not read a complete request body."""


@dataclass(frozen=True)
class ProxyRequestRejected:
    """A typed client error returned by executable-plan binding."""

    status: int
    code: str
    message: str


@dataclass(frozen=True)
class PreparedProxyRequest:
    """Validated body and bound target data consumed by proxy execution."""

    plan: Any
    body: bytes
    request_has_safeguards: bool
    session_id: str
    raw_model: str
    route_model: str
    route_model_resolved: str


ProxyRequestPreparation = Union[
    ProxyRequestBodyUnavailable, ProxyRequestRejected, PreparedProxyRequest,
]


def prepare_proxy_request(
    handler: Any,
    coordinator: Any,
    plan: Any,
    method: str,
) -> ProxyRequestPreparation:
    """Read, normalize, and bind request input without emitting a response.

    Authentication and authorization have already completed in
    ``RequestCoordinator.resolve_plan`` before this function is called.
    Response emission remains the handler's responsibility.
    """
    # Bodyless requests (notably GET /v1/models) do not require or expect
    # Content-Length. Only body-bearing methods go through _read_body().
    # Framing checks on bodyless requests fail closed without consuming bytes.
    if method in {"GET", "HEAD", "DELETE"}:
        headers = getattr(handler, "headers", None)
        if headers is not None:
            try:
                framing = inspect_framing(headers)
            except HttpFramingError as exc:
                handler.close_connection = True
                return ProxyRequestRejected(
                    400, "INVALID_REQUEST", exc.message)
            if framing.content_length:
                handler.close_connection = True
                return ProxyRequestRejected(
                    400,
                    "INVALID_REQUEST",
                    f"{method} requests must not specify a non-zero Content-Length",
                )
        body = b""
    else:
        generation = getattr(plan, "generation", None)
        pinned_config = getattr(generation, "config", None)
        body = (handler._read_body(config=pinned_config)
                if pinned_config is not None else handler._read_body())
    if body is None:
        return ProxyRequestBodyUnavailable()

    request_has_safeguards = False
    if body:
        try:
            request_payload = json.loads(body)
            request_has_safeguards = (
                isinstance(request_payload, dict)
                and "safeguards" in request_payload
            )
        except (json.JSONDecodeError, UnicodeDecodeError):
            pass
    # F-01: the gateway never rewrites caller schemas. Provider-specific
    # compatibility is decided per bound provider inside
    # bind_executable_plan, which refuses unrepresentable tool schemas
    # with a typed error instead of mutating them.
    # Session ids may be up to OpenRouter's 256-char limit; the previous
    # 128-char cap silently blanked longer ids and broke affinity. The
    # charset check in _safe_provider_identifier still rejects anything
    # that is not a short structured identifier.
    session_id = _safe_provider_identifier(
        handler.headers.get("X-Locus-Local-Session", "")
        or handler.headers.get("X-FI-Local-Session", "")
        or handler.headers.get("X-Session-Id", "")
        or handler.headers.get("x-session-id", ""),
        256,
    )
    # Body session_id (OpenRouter precedence) is extracted at shape build
    # time from the parsed payload; header-derived session_id is carried
    # on the plan for routing affinity.
    if not session_id and body:
        try:
            _payload = json.loads(body)
            if isinstance(_payload, dict):
                _raw = _payload.get("session_id")
                if isinstance(_raw, str):
                    session_id = _safe_provider_identifier(_raw, 256)
        except (ValueError, TypeError, AttributeError):
            pass
    raw_model = handler._extract_model(body)
    from gateway.providers.execution import intent_for
    route_provider = str(
        getattr(plan, "route_provider", "")
        or getattr(plan, "target_provider", "") or "")
    if intent_for(method, getattr(handler, "path", ""),
                  provider=route_provider) == "gemini":
        from gateway.security.endpoint_policy import gemini_endpoint_from_path
        endpoint = gemini_endpoint_from_path(getattr(handler, "path", ""))
        path_model = endpoint[0] if endpoint is not None else ""
        if not path_model:
            return ProxyRequestRejected(
                400, "INVALID_REQUEST", "Gemini endpoint has no valid model")
        if raw_model:
            if canonical_model_id(raw_model) != canonical_model_id(path_model):
                return ProxyRequestRejected(
                    400, "INVALID_REQUEST",
                    "Gemini model in the request body must match the endpoint path")
            try:
                payload = json.loads(body)
            except (ValueError, UnicodeDecodeError):
                payload = None
            if isinstance(payload, dict) and "model" in payload:
                payload = dict(payload)
                payload.pop("model", None)
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        raw_model = path_model
    route_model = canonical_model_id(raw_model)
    bound = coordinator.bind_executable_plan(
        plan, body, raw_model, route_model, method,
        session_id=session_id,
    )
    if bound[0] != "ok":
        _, status, code, message = bound
        return ProxyRequestRejected(status, code, message)

    _, bound_plan, body, route_model, route_model_resolved = bound
    return PreparedProxyRequest(
        plan=bound_plan,
        body=body,
        request_has_safeguards=request_has_safeguards,
        session_id=session_id,
        raw_model=raw_model,
        route_model=route_model,
        route_model_resolved=route_model_resolved,
    )
