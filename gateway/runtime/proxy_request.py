"""Pure request-body preparation for the gateway proxy boundary."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Union

from gateway.routing import _safe_provider_identifier, canonical_model_id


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
    body = b"" if method in {"GET", "HEAD", "DELETE"} else handler._read_body()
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
    session_id = _safe_provider_identifier(
        handler.headers.get("X-Locus-Local-Session", "")
        or handler.headers.get("X-FI-Local-Session", "")
        or handler.headers.get("X-Session-Id", ""),
        128,
    )
    raw_model = handler._extract_model(body)
    route_model = canonical_model_id(raw_model)
    bound = coordinator.bind_executable_plan(
        plan, body, raw_model, route_model, method,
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
