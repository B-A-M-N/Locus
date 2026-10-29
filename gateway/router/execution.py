"""gateway.router.execution — turn a RoutingDecision into an executable target.

The resolver owns candidate filtering; this module owns the request-path
contract around the decision:

- capture the decision (never discard it),
- enforce the inbound environment boundary (an alias must not silently
  escape staging into production),
- reauthorize the executable provider/account/model against the
  principal's scopes (authorization of the preliminary inbound environment
  alone is not enough),
- translate the outbound body to the target's upstream model id.

A coordinator either accepts the authorized decision or returns a typed
routing failure. No routing algorithm lives here.
"""

from __future__ import annotations

import json
from typing import Any, Mapping, Optional, Sequence, Tuple

from gateway.models.capabilities import (
    FEATURE_MULTIMODAL,
    FEATURE_REASONING,
    FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT,
    FEATURE_TOOLS,
)
from gateway.router.errors import (
    CrossEnvironmentFallbackDenied,
    NotPermittedError,
    RoutingError,
    UnknownRequestModelError,
)
from gateway.router.resolver import RoutingDecision
from gateway.security.authorization import authorize_scope

__all__ = [
    "apply_target_model",
    "request_requirements",
    "resolve_executable_target",
    "routing_http_status",
]


def request_requirements(
    body: bytes,
) -> Tuple[Tuple[str, ...], Optional[int]]:
    """Capabilities and context the request body demands.

    Inspected, never trusted for authorization: the resolver still
    enforces permissions, and the adapter still refuses unpreservable
    features. Returns (required_features, context_tokens); unparseable
    bodies demand nothing (the router then decides on permissions alone).
    """
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return (), None
    if not isinstance(payload, dict):
        return (), None
    features: list = []
    if payload.get("stream") is True:
        features.append(FEATURE_STREAMING)
    messages = payload.get("messages")
    if isinstance(payload.get("tools"), list) or (
        isinstance(messages, list)
        and any(isinstance(m, dict) and m.get("tool_calls") for m in messages)
    ):
        features.append(FEATURE_TOOLS)
    if isinstance(payload.get("response_format"), dict):
        features.append(FEATURE_STRUCTURED_OUTPUT)
    if isinstance(payload.get("reasoning"), dict):
        features.append(FEATURE_REASONING)
    content = payload.get("messages") or payload.get("content") or payload.get("input")
    if _has_non_text_content(content):
        features.append(FEATURE_MULTIMODAL)
    return tuple(features), None


def _has_non_text_content(node: Any, depth: int = 0) -> bool:
    if depth > 6:
        return False
    if isinstance(node, dict):
        kind = node.get("type")
        if isinstance(kind, str) and kind in {
            "image_url", "image", "input_image", "audio", "file",
        }:
            return True
        return any(_has_non_text_content(v, depth + 1) for v in node.values())
    if isinstance(node, list):
        return any(_has_non_text_content(v, depth + 1) for v in node)
    return False


def resolve_executable_target(
    *,
    router: Any,
    requested_model: str,
    permissions: Any,
    inbound_environment: str,
    required_features: Sequence[str] = (),
    context_tokens: Optional[int] = None,
    max_cost: Optional[float] = None,
) -> RoutingDecision:
    """Capture the RoutingDecision and validate it as the execution target.

    Raises the resolver's typed errors unchanged, plus:
    - :class:`CrossEnvironmentFallbackDenied` when the winning target
      leaves the inbound environment without explicit fallback
      authorization (model equivalence alone never authorizes changing
      credential accounts or security domains);
    - :class:`AuthorizationDenied` when the executable
      provider/account/model is outside the principal's scopes, checked on
      BOTH the requested identity and the executable target.
    """
    # Imported here so gateway.router stays importable without the security
    # package at module load; resolver.py already depends on it.
    from gateway.security.auth import AuthorizationDenied

    decision = router.resolve(
        requested_model,
        permissions=permissions,
        required_features=required_features,
        context_tokens=context_tokens,
        max_cost=max_cost,
    )
    target = decision.target
    if target.environment and target.environment != inbound_environment:
        raise CrossEnvironmentFallbackDenied(
            f"routing target for {requested_model!r} leaves environment "
            f"{inbound_environment!r} for {target.environment!r} without "
            f"an authorized cross-environment fallback"
        )
    # An unscoped principal (permissions None) is unrestricted everywhere,
    # exactly as the resolver treats it; anything else is rechecked against
    # the EXECUTABLE target, not just the requested identity.
    if permissions is not None and not authorize_scope(
        permissions,
        provider=target.provider,
        account=target.account,
        model=target.registry_model or target.model_id,
        account_aliases=(target.environment,) if target.environment else (),
        model_aliases=(target.model_id,) if target.model_id else (),
    ):
        raise AuthorizationDenied(
            f"executable target {target.provider}/{target.account}/"
            f"{target.model_id} is not permitted for this client"
        )
    return decision


def apply_target_model(body: bytes, target_model_id: str) -> Tuple[bytes, bool]:
    """Rewrite a JSON body's ``model`` field to the executable upstream id.

    Returns (body, changed). Non-JSON bodies and bodies without a ``model``
    field pass through untouched: translation that is not supported must
    never silently corrupt the payload.
    """
    if not target_model_id:
        return body, False
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return body, False
    if not isinstance(payload, dict) or "model" not in payload:
        return body, False
    if payload.get("model") == target_model_id:
        return body, False
    payload["model"] = target_model_id
    try:
        return (
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            ),
            True,
        )
    except (TypeError, ValueError):
        return body, False


def routing_http_status(exc: BaseException) -> Tuple[int, str]:
    """Client-facing (status, code) for a routing/execution failure.

    Preserves the live path's historical mapping (unknown/disallowed ->
    404 ``model_not_routed``; other routing failures -> 503
    ``model_unroutable``) and adds 403 for boundary/reauthorization
    failures. PrincipalErrors keep their own status/code.
    """
    from gateway.security.auth import PrincipalError

    if isinstance(exc, PrincipalError):
        return exc.status, exc.code
    if isinstance(exc, CrossEnvironmentFallbackDenied):
        return 403, "cross_environment_fallback_denied"
    if isinstance(exc, (UnknownRequestModelError, NotPermittedError)):
        return 404, "model_not_routed"
    if isinstance(exc, RoutingError):
        return 503, "model_unroutable"
    raise exc
