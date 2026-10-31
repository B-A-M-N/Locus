"""Final route and credential checks before a provider dispatch."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from gateway.lifecycle import ExecutionOutcome
from gateway.providers.base import ProviderError, ProviderErrorKind
from gateway.providers.execution import AttemptResult


@dataclass(frozen=True)
class DispatchEligibility:
    route_generation: int
    refusal: Optional[AttemptResult] = None
    reason: str = ""
    transition_reason: str = ""
    error_code: str = ""
    retry_decision: str = ""


def authorize_dispatch(
    *,
    route_name: str,
    credential_id: str,
    credential_version: str,
    adapter_name: str,
    target: Any,
    request: Any,
) -> DispatchEligibility:
    """Recheck mutable route and key health immediately before each attempt.

    A refusal carries NOT_SENT evidence and therefore cannot create spend or
    justify replay. Infrastructure lookup failures in credential health keep
    the established fail-open lookup behavior; a known ineligible key refuses.
    """
    from gateway.credentials.route_state import (
        RouteDisabledError,
        disable_version,
        require_route_enabled,
    )

    try:
        generation = (
            require_route_enabled(route_name)
            if (route_name or "").strip() else 0
        )
    except RouteDisabledError as exc:
        message = "refused before dispatch: %s" % (exc,)
        result = AttemptResult(
            adapter_name=adapter_name,
            target=target,
            request=request,
            error=ProviderError(
                kind=ProviderErrorKind.ROUTE_DISABLED, message=message),
            evidence=ExecutionOutcome.NOT_SENT,
            route_disable_generation=disable_version(route_name),
        )
        return DispatchEligibility(
            route_generation=0,
            refusal=result,
            reason="route disabled, no dispatch: " + message,
            transition_reason="route disabled before dispatch; no replay",
            error_code="ROUTE_DISABLED",
            retry_decision="no_retry_route_disabled",
        )

    identity = credential_id or ""
    if identity:
        try:
            from gateway.credentials.health import default_registry
            eligible, state, detail = default_registry().dispatchable(
                identity, credential_version=credential_version or None)
        except Exception:
            eligible, state, detail = True, "", ""
        if not eligible:
            message = (
                "refused before dispatch: credential %s is %s: %s"
                % (identity, state, detail)
            )
            result = AttemptResult(
                adapter_name=adapter_name,
                target=target,
                request=request,
                error=ProviderError(
                    kind=ProviderErrorKind.CREDENTIAL_UNAVAILABLE,
                    message=message,
                ),
                evidence=ExecutionOutcome.NOT_SENT,
            )
            return DispatchEligibility(
                route_generation=generation,
                refusal=result,
                reason="credential ineligible, no dispatch: " + message,
                transition_reason=(
                    "credential ineligible before dispatch; no replay"),
                error_code="CREDENTIAL_UNAVAILABLE",
                retry_decision="no_retry_credential_unavailable",
            )

    return DispatchEligibility(route_generation=generation)
