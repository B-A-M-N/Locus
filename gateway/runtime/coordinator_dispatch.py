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


def invoke_attempt(
    run_attempt: Any,
    *,
    adapter: Any,
    target: Any,
    request: Any,
    credential: Any,
    required_features: Any,
    timeout: float,
    deadline_monotonic: Any,
    max_body_bytes: Any,
    max_stream_bytes: Any,
    adapter_terminal_detection: bool,
    adapter_name: str,
    transport_backend: str = "python",
    vector_socket: str | None = None,
    vector_expected_uid: int | None = None,
    transport_context: Any = None,
) -> AttemptResult:
    """Translate the provider boundary into explicit execution evidence."""
    from gateway.providers.base import (
        AdapterCapabilitiesError,
        PreDispatchValidationError,
    )

    extra_kwargs: dict[str, Any] = {}
    _tb = str(transport_backend or "python").strip().lower()
    if _tb in {"vector", "shadow"}:
        extra_kwargs["transport_backend"] = _tb
        extra_kwargs["vector_socket"] = vector_socket
        extra_kwargs["vector_expected_uid"] = vector_expected_uid
        extra_kwargs["transport_context"] = transport_context

    try:
        return run_attempt(
            adapter=adapter,
            target=target,
            request=request,
            credential=credential,
            required_features=required_features,
            timeout=timeout,
            deadline_monotonic=deadline_monotonic,
            max_body_bytes=max_body_bytes,
            max_stream_bytes=max_stream_bytes,
            adapter_terminal_detection=adapter_terminal_detection,
            **extra_kwargs,
        )
    except (AdapterCapabilitiesError, PreDispatchValidationError) as exc:
        kind = (
            ProviderErrorKind.CAPABILITY_ERROR
            if isinstance(exc, AdapterCapabilitiesError)
            else ProviderErrorKind.INVALID_REQUEST
        )
        return AttemptResult(
            adapter_name=adapter_name,
            target=target,
            request=request,
            error=ProviderError(
                kind=kind,
                message="refused before dispatch: %s" % (exc,),
            ),
            evidence=ExecutionOutcome.NOT_SENT,
        )
    except Exception as exc:
        # The boundary raised around an unknown dispatch point: treat it
        # conservatively as possibly executed, never as proven NOT_SENT.
        return AttemptResult(
            adapter_name=adapter_name,
            target=target,
            request=request,
            error=ProviderError(
                kind=ProviderErrorKind.UNKNOWN,
                message="attempt raised: %s: %s" % (
                    type(exc).__name__, exc),
            ),
            evidence=ExecutionOutcome.UNKNOWN,
        )
