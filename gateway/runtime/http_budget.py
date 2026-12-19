"""Spend preflight and output-exposure policy for HTTP requests."""
from __future__ import annotations

import datetime
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from gateway.accounting import (
    BudgetDecision,
    BudgetExceededError,
    BudgetPeriod,
    BudgetScope,
)
from gateway.accounting.usage import UsageObservation
from gateway.providers import TokenCount, UsageProvenance
from gateway.runtime.coordinator_support import physical_attempt_id


def _output_cap_with_provenance(
    payload: Any,
    *,
    model_max: Any = None,
    default_max: Any = None,
) -> Any:
    """Output-token ceiling plus where the bound is enforced.

    Returns ``(cap, source)`` where source is one of ``"declared"``
    (the client's own in-payload cap, provider-enforced on forward),
    ``"model"`` (the adapter-declared model/provider maximum,
    provider-enforced by nature), ``"default"`` (the operator's
    assumption, enforced NOWHERE unless the caller propagates it), or
    ``(None, None)`` for unbounded exposure. Resolution order matches
    ``_output_exposure_tokens``: largest valid declaration first, then
    the model maximum, then the operator default. P1-04: a caller that
    prices an operator-default cap without propagating it into the
    provider request is under-reserved -- the provider can generate
    past it -- so the provenance tells the caller whether the priced
    number is a real bound or must still be made real.
    """
    declared = None
    if isinstance(payload, dict):
        for key in ("max_tokens", "max_completion_tokens",
                    "max_output_tokens"):
            raw = payload.get(key)
            if (isinstance(raw, int) and not isinstance(raw, bool)
                    and raw > 0
                    and (declared is None or raw > declared)):
                declared = raw
    if declared is not None:
        return declared, "declared"
    for candidate, source in ((model_max, "model"),
                              (default_max, "default")):
        if (isinstance(candidate, int) and not isinstance(candidate, bool)
                and candidate > 0):
            return candidate, source
    return None, None


def _output_exposure_tokens(
    payload: Any,
    *,
    model_max: Any = None,
    default_max: Any = None,
) -> Any:
    """Conservative output-token ceiling for budget preflight, or None.

    C1-04: the spend estimate must cover a BOUNDED output exposure --
    the input estimate is not a conservative upper bound for generated
    output. Resolution order: the final routed request's declared cap
    (``max_tokens`` / ``max_completion_tokens`` /
    ``max_output_tokens``) is authoritative -- the largest valid
    declaration wins, so conflicting aliases reserve conservatively;
    then the adapter-declared model/provider maximum; then the
    operator-configured default maximum. All three absent means the
    exposure is UNBOUNDED (None): under enforced spending the caller
    denies before dispatch; in observation-only mode the caller keeps
    its legacy input-estimate fallback. Malformed declarations
    (non-int, bool, non-positive) are ignored -- a bad field must
    neither shrink the reservation nor invent a ceiling.
    """
    cap, _source = _output_cap_with_provenance(
        payload, model_max=model_max, default_max=default_max)
    return cap


def _model_output_limit(adapter: Any) -> Any:
    """Return the adapter-declared output limit, if it exposes one."""
    if adapter is None:
        return None
    try:
        capabilities = adapter.capabilities()
    except Exception:
        capabilities = None
    if capabilities is None:
        return None
    return (getattr(capabilities, "extras", None) or {}).get(
        "max_output_tokens")


def apply_output_cap_policy(
    *, payload: Any, adapter: Any, intent: Any, verbatim: bool,
    default_max_output_tokens: Any = None,
    prefer_default: bool = False,
) -> Any:
    """Make the selected output bound real before any accounting branch.

    Explicit valid client limits remain authoritative. Model/operator defaults
    are inserted only into a missing provider-supported field. Raw verbatim
    forwarding is never rewritten.
    """
    if verbatim or not isinstance(payload, dict):
        return None
    model_max = _model_output_limit(adapter)
    if prefer_default and isinstance(default_max_output_tokens, int) and (
            default_max_output_tokens > 0):
        model_max = (min(default_max_output_tokens, model_max)
                     if isinstance(model_max, int) and not isinstance(
                         model_max, bool) and model_max > 0
                     else default_max_output_tokens)
        default_max_output_tokens = None
    cap, source = _output_cap_with_provenance(
        payload, model_max=model_max,
        default_max=default_max_output_tokens)
    if cap is None or source == "declared":
        return cap
    from gateway.providers.execution import output_cap_field_for_intent
    field = output_cap_field_for_intent(intent)
    if field is not None and field not in payload:
        payload[field] = cap
    return cap



@dataclass(frozen=True)
class HTTPBudgetContext:
    service: Any
    reservation: Any
    budget_ownership: Any
    denial: Any = None
    estimated_cost: Any = None


def prepare_http_budget(
    *,
    generation: Any,
    adapter: Any,
    payload: Any,
    verbatim: bool,
    intent: Any,
    target_provider: str,
    target: Any,
    model: str,
    env: str,
    client: str,
    spend_credential_id: str,
    credential_version: str,
    est_tokens: int,
    predicted_input_tokens: int | None = None,
    coordinator: Any,
    plan: Any,
    request_id: str,
    resources: Any,
    default_max_output_tokens: Any,
    is_metadata: bool = False,
) -> HTTPBudgetContext:
    """Price bounded output exposure and acquire its hold before dispatch."""
    service = getattr(generation, "accounting_service", None)
    plan_is_metadata = bool(getattr(plan, "is_metadata", False))
    if bool(is_metadata) != plan_is_metadata:
        decision = BudgetDecision(
            allowed=False,
            scope=BudgetScope.GLOBAL,
            period=BudgetPeriod.DAILY,
            limit=Decimal("0"),
            spend_so_far=Decimal("0"),
            projected_spend=Decimal("0"),
            reason="metadata classification mismatch between request binding and execution",
            diagnostic_reason="metadata_classification_mismatch",
        )
        return HTTPBudgetContext(
            service=service,
            reservation=None,
            budget_ownership=None,
            denial=BudgetExceededError(decision),
            estimated_cost=None,
        )
    if is_metadata:
        return HTTPBudgetContext(
            service=service,
            reservation=None,
            budget_ownership=None,
            estimated_cost=None,
        )
    reservation = None
    estimated_cost = None
    if service is not None:
        model_max = _model_output_limit(adapter)
        output_cap, cap_source = _output_cap_with_provenance(
            payload,
            model_max=model_max,
            default_max=default_max_output_tokens,
        )
        if verbatim and cap_source == "default":
            # Raw passthrough cannot enforce an operator-only default.
            output_cap, cap_source = None, None
        from gateway.credentials import route_account_identity
        target_account = (
            getattr(target, "account", "")
            or (route_account_identity(env) if env else "")
            or ""
        )
        obs = UsageObservation(
            provider=target_provider,
            account=target_account,
            model=model,
            route_id=env,
            client_identity=client,
            credential_id=spend_credential_id,
            credential_version=credential_version,
            attempt=0,
            wasted=False,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
            input_tokens=TokenCount(
                value=(int(predicted_input_tokens)
                       if isinstance(predicted_input_tokens, int)
                       and not isinstance(predicted_input_tokens, bool)
                       and predicted_input_tokens >= 0 else est_tokens),
                provenance=UsageProvenance.ESTIMATED),
            output_tokens=(TokenCount(
                value=output_cap, provenance=UsageProvenance.ESTIMATED)
                if output_cap is not None else None),
        )
        estimate = service.estimate_for(obs)
        unpriced_reason = None
        if estimate is None:
            estimate_with_reason_fn = getattr(service, "estimate_with_reason", None)
            if callable(estimate_with_reason_fn):
                _, unpriced_reason = estimate_with_reason_fn(obs)
            else:
                from gateway.accounting.pricing import unpriceable_reason
                prices = getattr(service, "_prices", None)
                unpriced_reason = unpriceable_reason(obs, prices) if prices is not None else "unpriced_model"
        estimated_cost = estimate
        try:
            _checked, reservation = coordinator.check_budget(
                plan, estimate,
                provider=target_provider,
                account=target_account,
                model=model,
                attempt_id=physical_attempt_id(request_id, 1),
                estimated_input_tokens=est_tokens,
                unpriced_reason=unpriced_reason)
        except BudgetExceededError as exc:
            return HTTPBudgetContext(
                service=service,
                reservation=None,
                budget_ownership=None,
                denial=exc,
                estimated_cost=estimated_cost,
            )

    budget_ownership = None
    if reservation is not None:
        budget_ownership = resources.register_budget_ownership(
            reservation, service)
    return HTTPBudgetContext(
        service=service,
        reservation=reservation,
        budget_ownership=budget_ownership,
        estimated_cost=estimated_cost,
    )
