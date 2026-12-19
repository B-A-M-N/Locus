"""Construct eligible native batch executors from pinned runtime inputs."""

from __future__ import annotations

from typing import Any, Callable, Dict


def serving_capacity_mode(generation: Any, provider: str = "") -> str:
    """Resolve the physical capacity authority for native batch execution.

    Native batch work must reserve through the same authority as foreground
    requests. The installed generation's immutable mode is authoritative; a
    conflicting process setting is refused instead of creating split-brain
    headroom accounting. Legacy generations without a pinned mode use the
    configured default once at construction.
    """
    from gateway.batch.native_common import BatchHeadroomNotConfigured
    from gateway.runtime.capacity_authority import (
        configured_default_mode,
        resolve_capacity_mode,
    )

    generation_mode = ""
    try:
        from gateway.runtime.context import RuntimeGeneration
        if isinstance(generation, RuntimeGeneration):
            pinned = getattr(generation, "capacity_mode", "")
            if pinned:
                generation_mode = str(pinned)
    except Exception:
        generation_mode = ""

    try:
        default_mode = generation_mode or configured_default_mode()
        if generation_mode:
            try:
                current_mode = str(configured_default_mode() or "")
            except Exception:
                current_mode = ""
            if current_mode and current_mode != generation_mode:
                raise BatchHeadroomNotConfigured(
                    "the installed generation's capacity mode (%s) "
                    "does not match the serving configuration (%s): "
                    "the physical capacity authority is ambiguous"
                    % (generation_mode, current_mode))
        return str(resolve_capacity_mode("", default=default_mode))
    except BatchHeadroomNotConfigured:
        raise
    except Exception as exc:
        raise BatchHeadroomNotConfigured(
            "the serving capacity authority could not be resolved "
            "for a native batch submission: %s" % exc) from exc


def build_native_executor(
    *,
    provider: str,
    principal: Any,
    environment: str,
    generation: Any,
    policy: Dict[str, Any],
    get_service: Callable[[], Any],
    batch_service: Any = None,
    capacity_mode_resolver: Callable[[Any, str], str],
    factory_override: Any = None,
) -> Any:
    """Build only allowlisted native executors with pinned bindings.

    Service construction is lazy and occurs only after provider allowlist,
    generation authority, and bound adapter capability checks pass.
    """
    provider_l = str(provider or "").strip().lower()
    allowlist = {str(item).strip().lower()
                 for item in (policy.get("native_providers", ()) or ())
                 if str(item).strip()}
    if not provider_l or provider_l not in allowlist:
        return None
    try:
        from gateway.runtime.context import RuntimeGeneration
        from gateway.batch.store import BatchExecutorAuthority
    except Exception:
        return None
    if not isinstance(generation, RuntimeGeneration):
        return None
    authority = getattr(generation, "batch_executor_authority", None)
    if not isinstance(authority, BatchExecutorAuthority):
        authority = generation.controllers.get("batch_executor")
    if not isinstance(authority, BatchExecutorAuthority):
        return None

    from gateway.router.adapter_selection import select_adapter_for_target
    adapter = select_adapter_for_target(generation, provider_l, environment)
    caps = None
    if adapter is not None:
        try:
            caps = adapter.capabilities()
        except Exception:
            caps = None
    from gateway.providers.types import FEATURE_NATIVE_BATCH
    if caps is None or not caps.has_feature(FEATURE_NATIVE_BATCH):
        return None

    service = batch_service if batch_service is not None else get_service()
    accounting_service = getattr(generation, "accounting_service", None)
    budget_guard = (getattr(accounting_service, "guard", None)
                    if accounting_service is not None else None)
    headroom_guard = None
    profile = policy.get("provider_profiles", {}).get(provider_l)
    reserve = int(policy.get("foreground_headroom_reserve", 1))
    if profile is not None and getattr(profile, "foreground_reserve", None) is not None:
        reserve = max(reserve, int(profile.foreground_reserve))
    require_headroom = bool(
        policy.get("foreground_headroom_enabled", False)
        or (profile is not None
            and getattr(profile, "foreground_reserve", None) is not None))
    if require_headroom:
        from gateway.batch.headroom import ForegroundHeadroomGuard
        controller = (getattr(generation, "controllers", {}) or {}).get(
            environment)
        capacity_mode = capacity_mode_resolver(generation, provider_l)
        headroom_guard = ForegroundHeadroomGuard(
            controller, reserve=reserve, enabled=True,
            capacity_mode=capacity_mode)
    common = dict(
        store=service.store,
        provider_caps=caps,
        native_providers=tuple(policy.get("native_providers", ()) or ()),
        principal=principal,
        credential_manager=getattr(generation, "credential_manager", None),
        budget_usd=float(policy.get("budget_usd", 0.0) or 0.0),
        budget_guard=budget_guard,
        accounting_service=accounting_service,
        estimate_micros=None,
        require_foreground_headroom=require_headroom,
        headroom_guard=headroom_guard,
        authority=authority,
    )
    if factory_override is not None:
        return factory_override(provider_l, **common)
    if provider_l == "openrouter":
        from gateway.batch.openrouter_executor import OpenRouterNativeBatchExecutor
        return OpenRouterNativeBatchExecutor(**common)
    if provider_l == "anthropic":
        from gateway.batch.anthropic_executor import AnthropicNativeBatchExecutor
        return AnthropicNativeBatchExecutor(**common)
    if provider_l == "openai":
        from gateway.batch.openai_executor import OpenAINativeBatchExecutor
        return OpenAINativeBatchExecutor(**common)
    return None
