"""One authoritative adapter-selection order for routing and dispatch.

The executable adapter for a ``(provider, environment)`` pair is resolved
in exactly one place so the adapter whose capabilities authorized a
request is the adapter that executes it. Selection order mirrors the
historical dispatch behavior:

1. an explicit per-provider binding for the target provider;
2. the inbound environment's adapter;
3. the generation default adapter (``None`` when unconfigured, in which
   case dispatch runs the verbatim byte-preserving path).

Routing validation and request dispatch must both call
:func:`select_adapter_for_target`; neither may reconstruct the order from
provider/environment mappings on its own, because those mappings can
drift between validation and dispatch.
"""

from __future__ import annotations

from typing import Any


def select_adapter_for_target(
    generation: Any, provider: str, environment: str = "",
) -> Any:
    """Return the bound adapter for one executable target, or ``None``."""
    provider_adapters = (
        getattr(generation, "provider_adapters", None) or {})
    environment_adapters = (
        getattr(generation, "environment_adapters", None) or {})
    try:
        if provider and provider in provider_adapters:
            return provider_adapters[provider]
    except Exception:
        pass
    try:
        if environment and environment in environment_adapters:
            return environment_adapters[environment]
    except Exception:
        pass
    return getattr(generation, "provider_adapter", None)


def adapter_feature_set(adapter: Any) -> frozenset:
    """Return the adapter's declared feature set, empty on any failure.

    A provider whose adapter cannot be inspected contributes no
    verifiable capability: unknown model-level claims against it stay
    rejected (fail-closed), never assumed.
    """
    if adapter is None:
        return frozenset()
    try:
        return frozenset(
            getattr(adapter.capabilities(), "features", None) or ())
    except Exception:
        return frozenset()


def adapter_features_lookup(generation: Any) -> Any:
    """Build a (provider, environment) -> feature-set lookup over one generation.

    The returned ``features_for(provider, environment="")`` resolves the
    adapter through :func:`select_adapter_for_target` on every call, so
    capability validation uses the exact adapter that would execute the
    same ``(provider, environment)`` binding at dispatch. Two
    environments sharing one provider never borrow each other's feature
    declarations: each environment resolves to its own adapter, the
    explicit provider binding, or the generation default — in that order.
    An unresolvable binding yields an empty set, keeping unknown claims
    rejected (fail-closed), never assumed.
    """

    def features_for(provider: str, environment: str = "") -> frozenset:
        return adapter_feature_set(
            select_adapter_for_target(generation, provider, environment))

    return features_for
