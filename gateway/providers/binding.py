"""Binding provider adapters to route environments.

Owner: ``gateway.providers``. Which adapter serves which environment is a
PROVIDER decision: it is the registry's own lookup applied to the gateway's
environment table. Binding is STRICT by default: an environment whose
configured provider has no registered adapter raises
``UnknownProviderError`` at startup instead of silently serving the route
with the legacy outbound scheme and terminal rule. Legacy passthrough for
such routes is available ONLY through the explicit opt-in flag
``FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH=1``.
"""

from __future__ import annotations

import logging
import os

from gateway.config import provider_for_environment, resolve_environments
from gateway.environment import gateway_env
from gateway.providers.base import UnknownProviderError
from gateway.providers.registry import get

logger = logging.getLogger("locus")

__all__ = [
    "LEGACY_PASSTHROUGH_ENV_VAR",
    "bind_provider_adapters",
    "legacy_passthrough_opted_in",
]


#: Explicit opt-in flag for legacy passthrough. When set to a truthy value
#: (``1``/``true``/``yes``/``on``), an environment whose configured provider
#: has no registered adapter keeps the legacy outbound scheme and terminal
#: rule (with a warning) instead of failing startup. Default (unset/empty):
#: strict — the missing adapter raises `UnknownProviderError`.
LEGACY_PASSTHROUGH_ENV_VAR = "FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH"
PASSTHROUGH_ENV_VAR = "LOCUS_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH"


def legacy_passthrough_opted_in() -> bool:
    """Whether the operator explicitly opted into legacy passthrough."""
    return (gateway_env(PASSTHROUGH_ENV_VAR, "") or "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )


# ---------------------------------------------------------------------------
# Environment -> adapter binding
# ---------------------------------------------------------------------------
#
# Which provider adapter serves which route environment. This belongs to the
# provider package: it is the provider registry's own lookup, applied to the
# gateway's environment table.

def bind_provider_adapters(handler, config=None) -> None:
    """OPT-IN: bind provider adapters from the FI_GW_* environment.

    Two independent opt-ins are wired here:

    - GLOBAL (historical, unchanged): ``FI_GW_PROVIDER_ADAPTER`` binds one
      adapter for every route. Uses the provider registry's own lookup: a
      known name binds the shared registry adapter instance, and adapter-
      owned stream terminal detection is enabled exactly when the adapter
      carries its own ``terminal_result`` vocabulary. Unset or empty leaves
      the global binding byte-for-byte unchanged (adapter None, terminal
      detection off). An unknown name raises ``UnknownProviderError``:
      startup must fail loudly, never silently fall back to a default
      adapter.

    - PER ENVIRONMENT (FI_GW_ENVIRONMENT_PROVIDERS): with a non-empty
      binding table, every configured environment whose provider is a
      REGISTERED provider name gets the shared registry adapter instance in
      ``handler.environment_adapters``. An environment whose provider is
      NOT registered raises ``UnknownProviderError`` (strict by default):
      a missing configured adapter must never silently degrade to the
      legacy outbound scheme and terminal rule. The ONLY exception is the
      explicit legacy-passthrough opt-in
      (``FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH=1``), under which
      the route keeps the legacy scheme/terminal rule and the fact is
      logged. With the table unset the map stays EMPTY, so startup is
      byte-for-byte identical to the single-provider gateway.
    """
    raw = (gateway_env("PROVIDER_ADAPTER", "") or "").strip()
    if not raw:
        handler.provider_adapter = None
        handler.adapter_terminal_detection = False
    else:
        adapter = get(raw)  # gateway.providers.registry.get: raises on unknown
        handler.provider_adapter = adapter
        handler.adapter_terminal_detection = callable(
            getattr(adapter, "terminal_result", None)
        )
    handler.environment_adapters = {}
    config = getattr(handler, "config", None)
    if config is None or not getattr(config, "environment_providers", None):
        return
    for name in resolve_environments(config):
        try:
            provider = provider_for_environment(config, name)
        except KeyError:
            # Unreachable through validated configuration; never a startup
            # crash — the environment simply gets no adapter.
            logger.warning(
                "environment %r has no provider binding in "
                "FI_GW_ENVIRONMENT_PROVIDERS; binding no adapter for it",
                name,
            )
            continue
        try:
            handler.environment_adapters[name] = get(provider)
        except UnknownProviderError:
            if not legacy_passthrough_opted_in():
                raise
            logger.warning(
                "environment %r is bound to provider %r, which is not a "
                "registered provider adapter; legacy passthrough "
                "explicitly opted in via %s, so the route keeps the "
                "legacy outbound auth scheme and terminal rule",
                name, provider, LEGACY_PASSTHROUGH_ENV_VAR,
            )
