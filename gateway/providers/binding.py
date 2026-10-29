"""Binding provider adapters to route environments.

Owner: ``gateway.providers``. Which adapter serves which environment is a
PROVIDER decision: it is the registry's own lookup applied to the gateway's
environment table, and it is where an unregistered provider name is
tolerated (the route keeps the legacy outbound scheme and terminal rule)
rather than crashing startup.
"""

from __future__ import annotations

import logging
import os

from gateway.config import provider_for_environment, resolve_environments
from gateway.providers.base import UnknownProviderError
from gateway.providers.registry import get

logger = logging.getLogger("fi_gateway")

__all__ = ["bind_provider_adapters"]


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
      NOT registered does not crash startup: its provider identity still
      drives credentials and provider scope authorization, but the route
      simply has no adapter of its own (the legacy outbound scheme and
      terminal rule apply unless the global binding covers it) and the fact
      is logged. With the table unset the map stays EMPTY, so startup is
      byte-for-byte identical to the single-provider gateway.
    """
    raw = os.environ.get("FI_GW_PROVIDER_ADAPTER", "").strip()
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
            logger.warning(
                "environment %r is bound to provider %r, which is not a "
                "registered provider adapter; the route keeps the legacy "
                "outbound auth scheme and terminal rule",
                name, provider,
            )
