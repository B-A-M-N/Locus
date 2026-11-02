from __future__ import annotations

import time
from dataclasses import dataclass, replace
from typing import Any, Optional

from gateway.runtime.context import (
    RequestPlan, RequestResources, RuntimeGeneration, new_logical_request_id,
)
from gateway.runtime.coordinator_support import *  # shared protocol helpers
from gateway.runtime.coordinator_support import _attempt_category

class CoordinatorSettlementMixin:
    def settle_request(self, outcome: Any, resources: RequestResources) -> None:
        """Release every acquired resource exactly once."""
        try:
            resources.close()
        except Exception:
            pass


    def settle_delegation(self, holder: Any, resources: Any,
                          log_entry: Any) -> None:
        """Common cleanup for the delegated (coordinator-executed) path.

        Releases the currently held admission ticket (initial or
        re-admitted), closes the request scope (credential lease and any
        remaining registrations; the budget hold was already settled with
        typed semantics inside ``execute_logical_request``, and scope
        close only frees the idempotent hold -- never uncertain
        liability), then finalizes the request log exactly once
        (``_complete_request_log`` is idempotent, so the legacy loop's
        own finally stays safe on the fallback path, which never calls
        this). Every step runs: a ticket-release failure still closes
        resources and completes the log.
        """
        handler = self.handler
        cancelled = (
            getattr(log_entry, "cancellation_cause", "") ==
            "client_disconnected")
        try:
            if holder is not None:
                # Final settlement must NEVER re-acquire ingress for a
                # retry wait: with transition=False the durable ticket is
                # released (and the logical ticket closed) without touching
                # the worker pools.  Any still-held execution slot is
                # balanced exactly once by the terminal execution cleanup,
                # so settlement can never block on saturated ingress.
                try:
                    holder.release(cancelled=cancelled, transition=False)
                except Exception:
                    # Terminal path: nobody will retry this holder, and
                    # its ticket is the only handle on a still-charged
                    # shared reservation (local counters already rolled
                    # back by the failed release). Stash it on the
                    # controller -- a reachable owner holding no capacity
                    # accounting -- so the next admission drain or an
                    # explicit reconcile reclaims it exactly once
                    # instead of stranding it with the dropped holder.
                    # Best-effort and never masking: the original fault
                    # still propagates fail-closed.
                    try:
                        stash = getattr(
                            holder, "stash_stranded_shared", None)
                        if callable(stash):
                            stash()
                    except Exception:
                        pass
                    raise
                holder.close_logical()
        finally:
            try:
                if resources is not None:
                    resources.close()
            finally:
                complete = getattr(
                    handler, "_complete_request_log", None)
                if complete is not None:
                    complete(log_entry)


    def _legacy_generation(self) -> RuntimeGeneration:
        from gateway.config import freeze_config

        handler = self.handler
        config = getattr(handler, "config", None)
        # Pin an immutable snapshot, not the live mutable handler config:
        # otherwise a reload mid-request mixes the new config with the
        # old generation's components. Freeze a copy; the handler's own
        # object is left untouched for the legacy path.
        if config is not None:
            try:
                config = freeze_config(config)
            except Exception:
                pass
        try:
            from gateway.providers.base import (
                snapshot_transport_policy_from_env as _snap_tp_legacy,
            )
            _legacy_tp = _snap_tp_legacy()
            _legacy_loop = bool(getattr(
                _legacy_tp, "allow_loopback_plaintext", False))
            _legacy_insec = bool(getattr(
                _legacy_tp, "allow_insecure_upstream_auth", False))
            _legacy_reuse = bool(getattr(
                _legacy_tp, "allow_upstream_connection_reuse", False))
            _legacy_reuse_providers = tuple(getattr(
                _legacy_tp, "upstream_connection_reuse_providers", ()) or ())
        except Exception:
            _legacy_loop = False
            _legacy_insec = False
            _legacy_reuse = False
            _legacy_reuse_providers = ()
        return RuntimeGeneration(
            generation=getattr(config, "generation", 0) or 0,
            config=config,
            environments=dict(getattr(handler, "environments", {}) or {}),
            controllers=dict(getattr(handler, "admission_controllers", {}) or {}),
            principal_resolver=getattr(handler, "principal_resolver", None),
            credential_manager=getattr(handler, "credential_manager", None),
            model_router=getattr(handler, "model_router", None),
            provider_adapter=getattr(handler, "provider_adapter", None),
            environment_adapters=dict(
                getattr(handler, "environment_adapters", None) or {}),
            operational_views=getattr(handler, "operational_views", None),
            health_service=getattr(handler, "health_service", None),
            shared_budget=None,
            transport_allow_loopback_plaintext=_legacy_loop,
            transport_allow_insecure_auth=_legacy_insec,
            transport_allow_connection_reuse=_legacy_reuse,
            transport_connection_reuse_providers=_legacy_reuse_providers,
            source="legacy-handler",
        )
