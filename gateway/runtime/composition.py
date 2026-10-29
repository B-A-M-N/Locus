"""gateway.runtime.composition — authoritative runtime construction.

Builds one validated RuntimeGeneration from configuration before it is
published. A valid GatewayConfig alone never implies executable bindings.
"""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from gateway.runtime.context import RuntimeGeneration


@dataclass
class Runtime:
    """Live gateway runtime: active generation plus install lock."""

    generation: RuntimeGeneration
    manager: Any = None
    audit_log: Any = None
    _lock: Any = field(default_factory=threading.Lock, repr=False)

    @property
    def config(self) -> Any:
        return self.generation.config

    def prepare_generation(self, candidate: Any, source: str = "") -> RuntimeGeneration:
        """Validate candidate and build components without publishing."""
        return build_generation(
            candidate,
            generation_number=self.generation.generation + 1,
            source=source or "reload",
            previous=self.generation,
        )

    def install_generation(self, prepared: RuntimeGeneration,
                           expected: int | None = None) -> RuntimeGeneration:
        """Atomically publish a prepared generation.

        ``expected`` is the caller's precondition on the active generation:
        a mismatch raises :class:`GenerationConflict` and installs nothing,
        so conflicting concurrent administrative updates cannot interleave.
        Old-generation resources are NOT closed here: in-flight requests
        hold their own references (pinned generation) and drain naturally.
        """
        from gateway.config import GenerationConflict

        with self._lock:
            if (expected is not None
                    and expected != self.generation.generation):
                raise GenerationConflict(
                    expected, self.generation.generation)
            self.generation = prepared
            if self.manager is not None:
                try:
                    self.manager._snapshot = _snapshot_for(prepared)  # type: ignore[attr-defined]
                except Exception:
                    pass
        return self.generation


#: Settings that CANNOT be hot-reloaded: they bind the listener socket or
#: size the worker topology at startup. A reload changing any of these is
#: rejected with a typed 400 naming them; the operator must restart.
RESTART_REQUIRED_FIELDS = (
    "bind",
    "port",
    "max_inbound_connections",
    "request_header_timeout",
    "log_file",
)


def restart_required_changes(old: Any, new: Any) -> list:
    """Field names in RESTART_REQUIRED_FIELDS whose values differ."""
    return [
        name for name in RESTART_REQUIRED_FIELDS
        if getattr(old, name, None) != getattr(new, name, None)
    ]


def rebuild_runtime_bindings(config: Any, *, previous: Any = None) -> dict:
    """Build every reloadable runtime binding for ``config``.

    Compilation stage: declarative configuration -> executable components
    (environment table, admission controllers, principal resolver, provider
    adapter bindings). Builds everything WITHOUT publishing: on any
    failure nothing is installed and the caller keeps the previous
    generation active. Durable services (credential store, ledger) are
    reused from ``previous``, never recreated.

    The shared admission budget (when the deployment opts into one
    gateway-wide budget) is inherited from the previous controllers so a
    reload never resets global concurrency accounting.
    """
    from gateway.config import resolve_environments
    from gateway.runtime.composition_helpers import (
        build_controllers_for_config,
    )

    shared_budget = None
    prev_controllers: dict = {}
    if previous is not None:
        prev_controllers = (
            getattr(previous, "controllers", None)
            or getattr(previous, "admission_controllers", None)
            or {}
        )
        for controller in prev_controllers.values():
            candidate = getattr(controller, "shared_budget", None)
            if candidate is not None:
                shared_budget = candidate
                break
    if shared_budget is None and _shared_admission_requested():
        from gateway.admission import SharedAdmissionBudget

        shared_budget = SharedAdmissionBudget.from_config(config)
    controllers = build_controllers_for_config(config)
    if shared_budget is not None:
        for name, controller in controllers.items():
            controller.shared_budget = shared_budget
            controller.account = controller.account or name

    principal_resolver = _build_principal_resolver(config)

    class _Sink:
        pass

    sink = _Sink()
    sink.config = config  # type: ignore[attr-defined]
    from gateway.providers.binding import bind_provider_adapters

    bind_provider_adapters(sink, config)

    return {
        "environments": dict(resolve_environments(config)),
        "controllers": controllers,
        "admission_controller": controllers.get(config.provider_id),
        "principal_resolver": principal_resolver,
        "environment_adapters": getattr(sink, "environment_adapters", None),
        "provider_adapter": getattr(sink, "provider_adapter", None),
        "adapter_terminal_detection": bool(
            getattr(sink, "adapter_terminal_detection", False)),
    }


def _snapshot_for(prepared: RuntimeGeneration) -> Any:
    from gateway.config import ConfigSnapshot

    return ConfigSnapshot(
        generation=prepared.generation, config=prepared.config, source=prepared.source
    )


def build_generation(
    config: Any,
    *,
    generation_number: int = 1,
    source: str = "startup",
    previous: Optional[RuntimeGeneration] = None,
) -> RuntimeGeneration:
    """Construct and validate every executable binding for ``config``.

    Raises on any failure so an invalid adapter / registry / policy can
    never partially replace the active runtime. Durable services are
    reused from ``previous`` when compatible (credential store rows and
    accounting state are referenced, not copied).
    """
    from gateway.config import resolve_environments
    from gateway.runtime.composition_helpers import build_controllers_for_config

    environments = dict(resolve_environments(config))
    controllers = build_controllers_for_config(config)

    principal_resolver = _build_principal_resolver(config)
    credential_manager = getattr(previous, "credential_manager", None)
    model_router = getattr(previous, "model_router", None)
    provider_adapter = getattr(previous, "provider_adapter", None)
    environment_adapters = dict(getattr(previous, "environment_adapters", None) or {})

    shared_budget = getattr(previous, "shared_budget", None)
    if _shared_admission_requested() and shared_budget is None:
        from gateway.admission import SharedAdmissionBudget

        shared_budget = SharedAdmissionBudget.from_config(config)
        for name, controller in controllers.items():
            controller.shared_budget = shared_budget
            controller.account = controller.account or name

    operational_views = getattr(previous, "operational_views", None)
    health_service = getattr(previous, "health_service", None)
    if _operational_views_requested():
        if operational_views is None:
            from gateway.observability.views import OperationalViews

            operational_views = OperationalViews()
        if health_service is None:
            from gateway.observability.health import HealthService, seed_provider_health

            health_service = HealthService()
            seed_provider_health(health_service, environments, config.provider_id)

    # Bind provider adapters without mutating shared class state here; the
    # caller installs the returned mapping atomically with the generation.
    try:
        env_adapters, global_adapter = _bind_adapters(config)
        if env_adapters:
            environment_adapters = env_adapters
        if global_adapter is not None:
            provider_adapter = global_adapter
    except Exception as exc:
        # Unknown configured adapter names fail startup loudly; unregistered
        # per-environment providers fall back to legacy behavior inside the
        # binder itself.
        from gateway.providers import UnknownProviderError

        if isinstance(exc, UnknownProviderError):
            raise
        # Any other binder failure must not partially install.
        raise

    return RuntimeGeneration(
        generation=generation_number,
        config=config,
        environments=environments,
        controllers=controllers,
        principal_resolver=principal_resolver,
        credential_manager=credential_manager,
        model_router=model_router,
        provider_adapter=provider_adapter,
        environment_adapters=environment_adapters,
        operational_views=operational_views,
        health_service=health_service,
        shared_budget=shared_budget,
        source=source,
    )


def build_runtime(config: Any, source: str = "startup") -> Runtime:
    """Construct the initial runtime; fails loudly on invalid subsystems."""
    from gateway.config import ConfigManager

    manager: Any = None
    if os.environ.get("FI_GW_CONFIG_RELOAD", "").strip().lower() in (
        "1", "true", "yes", "on",
    ):
        manager = ConfigManager(config, source=source)
        generation_number = manager.generation
    else:
        generation_number = 1
    generation = build_generation(
        config, generation_number=generation_number, source=source
    )
    audit_log = None
    if manager is not None:
        try:
            from gateway.observability.audit import OperationalAuditLog

            audit_log = OperationalAuditLog()
        except Exception:
            audit_log = None
    return Runtime(generation=generation, manager=manager, audit_log=audit_log)


def _build_principal_resolver(config: Any) -> Any:
    from gateway.security import PrincipalResolver

    return PrincipalResolver(
        permissions_by_client=getattr(config, "client_permissions", {}),
        quotas_by_client=getattr(config, "client_quotas", {}),
    )


def _shared_admission_requested() -> bool:
    return os.environ.get("FI_GW_SHARED_ADMISSION", "").strip().lower() in (
        "1", "true", "yes", "on",
    )


def _operational_views_requested() -> bool:
    return os.environ.get("FI_GW_OPERATIONAL_VIEWS", "").strip().lower() in (
        "1", "true", "yes", "on",
    )


def _bind_adapters(config: Any) -> Any:
    from gateway.providers.binding import bind_provider_adapters

    class _Sink:
        pass

    sink = _Sink()
    sink.config = config  # type: ignore[attr-defined]
    bind_provider_adapters(sink, config)
    return (
        getattr(sink, "environment_adapters", None),
        getattr(sink, "provider_adapter", None),
    )
