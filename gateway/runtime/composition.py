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

        The ONLY publication API: the manager transaction and the runtime
        reference swap happen under one installation lock, so the manager
        and the runtime can never publish independently (no mixed
        generations). ``expected`` is the caller's precondition on the
        active generation: a mismatch raises :class:`GenerationConflict`
        and installs nothing. The authoritative generation number comes
        from the manager transaction; the prepared bindings are re-stamped
        with it before publication. Old-generation resources are NOT
        closed here: in-flight requests hold their own references (pinned
        generation) and drain naturally.
        """
        from dataclasses import replace as _replace

        from gateway.config import GenerationConflict

        with self._lock:
            if (expected is not None
                    and expected != self.generation.generation):
                raise GenerationConflict(
                    expected, self.generation.generation)
            if self.manager is not None:
                # Supported manager transaction (owns its lock, counter,
                # and validation): never assign manager internals directly.
                installed_number = self.manager.install(
                    prepared.config,
                    source=prepared.source or "reload",
                    expected_generation=expected,
                )
                published = _replace(
                    prepared, generation=installed_number)
            else:
                published = _replace(
                    prepared,
                    generation=self.generation.generation + 1,
                )
            self.generation = published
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
        # Same retained-budget discipline as build_generation: keep
        # in-flight reservations, enforce the new limits going forward.
        shared_budget.config = config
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
    # Previous generation supplies ONLY intentionally stateful objects
    # (credential/model handles, views, health). Declarative decisions --
    # adapter bindings, controller set, budget attachment -- are rebuilt
    # from the candidate every time so a removed binding disappears.
    credential_manager = getattr(previous, "credential_manager", None)
    model_router = getattr(previous, "model_router", None)

    shared_budget = getattr(previous, "shared_budget", None)
    if _shared_admission_requested():
        if shared_budget is None:
            from gateway.admission import SharedAdmissionBudget

            shared_budget = SharedAdmissionBudget.from_config(config)
        else:
            # Retained budget keeps in-flight reservations; repoint it at
            # the new config so reloaded limits apply to NEW admissions.
            # The budget reads limits dynamically per admission, and the
            # swap is a single attribute store, so in-flight checks see
            # either the old or the new valid config, never a mix.
            shared_budget.config = config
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

    # Accounting is a durable deployment-level service: reuse the previous
    # generation's service (guard holds + ledger state) when the mode is
    # unchanged, never rebuild it per reload. Raises loudly when a
    # required mode cannot be satisfied.
    accounting_service, uncertain_attempts = _build_accounting_service(
        config, previous)

    # Bind provider adapters without mutating shared class state here; the
    # caller installs the returned mapping atomically with the generation.
    # Rebuilt from the candidate every time: no inheritance from the
    # previous generation, so an explicitly removed binding disappears
    # instead of surviving as a stale adapter.
    provider_adapter = None
    environment_adapters = {}
    terminal_detection = False
    try:
        env_adapters, global_adapter, bound_terminal = _bind_adapters(
            config)
        environment_adapters = dict(env_adapters or {})
        provider_adapter = global_adapter
        terminal_detection = bool(bound_terminal)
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
        accounting_service=accounting_service,
        uncertain_attempts=tuple(uncertain_attempts),
        adapter_terminal_detection=bool(terminal_detection),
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


def adopt_handler_runtime(handler: Any, manager: Any = None,
                          audit_log: Any = None) -> Runtime:
    """Adopt live handler-class bindings into a Runtime.

    For reload paths that predate the composition root (tests and
    fixtures that wire ``GatewayHandler`` attributes directly): build a
    RuntimeGeneration from the CURRENTLY INSTALLED components instead of
    rebuilding them, so controller identity -- and with it the shared
    admission budget and in-flight reservations -- survives adoption.
    Subsequent reloads go through ``prepare_generation`` /
    ``install_generation`` like any other runtime.
    """
    controllers = dict(getattr(handler, "admission_controllers", None) or {})
    shared_budget = None
    for controller in controllers.values():
        candidate = getattr(controller, "shared_budget", None)
        if candidate is not None:
            shared_budget = candidate
            break
    generation = RuntimeGeneration(
        generation=(manager.generation if manager is not None
                    else int(getattr(getattr(handler, "config", None),
                                     "generation", 0) or 0)),
        config=getattr(handler, "config", None),
        environments=dict(getattr(handler, "environments", None) or {}),
        controllers=controllers,
        principal_resolver=getattr(handler, "principal_resolver", None),
        credential_manager=getattr(handler, "credential_manager", None),
        model_router=getattr(handler, "model_router", None),
        provider_adapter=getattr(handler, "provider_adapter", None),
        environment_adapters=dict(
            getattr(handler, "environment_adapters", None) or {}),
        operational_views=getattr(handler, "operational_views", None),
        health_service=getattr(handler, "health_service", None),
        shared_budget=shared_budget,
        adapter_terminal_detection=bool(
            getattr(handler, "adapter_terminal_detection", False)),
        accounting_service=getattr(handler, "accounting_service", None),
        uncertain_attempts=tuple(
            getattr(handler, "uncertain_attempts", None) or ()),
        source="adopted",
    )
    return Runtime(generation=generation, manager=manager,
                   audit_log=audit_log)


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


def _accounting_mode() -> str:
    return os.environ.get("FI_GW_ACCOUNTING_MODE", "memory").strip().lower()


def _build_accounting_service(config: Any, previous: Any = None) -> Any:
    """Construct (or reuse) the generation's accounting service.

    Modes (``FI_GW_ACCOUNTING_MODE``):

    - ``disabled``: no service; the coordinator skips preflight/record.
    - ``memory`` (default): in-process ledger, unbounded guard -- every
      attempt is accounted, nothing is denied.
    - ``durable``: SQLite WAL ledger at ``FI_GW_LEDGER_PATH`` so spend
      survives restarts; startup fails loudly when the path is missing
      or unwritable.

    A previous generation's service is reused wholesale: its guard owns
    outstanding in-flight holds, which must never be dropped by a
    reload. When a durable ledger is freshly opened, dispatched-but-
    unsettled attempts left by a killed process are reconciled to
    UNCERTAIN (returned alongside the service) -- never silently
    released as if no spending occurred.

    Fail-closed: ``FI_GW_REQUIRE_PRICING=1`` demands a configured price
    source before startup; without one, "enforced" budgets would deny
    everything (strict) or price nothing, so startup raises instead of
    running a silently unenforced gateway.
    """
    from gateway.accounting.budgets import BudgetGuard
    from gateway.accounting.pricing import PriceTable
    from gateway.accounting.service import AccountingService

    mode = _accounting_mode()
    if mode in ("disabled", "off", "none"):
        return None, []

    prev_service = getattr(previous, "accounting_service", None)
    if (prev_service is not None
            and getattr(prev_service, "accounting_mode", "memory") == mode):
        return prev_service, []

    if os.environ.get("FI_GW_REQUIRE_PRICING", "").strip().lower() in (
        "1", "true", "yes", "on",
    ):
        raise RuntimeError(
            "FI_GW_REQUIRE_PRICING is set but no price source is "
            "configured: enforced monetary budgets cannot start without "
            "prices. Provide a PriceTable-backed accounting service "
            "programmatically or unset FI_GW_REQUIRE_PRICING to run in "
            "lenient (observe-only) mode."
        )

    if mode == "durable":
        from gateway.accounting.ledger import SqliteSpendLedger

        ledger_path = os.environ.get("FI_GW_LEDGER_PATH", "").strip()
        if not ledger_path:
            raise RuntimeError(
                "FI_GW_ACCOUNTING_MODE=durable requires FI_GW_LEDGER_PATH"
            )
        ledger = SqliteSpendLedger(ledger_path)
        fresh_open = True
    elif mode in ("memory", ""):
        from gateway.accounting.ledger import SpendLedger

        ledger = SpendLedger()
        fresh_open = False
    else:
        raise RuntimeError(
            f"unknown FI_GW_ACCOUNTING_MODE={mode!r}; expected 'disabled', "
            "'memory', or 'durable'"
        )

    guard = BudgetGuard.unbounded_global(ledger)
    prices = PriceTable(provider="*", version="empty", rates={})
    service = AccountingService(
        ledger, guard, prices, strict_unpriced=False,
    )
    service.accounting_mode = mode  # type: ignore[attr-defined]
    uncertain: list = []
    if fresh_open:
        uncertain = service.reconcile_unsettled()
    return service, uncertain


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
        bool(getattr(sink, "adapter_terminal_detection", False)),
    )
