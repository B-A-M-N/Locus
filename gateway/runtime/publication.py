"""Publication and legacy-handler adoption boundaries for runtime generations."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from gateway.runtime.context import RuntimeGeneration

if TYPE_CHECKING:
    from gateway.runtime.composition import Runtime


def publish_runtime_to_handler(runtime: Runtime, handler: Any) -> Any:
    """Mirror the active generation onto a serving handler class.

    The single dependency boundary between the composition root and the
    serving layer: every handler attribute the request path reads comes
    from ``runtime.generation`` (plus the manager/audit handles owned by
    the runtime itself). Startup and both reload paths call this after
    construction/installation, so no path can publish a mix of two
    generations. In-flight requests are unaffected: they pinned their
    own references per request before any swap.
    """
    generation = runtime.generation
    config = generation.config
    handler.runtime = runtime
    handler.config = config
    handler.config_manager = runtime.manager
    handler.operational_audit_log = runtime.audit_log
    handler.environments = generation.environments
    handler.admission_controllers = generation.controllers
    handler.admission_controller = generation.controllers.get(
        getattr(config, "provider_id", None))
    handler.principal_resolver = generation.principal_resolver
    handler.credential_manager = generation.credential_manager
    handler.model_router = generation.model_router
    handler.provider_adapter = generation.provider_adapter
    handler.environment_adapters = generation.environment_adapters
    handler.adapter_terminal_detection = bool(
        generation.adapter_terminal_detection)
    handler.operational_views = generation.operational_views
    handler.health_service = generation.health_service
    handler.lifecycle_v2 = bool(generation.lifecycle_v2)
    handler.coordinator_execute = bool(
        getattr(generation, "coordinator_execute", False))
    handler.accounting_service = generation.accounting_service
    handler.uncertain_attempts = generation.uncertain_attempts
    handler.transport_allow_loopback_plaintext = bool(
        getattr(generation, "transport_allow_loopback_plaintext", False))
    handler.transport_allow_insecure_auth = bool(
        getattr(generation, "transport_allow_insecure_auth", False))
    return handler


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
    from gateway.runtime.composition import Runtime

    controllers = dict(getattr(handler, "admission_controllers", None) or {})
    from gateway.config import freeze_config as _freeze_config

    adopted_config = getattr(handler, "config", None)
    # Adopted generations pin an immutable snapshot too: the live
    # handler object may keep mutating under the legacy reload path.
    if adopted_config is not None:
        try:
            adopted_config = _freeze_config(adopted_config)
        except Exception:
            pass
    shared_budget = None
    for controller in controllers.values():
        candidate = getattr(controller, "shared_budget", None)
        if candidate is not None:
            shared_budget = candidate
            break
    # P1-02: adopted generations freeze the transport opt-ins from the
    # environment at adoption time, exactly like build_generation --
    # otherwise the request pin would freeze the field defaults
    # (deny) and ignore an explicit operator opt-in.
    try:
        from gateway.providers.base import (
            snapshot_transport_policy_from_env as _snap_tp_adopt,
        )
        _adopt_tp = _snap_tp_adopt()
        _adopt_loop = bool(getattr(
            _adopt_tp, "allow_loopback_plaintext", False))
        _adopt_insec = bool(getattr(
            _adopt_tp, "allow_insecure_upstream_auth", False))
        _adopt_reuse = bool(getattr(
            _adopt_tp, "allow_upstream_connection_reuse", False))
        _adopt_reuse_providers = tuple(getattr(
            _adopt_tp, "upstream_connection_reuse_providers", ()) or ())
    except Exception:
        _adopt_loop = False
        _adopt_insec = False
        _adopt_reuse = False
        _adopt_reuse_providers = ()
    generation = RuntimeGeneration(
        generation=(manager.generation if manager is not None
                    else int(getattr(getattr(handler, "config", None),
                                     "generation", 0) or 0)),
        config=adopted_config,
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
        lifecycle_v2=bool(getattr(handler, "lifecycle_v2", False)),
        coordinator_execute=bool(
            getattr(handler, "coordinator_execute", False)),
        transport_allow_loopback_plaintext=_adopt_loop,
        transport_allow_insecure_auth=_adopt_insec,
        transport_allow_connection_reuse=_adopt_reuse,
        transport_connection_reuse_providers=_adopt_reuse_providers,
        source="adopted",
    )
    return Runtime(generation=generation, manager=manager,
                   audit_log=audit_log)
