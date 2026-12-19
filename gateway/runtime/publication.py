"""Publication and legacy-handler adoption boundaries for runtime generations."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from gateway.runtime.context import RuntimeGeneration

if TYPE_CHECKING:
    from gateway.runtime.composition import Runtime


def publish_runtime_to_handler(runtime: Runtime, handler: Any) -> Any:
    lock = getattr(handler, "_runtime_publication_lock", None)
    if lock is None:
        import threading
        lock = threading.RLock()
        handler._runtime_publication_lock = lock
    # Mirror the operator publication lock onto the runtime: the
    # generation publication coordinator's Go-policy effect and the
    # operator override lifecycle (set/clear/reconcile) both
    # read-merge-publish the SAME override record. They must serialize
    # on one lock or an install can publish a policy built from a
    # snapshot taken before an operator merge, silently dropping the
    # override. Called under this very lock at startup and after every
    # install, so the mirror is in place before any install effect.
    try:
        runtime._publication_lock = lock
    except Exception:
        pass
    with lock:
        return _publish_runtime_to_handler_locked(runtime, handler)


def _publish_runtime_to_handler_locked(runtime: Runtime, handler: Any) -> Any:
    """Project compatibility references onto a legacy handler class.

    The compatibility boundary between the composition root and legacy
    handler consumers. Production request coordination receives the
    ``GatewayApplication`` and reads its pinned ``runtime.generation``;
    only remaining compatibility consumers receive mirrors here. Generation
    health and operational-view services are resolved through the application
    by request/control readers and are never mirrored onto the handler class.
    Startup and reload call this after installation, so the application cannot
    publish a mix of generations. In-flight requests keep their pinned
    references across a swap.

    All authority effects are completed by Runtime publication before this
    compatibility projection runs.
    """
    generation = runtime.generation
    config = generation.config
    handler.runtime = runtime
    handler.config = config
    handler.config_manager = runtime.manager
    handler.operational_audit_log = runtime.audit_log
    handler.environments = generation.environments
    handler.admission_controllers = generation.controllers
    # The serving generation's controller map is authoritative. Do not write
    # the redundant primary-controller service locator onto the handler; the
    # direct legacy fixture fallback remains available when explicitly set.
    # Serving request and stream paths likewise read adapter services from the
    # pinned RuntimeGeneration rather than mutable handler mirrors.
    handler.coordinator_execute = bool(
        getattr(generation, "coordinator_execute", False))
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
