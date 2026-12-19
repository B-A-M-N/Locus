"""Configuration reload transaction for the active gateway runtime."""

from __future__ import annotations

from typing import Any

from gateway.config import ConfigValidationError


def build_reload_candidate(previous_key: str, startup_source: Any) -> Any:
    """Build a candidate using the source recorded at process startup."""
    from gateway.runtime.composition import build_reload_candidate as build
    return build(previous_key, startup_source)


def reload_config(handler: Any, *, runtime: Any = None):
    """Prepare, install, and publish one reload generation atomically."""
    explicit_runtime = runtime is not None
    manager = (getattr(runtime, "manager", None) if runtime is not None
               else getattr(handler, "config_manager", None))
    if manager is None:
        return None
    startup_source = (
        getattr(runtime, "startup_source", None)
        if explicit_runtime
        else getattr(handler, "startup_config_source", None))
    previous = manager.generation
    previous_key = manager.snapshot.config.status_api_key
    candidate = build_reload_candidate(
        previous_key, startup_source)

    from gateway.runtime.composition import (
        adopt_handler_runtime, publish_runtime_to_handler,
    )
    runtime = runtime or getattr(handler, "runtime", None)
    if runtime is None or getattr(runtime, "manager", None) is not manager:
        runtime = adopt_handler_runtime(
            handler, manager, getattr(handler, "operational_audit_log", None))
        handler.runtime = runtime
    try:
        prepared = runtime.prepare_generation(candidate, source="env")
    except ConfigValidationError:
        raise
    except Exception as exc:
        # Binding construction failures reject the candidate just like
        # invalid config, leaving the active generation untouched.
        raise ConfigValidationError([str(exc)]) from exc

    installed = runtime.install_generation(prepared, expected=previous)
    new_generation = installed.generation
    publish_runtime_to_handler(runtime, handler)

    from gateway.runtime.batch_lifecycle import refresh_batch_supervisor
    refresh_batch_supervisor(runtime, handler)

    audit_log = getattr(runtime, "audit_log", None)
    if not explicit_runtime and audit_log is None:
        audit_log = getattr(handler, "operational_audit_log", None)
    if audit_log is not None:
        try:
            source = startup_source or {}
            audit_log.record_configuration_change(
                actor="sighup", target="gateway.config",
                detail={
                    "previous_generation": previous,
                    "new_generation": new_generation,
                    "source": source.get("kind", "env"),
                },
            )
        except Exception:
            pass
    return previous, new_generation
