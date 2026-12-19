"""Startup and reload composition for the process-owned batch runtime."""
from __future__ import annotations

from typing import Any


def initialize_batch_runtime(runtime: Any = None, handler: Any = None) -> Any:
    """Initialize the batch service and recovery supervisor at startup."""
    target_handler = handler
    if target_handler is None and runtime is not None:
        target_handler = getattr(runtime, "handler", None)
    if target_handler is None:
        return None

    cfg = (getattr(runtime, "config", None) if runtime
           else getattr(target_handler, "config", None))
    if cfg is not None and getattr(cfg, "batch_enabled", False):
        if hasattr(target_handler, "_get_batch_service"):
            instance = (target_handler.__new__(target_handler)
                        if isinstance(target_handler, type)
                        else target_handler)
            if runtime is not None:
                instance.runtime = runtime
                instance.generation = getattr(runtime, "generation", None)
                instance.config = getattr(runtime, "config", None)
            try:
                return instance._get_batch_service()
            except Exception as exc:
                import logging
                logging.getLogger(__name__).error(
                    "failed to initialize batch runtime at startup: %s", exc)
                raise RuntimeError(
                    f"failed to initialize batch runtime: {exc}") from exc
    return None


def refresh_batch_supervisor(runtime: Any, handler: Any) -> None:
    """Refresh or stop the supervisor against the newly published generation."""
    target_handler = handler
    if target_handler is None and runtime is not None:
        target_handler = getattr(runtime, "handler", None)
    if target_handler is None:
        return

    instance = (target_handler.__new__(target_handler)
                if isinstance(target_handler, type) else target_handler)
    if runtime is not None:
        instance.runtime = runtime
        instance.generation = getattr(runtime, "generation", None)
        instance.config = getattr(runtime, "config", None)

    generation = getattr(runtime, "generation", None)
    config = getattr(generation, "config", None)
    batch_enabled = bool(getattr(config, "batch_enabled", False))
    from gateway.batch.store import default_job_store_path
    from gateway.batch.runtime_policy import batch_runtime_policy
    from gateway.runtime.batch_runtime_owner import runtime_owner
    legacy_class = (target_handler if isinstance(target_handler, type)
                    else type(target_handler))
    owner = runtime_owner(runtime, legacy_class)
    policy = batch_runtime_policy(config)
    executor_factory = getattr(instance, "_native_executor_for", None)
    owner.refresh(
        enabled=batch_enabled,
        store_path=default_job_store_path(), generation=generation,
        policy=policy, executor_factory=executor_factory)
