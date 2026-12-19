"""Publish admission-controller bindings for one runtime generation."""
from __future__ import annotations

from typing import Any, Mapping


def publish_admission_generation(
    runtime: Any,
    generation: Any,
    *,
    previous_controllers: Mapping[str, Any] | None = None,
) -> None:
    """Fence and configure candidate controllers before serving resumes.

    This runs inside the runtime publication barrier. Handler projections are
    intentionally not an authority for previous controller state.
    """
    from gateway.runtime.capacity_authority import configured_default_mode

    config = generation.config
    mode = (getattr(generation, "capacity_mode", "")
            or configured_default_mode(config))
    previous = previous_controllers or {}
    controllers = getattr(generation, "controllers", None) or {}

    mutator = None
    if (getattr(config, "adaptive_capacity_mode", "shadow") == "enforce"
            and mode == "go"):
        from gateway.runtime.adaptive_capacity_mutator import (
            GoCapacityPolicyMutator,
        )
        mutator = GoCapacityPolicyMutator(runtime)

    for environment, controller in controllers.items():
        previous_controller = previous.get(environment)
        inherit = getattr(controller, "inherit_capacity_operator_policy", None)
        if callable(inherit) and previous_controller is not None:
            inherit(previous_controller)

        publish_generation = getattr(
            controller, "publish_runtime_generation", None)
        install_authority = getattr(
            controller, "install_capacity_authority", None)
        if not callable(publish_generation) or not callable(install_authority):
            raise RuntimeError(
                "admission controller publication interface unavailable")
        publish_generation(
            int(getattr(generation, "generation", 0) or 0))
        install_authority(mutator, mode)
