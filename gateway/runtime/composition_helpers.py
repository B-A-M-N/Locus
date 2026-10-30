"""Controller construction owned by the runtime composition root."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Dict

from gateway.admission import AdmissionController
from gateway.config import (
    RouteContext,
    _validate_environment_config,
    environment_overrides,
    resolve_environments,
)


def build_controllers_for_config(config: Any) -> Dict[str, AdmissionController]:
    """One controller per environment, each with its effective config."""
    controllers: Dict[str, AdmissionController] = {}
    for name, upstream in resolve_environments(config).items():
        route = RouteContext(
            environment=name, upstream_root=upstream, forwarded_path="/"
        )
        overrides = environment_overrides(name, config)
        environment_config = replace(config, **overrides) if overrides else config
        _validate_environment_config(environment_config, name)
        controllers[name] = AdmissionController(environment_config, route=route)
    return controllers


def shared_admission_policy_config(config: Any) -> Any:
    """Keep the shared client ceiling at least as high as scoped ceilings.

    Environment controllers continue enforcing their local limits. The shared
    budget is an additional cross-environment ceiling, so taking only the base
    config here silently clamps a scoped override (for example Meta 16) to the
    base value (4). The gateway-wide cap remains the base global limit.
    """
    per_client_limit = int(config.max_concurrent_per_client)
    for name in resolve_environments(config):
        scoped = environment_overrides(name, config)
        per_client_limit = max(
            per_client_limit,
            int(scoped.get("max_concurrent_per_client", per_client_limit)),
        )
    if per_client_limit == config.max_concurrent_per_client:
        return config
    return replace(config, max_concurrent_per_client=per_client_limit)


def admission_policy_snapshot(controllers: Dict[str, AdmissionController]) -> dict:
    """Serialize only installed numeric quota scopes for deployment receipts."""
    return {
        name: {
            "environment_global": controller.config.max_concurrent_global,
            "environment_client": controller.config.max_concurrent_per_client,
            "model_initial": controller.config.max_concurrent_per_model,
            "model_ceiling": controller.config.model_max_concurrent,
            "shared_global": (controller.shared_budget.config.max_concurrent_global
                              if controller.shared_budget is not None else None),
            "shared_client": (controller.shared_budget.config.max_concurrent_per_client
                              if controller.shared_budget is not None else None),
        }
        for name, controller in controllers.items()
    }
