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
