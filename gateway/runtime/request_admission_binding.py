"""Resolve the admission controller bound to a request's serving generation."""
from __future__ import annotations

from typing import Any


def controller_for_route(handler: Any, route: Any) -> Any:
    """Return the controller for ``route`` using the request's pinned binding."""
    generation = getattr(handler, "_request_generation", None)
    if generation is not None:
        controller = generation.controllers.get(route.environment)
        if controller is None:
            raise RuntimeError(
                "no admission controller configured for request generation")
        return controller
    return (handler.admission_controllers.get(route.environment)
            or handler.controller)


def bound_route_controller(handler: Any) -> Any:
    """Resolve only the controller pinned to an already-bound request route.

    Production request execution must not borrow the generation's sole or
    primary controller when the selected route is absent from that
    generation. Legacy and pre-route callers use ``active_controller``.
    """
    generation = getattr(handler, "_request_generation", None)
    route = getattr(handler, "active_route", None)
    if generation is None or route is None:
        raise RuntimeError("bound request route is unavailable")
    return controller_for_route(handler, route)


def active_controller(handler: Any) -> Any:
    """Resolve the active-route controller, retaining legacy fixture fallbacks."""
    route = getattr(handler, "active_route", None)
    generation = getattr(handler, "_request_generation", None)
    if generation is not None:
        controllers = generation.controllers
        if route is not None:
            controller = controllers.get(route.environment)
            if controller is not None:
                return controller
        if len(controllers) == 1:
            return next(iter(controllers.values()))
        primary = controllers.get(generation.config.provider_id)
        if primary is not None:
            return primary
        raise RuntimeError(
            "no admission controller configured for request generation")
    if route is not None:
        controller = handler.admission_controllers.get(route.environment)
        if controller is not None:
            return controller
    if len(handler.admission_controllers) == 1:
        return next(iter(handler.admission_controllers.values()))
    primary = handler.admission_controllers.get(handler.config.provider_id)
    if primary is not None:
        return primary
    if handler.admission_controller is not None:
        return handler.admission_controller
    raise RuntimeError("no admission controller configured")
