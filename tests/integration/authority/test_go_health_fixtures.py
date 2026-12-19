"""Shared fixtures for Go-mode admission tests.

The Go admission path evaluates provider health through the Python
admission controller in BOTH modes: the sidecar owns physical capacity,
but circuits, cooldowns, model/target pauses, rate limits, and the
half-open probe lifecycle stay with the Python controller.

A handler double that only supplies ``get_status`` cannot exercise
that contract: the health gate would fault, and the admission path
fails closed as ``provider_health_unavailable``. These helpers build a
REAL ``AdmissionController`` so the tests exercise the actual health
behavior instead of a fail-open compatibility fallback.
"""

from __future__ import annotations

from gateway.admission_controller import AdmissionController
from gateway.config import GatewayConfig


def health_controller():
    """A real AdmissionController with an empty, healthy circuit table."""
    config = GatewayConfig(
        log_enabled=False, adaptive_capacity_mode="shadow",
        max_concurrent_global=8, max_concurrent_per_model=8)
    return AdmissionController(config, clock=lambda: 1000.0)


class HealthControllerFixture:
    """Context manager owning a real admission controller.

    Use it as a context manager so the controller's resources are
    released after the test:

        with health_controller() as ctl:
            handler = SimpleNamespace(_ctl=lambda: ctl)
    """

    def __enter__(self):
        self._ctl = health_controller()
        return self._ctl

    def __exit__(self, *exc):
        try:
            self._ctl.close()
        except Exception:
            pass
        return False
