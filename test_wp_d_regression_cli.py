"""Work-package D regression tests (subagent D, wt/D-regression).

Owned scope: ops/**, gateway/runtime/handler_control.py,
gateway/runtime/operator_cli.py, gateway/runtime/operator_control.py,
gateway/dashboard*, gateway/observability/views.py,
gateway/observability/health.py.

Conventions followed throughout:
- EVIDENCE BEFORE CODE: each test is written against the CURRENT code and is
  expected to FAIL for the stated reason before the owning module is fixed,
  then PASS after the fix. A test that passed before a change proves nothing.
- No real AF_UNIX binds to long paths (sandbox ENAMETOOLONG), no live gateway,
  no provider traffic, no credentials.
"""

from __future__ import annotations

import io
import json
from types import SimpleNamespace
import unittest

from gateway.runtime.handler_control import GatewayControlMixin


class _ServingAdmissionController:
    """A controller that is NOT draining and reports a clean snapshot."""

    def get_status(self):
        return {"draining": False, "shutting_down": False,
                "active_upstream": 0, "queued": 0}


class _ReadinessProbeHandler:
    """Minimal stand-in for a control handler exposing readiness state."""

    def __init__(self, *, health_service, admission_controllers, runtime):
        self.health_service = health_service
        self.admission_controllers = admission_controllers
        self.server = SimpleNamespace(
            application=SimpleNamespace(runtime=runtime))
        self.wfile = io.BytesIO()
        self.status = None

    def send_response(self, status):
        self.status = status

    def send_header(self, *_args):
        pass

    def end_headers(self):
        pass

    def payload(self):
        return json.loads(self.wfile.getvalue())


def _clean_runtime(*, generation=1):
    return SimpleNamespace(
        generation=SimpleNamespace(generation=generation),
        publication_failure=())


class TestReadinessNotConfigured(unittest.TestCase):
    """P1(a): readiness must not be a PERMANENT 503 when the opt-in
    operational views are simply not configured. It must report
    not-configured/unknown distinct from a genuine serving outage, while
    liveness stays 200 in every case and genuine not-ready stays 503."""

    def test_readiness_not_configured_but_serving_is_not_an_outage(self):
        # Operational views OFF (health_service is None) but admission is
        # serving, runtime publication is clean, and credential-health is
        # not blocking. This is exactly the deployed configuration that
        # produces a permanent 503 today. It must NOT be treated as an
        # outage: report not-configured and reply 200, not 503.
        handler = _ReadinessProbeHandler(
            health_service=None,
            admission_controllers={"primary": _ServingAdmissionController()},
            runtime=_clean_runtime(),
        )
        GatewayControlMixin._handle_readiness(handler)
        payload = handler.payload()
        self.assertEqual(
            handler.status, 200,
            "readiness must not be a permanent 503 purely because the "
            "opt-in operational views are off (operator choice); got "
            f"{handler.status} ready={payload.get('ready')} "
            f"configured={payload.get('configured')} "
            f"status={payload.get('status')}",
        )
        self.assertFalse(payload.get("configured"),
                         "provider readiness must remain marked not-configured")
        self.assertEqual(payload.get("status"), "unknown",
                         "not-configured readiness reports unknown, not unready")
        # The genuine serving gate is clean, so it must not be reported
        # as a serving failure either.
        self.assertEqual(payload.get("admission", {}).get("state"), "ready")

    def test_liveness_stays_200_when_views_not_configured(self):
        # Liveness is process-level and must stay 200 independent of the
        # opt-in provider views.
        handler = _ReadinessProbeHandler(
            health_service=None,
            admission_controllers={"primary": _ServingAdmissionController()},
            runtime=_clean_runtime(),
        )
        GatewayControlMixin._handle_liveness(handler)
        self.assertEqual(handler.status, 200)
        self.assertEqual(handler.wfile.getvalue(), b"healthy")

    def test_not_configured_but_draining_still_503(self):
        # A genuine not-ready condition (draining admission) must STILL 503
        # even when the opt-in views are off. The not-configured relaxation
        # must not weaken genuine serving conditions.

        class DrainingController:
            def get_status(self):
                return {"draining": True}

        handler = _ReadinessProbeHandler(
            health_service=None,
            admission_controllers={"primary": DrainingController()},
            runtime=_clean_runtime(),
        )
        GatewayControlMixin._handle_readiness(handler)
        self.assertEqual(handler.status, 503)
        self.assertFalse(handler.payload()["ready"])

    def test_not_configured_but_publication_incomplete_still_503(self):
        # Incomplete runtime publication is a genuine not-ready: 503.
        handler = _ReadinessProbeHandler(
            health_service=None,
            admission_controllers={"primary": _ServingAdmissionController()},
            runtime=SimpleNamespace(
                generation=SimpleNamespace(generation=1),
                publication_failure=("credential_health_activation",)),
        )
        GatewayControlMixin._handle_readiness(handler)
        self.assertEqual(handler.status, 503)
        self.assertFalse(handler.payload()["ready"])


if __name__ == "__main__":
    unittest.main()