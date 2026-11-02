"""Work-package C configuration/readiness regression tests (subagent C).

Owned scope: gateway/** (config, observability/health, observability/views,
handler_control), gateway/security/source_attribution.py, ops/launch_locus.py.

Primary defect under test (ITEM 5/6): the LIVE gateway reports serving
readiness HTTP 503 with SEVEN numerically-named unavailable admission routes
("0".."6"). The root cause is in the readiness PROJECTION
(gateway/observability/health.py): it branches on ``isinstance(admission_
controllers, dict)``. The runtime publishes ``handler.admission_controllers``
as the generation's ``controllers`` map, which ``RuntimeGeneration.__post_init__``
wraps in ``MappingProxyType`` (gateway/runtime/context.py) -- and a
MappingProxyType is a ``Mapping`` but NOT a ``dict``. The too-narrow branch
sends the real map down the ``enumerate(...)`` path, which iterates the seven
environment-name KEYS as if they were controllers; ``get_status()`` on a
string raises, so every route is recorded unavailable under its integer index.

Provider-readiness semantics used by these tests: when the OPT-IN operational
views are unconfigured (health_service is None), the projection reports
not-configured/unknown -- ``readiness.ready`` stays False and ``status`` stays
"unknown" -- but the HTTP serving signal is 200 as long as every GENUINE
serving gate (admission ready, publication complete, credential health not
blocking) is clean. So the HEALTHY-admission assertions below check the
admission projection (state "ready", no unavailable routes) and the HTTP 200,
not the overall ``ready`` boolean (which correctly reflects unconfigured
provider-readiness, not a serving failure).

Conventions (consistent with the repo's wp-* regression packages):
- Each defect test is written against the CURRENT code and is expected to FAIL
  for the stated reason before the owning module is fixed, then PASS after.
- Tests that document already-correct behavior are marked guard tests and are
  not presented as failing-first regressions.
- No live gateway, no provider traffic, no credentials, no sleeps.
"""

from __future__ import annotations

import io
import json
from types import MappingProxyType, SimpleNamespace
import unittest

from gateway.observability.health import operational_health_snapshot
from gateway.runtime.handler_control import GatewayControlMixin

ENV_NAMES = [
    "freeinference", "staging", "openrouter", "jev", "meta",
    "nvidia-nim", "freetheai",  # the live startup receipt's seven routes
]


class _ServingController:
    """A controller whose snapshot shows an ADMISSION-like drain status."""

    def __init__(self, draining=False, shutting_down=False):
        self._draining = draining
        self._shutting_down = shutting_down

    def get_status(self):
        return {
            "draining": self._draining,
            "shutting_down": self._shutting_down,
            "active_upstream": 0,
            "queued": 0,
        }


def _published_controllers_map(names=ENV_NAMES, raw_controllers=None):
    """Return a controller map in the SHAPE the runtime actually publishes.

    ``RuntimeGeneration.__post_init__`` (gateway/runtime/context.py) wraps its
    binding maps in ``MappingProxyType`` and ``publication.py`` assigns
    ``handler.admission_controllers = generation.controllers`` directly, so the
    real production value is a MappingProxyType, not a plain dict.
    """
    if raw_controllers is None:
        raw_controllers = {name: _ServingController() for name in names}
    return MappingProxyType(dict(raw_controllers))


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


class TestReadinessProjectionMappingShape(unittest.TestCase):
    """The live seven-numeric-routes defect (ITEM 5/6)."""

    def test_mappingproxy_controllers_are_dispatchable(self):
        """FAILING-FIRST: the published MappingProxyType map must project its
        controllers as dispatchable (admission state 'ready', no numeric
        unavailable routes) -- not as seven unavailable '0'..'6' routes.

        Before the fix, ``isinstance(MappingProxyType, dict)`` is False, so the
        projection enumerate()s the seven environment-name KEYS and calls
        get_status() on each string, recording every route unavailable under
        its integer index -- the exact 503/no-dispatch signature observed live.
        """
        controllers = _published_controllers_map()  # MappingProxyType, all healthy
        out = operational_health_snapshot(None, controllers)
        admission = out["readiness"]["admission"]
        self.assertEqual(admission["state"], "ready")
        self.assertEqual(admission["unavailable_routes"], [])
        self.assertEqual(admission["draining_routes"], [])
        self.assertEqual(admission["shutting_down_routes"], [])
        self.assertNotIn(
            "admission_state_unavailable",
            out["readiness"].get("degraded_reasons", []))

    def test_readiness_handler_mappingproxy_serving_is_not_an_outage(self):
        """FAILING-FIRST: with the real published MappingProxyType wiring, the
        operator's current deployment (provider views NOT configured) must be
        served as not-configured (HTTP 200), not a permanent 503 outage.

        Before the fix the spurious 'unavailable' admission state trips the
        503 branch even though every GENUINE serving gate is clean.
        """
        handler = _ReadinessProbeHandler(
            health_service=None,  # LOCUS_OPERATIONAL_VIEWS not configured
            admission_controllers=_published_controllers_map(),
            runtime=_clean_runtime(),
        )
        GatewayControlMixin._handle_readiness(handler)
        payload = handler.payload()
        self.assertEqual(handler.status, 200,
                         f"not-configured must not be a permanent 503; got "
                         f"status={handler.status} ready={payload.get('ready')} "
                         f"admission={payload.get('admission')}")
        self.assertFalse(payload.get("configured"))
        self.assertEqual(payload.get("admission", {}).get("state"), "ready")
        self.assertIn("provider_readiness_not_configured",
                      payload.get("degraded_reasons", []))

    def test_draining_routes_still_withdraw_readiness_through_mappingproxy(self):
        """Guard: genuine admission drain is STILL a serving withdrawal (state
        'draining', not ready) even through the published MappingProxyType
        shape -- the fix must not weaken the real serving-withdrawal gate."""
        one_draining = {name: (_ServingController(draining=True)
                               if name == "meta" else _ServingController())
                        for name in ENV_NAMES}
        controllers = _published_controllers_map(raw_controllers=one_draining)
        out = operational_health_snapshot(None, controllers)
        admission = out["readiness"]["admission"]
        self.assertEqual(admission["state"], "draining")
        self.assertEqual(admission["draining_routes"], ["meta"])
        self.assertEqual(admission["unavailable_routes"], [])
        self.assertFalse(out["readiness"]["ready"])


class TestReadinessSnapshotKeyAbsence(unittest.TestCase):
    """A status snapshot that merely lacks a key is NOT a dispatch failure."""

    def test_mapping_status_without_draining_key_is_not_unavailable(self):
        """FAILING-FIRST: a controller whose get_status returns a Mapping that
        omits the optional ``draining`` key (an embedded/reporting controller)
        must NOT be reported 'unavailable'. Only a genuine drain, shutdown, or
        unassessable controller withdraws serving readiness.

        Before the fix, health.py treated ``'draining' not in status`` as
        unavailable, false-positiving any snapshot that does not reproduce the
        full AdmissionController schema.
        """

        class _SparseStatusController:
            def __init__(self, shutting_down=False):
                self._shutting_down = shutting_down

            def get_status(self):
                # Mapping but no 'draining' key at all.
                return {"queued": 1, "active_upstream": 0,
                        "shutting_down": self._shutting_down}

        out = operational_health_snapshot(
            None, {"core-a": _SparseStatusController()})
        admission = out["readiness"]["admission"]
        self.assertEqual(admission["state"], "ready")
        self.assertEqual(admission["unavailable_routes"], [])
        self.assertNotIn(
            "admission_state_unavailable",
            out["readiness"].get("degraded_reasons", []))

        # But explicit shutdown from the sparse status is still a withdrawal.
        out_shut = operational_health_snapshot(
            None, {"core-a": _SparseStatusController(shutting_down=True)})
        self.assertEqual(out_shut["readiness"]["admission"]["state"],
                         "shutting_down")
        self.assertEqual(out_shut["readiness"]["admission"]
                         ["shutting_down_routes"], ["core-a"])


class TestReadinessCollectionShapes(unittest.TestCase):
    """Other collection shapes the projection must tolerate without lying."""

    def test_bare_list_of_healthy_controllers_is_not_unavailable(self):
        """Guard: a plain (non-Mapping) sequence of healthy controllers is
        indexed by position and must NOT be reported unavailable. This is the
        embedded/test embedding shape the enumerate() branch exists for."""
        out = operational_health_snapshot(
            None, [_ServingController() for _ in range(3)])
        admission = out["readiness"]["admission"]
        self.assertEqual(admission["state"], "ready")
        self.assertEqual(admission["unavailable_routes"], [])
        self.assertEqual(admission["draining_routes"], [])
        self.assertNotIn(
            "admission_state_unavailable",
            out["readiness"].get("degraded_reasons", []))

    def test_empty_and_none_collections_fail_readiness_but_not_liveness(self):
        """Guard: no admission controllers at all means nothing can dispatch;
        readiness stays fail-closed ('unavailable'/'*') while liveness stays
        healthy. Matches the existing operator contract."""
        for controllers in (None, {}, MappingProxyType({})):
            with self.subTest(controllers=controllers):
                out = operational_health_snapshot(None, controllers)
                self.assertFalse(out["readiness"]["ready"])
                self.assertEqual(out["readiness"]["admission"]["state"],
                                 "unavailable")
                self.assertEqual(out["readiness"]["admission"]
                                 ["unavailable_routes"], ["*"])
                self.assertEqual(out["liveness"]["status"], "healthy")


if __name__ == "__main__":
    unittest.main()