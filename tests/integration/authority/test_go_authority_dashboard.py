"""Go authority telemetry stays separate from Python physical counters.

The dashboard/observability projection renders one authority section
sourced from the Go sidecar snapshot — active/queued/held counts,
effective constraint, policy revision, epoch, recovery state, typed
errors — keyed by authority identity, displayed alongside (never summed
into) the Python physical counters. An unreachable authority reads
``"unknown"``: never zero, never a copy of Python values.
"""
import os
import tempfile
import unittest
from unittest import mock

from gateway.dashboard_data import DashboardData
from gateway.dashboard_index import SQLiteTelemetryIndex
from gateway.observability.views import OperationalViews
from gateway.runtime.capacity_authority import (
    AuthoritySnapshot,
    CapacityAuthorityError,
)


def _go_snapshot() -> AuthoritySnapshot:
    return AuthoritySnapshot(
        mode="go",
        believed_epoch=7,
        detail={
            "authority_instance_id": "sidecar-abc123",
            "authority_epoch": 7,
            "policy_revision": 9,
            "recovery_pending": False,
            "draining": False,
            "active": 11,
            "queued": 5,
            "gateway_capacity": 32,
            "foreground_reserve": 4,
            "retry_held_gateway": 3,
            "retry_held_provider": {"meta": 3},
            "counters": {
                "acquired": 100, "rejected": 4,
                "queued": 20, "previews": 50,
            },
        },
    )


class GoAuthorityDashboardTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.log = os.path.join(self.tmp.name, "requests.jsonl")
        self.db = os.path.join(self.tmp.name, "state", "index.sqlite")
        self.index = SQLiteTelemetryIndex(self.log, self.db, max_records=2)

    def _python_status(self):
        return {
            "shared_budget": {"gateway_active": 2,
                              "limits": {"gateway_wide": 8}},
            "queued": 1,
            "max_concurrent_global": 8,
        }

    def test_go_counts_render_separately_from_python_counters(self):
        result = DashboardData(self.index).live_snapshot(
            gateway_status=self._python_status(),
            status_connected=True,
            authority_snapshot=_go_snapshot(),
        )
        # Python physical counters are untouched by the Go section.
        self.assertEqual(result["live_capacity"]["active"], 2)
        self.assertEqual(result["live_capacity"]["queued"], 1)
        self.assertEqual(result["live_capacity"]["capacity"], 8)
        # The authority section is keyed by authority identity ...
        section = result["authority"]["go"]
        self.assertEqual(section["authority"], "go")
        self.assertEqual(section["authority_instance_id"], "sidecar-abc123")
        self.assertEqual(section["status"], "available")
        self.assertEqual(section["active"], 11)
        self.assertEqual(section["queued"], 5)
        self.assertEqual(section["held"], 3)
        self.assertEqual(section["retry_held"], {"meta": 3})
        self.assertEqual(section["effective_constraint"],
                         {"gateway_capacity": 32, "foreground_reserve": 4})
        self.assertEqual(section["policy_revision"], 9)
        self.assertEqual(section["epoch"], 7)
        self.assertEqual(section["recovery"],
                         {"recovery_pending": False, "draining": False,
                          "state": "ready"})
        self.assertEqual(section["counters"]["acquired"], 100)
        self.assertIsNone(section["error"])
        # ... and never summed into the Python counters.
        self.assertNotEqual(result["live_capacity"]["active"], 2 + 11)
        self.assertNotEqual(result["live_capacity"]["queued"], 1 + 5)

    def test_failed_snapshot_reads_unknown_not_zero(self):
        failure = CapacityAuthorityError("socket_down", "no sidecar")
        result = DashboardData(self.index).live_snapshot(
            gateway_status=self._python_status(),
            status_connected=True,
            authority_provider=mock.Mock(side_effect=failure),
        )
        section = result["authority"]["go"]
        self.assertEqual(section["status"], "unknown")
        for field in ("active", "queued", "held", "retry_held",
                      "effective_constraint", "policy_revision", "epoch",
                      "recovery", "counters", "authority_instance_id"):
            self.assertEqual(section[field], "unknown",
                             "field %r must read unknown, not zero" % field)
            self.assertNotEqual(section[field], 0)
        # Typed error is preserved; Python values never leak in.
        self.assertEqual(section["error"], {"code": "socket_down"})
        self.assertNotIn(2, section.values())
        self.assertNotIn(1, section.values())
        # Python counters still render from the gateway status alone.
        self.assertEqual(result["live_capacity"]["active"], 2)
        self.assertEqual(result["live_capacity"]["queued"], 1)

    def test_unconfigured_sidecar_reads_unknown_without_failing(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("LOCUS_CAPACITY_SOCKET", None)
            result = DashboardData(self.index).live_snapshot(
                gateway_status=self._python_status(),
                status_connected=True,
            )
        section = result["authority"]["go"]
        self.assertEqual(section["status"], "unknown")
        self.assertEqual(section["active"], "unknown")
        self.assertEqual(section["error"], {"code": "authority_unavailable"})


class GoAuthorityObservabilityTests(unittest.TestCase):
    def test_authority_view_stays_separate_from_provider_health(self):
        views = OperationalViews()
        views.record_provider_result("meta", True, attempt_id="a1")
        views.record_provider_result("meta", False, error="boom",
                                     attempt_id="a2")
        views.set_go_authority_snapshot(_go_snapshot())
        snap = views.snapshot()
        health = next(p for p in snap["provider_health"]["providers"]
                      if p["provider"] == "meta")
        # Python physical counters count physical attempts exactly.
        self.assertEqual(health["requests"], 2)
        self.assertEqual(health["errors"], 1)
        # The authority section carries the Go counts, keyed by identity.
        authorities = snap["authority"]["authorities"]
        self.assertEqual(authorities["go"]["active"], 11)
        self.assertEqual(authorities["go"]["queued"], 5)
        self.assertEqual(authorities["go"]["policy_revision"], 9)
        self.assertEqual(authorities["go"]["epoch"], 7)
        # Reporting the authority never perturbs the physical counters.
        health_after = next(
            p for p in views.provider_health_view()["providers"]
            if p["provider"] == "meta")
        self.assertEqual(health_after["requests"], 2)
        self.assertEqual(health_after["errors"], 1)

    def test_authority_failure_reads_unknown_not_python_values(self):
        views = OperationalViews()
        views.record_provider_result("meta", True, attempt_id="a1")
        views.set_go_authority_snapshot(
            error=CapacityAuthorityError("transport_failure", "short read"))
        snap = views.snapshot()
        section = snap["authority"]["authorities"]["go"]
        self.assertEqual(section["status"], "unknown")
        for field in ("active", "queued", "held", "policy_revision",
                      "epoch", "recovery", "effective_constraint"):
            self.assertEqual(section[field], "unknown")
        self.assertEqual(section["error"], {"code": "transport_failure"})
        # Python counters are unaffected by the authority failure.
        health = next(p for p in snap["provider_health"]["providers"]
                      if p["provider"] == "meta")
        self.assertEqual(health["requests"], 1)
        self.assertEqual(health["errors"], 0)


if __name__ == "__main__":
    unittest.main()
