"""The capacity report reaches the operator surfaces from one owner.

The capacity inspector is a READ-ONLY projection of the limit in force
per provider target. These cases pin:

* the report is assembled by ONE owner (``gateway.runtime.capacity_report``)
  and the operator control socket and the gateway's HTTP endpoint read
  that same owner, so both surfaces report the same limits;
* the HTTP endpoint is behind the status credential like every other
  diagnostic endpoint: loopback binding is not authentication;
* the endpoint reports the four limit classes and the target rows, and
  an authority that does not report is reported as unavailable, never as
  "no limits";
* the endpoint decides nothing: it publishes no policy and mutates no
  limit.
"""

from __future__ import annotations

import http.client
import json
import threading
import unittest

from fi_gateway import (
    AdmissionController,
    BoundedThreadingHTTPServer,
    GatewayConfig,
    GatewayHandler,
)
from gateway.capacity_inspector import LIMIT_CLASSES
from gateway.runtime.capacity_report import capacity_report


STATUS_HEADER = "X-Locus-Gateway-Status-Key"


class _Handler:
    """The runtime facts the report reads."""

    def __init__(self, controllers=None, runtime=None):
        self.admission_controllers = controllers or {}
        self._runtime_publication_lock = threading.RLock()
        self.runtime = runtime


class CapacityReportOwnerTests(unittest.TestCase):
    def test_report_uses_one_active_generation_capacity_snapshot(self):
        from types import SimpleNamespace
        from unittest import mock

        import gateway.runtime.capacity_report as report_owner

        config = GatewayConfig(provider_id="active")
        active_controller = object()
        stale_controller = object()
        client = object()
        generation = SimpleNamespace(
            config=config,
            controllers={"active": active_controller},
            capacity_mode="python",
        )
        runtime = SimpleNamespace(
            generation=generation, go_capacity_client=client)
        handler = _Handler({"stale": stale_controller},
                           runtime=SimpleNamespace(
                               generation=SimpleNamespace(
                                   controllers={"stale-runtime": object()})))
        handler.server = SimpleNamespace(
            application=SimpleNamespace(runtime=runtime))
        captured = {}

        def inspect(**kwargs):
            captured.update(kwargs)
            return {"authority": {}}

        with mock.patch.dict("os.environ", {"LOCUS_CAPACITY_MODE": "go"}), \
                mock.patch.object(report_owner, "inspect_capacity", inspect):
            report_owner.capacity_report(handler)

        self.assertEqual(captured["mode"], "python")
        self.assertEqual(captured["controllers"], {"active": active_controller})
        self.assertIsNone(captured["authority_view"])
        self.assertIs(report_owner.authority_client(handler), client)

    def test_empty_active_generation_does_not_fall_back_to_stale_mirror(self):
        from types import SimpleNamespace
        from unittest import mock

        import gateway.runtime.capacity_report as report_owner

        runtime = SimpleNamespace(generation=SimpleNamespace(
            config=GatewayConfig(provider_id="active"), controllers=None,
            capacity_mode="python"))
        handler = _Handler({"stale": object()}, runtime=runtime)
        handler.server = SimpleNamespace(
            application=SimpleNamespace(runtime=runtime))
        captured = {}

        def inspect(**kwargs):
            captured.update(kwargs)
            return {"authority": {}}

        with mock.patch.object(report_owner, "inspect_capacity", inspect):
            report_owner.capacity_report(handler)

        assert captured["controllers"] == {}
        assert report_owner.controllers(handler, runtime=runtime) == {}

    def test_attached_application_without_runtime_rejects_stale_mirrors(self):
        from types import SimpleNamespace

        import gateway.runtime.capacity_report as report_owner

        stale_controller = object()
        stale_client = object()
        handler = _Handler(
            {"stale": stale_controller},
            runtime=SimpleNamespace(go_capacity_client=stale_client))
        handler.server = SimpleNamespace(
            application=SimpleNamespace(runtime=None))

        assert report_owner._serving_runtime(handler) is None
        assert report_owner.authority_client(handler) is None
        assert report_owner.controllers(handler) == {}

    def test_the_report_names_the_four_limit_classes_and_the_targets(self):
        config = GatewayConfig()
        controller = AdmissionController(config)
        handler = _Handler({"staging": controller})
        report = capacity_report(handler)
        self.assertEqual(list(report.get("limit_classes") or []),
                         list(LIMIT_CLASSES))
        self.assertIn("authority", report)
        self.assertIn("summary", report)
        self.assertIsInstance(report.get("targets"), list)

    def test_the_report_is_the_same_for_the_control_socket_and_the_endpoint(self):
        config = GatewayConfig()
        controller = AdmissionController(config)
        handler = _Handler({"staging": controller})
        report = capacity_report(handler)
        # The control socket reads this owner; the HTTP endpoint reads it
        # too. Neither assembles its own report.
        from gateway.runtime import operator_control
        self.assertIs(operator_control.capacity_report, capacity_report)
        self.assertEqual(report["limit_classes"], list(LIMIT_CLASSES))


class CapacityEndpointTests(unittest.TestCase):
    def setUp(self):
        saved = {
            name: getattr(GatewayHandler, name)
            for name in ("config", "admission_controller",
                         "admission_controllers")
        }
        self.addCleanup(lambda: [setattr(GatewayHandler, name, value)
                                 for name, value in saved.items()])
        config = GatewayConfig(status_api_key="operator-secret")
        controller = AdmissionController(config)
        GatewayHandler.config = config
        GatewayHandler.admission_controller = controller
        GatewayHandler.admission_controllers = {"staging": controller}
        self.server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), GatewayHandler, max_workers=2)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def _get(self, path, *, status_key=None):
        connection = http.client.HTTPConnection(
            "127.0.0.1", self.server.server_address[1], timeout=5)
        headers = {"Accept": "application/json"}
        if status_key is not None:
            headers[STATUS_HEADER] = status_key
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        body = response.read()
        status = response.status
        connection.close()
        return status, body

    def test_the_capacity_endpoint_requires_the_status_credential(self):
        status, _ = self._get("/__locus_gateway_capacity")
        self.assertEqual(status, 401)

    def test_the_capacity_endpoint_answers_the_report(self):
        status, body = self._get("/__locus_gateway_capacity",
                                  status_key="operator-secret")
        self.assertEqual(status, 200)
        payload = json.loads(body)
        self.assertEqual(list(payload.get("limit_classes") or []),
                         list(LIMIT_CLASSES))
        self.assertIn("authority", payload)
        self.assertIsInstance(payload.get("targets"), list)

    def test_the_capacity_endpoint_is_read_only(self):
        # A report read must not publish policy or touch the admission
        # controller's limits: the projection owns no limit.
        controller = GatewayHandler.admission_controllers["staging"]
        before = controller.get_status()
        self._get("/__locus_gateway_capacity", status_key="operator-secret")
        after = controller.get_status()
        self.assertEqual(before.get("active"), after.get("active"))
        self.assertEqual(before.get("queued"), after.get("queued"))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
