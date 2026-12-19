"""The capacity inspector: the four limit classes per provider target.

The inspector is a READ-ONLY projection. These cases pin:

* the controller publishes its own capacity facts (one owner, no privates);
* the report's CONFIGURED / QUALIFIED / LEARNED / EFFECTIVE columns each
  come from the owner that holds that fact;
* under Go-authoritative serving the ENFORCED limit comes from the
  authority's own capacity view, never from the controller's opinion;
* an authority that does not report is reported as unavailable, never as
  "no limits";
* the inspection mutates nothing.
"""
from __future__ import annotations

import os
import tempfile
import unittest

from gateway.admission import AdmissionController
from gateway.capacity_inspector import inspect_capacity
from gateway.config import GatewayConfig


class Clock:
    """Deterministic controllable clock (drives the controller's ``_clock``)."""

    def __init__(self):
        self.t = 0.0

    def advance(self, dt: float) -> None:
        self.t += dt

    def __call__(self) -> float:
        return self.t


TARGET = ("freeinference:staging:staging:"
          "deepseek-v4.1-flash:/v1/chat/completions")
MODEL = "deepseek-v4.1-flash"


def _config(**overrides) -> GatewayConfig:
    kwargs = dict(
        provider_id="freeinference",
        max_concurrent_global=24,
        max_concurrent_per_model=8,
        model_max_concurrent=8,
        provider_limits={"freeinference": 5},
        adaptive_recovery_interval_seconds=0.0,
        log_enabled=False,
    )
    kwargs.update(overrides)
    return GatewayConfig(**kwargs)


def _controller(**overrides):
    clock = Clock()
    controller = AdmissionController(_config(**overrides), clock=clock)
    key = controller._model_key(MODEL)
    controller.reconcile_scope_targets({key: {TARGET}})
    return controller, clock


class CapacityInspectorTests(unittest.TestCase):
    def test_the_controller_publishes_its_own_capacity_facts_per_target(self):
        controller, _clock = _controller()
        try:
            inspection = controller.capacity_inspection()
            self.assertEqual(inspection["targets"][0]["target_key"], TARGET)
            row = inspection["targets"][0]
            # The declared ceilings: the provider's 5 is narrower than the
            # model's 8 and the gateway's 24.
            self.assertEqual(row["configured_limit"], 5)
            self.assertEqual(row["configured_source"], "provider_ceiling")
            self.assertEqual(row["model_ceiling"], 8)
            self.assertEqual(row["provider_ceiling"], 5)
            self.assertEqual(row["gateway_ceiling"], 24)
            # Nothing was learned yet: the LEARNED limit is the limit
            # adaptation derived, not the declared ceiling.
            self.assertIsNone(row["learned_limit"])
            self.assertEqual(row["effective_limit"], 8)
            self.assertIn("recovery_state", row)
            self.assertIn("mutation_authority", inspection["adaptive"])
            report_row = inspect_capacity(controllers={"staging": controller},
                                          mode="python")["targets"][0]
            self.assertEqual(report_row["learned_source"], "none")
            # Nothing was qualified by adaptation: the declared limit is
            # what is in force, and the report says so.
            self.assertEqual(report_row["qualified_source"], "declared_limit")
        finally:
            controller.close()

    def test_the_learned_limit_and_its_reason_reach_the_report(self):
        controller, _clock = _controller()
        try:
            key = controller._model_key(MODEL)
            controller._set_model_limit(key, 2)
            controller._model_capacity_reduction_reason[key] = "availability_failure"
            report = inspect_capacity(controllers={"staging": controller},
                                      mode="python")
            row = report["targets"][0]
            self.assertEqual(row["configured_limit"], 5)
            self.assertEqual(row["learned_limit"], 2)
            self.assertEqual(row["effective_limit"], 2)
            self.assertIn("availability_failure", row["adjustment_reason"])
            self.assertEqual(report["summary"]["targets"], 1)
        finally:
            controller.close()

    def test_an_operator_override_replaces_the_declared_ceiling_and_says_why(self):
        controller, _clock = _controller()
        try:
            applied = controller.set_target_capacity_override(
                TARGET, MODEL, 2, 30, "bounded recovery probe")
            self.assertEqual(applied["limit"], 2)
            report = inspect_capacity(controllers={"staging": controller},
                                      mode="python")
            row = report["targets"][0]
            self.assertEqual(row["configured_limit"], 2)
            self.assertEqual(row["configured_source"], "operator_override")
            self.assertEqual(row["effective_limit"], 2)
            self.assertEqual(row["operator_override_limit"], 2)
            self.assertIn("bounded recovery probe", row["adjustment_reason"])
            self.assertEqual(report["summary"]["overridden"], 1)
        finally:
            controller.close()

    def test_the_recovery_state_is_reported(self):
        controller, _clock = _controller()
        try:
            key = controller._model_key(MODEL)
            controller._set_model_limit(key, 2)
            controller._model_capacity_reduction_reason[key] = "availability_failure"
            report = inspect_capacity(controllers={"staging": controller},
                                      mode="python")
            row = report["targets"][0]
            self.assertEqual(row["recovery_state"], "contracted")
            self.assertEqual(report["summary"]["contracted"], 1)
        finally:
            controller.close()

    def test_a_scope_pinned_at_the_floor_says_so(self):
        controller, _clock = _controller()
        try:
            key = controller._model_key(MODEL)
            controller._set_model_limit(key, 1)
            report = inspect_capacity(controllers={"staging": controller},
                                      mode="python")
            row = report["targets"][0]
            self.assertEqual(row["recovery_state"], "at_floor")
            self.assertEqual(report["summary"]["at_floor"], 1)
        finally:
            controller.close()

    def test_go_serving_reads_the_enforced_limit_from_the_authority(self):
        controller, _clock = _controller()
        try:
            view = {
                "installed_target_caps": {TARGET: 6},
                "installed_provider_caps": {"freeinference": 3},
                # The authority keys its scope caps by the PINNED
                # identity, not by the admission scope's key.
                "installed_model_caps": {
                    '["freeinference","staging","deepseek-v4.1-flash"]': 2},
                "installed_account_caps": {},
                "default_provider_cap": 0,
                "default_model_cap": 0,
                "gateway_capacity": 24,
                "authority_epoch": 7,
                "policy_revision": 11,
            }
            report = inspect_capacity(controllers={"staging": controller},
                                      authority_view=view,
                                      mode="go")
            row = report["targets"][0]
            # The QUALIFIED limit is the cap the authority installed for
            # the target; the EFFECTIVE limit is the narrowest cap the
            # authority ENFORCES.
            self.assertEqual(row["qualified_limit"], 6)
            self.assertEqual(row["qualified_source"], "authority_installed_target_cap")
            self.assertEqual(row["effective_limit"], 2)
            self.assertEqual(row["effective_source"], "model_cap")
            self.assertIn("model_cap", row["adjustment_reason"])
            self.assertTrue(row["authority_enforced"])
            self.assertEqual(report["authority"]["gateway_capacity"], 24)
            self.assertEqual(report["authority"]["policy_revision"], 11)
        finally:
            controller.close()

    def test_go_serving_falls_back_to_the_provider_cap(self):
        controller, _clock = _controller()
        try:
            view = {
                "installed_target_caps": {TARGET: 6},
                "installed_provider_caps": {"freeinference": 3},
                "installed_model_caps": {},
                "installed_account_caps": {},
                "default_provider_cap": 0,
                "default_model_cap": 0,
                "gateway_capacity": 24,
            }
            row = inspect_capacity(controllers={"staging": controller},
                                   authority_view=view, mode="go")["targets"][0]
            self.assertEqual(row["effective_limit"], 3)
            self.assertEqual(row["effective_source"], "provider_cap")
        finally:
            controller.close()

    def test_a_declared_ceiling_says_it_was_not_qualified_by_measurement(self):
        """A ceiling nobody measured says so, in the row that reports it."""
        controller, _clock = _controller()
        try:
            report = inspect_capacity(controllers={"staging": controller},
                                      mode="python")
            row = report["targets"][0]
            self.assertEqual(row["qualified_source"], "declared_limit")
            self.assertIn("no measurement qualified it",
                          row["qualification_reason"])
            self.assertEqual(row["qualified_limit"], row["effective_limit"])
        finally:
            controller.close()

    def test_an_authority_installed_cap_names_the_authority_as_the_qualifier(
            self):
        """Under Go serving the authority is what qualified the limit."""
        controller, _clock = _controller()
        try:
            view = {
                "installed_target_caps": {TARGET: 6},
                "installed_provider_caps": {"freeinference": 3},
                "installed_model_caps": {},
                "installed_account_caps": {},
                "default_provider_cap": 0,
                "default_model_cap": 0,
                "gateway_capacity": 24,
            }
            row = inspect_capacity(controllers={"staging": controller},
                                   authority_view=view, mode="go")["targets"][0]
            self.assertEqual(row["qualified_source"],
                             "authority_installed_target_cap")
            self.assertIn("authority installed this cap",
                          row["qualification_reason"])
        finally:
            controller.close()

    def test_go_serving_without_an_authority_report_claims_no_limit(self):
        controller, _clock = _controller()
        try:
            report = inspect_capacity(controllers={"staging": controller},
                                      authority_view=None,
                                      mode="go")
            row = report["targets"][0]
            self.assertIsNone(row["effective_limit"])
            self.assertIsNone(row["qualified_limit"])
            self.assertEqual(row["effective_source"], "authority_unavailable")
            self.assertIn("did not report", row["adjustment_reason"])
            self.assertFalse(report["authority"]["reported"])
        finally:
            controller.close()

    def test_the_inspection_mutates_nothing(self):
        controller, _clock = _controller()
        try:
            key = controller._model_key(MODEL)
            controller._set_model_limit(key, 3)
            before_limit = controller._model_limit(MODEL, target_key=TARGET)
            before_status = controller.get_status()["model_capacity"][key]
            inspect_capacity(controllers={"staging": controller}, mode="python")
            inspect_capacity(controllers={"staging": controller},
                             authority_view={"gateway_capacity": 4}, mode="go")
            self.assertEqual(controller._model_limit(MODEL, target_key=TARGET),
                             before_limit)
            after_status = controller.get_status()["model_capacity"][key]
            self.assertEqual(after_status["effective_admission_ceiling"],
                             before_status["effective_admission_ceiling"])
            self.assertEqual(after_status["learned_model_target"],
                             before_status["learned_model_target"])
        finally:
            controller.close()

    def test_a_controller_that_cannot_publish_is_reported_as_an_error(self):
        class _Broken:
            def capacity_inspection(self):
                raise RuntimeError("boom")

        controller, _clock = _controller()
        try:
            report = inspect_capacity(controllers={"staging": controller,
                                                  "broken": _Broken()},
                                      mode="python")
            # The broken controller contributes no rows, and the failure
            # is visible instead of silently reading as "no targets".
            self.assertEqual(report["summary"]["targets"], 1)
            self.assertEqual(report["errors"],
                             [{"controller": "broken", "error": "RuntimeError"}])
        finally:
            controller.close()

    def test_the_report_carries_no_prompt_or_response_content(self):
        controller, _clock = _controller()
        try:
            controller.report_success(model=MODEL, latency_seconds=1.0,
                                     output_tokens=10)
            report = inspect_capacity(controllers={"staging": controller},
                                      mode="python")
            keys = []

            def _walk(node):
                if isinstance(node, dict):
                    for key, value in node.items():
                        keys.append(str(key))
                        _walk(value)
                elif isinstance(node, list):
                    for value in node:
                        _walk(value)
                elif isinstance(node, str):
                    # Every string in the report is an identifier or a
                    # typed reason: none of them is a length cap.
                    self.assertLessEqual(len(node), 512)

            _walk(report)
            for key in keys:
                for forbidden in ("prompt", "response", "content", "message",
                                  "completion", "text"):
                    self.assertNotIn(forbidden, key.lower())
        finally:
            controller.close()


class CapacityInspectControlPlaneTests(unittest.TestCase):
    def test_the_control_plane_serves_the_read_only_report(self):
        from types import SimpleNamespace

        from gateway.control.server import ControlServer

        controller, _clock = _controller()
        try:
            handlers = SimpleNamespace(
                status=lambda: {},
                drain=lambda: {},
                undrain=lambda: {},
                disable_route=lambda *_a, **_k: {},
                enable_route=lambda *_a, **_k: {},
                stop=lambda *_a, **_k: {},
                capacity_inspect=lambda: inspect_capacity(
                    controllers={"staging": controller}, mode="python"),
            )
            with tempfile.TemporaryDirectory() as tmpdir:
                path = os.path.join(tmpdir, "control.sock")
                server = ControlServer(path, "inspect-token", handlers)
                server.start()
                try:
                    import json
                    import socket

                    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                        client.settimeout(5.0)
                        client.connect(path)
                        client.sendall(json.dumps({
                            "token": "inspect-token",
                            "command": "capacity_inspect",
                            "arguments": {},
                        }).encode("utf-8") + b"\n")
                        chunks = bytearray()
                        while True:
                            part = client.recv(4096)
                            if not part:
                                break
                            chunks.extend(part)
                            try:
                                payload = json.loads(chunks)
                                break
                            except ValueError:
                                continue
                    self.assertIs(payload["ok"], True)
                    self.assertEqual(payload["summary"]["targets"], 1)
                    self.assertEqual(payload["targets"][0]["target_key"], TARGET)
                finally:
                    server.stop()
        finally:
            controller.close()


if __name__ == "__main__":
    unittest.main()
