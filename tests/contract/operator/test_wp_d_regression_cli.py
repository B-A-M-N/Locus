"""Work-package D regression tests (subagent D, wt/D-regression).

Owned scope: ops/**, gateway/runtime/handler_control.py,
gateway/runtime/operator_cli.py, gateway/runtime/operator_control.py,
gateway/dashboard*, gateway/observability/views.py,
gateway/observability/health.py.

Conventions followed throughout:
- EVIDENCE BEFORE CODE: each defect test is written against the CURRENT code
  and is expected to FAIL for the stated reason before the owning module is
  fixed, then PASS after the fix. A test that passed before a change proves
  nothing. Tests that document already-correct behavior are marked guard
  tests explicitly and are not presented as failing-first regressions.
- No real AF_UNIX binds to long paths (sandbox ENAMETOOLONG), no live
  gateway, no provider traffic, no credentials.
"""

from __future__ import annotations

import io
import json
import os
import subprocess
import tempfile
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
        self.assertEqual(payload.get("admission", {}).get("state"), "ready")
        self.assertIn("provider_readiness_not_configured",
                      payload.get("degraded_reasons", []))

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

    def test_configured_views_core_down_still_503(self):
        # When provider views ARE configured and no core provider is usable,
        # that is a GENUINE not-ready (operator-selected gate): still 503.
        from gateway.observability.health import HealthService, ROLE_CORE

        health = HealthService()
        health.report_provider("core", ROLE_CORE, usable=False)
        handler = _ReadinessProbeHandler(
            health_service=health,
            admission_controllers={"primary": _ServingAdmissionController()},
            runtime=_clean_runtime(),
        )
        GatewayControlMixin._handle_readiness(handler)
        self.assertEqual(handler.status, 503)
        self.assertFalse(handler.payload()["ready"])


class TestOperatorCliFailClosed:
    """P1(c): the operator CLI must FAIL CLOSED when the control socket or
    the status credential is unavailable. An operator command that cannot
    reach an authenticated control plane must never report success. These
    are guard tests for already-correct behavior (no failing-first repro
    exists: the CLI fails closed today), added to lock the boundary in."""

    def test_missing_status_key_fails_closed(self, monkeypatch, capsys, tmp_path):
        import pytest
        from gateway.runtime import operator_cli as oc
        monkeypatch.setenv(
            "LOCUS_ACTIVE_RELEASE_DESCRIPTOR",
            str(tmp_path / "no-active-release.json"),
        )
        monkeypatch.setenv(
            "LOCUS_SYSTEM_OPERATOR_SOCKET",
            str(tmp_path / "no-system-operator.sock"),
        )
        monkeypatch.delenv("LOCUS_CONTROL_SOCKET", raising=False)
        monkeypatch.setattr(oc, "_status_key", lambda *_a, **_k: "")
        with pytest.raises(RuntimeError):
            oc._control_request("status")
        result = oc.run_operator_cli(
            ["status"], start_gateway=lambda _a: 0,
            start_dashboard=lambda _a: 0)
        assert result == 1
        assert "not configured" in capsys.readouterr().err

    def test_unreachable_control_socket_fails_closed(self, monkeypatch, capsys):
        from gateway.runtime import operator_cli as oc

        def _boom(*_args):
            raise RuntimeError("Can't reach the Locus control service...")

        monkeypatch.setattr(oc, "_control_request", _boom)
        for command in (["status"], ["pause"], ["resume"],
                        ["route", "pause", "jev"]):
            result = oc.run_operator_cli(
                command, start_gateway=lambda _a: 0,
                start_dashboard=lambda _a: 0)
            assert result == 1, f"{command} must fail closed"
        assert "control service" in capsys.readouterr().err

    def test_non_ok_control_response_fails_closed(self, monkeypatch, capsys):
        from gateway.runtime import operator_cli as oc
        monkeypatch.setattr(oc, "_control_request",
                            lambda *_a: {"ok": False, "error": "denied"})
        result = oc.run_operator_cli(
            ["status"], start_gateway=lambda _a: 0,
            start_dashboard=lambda _a: 0)
        assert result == 1
        assert "denied" in capsys.readouterr().err

    def test_operator_actions_route_through_authenticated_socket(
            self, monkeypatch):
        # Every operator action goes through _control_request to the
        # authenticated local control socket; the CLI never performs a
        # local in-process drain.
        from gateway.runtime import operator_cli as oc
        joined = []
        draining = {"value": False}
        disabled = {}
        route_version = {"x": 0}

        def control(command, arguments=None, **_kwargs):
            args = arguments or {}
            joined.append((command, args))
            identity = {"control_peer_pid": 123,
                        "deployment_identity": {"release_id": "test"}}
            if command in {"drain", "undrain"}:
                draining["value"] = command == "drain"
                return {"ok": True, "partial_success": False,
                        "runtime_generation": 1, **identity}
            if command == "status":
                value = draining["value"]
                return {"ok": True, "runtime_generation": 1,
                        "global_admission_draining": value,
                        "controllers": {"x": {"draining": value}},
                        "disabled_routes": dict(disabled),
                        "route_state_versions": {"x": route_version["x"]},
                        **identity}
            if command == "disable_route":
                route_version["x"] += 1
                disabled[args["environment"]] = {
                    "reason": args.get("reason", ""), "version": route_version["x"]}
                return {"ok": True, "disabled": True,
                        "version": route_version["x"], **identity}
            if command == "enable_route":
                disabled.pop(args["environment"], None)
                route_version["x"] += 1
                return {"ok": True, "effective_enabled": True,
                        "version": route_version["x"], **identity}
            return {"ok": True, "shutdown_complete": command == "stop",
                    **identity}

        monkeypatch.setattr(oc, "_status_key", lambda: "tok")
        monkeypatch.setattr(oc, "_control_request", control)
        cases = (
            # The global pause carries only bounded, content-free drain
            # provenance (canonical reason code + action id); the action
            # itself still executes only through the authenticated socket.
            (["pause"], ("drain", "pause-provenance")),
            (["resume"], ("undrain", "resume-provenance")),
            (["stop"], ("stop", {"grace_seconds": 30.0})),
            (["route", "pause", "x"],
             ("disable_route", {"environment": "x", "reason": ""})),
            (["route", "resume", "x"],
             ("enable_route", {"environment": "x"})),
        )
        for command, expected in cases:
            result = oc.run_operator_cli(
                command, start_gateway=lambda _a: 0,
                start_dashboard=lambda _a: 0)
            assert result == 0
            action = next(item for item in reversed(joined)
                          if item[0] == expected[0])
            if expected[1] == "pause-provenance":
                assert action[1].get("reason_code") == "operator_pause", command
                assert 0 < len(action[1].get("operator_action_id", "")) <= 16, command
            elif expected[1] == "resume-provenance":
                assert 0 < len(action[1].get("operator_action_id", "")) <= 16, command
            else:
                assert action[1] == expected[1], command


class TestOperatorCliNoCredentialLeak:
    """P1(c)/P2: the CLI and its status view must never print credential
    values. The human status view reads only allowlisted operational fields;
    a secret-shaped key in the status result must not surface."""

    def test_human_status_reads_only_allowlisted_fields(
            self, monkeypatch, capsys):
        from gateway.runtime import operator_cli as oc
        secret_value = "ghp_SECRET-suppose-this-is-a-token"
        response = {
            "ok": True,
            "uptime_seconds": 3,
            "controllers": {"freeinference": {
                "draining": False, "active_upstream": 0, "queued": 0}},
            "api_key": secret_value,
            "status_api_key": secret_value,
            "credential": secret_value,
            "deployment_receipt": {"api_key": secret_value},
        }
        monkeypatch.setattr(oc, "_control_request", lambda *_a: response)
        result = oc.run_operator_cli(
            ["status"], start_gateway=lambda _a: 0,
            start_dashboard=lambda _a: 0)
        assert result == 0
        out = capsys.readouterr().out
        assert secret_value not in out, (
            "CLI status output leaked a secret-shaped field")
        assert "Locus is running" in out

    def test_control_status_body_is_credential_free(self):
        # The operator_control status() surfaces only bounded operational
        # fields from controllers, receipt, and transport policy — never a
        # credential. Reading the real status closure yields a body with no
        # credential-bearing keys.
        import gateway.control.server as cs
        import gateway.credentials.route_state as rs
        from gateway.runtime import operator_control
        captured = {}

        class FakeControlServer:
            def __init__(self, _path, _token, handlers, **_kwargs):
                captured["handlers"] = handlers

            def start(self):
                return True

        real_control_server = cs.ControlServer
        real_sync = rs.sync_known_environments
        try:
            cs.ControlServer = FakeControlServer
            rs.sync_known_environments = lambda _routes: None
            handler = SimpleNamespace(
                deployment_receipt={"startup_time": 1},
                admission_controllers={}, runtime=None)
            server = SimpleNamespace(application=SimpleNamespace(generation=None))
            operator_control.start_operator_control(
                SimpleNamespace(status_api_key="k", provider_id="p"),
                handler, server, lambda *_a: {})
            status = captured["handlers"].status()
        finally:
            cs.ControlServer = real_control_server
            rs.sync_known_environments = real_sync
        body = json.dumps(status).lower()
        for forbidden in ("api_key", "secret", "credential_id",
                          "status_secret"):
            assert forbidden not in body, (
                f"operator status body leaks a credential key {forbidden}")


def _node_available() -> bool:
    try:
        proc = subprocess.run(["node", "--version"], capture_output=True,
                              timeout=10)
        return proc.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


# Node harness: loads the REAL dashboard live module, extracts the literal
# `renderReadiness` function text (so the test tracks the shipped code),
# and drives it with a fake gateway snapshot, reporting the readiness label
# and tone it produced plus the gateway card state.
_NODE_RENDER_READINESS_HARNESS = r"""
const fs = require('fs');
const path = process.argv[2];
const src = fs.readFileSync(path, 'utf8');
const start = src.indexOf('function renderReadiness');
if (start < 0) { console.error('renderReadiness not found'); process.exit(2); }
let depth = 0, end = -1;
const open = src.indexOf('{', start);
for (let i = open; i < src.length; i++) {
  if (src[i] === '{') depth++;
  else if (src[i] === '}') { depth--; if (depth === 0) { end = i; break; } }
}
const fnSrc = src.slice(start, end + 1);
const calls = [];
const setSignal = (vid, did, value, detail, tone) => calls.push({vid, value, tone});
const text = (v, f) => (v === '' || v === null || v === undefined) ? (f || '\u2014') : String(v);
const card = { dataset: {} };
const $ = (id) => id === 'gateway-card' ? card : { dataset: {} };
const state = { gatewayStatusConnected: null };
const factory = new Function('setSignal', 'text', '$', 'state',
                             fnSrc + '\nreturn renderReadiness;');
const renderReadiness = factory(setSignal, text, $, state);
renderReadiness(JSON.parse(process.argv[3]));
const r = calls.find((c) => c.vid === 'readiness-value') || {};
console.log(JSON.stringify({ label: r.value || null, tone: r.tone || null,
                             card: card.dataset.state || null }));
"""


def _render_readiness_from_js(gateway_payload):
    """Drive the real dashboard renderReadiness with a fake gateway."""
    js_path = os.path.join(
        os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")), "gateway", "dashboard_modules",
        "live.js")
    with tempfile.NamedTemporaryFile(
            "w", suffix=".js", delete=False, encoding="utf-8") as h:
        h.write(_NODE_RENDER_READINESS_HARNESS)
        harness = h.name
    try:
        proc = subprocess.run(
            ["node", harness, js_path, json.dumps(gateway_payload)],
            capture_output=True, text=True, timeout=30)
        if proc.returncode != 0:
            raise AssertionError(f"node harness failed: {proc.stderr}")
        return json.loads(proc.stdout)
    finally:
        os.unlink(harness)


class TestDashboardReadinessRendering(unittest.TestCase):
    """P2: the dashboard must reflect the SAME readiness truth as the CLI and
    the readiness endpoint. A genuinely not-serving gateway (draining /
    unavailable admission, incomplete publication) must be shown as "Not
    serving" (bad) EVEN when the opt-in operational views are off — the
    not-configured label must not mask a real serving withdrawal. Failing
    first: current dashboard.js labels this case "Not monitored"."""

    @classmethod
    def setUpClass(cls):
        cls._node = _node_available()
        if not cls._node:
            raise unittest.SkipTest("node is unavailable; cannot drive JS")

    def test_draining_with_views_off_is_not_serving(self):
        payload = {
            "liveness": {"process_alive": True, "status": "healthy"},
            "readiness": {
                "ready": False, "status": "unready", "configured": False,
                "admission": {"state": "draining", "draining_routes": ["p"]},
                "degraded_providers": [], "core_usable": [],
            },
            "data_source": {"connected": True},
        }
        result = _render_readiness_from_js(payload)
        self.assertEqual(
            result["tone"], "bad",
            "a draining gateway must render as not-serving, not 'monitored'; "
            f"got label={result['label']} tone={result['tone']}")
        self.assertEqual(result["label"], "Not serving")
        self.assertEqual(result["card"], "bad")

    def test_publication_incomplete_with_views_off_is_not_serving(self):
        payload = {
            "liveness": {"process_alive": True, "status": "healthy"},
            "readiness": {
                "ready": False, "status": "unready", "configured": False,
                "admission": {"state": "ready"},
                "runtime_publication": {"ready": False},
            },
            "data_source": {"connected": True},
        }
        result = _render_readiness_from_js(payload)
        self.assertEqual(result["tone"], "bad",
                         "incomplete publication must render not-serving, "
                         f"got label={result['label']} tone={result['tone']}")

    def test_not_configured_serving_is_monitored_not_an_outage(self):
        # The not-configured + serving case must stay a muted "Not monitored"
        # (an operator choice), not "Not serving" and not "Ready".
        payload = {
            "liveness": {"process_alive": True, "status": "healthy"},
            "readiness": {
                "ready": False, "status": "unknown", "configured": False,
                "admission": {"state": "ready"},
            },
            "data_source": {"connected": True},
        }
        result = _render_readiness_from_js(payload)
        self.assertEqual(result["label"], "Not monitored")
        self.assertEqual(result["tone"], "muted")

    def test_configured_core_down_is_not_serving(self):
        payload = {
            "liveness": {"process_alive": True, "status": "healthy"},
            "readiness": {
                "ready": False, "status": "unready", "configured": True,
                "admission": {"state": "ready"},
                "degraded_providers": ["core"], "core_usable": [],
            },
            "data_source": {"connected": True},
        }
        result = _render_readiness_from_js(payload)
        self.assertEqual(result["tone"], "bad")
        self.assertEqual(result["label"], "Not serving")


if __name__ == "__main__":
    unittest.main()
