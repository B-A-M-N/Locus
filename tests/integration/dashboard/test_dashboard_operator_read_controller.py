import json

from gateway.dashboard_operator_read_controller import (
    DashboardOperatorReadController,
)


def _payload():
    return {
        "generation": 12,
        "settings": {"mode": "unified"},
        "setting_mutability": {"mode": "restart"},
        "restart_required_settings": ["mode"],
        "route_environments": ["opencode-go"],
        "disabled_routes": {"opencode-go": False},
        "route_policies": {"opencode-go": {"enabled": True}},
        "batch_policy": {"enabled": False},
        "deployment": {"release_id": "release-12"},
        "private": "must be omitted from projections",
    }


def test_status_is_passed_through_without_dashboard_policy_copy():
    payload = json.dumps(_payload()).encode()
    calls = []
    controller = DashboardOperatorReadController(
        proxy=lambda *args: calls.append(args) or (200, payload),
        source_identity=lambda _deployment: "identity")

    assert controller.get("/api/status") == (200, payload)
    assert calls == [("GET", "/__locus_gateway_status")]


def test_capacity_projection_adds_schema_version_from_gateway_report():
    calls = []
    controller = DashboardOperatorReadController(
        proxy=lambda *args: calls.append(args) or (200, b'{"limits":[]}'),
        source_identity=lambda _deployment: "identity")

    status, body = controller.get("/api/capacity")

    assert status == 200
    assert json.loads(body) == {"limits": [], "schema_version": 1}
    assert calls == [("GET", "/__locus_gateway_capacity")]


def test_policy_projection_is_allowlisted_and_gateway_owned():
    payload = json.dumps(_payload()).encode()
    controller = DashboardOperatorReadController(
        proxy=lambda *_args: (200, payload),
        source_identity=lambda _deployment: "identity")

    status, body = controller.get("/api/policies")

    assert status == 200
    assert json.loads(body) == {
        "schema_version": 1,
        "generation": 12,
        "settings": {"mode": "unified"},
        "setting_mutability": {"mode": "restart"},
        "restart_required_settings": ["mode"],
        "routes": ["opencode-go"],
        "disabled_routes": {"opencode-go": False},
        "route_policies": {"opencode-go": {"enabled": True}},
        "batch_policy": {"enabled": False},
    }


def test_settings_projection_uses_shared_deployment_identity():
    payload = json.dumps(_payload()).encode()
    observed = []
    controller = DashboardOperatorReadController(
        proxy=lambda *_args: (200, payload),
        source_identity=lambda deployment: (
            observed.append(deployment) or "identity-12"))

    status, body = controller.get("/api/settings")

    assert status == 200
    assert json.loads(body) == {
        "schema_version": 1,
        "generation": 12,
        "settings": {"mode": "unified"},
        "setting_mutability": {"mode": "restart"},
        "restart_required_settings": ["mode"],
        "source_identity": "identity-12",
        "deployment": {"release_id": "release-12"},
    }
    assert observed == [{"release_id": "release-12"}]


def test_non_success_settings_response_is_passed_through():
    body = b'{"error":"gateway unavailable"}'
    controller = DashboardOperatorReadController(
        proxy=lambda *_args: (503, body),
        source_identity=lambda _deployment: "identity")

    assert controller.get("/api/settings") == (503, body)


def test_oversized_policy_projection_preserves_dashboard_response_limit():
    payload = json.dumps({"settings": {"large": "x" * 70000}}).encode()
    controller = DashboardOperatorReadController(
        proxy=lambda *_args: (200, payload),
        source_identity=lambda _deployment: "identity",
        max_response_bytes=65536)

    status, body = controller.get("/api/policies")

    assert status == 500
    assert json.loads(body) == {
        "error": {
            "code": "dashboard_response_too_large",
            "message": "Dashboard response exceeds its size limit.",
            "status": 500,
        },
    }
