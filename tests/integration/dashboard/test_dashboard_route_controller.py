import json

import pytest

from gateway.dashboard_route_controller import DashboardRouteController


@pytest.mark.parametrize("action", ["enable", "disable"])
def test_route_change_maps_gateway_request_and_audit(action):
    calls = []
    audits = []
    response_body = b'{"changed":true}'
    controller = DashboardRouteController(
        proxy=lambda *args: calls.append(args) or (202, response_body),
        audit=lambda *args, **kwargs: audits.append((args, kwargs)),
        actor="admin")
    payload = {"action": action, "environment": "opencode-go",
               "reason": "operator requested"}

    status, body = controller.post(payload)

    assert (status, body) == (202, response_body)
    assert calls == [(
        "POST", "/__locus_gateway_route",
        json.dumps(payload, separators=(",", ":")).encode())]
    assert audits == [(("route_change",), {
        "actor": "admin", "outcome": "success", "target": "opencode-go"})]


@pytest.mark.parametrize("payload", [
    {},
    {"action": "toggle", "environment": "prod"},
    {"action": "enable", "environment": ""},
    {"action": "disable", "environment": "x" * 97},
    {"action": "enable", "environment": "prod", "reason": 3},
    {"action": "enable", "environment": "prod", "extra": True},
])
def test_route_change_rejects_invalid_payload_before_proxy_or_audit(payload):
    controller = DashboardRouteController(
        proxy=lambda *_args: pytest.fail("invalid request reached gateway"),
        audit=lambda *_args, **_kwargs: pytest.fail("invalid request audited"),
        actor="admin")

    with pytest.raises(ValueError, match="invalid route action"):
        controller.post(payload)
