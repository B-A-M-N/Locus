import json

from gateway.dashboard_opencode_go_usage_controller import (
    DashboardOpenCodeGoUsageController,
)


def test_usage_snapshot_forwards_only_one_account_selector():
    calls = []
    response = b'{"available":true}'
    controller = DashboardOpenCodeGoUsageController(
        proxy=lambda *args: calls.append(args) or (200, response))

    assert controller.get("account=managed+go%2Fprimary") == (200, response)
    assert calls == [(
        "GET", "/__locus_gateway_opencode_go_usage"
        "?account=managed+go%2Fprimary")]


def test_usage_snapshot_rejects_unknown_and_repeated_selectors_locally():
    controller = DashboardOpenCodeGoUsageController(
        proxy=lambda *_args: (_ for _ in ()).throw(
            AssertionError("invalid query reached gateway")))

    status, body = controller.get("account=one&account=two")
    assert status == 400
    assert json.loads(body) == {
        "available": False,
        "error": {"code": "invalid_account_selector"},
    }

    status, body = controller.get("provider=opencode-zen")
    assert status == 400
    assert json.loads(body)["error"]["code"] == "invalid_account_selector"


def test_empty_account_selector_preserves_unqualified_snapshot_request():
    calls = []
    controller = DashboardOpenCodeGoUsageController(
        proxy=lambda *args: calls.append(args) or (503, b'{"available":false}'))

    assert controller.get("account=") == (503, b'{"available":false}')
    assert calls == [(
        "GET", "/__locus_gateway_opencode_go_usage?account=")]
