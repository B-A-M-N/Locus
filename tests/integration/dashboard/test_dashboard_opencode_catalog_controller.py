import json

from gateway.dashboard_opencode_catalog_controller import (
    DashboardOpenCodeCatalogController,
)


def test_catalog_controller_forwards_only_explicit_provider_and_account():
    calls = []
    controller = DashboardOpenCodeCatalogController(
        proxy=lambda *args: calls.append(args) or (200, b'{"available":true}'))
    result = controller.get("provider=opencode_go&account=workspace%2Fprimary")
    assert result == (200, b'{"available":true}')
    assert calls == [(
        "GET", "/__locus_gateway_opencode_catalog"
        "?provider=opencode_go&account=workspace%2Fprimary")]


def test_catalog_controller_rejects_unknown_duplicate_and_oversized_selectors():
    controller = DashboardOpenCodeCatalogController(
        proxy=lambda *_args: (_ for _ in ()).throw(
            AssertionError("invalid query reached gateway")))
    for query in (
        "provider=opencode_cli&account=a",
        "provider=opencode_go&account=a&account=b",
        "provider=opencode_zen&account=",
        "provider=opencode_go&account=" + "a" * 129,
    ):
        status, body = controller.get(query)
        assert status == 400
        assert json.loads(body)["error"]["code"] == "invalid_catalog_selector"


def test_catalog_sync_forwards_only_validated_selected_ids_and_generation():
    calls = []
    controller = DashboardOpenCodeCatalogController(
        proxy=lambda *args: calls.append(args) or (200, b'{"available":true}'))
    request = {
        "provider": "opencode_go", "account": "workspace/primary",
        "selected_model_ids": ["model-a", "model-b"],
        "config_generation": 7, "config_source_digest": "a" * 64,
    }
    assert controller.post(request) == (200, b'{"available":true}')
    assert calls[0][0:2] == (
        "POST", "/__locus_gateway_opencode_catalog/sync"
        "?provider=opencode_go&account=workspace%2Fprimary")
    assert json.loads(calls[0][2]) == request


def test_catalog_sync_rejects_malformed_or_extra_fields_before_proxy():
    controller = DashboardOpenCodeCatalogController(
        proxy=lambda *_args: (_ for _ in ()).throw(
            AssertionError("invalid sync reached gateway")))
    request = {
        "provider": "opencode_zen", "account": "primary",
        "selected_model_ids": ["model-a"], "config_generation": 3,
        "config_source_digest": "b" * 64,
    }
    for invalid in (
            {**request, "selected_model_ids": []},
            {**request, "selected_model_ids": ["model-a", "model-a"]},
            {**request, "config_generation": True},
            {**request, "unexpected": "value"}):
        status, body = controller.post(invalid)
        assert status == 400
        assert json.loads(body)["error"]["code"] == "invalid_catalog_sync_request"
