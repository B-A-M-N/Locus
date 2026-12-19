"""Bounded, account-isolated OpenCode model catalog integration tests."""
from __future__ import annotations

import io
import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from gateway.credentials.store import SecretValue
from gateway.providers.opencode_catalog import (
    MAX_CATALOG_BYTES,
    MAX_PROJECTED_CATALOG_BYTES,
    OpenCodeCatalogUnavailable,
    fetch_opencode_catalog,
)
from gateway.runtime.opencode_catalog_controller import handle_opencode_catalog


def _catalog():
    return json.dumps({"object": "list", "data": [
        {
            "id": "gpt-test", "name": "GPT test", "type": "chat",
            "api": "openai-responses", "family": "gpt",
            "limit": {"context": 100000, "output": 8000},
            "cost": {"private": "discard"},
            "go": {"monthly_usage": {"go": 100, "go-plus": 200},
                   "training": False, "zdr": True,
                   "limited_regions": ["XX"]},
            "api_key": "never-project-this",
        },
        {"id": "bad-limit", "limit": {"context": True, "output": -1}},
        {"name": "missing id"},
    ]}).encode()


class _Lease:
    record = SimpleNamespace(credential_id="opaque-lineage")
    released = False

    def secret(self):
        return SecretValue.wrap("catalog-secret-never-return")

    def release(self):
        self.released = True


class _Manager:
    def __init__(self):
        self.lease = _Lease()
        self.identities = []

    def lease_for_target(self, provider, account):
        self.identities.append((provider, account))
        return self.lease if account == "primary" else None

    def status(self):
        return {"credentials": [{
            "provider": "opencode_go", "account": "primary",
            "status": "active", "expired_now": False,
        }]}


class _Adapter:
    def __init__(self, body=None, status=200, headers=None):
        self.body = _catalog() if body is None else body
        self.status = status
        self.response_headers = headers or {}
        self.request = None

    def _headers(self, _target, credential, *, body=b"", client_headers=None):
        assert body == b"" and client_headers == {}
        return {"Authorization": "Bearer " + credential.secret}

    def send(self, request, *, timeout):
        self.request = request
        assert timeout == 6.0
        stream = io.BytesIO(self.body)
        return SimpleNamespace(response=SimpleNamespace(
            status=self.status, headers=self.response_headers,
            body=b"", stream=stream))


def test_catalog_fetch_uses_exact_managed_identity_and_allowlisted_projection():
    manager = _Manager()
    adapter = _Adapter()
    result = fetch_opencode_catalog(
        adapter=adapter, manager=manager,
        provider="opencode_go", account="primary")

    assert manager.identities == [("opencode_go", "primary")]
    assert manager.lease.released
    assert adapter.request.method == "GET"
    assert adapter.request.url == "https://opencode.ai/inference/go/v1/models"
    assert adapter.request.connection_scope == (
        "opencode_go", "primary", "opaque-lineage")
    assert adapter.request.headers["Authorization"] == "Bearer catalog-secret-never-return"
    assert adapter.request.headers["User-Agent"] == "Locus/1.0.0"
    assert result["models"] == [{
        "id": "gpt-test", "name": "GPT test", "type": "chat",
        "api": "openai-responses", "family": "gpt",
        "api_protocols": ["responses"], "locus_supported": True,
        "limit": {"context": 100000, "output": 8000},
        "go": {"monthly_usage": {"go": 100, "go-plus": 200},
               "training": False, "zdr": True,
               "limited_regions": ["XX"]},
    }, {"id": "bad-limit", "locus_supported": False}]
    assert result["model_count"] == 2
    assert "catalog-secret-never-return" not in repr(result)
    assert "never-project-this" not in repr(result)


@pytest.mark.parametrize("provider,url", [
    ("opencode_zen", "https://opencode.ai/inference/v1/models"),
    ("opencode_go", "https://opencode.ai/inference/go/v1/models"),
])
def test_catalog_uses_provider_owned_fixed_url(provider, url):
    manager, adapter = _Manager(), _Adapter()
    fetch_opencode_catalog(
        adapter=adapter, manager=manager, provider=provider, account="primary")
    assert adapter.request.url == url
    assert adapter.request.connection_scope[0] == provider


def test_catalog_projects_protocol_keys_and_marks_unsupported_model_types():
    body = json.dumps({"data": [
        {"id": "responses-model", "type": "chat", "api": {
            "responses": {"base_url": "https://private.example/path",
                          "sdk": {"aisdk": "@ai-sdk/openai"}},
        }},
        {"id": "embedding-model", "type": "embedding", "api": {
            "embeddings": {"base_url": "https://private.example/path"},
        }},
        {"id": "image-model", "type": "image", "api": {
            "responses": {"base_url": "https://private.example/path"},
        }},
        {"id": "unknown-api", "type": "chat", "api": {
            "custom-api": {"base_url": "https://private.example/path"},
        }},
    ]}).encode()
    result = fetch_opencode_catalog(
        adapter=_Adapter(body=body), manager=_Manager(),
        provider="opencode_go", account="primary")

    assert result["models"] == [
        {"id": "responses-model", "type": "chat",
         "api_protocols": ["responses"], "locus_supported": True},
        {"id": "embedding-model", "type": "embedding",
         "api_protocols": ["embeddings"], "locus_supported": True},
        {"id": "image-model", "type": "image",
         "api_protocols": ["responses"], "locus_supported": False},
        {"id": "unknown-api", "type": "chat",
         "locus_supported": False},
    ]
    assert "private.example" not in repr(result)


@pytest.mark.parametrize("body,status,code", [
    (b"not json", 200, "invalid_catalog_response"),
    (b"x" * (MAX_CATALOG_BYTES + 1), 200, "catalog_response_too_large"),
    (b"private upstream error", 403, "catalog_entitlement_unavailable"),
])
def test_catalog_rejects_bad_or_oversized_data_and_releases_lease(body, status, code):
    manager = _Manager()
    with pytest.raises(OpenCodeCatalogUnavailable) as caught:
        fetch_opencode_catalog(
            adapter=_Adapter(body=body, status=status), manager=manager,
            provider="opencode_go", account="primary")
    assert caught.value.code == code
    assert manager.lease.released


def test_catalog_rejects_more_models_than_projection_bound():
    body = json.dumps({"data": [{"id": f"m-{i}"} for i in range(1001)]}).encode()
    with pytest.raises(OpenCodeCatalogUnavailable) as caught:
        fetch_opencode_catalog(
            adapter=_Adapter(body=body), manager=_Manager(),
            provider="opencode_go", account="primary")
    assert caught.value.code == "invalid_catalog_response"


def test_catalog_rejects_projected_response_larger_than_dashboard_proxy_limit():
    body = json.dumps({"data": [
        {"id": f"m-{i}", "go": {
            "limited_regions": ["X" * 32 for _ in range(64)]}}
        for i in range(120)
    ]}).encode()
    assert len(body) < MAX_CATALOG_BYTES
    assert MAX_PROJECTED_CATALOG_BYTES < 256 * 1024
    with pytest.raises(OpenCodeCatalogUnavailable) as caught:
        fetch_opencode_catalog(
            adapter=_Adapter(body=body), manager=_Manager(),
            provider="opencode_go", account="primary")
    assert caught.value.code == "catalog_response_too_large"


class _Handler:
    path = "/__locus_gateway_opencode_catalog?provider=opencode_go&account=primary"

    def __init__(self, manager, adapter):
        self.generation = SimpleNamespace(
            credential_manager=manager, provider_adapters={"opencode_go": adapter})
        self.responses = []

    def _authorize_control_endpoint(self):
        return True

    def _send_control_json(self, status, payload):
        self.responses.append((status, payload))

    def _send_client_error(self, *args):
        self.responses.append(args)


def test_controller_requires_one_active_managed_account_and_projects_result():
    manager, adapter = _Manager(), _Adapter()
    handler = _Handler(manager, adapter)
    handle_opencode_catalog(handler)
    status, payload = handler.responses[0]
    assert status == 200 and payload["available"] is True
    assert payload["provider"] == "opencode_go"
    assert payload["model_count"] == 2

    handler = _Handler(manager, adapter)
    handler.path += "&provider=opencode_zen"
    handle_opencode_catalog(handler)
    assert handler.responses[0][0] == 400


def _sync_runtime(tmp_path):
    from gateway.config import ConfigManager, build_config_from_file
    from gateway.runtime.composition import build_runtime

    path = tmp_path / "locus.toml"
    path.write_text('''[gateway]
max_concurrent_global = 7

[[providers]]
name = "opencode_go"
url = "https://opencode.ai"

[[accounts]]
name = "primary"
upstream = "https://opencode.ai"
''', encoding="utf-8")
    config = build_config_from_file(str(path))
    runtime = build_runtime(config, source="file")
    runtime.manager = ConfigManager(config, source="file")
    runtime.startup_source = {"kind": "toml", "path": str(path), "cli": {}}

    class CatalogManager:
        def status(self):
            return {"credentials": [{
                "provider": "opencode_go", "account": "primary",
                "status": "active", "expired_now": False,
            }]}

    runtime.generation = replace(
        runtime.generation, credential_manager=CatalogManager())
    return path, runtime


class _SyncHandler:
    path = "/__locus_gateway_opencode_catalog?provider=opencode_go&account=primary"

    def __init__(self, runtime, body):
        self.server = SimpleNamespace(
            application=SimpleNamespace(runtime=runtime))
        self.headers = {"Content-Length": str(len(body)),
                        "Content-Type": "application/json"}
        self.rfile = io.BytesIO(body)
        self.responses = []

    def _authorize_control_endpoint(self):
        return True

    def _send_control_json(self, status, payload):
        self.responses.append((status, payload))

    def _send_client_error(self, *args):
        self.responses.append(args)


def _catalog_sync_request(path, runtime, selected=("gpt-test",), generation=None):
    from gateway.config_document import config_document_digest

    body = json.dumps({
        "provider": "opencode_go", "account": "primary",
        "selected_model_ids": list(selected),
        "config_generation": (runtime.generation.generation
                              if generation is None else generation),
        "config_source_digest": config_document_digest(path),
    }).encode()
    return _SyncHandler(runtime, body)


def test_explicit_catalog_sync_persists_only_selected_fresh_ids_and_publishes(tmp_path):
    from gateway.config import build_config_from_file

    path, runtime = _sync_runtime(tmp_path)
    handler = _catalog_sync_request(path, runtime)
    with patch("gateway.router.adapter_selection.select_adapter_for_target",
               return_value=_Adapter()), patch(
            "gateway.runtime.opencode_catalog_controller.fetch_opencode_catalog",
            return_value={"models": [
                {"id": "gpt-test", "locus_supported": True},
                {"id": "other", "locus_supported": True},
            ]}):
        handle_opencode_catalog(handler, sync=True)

    status, payload = handler.responses[0]
    assert status == 200
    assert payload["added_model_ids"] == ["gpt-test"]
    assert payload["config_generation"] == 2
    assert runtime.manager.config.declared_models[-1] == {
        "id": "gpt-test", "provider": "opencode_go", "account": "primary",
        "upstream_model_id": "gpt-test",
    }
    assert build_config_from_file(str(path)).declared_models[-1]["id"] == "gpt-test"
    runtime.generation = replace(
        runtime.generation,
        credential_manager=SimpleNamespace(status=lambda: {"credentials": [{
            "provider": "opencode_go", "account": "primary",
            "status": "active", "expired_now": False,
        }]}))

    source_inode = path.stat().st_ino
    update_handler = _catalog_sync_request(path, runtime)
    with patch("gateway.router.adapter_selection.select_adapter_for_target",
               return_value=_Adapter()), patch(
            "gateway.runtime.opencode_catalog_controller.fetch_opencode_catalog",
            return_value={"models": [{
                "id": "gpt-test", "locus_supported": True,
            }]}):
        handle_opencode_catalog(update_handler, sync=True)
    assert update_handler.responses[0][0] == 200
    assert update_handler.responses[0][1]["added_model_ids"] == []
    assert update_handler.responses[0][1]["config_generation"] == 2
    assert runtime.generation.generation == 2
    assert path.stat().st_ino == source_inode


def test_catalog_sync_refuses_model_without_supported_locus_protocol(tmp_path):
    path, runtime = _sync_runtime(tmp_path)
    before = path.read_bytes()
    handler = _catalog_sync_request(path, runtime)
    with patch("gateway.router.adapter_selection.select_adapter_for_target",
               return_value=_Adapter()), patch(
            "gateway.runtime.opencode_catalog_controller.fetch_opencode_catalog",
            return_value={"models": [{
                "id": "gpt-test", "locus_supported": False,
            }]}):
        handle_opencode_catalog(handler, sync=True)

    status, payload = handler.responses[0]
    assert status == 400
    assert payload["error"]["code"] == "catalog_model_unsupported"
    assert path.read_bytes() == before
    assert runtime.generation.generation == 1


def test_catalog_sync_rejects_stale_generation_and_unlisted_model_without_mutation(tmp_path):
    from gateway.config_document import config_document_digest

    path, runtime = _sync_runtime(tmp_path)
    before = path.read_bytes()
    fetch_calls = []
    for selected, generation in ((("gpt-test",), 0), (("not-in-catalog",), 1)):
        body = json.dumps({
            "provider": "opencode_go", "account": "primary",
            "selected_model_ids": list(selected),
            "config_generation": generation,
            "config_source_digest": config_document_digest(path),
        }).encode()
        handler = _SyncHandler(runtime, body)
        with patch("gateway.router.adapter_selection.select_adapter_for_target",
                   return_value=_Adapter()), patch(
                "gateway.runtime.opencode_catalog_controller.fetch_opencode_catalog",
                side_effect=lambda **_kwargs: fetch_calls.append(True)
                or {"models": [{"id": "gpt-test"}]}):
            handle_opencode_catalog(handler, sync=True)
        assert handler.responses[0][0] == 409
        assert path.read_bytes() == before
        assert runtime.generation.generation == 1
    assert len(fetch_calls) == 1


def test_malformed_catalog_sync_does_not_fetch_upstream_catalog(tmp_path):
    from gateway.config_document import config_document_digest

    path, runtime = _sync_runtime(tmp_path)
    body = json.dumps({
        "provider": "opencode_go", "account": "primary",
        "selected_model_ids": [], "config_generation": 1,
        "config_source_digest": config_document_digest(path),
    }).encode()
    handler = _SyncHandler(runtime, body)
    with patch("gateway.router.adapter_selection.select_adapter_for_target",
               return_value=_Adapter()), patch(
            "gateway.runtime.opencode_catalog_controller.fetch_opencode_catalog",
            side_effect=AssertionError("malformed request fetched catalog")):
        handle_opencode_catalog(handler, sync=True)
    assert handler.responses[0][0] == 400


def test_stale_config_source_does_not_fetch_upstream_catalog(tmp_path):
    path, runtime = _sync_runtime(tmp_path)
    body = json.dumps({
        "provider": "opencode_go", "account": "primary",
        "selected_model_ids": ["gpt-test"], "config_generation": 1,
        "config_source_digest": "0" * 64,
    }).encode()
    handler = _SyncHandler(runtime, body)
    before = path.read_bytes()
    with patch("gateway.router.adapter_selection.select_adapter_for_target",
               return_value=_Adapter()), patch(
            "gateway.runtime.opencode_catalog_controller.fetch_opencode_catalog",
            side_effect=AssertionError("stale source fetched catalog")):
        handle_opencode_catalog(handler, sync=True)
    assert handler.responses[0][0] == 409
    assert handler.responses[0][1]["error"]["code"] == "stale_config_source"
    assert path.read_bytes() == before
