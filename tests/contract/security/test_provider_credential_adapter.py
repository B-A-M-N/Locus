"""Credential-management adapters stay separate from inference adapters."""

from types import SimpleNamespace

import pytest

from gateway.credentials.providers import (
    OpenCodeCredentialAdapter,
    OpenRouterCredentialAdapter,
    UnsupportedProviderAdapter,
    build_provider_credential_registry,
)
from gateway.credentials.store import SecretValue
from gateway.providers.types import ProviderResponse


def test_runtime_registry_registers_only_supported_management_adapter():
    registry = build_provider_credential_registry()

    assert registry.registered_providers() == (
        "opencode_go", "opencode_zen", "openrouter")
    adapter = registry.adapter_for("openrouter")
    assert adapter.can_validate()
    assert not adapter.can_create()
    assert not adapter.can_revoke()
    assert not registry.adapter_for("anthropic").can_validate()
    assert isinstance(registry.adapter_for("anthropic"), UnsupportedProviderAdapter)


@pytest.mark.parametrize(
    ("provider", "url"),
    [
        ("opencode_go", "https://opencode.ai/inference/go/v1/models"),
        ("opencode_zen", "https://opencode.ai/inference/v1/models"),
    ],
)
def test_opencode_validation_uses_provider_specific_catalog_endpoint(provider, url):
    class FakeTransport:
        def __init__(self):
            self.request = None

        def send(self, request, *, timeout):
            self.request = request
            assert timeout == 10.0
            return SimpleNamespace(response=ProviderResponse(status=200))

    transport = FakeTransport()
    result = OpenCodeCredentialAdapter(provider, transport).validate(
        None, SecretValue("test-opencode-key"))

    assert result.performed and result.ok
    assert result.classification == "valid"
    assert "model catalog access" in result.detail
    assert transport.request.method == "GET"
    assert transport.request.url == url
    assert transport.request.body == b""
    assert transport.request.headers["Authorization"] == "Bearer test-opencode-key"
    assert "test-opencode-key" not in result.detail


@pytest.mark.parametrize(
    ("status", "ok", "classification"),
    [
        (401, False, "invalid_credentials"),
        (403, False, "forbidden_or_unentitled"),
        (429, False, "rate_limited"),
        (503, False, "provider_unavailable"),
        (404, False, "protocol_error"),
    ],
)
def test_opencode_validation_classifies_catalog_status_without_exposing_body(
    status, ok, classification,
):
    class FakeTransport:
        def send(self, request, *, timeout):
            return SimpleNamespace(
                response=ProviderResponse(status=status, body=b"private provider error"))

    result = OpenCodeCredentialAdapter(
        "opencode_go", FakeTransport()).validate(None, SecretValue("opencode-key"))
    assert result.performed and result.ok is ok
    assert result.classification == classification
    assert "private provider error" not in result.detail
    assert "opencode-key" not in result.detail


def test_opencode_validation_transport_failure_is_content_free():
    class FailedTransport:
        def send(self, request, *, timeout):
            raise TimeoutError("provider detail contains opencode-key")

    result = OpenCodeCredentialAdapter(
        "opencode_zen", FailedTransport()).validate(
            None, SecretValue("opencode-key"))
    assert result.performed and not result.ok
    assert result.classification == "provider_unavailable"
    assert "opencode-key" not in result.detail
    assert "provider detail" not in result.detail


@pytest.mark.parametrize(
    ("status", "ok", "classification"),
    [
        (200, True, "valid"),
        (401, False, "invalid_credentials"),
        (403, False, "invalid_credentials"),
        (429, False, "rate_limited"),
        (503, False, "provider_unavailable"),
        (404, False, "protocol_error"),
    ],
)
def test_openrouter_validation_uses_metadata_endpoint_and_classifies(status, ok, classification):
    class FakeTransport:
        def __init__(self):
            self.request = None

        def send(self, request, *, timeout):
            self.request = request
            return SimpleNamespace(response=ProviderResponse(status=status))

    transport = FakeTransport()
    adapter = OpenRouterCredentialAdapter(transport)
    secret = SecretValue("test-key-value")
    result = adapter.validate(None, secret)

    assert result.performed
    assert result.ok is ok
    assert result.classification == classification
    assert transport.request.method == "GET"
    assert transport.request.url == "https://openrouter.ai/api/v1/key"
    assert transport.request.body == b""
    assert transport.request.headers["Authorization"] == "Bearer test-key-value"
    assert "test-key-value" not in result.detail


def test_openrouter_transport_failure_is_content_free_and_typed():
    class FailedTransport:
        def send(self, request, *, timeout):
            raise TimeoutError("secret-bearing failure detail must not escape")

    result = OpenRouterCredentialAdapter(FailedTransport()).validate(
        None, SecretValue("test-key-value"))

    assert result.performed and not result.ok
    assert result.classification == "provider_unavailable"
    assert "test-key-value" not in result.detail
    assert "secret-bearing" not in result.detail


def test_runtime_store_wires_management_registry(monkeypatch, tmp_path):
    from gateway.credentials import runtime_store

    monkeypatch.setattr(runtime_store, "_configured_settings_key", lambda: (
        "v1", str(tmp_path), "auto", False))
    monkeypatch.setattr(runtime_store, "gateway_env", lambda key, default=None: {
        runtime_store.ENABLE_ENV: "1",
        runtime_store.STORE_DIR_ENV: str(tmp_path),
        runtime_store.SECRET_BACKEND_ENV: "keyring",
    }.get(key, default))
    monkeypatch.setattr(runtime_store, "open_credential_store", lambda *a, **kw: (
        __import__("gateway.credentials.store", fromlist=["MemoryCredentialStore"])
        .MemoryCredentialStore(), "test"))

    manager = runtime_store.credential_manager_from_env()
    assert manager.provider_adapter("openrouter").can_validate()
    assert not manager.provider_adapter("openrouter").can_revoke()


def test_required_provider_revocation_fails_before_staging_when_unsupported():
    from gateway.credentials.manager import CredentialManager
    from gateway.credentials.store import MemoryCredentialStore

    manager = CredentialManager(MemoryCredentialStore(), build_provider_credential_registry())
    manager.register("openrouter", "primary", "existing-key")

    outcome = manager.rotate(
        "openrouter", "primary", "replacement-key",
        require_provider_revocation=True)

    assert not outcome.success
    assert outcome.provider_revocation_status == "unsupported"
    assert manager.select("openrouter", "primary").version == 1
    assert len(manager.status()["credentials"]) == 1
