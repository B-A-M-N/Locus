"""Operator-only OpenCode Go account-usage fetch and projection tests."""
from __future__ import annotations

import io
import json
from types import SimpleNamespace

import pytest

from gateway.credentials.store import SecretValue
from gateway.providers.opencode_go_usage import (
    MAX_USAGE_BYTES,
    OpenCodeUsageUnavailable,
    fetch_opencode_go_usage,
)
from gateway.runtime.opencode_go_usage_controller import handle_opencode_go_usage


def _body():
    return json.dumps({"usage": {
        "rolling": {"status": "ok", "percent": 30,
                    "resetsAt": "2026-11-27T15:00:00.000Z"},
        "weekly": {"status": "rate-limited", "percent": 100,
                   "resetsAt": "2026-11-30T00:00:00.000Z"},
        "monthly": {"status": "ok", "percent": 50,
                    "resetsAt": "2026-12-01T00:00:00.000Z"},
    }}).encode()


class _Lease:
    def __init__(self):
        self.record = SimpleNamespace(credential_id="go-lineage")
        self.released = False

    def secret(self):
        return SecretValue.wrap("go-secret-never-return")

    def release(self):
        self.released = True


class _Manager:
    def __init__(self):
        self.lease = _Lease()
        self.identities = []

    def lease_for_target(self, provider, account):
        self.identities.append((provider, account))
        return self.lease if provider == "opencode_go" and account == "primary" else None

    def status(self):
        return {"credentials": [{
            "provider": "opencode_go", "account": "primary",
            "status": "active", "expired_now": False,
        }]}


class _Adapter:
    def __init__(self, body=None, status=200, headers=None):
        self.body = _body() if body is None else body
        self.status = status
        self.response_headers = headers or {}
        self.request = None
        self.stream = None

    def _headers(self, _target, credential, *, body=b"", client_headers=None):
        assert body == b""
        assert client_headers == {}
        return {"Authorization": "Bearer " + credential.secret}

    def send(self, request, *, timeout):
        self.request = request
        assert timeout == 4.0
        self.stream = io.BytesIO(self.body)
        return SimpleNamespace(response=SimpleNamespace(
            status=self.status, headers=self.response_headers,
            body=b"", stream=self.stream))


def test_usage_fetch_uses_exact_go_credential_and_projects_only_documented_fields():
    manager = _Manager()
    adapter = _Adapter()

    result = fetch_opencode_go_usage(
        adapter=adapter, manager=manager, account="primary")

    assert manager.identities == [("opencode_go", "primary")]
    assert manager.lease.released
    assert adapter.request.method == "GET"
    assert adapter.request.url == "https://opencode.ai/inference/go/v1/usage"
    assert adapter.request.connection_scope == (
        "opencode_go", "primary", "go-lineage")
    assert adapter.request.headers["Authorization"] == "Bearer go-secret-never-return"
    assert adapter.request.headers["User-Agent"] == "Locus/1.0.0"
    assert set(result["usage"]) == {"rolling", "weekly", "monthly"}
    assert result["usage"]["weekly"] == {
        "status": "rate-limited", "percent": 100,
        "resets_at": "2026-11-30T00:00:00.000Z",
    }
    assert "go-secret-never-return" not in repr(result)


@pytest.mark.parametrize("payload", [
    b"not json",
    b'{"usage":{"rolling":{"status":"ok","percent":true,"resetsAt":"x"}}}',
    json.dumps({"usage": {"rolling": {"status": "ok", "percent": 10,
                                       "resetsAt": "2026-11-27T00:00:00Z"}}}).encode(),
])
def test_usage_fetch_rejects_malformed_or_incomplete_upstream_data(payload):
    manager = _Manager()
    with pytest.raises(OpenCodeUsageUnavailable) as caught:
        fetch_opencode_go_usage(
            adapter=_Adapter(body=payload), manager=manager, account="primary")
    assert caught.value.code == "invalid_usage_response"
    assert manager.lease.released


def test_usage_fetch_bounds_body_and_hides_upstream_error_body():
    manager = _Manager()
    with pytest.raises(OpenCodeUsageUnavailable) as oversized:
        fetch_opencode_go_usage(
            adapter=_Adapter(body=b"x" * (MAX_USAGE_BYTES + 1)),
            manager=manager, account="primary")
    assert oversized.value.code == "usage_response_too_large"
    assert manager.lease.released

    manager = _Manager()
    with pytest.raises(OpenCodeUsageUnavailable) as failed:
        fetch_opencode_go_usage(
            adapter=_Adapter(body=b"private error detail", status=403),
            manager=manager, account="primary")
    assert failed.value.code == "go_entitlement_unavailable"
    assert "private error detail" not in str(failed.value)
    assert manager.lease.released


def test_control_controller_requires_status_auth_before_reading_credentials():
    handler = SimpleNamespace(
        path="/__locus_gateway_opencode_go_usage?account=primary",
        _authorize_control_endpoint=lambda: False,
        _send_client_error=lambda *args: setattr(handler, "error", args),
        _send_control_json=lambda *_args: pytest.fail("unexpected response"),
    )
    handle_opencode_go_usage(handler)
    assert handler.error[0] == 401


def test_control_controller_never_falls_back_to_zen_and_returns_safe_usage():
    manager = _Manager()
    adapter = _Adapter()
    generation = SimpleNamespace(
        credential_manager=manager,
        provider_adapters={"opencode_go": adapter},
    )
    handler = SimpleNamespace(
        path="/__locus_gateway_opencode_go_usage?account=primary",
        generation=generation,
        _authorize_control_endpoint=lambda: True,
        _send_client_error=lambda *args: pytest.fail(f"unexpected client error: {args}"),
        _send_control_json=lambda status, value: setattr(
            handler, "response", (status, value)),
    )

    handle_opencode_go_usage(handler)

    status, value = handler.response
    assert status == 200
    assert value["provider"] == "opencode_go"
    assert value["account"] == "primary"
    assert value["available"] is True
    assert "go-secret-never-return" not in repr(value)
    assert manager.identities == [("opencode_go", "primary")]


def test_control_controller_reports_account_choice_without_selecting_a_key():
    manager = _Manager()
    manager.status = lambda: {"credentials": [
        {"provider": "opencode_go", "account": "a", "status": "active"},
        {"provider": "opencode_go", "account": "b", "status": "active"},
        {"provider": "opencode_zen", "account": "zen", "status": "active"},
    ]}
    generation = SimpleNamespace(
        credential_manager=manager, provider_adapters={"opencode_go": _Adapter()})
    handler = SimpleNamespace(
        path="/__locus_gateway_opencode_go_usage",
        generation=generation,
        _authorize_control_endpoint=lambda: True,
        _send_client_error=lambda *args: pytest.fail(f"unexpected client error: {args}"),
        _send_control_json=lambda status, value: setattr(
            handler, "response", (status, value)),
    )

    handle_opencode_go_usage(handler)

    assert handler.response == (409, {
        "available": False,
        "accounts": ["a", "b"],
        "error": {"code": "account_required"},
    })
    assert manager.identities == []


def test_gateway_get_dispatches_usage_only_to_operator_control_controller():
    from gateway.runtime.handler_request import GatewayRequestMixin

    class RequestHarness:
        do_GET = GatewayRequestMixin.do_GET

        def __init__(self):
            self.path = "/__locus_gateway_opencode_go_usage?account=primary"
            self.called = False

        def _is_origin_form_target(self):
            return True

        def _handle_opencode_go_usage(self):
            self.called = True

        def _is_proxy_path(self, _path):
            pytest.fail("operator usage path entered public inference dispatch")

        def send_error(self, status, message):
            pytest.fail(f"unexpected route error {status}: {message}")

    handler = RequestHarness()
    handler.do_GET()
    assert handler.called
