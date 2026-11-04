import json
import stat
import tempfile
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

from gateway.credentials.client_api_keys import (
    ClientAPIKeyError,
    ClientAPIKeyStore,
)
from gateway.runtime.handler_control import GatewayControlMixin


def test_key_is_returned_once_and_only_verifier_is_persisted():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        key, secret = store.create("muse", ["freeinference"], ["freeinference"])

        assert secret.startswith(f"locus_{key.key_id}_")
        assert len(secret.split("_", 2)[2]) == 43
        assert store.verify(secret) == key
        assert secret not in path.read_text()
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(Path(str(path) + ".lock").stat().st_mode) == 0o600
        assert store.list_keys()[0].public_dict()["name"] == "muse"
        assert "verifier" not in store.list_keys()[0].public_dict()


def test_rotate_revokes_old_key_and_keeps_scope():
    with tempfile.TemporaryDirectory() as temp:
        store = ClientAPIKeyStore(Path(temp) / "keys.json")
        first, old_secret = store.create(
            "muse", ["freeinference"], ["freeinference", "openrouter"])

        second, new_secret = store.rotate(
            "muse", ["freeinference", "openrouter"])

        assert second.environments == first.environments
        assert store.verify(old_secret) is None
        assert store.verify(new_secret) == second
        assert len([key for key in store.list_keys()
                    if key.name == "muse" and key.revoked_at is None]) == 1


def test_one_shared_identity_or_separate_application_keys():
    with tempfile.TemporaryDirectory() as temp:
        store = ClientAPIKeyStore(Path(temp) / "keys.json")
        _shared, shared_secret = store.create(
            "muse", ["freeinference"], ["freeinference"])
        _separate, separate_secret = store.create(
            "codex", ["freeinference"], ["freeinference"])

        # Multiple tools or provider profiles can use the same Muse secret;
        # separate client names receive distinct credentials and principals.
        assert store.verify(shared_secret).name == "muse"
        assert store.verify(separate_secret).name == "codex"
        assert shared_secret != separate_secret
        with pytest.raises(ClientAPIKeyError, match="already exists"):
            store.create("muse", ["freeinference"], ["freeinference"])


def test_revoke_is_immediate_and_staging_is_never_issuable():
    with tempfile.TemporaryDirectory() as temp:
        store = ClientAPIKeyStore(Path(temp) / "keys.json")
        _key, secret = store.create("muse", ["freeinference"], ["freeinference"])
        store.revoke("muse")
        assert store.verify(secret) is None
        with pytest.raises(ClientAPIKeyError, match="production"):
            store.create("other", ["staging"], ["freeinference", "staging"])
        with pytest.raises(ClientAPIKeyError, match="production"):
            store.create("other", ["meta"], ["freeinference"])


def test_two_store_instances_serialize_concurrent_creates_without_lost_updates():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        stores = [ClientAPIKeyStore(path), ClientAPIKeyStore(path)]

        def issue(index):
            try:
                return stores[index % 2].create(
                    f"app{index}", ["freeinference"], ["freeinference"])[0]
            except ClientAPIKeyError:
                return None

        with ThreadPoolExecutor(max_workers=8) as pool:
            created = list(pool.map(issue, range(20)))
        assert sum(item is not None for item in created) == 20
        assert {key.name for key in stores[0].list_keys()} == {
            f"app{index}" for index in range(20)}


def test_malformed_store_fails_closed_instead_of_becoming_empty():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        path.write_text("not-json", encoding="utf-8")
        with pytest.raises(ClientAPIKeyError, match="unreadable or malformed"):
            store.verify("locus_" + "0" * 32 + "_" + "A" * 43)


def _control_host(path, body=b"", *, authorized=True):
    host = mock.Mock()
    host._authorize_control_endpoint.return_value = authorized
    host._active_config.return_value = SimpleNamespace(
        client_key_store_path=str(path),
        production_environments=("freeinference", "openrouter"),
        client_permissions={"muse": (
            "traffic:use", "provider:freeinference", "provider:openrouter",
            "account:freeinference", "account:openrouter", "model:code-fast")},
        client_quotas={"muse": {"max_concurrent_requests": 4}},
        security_profile="compatibility", provider_id="freeinference",
        upstream="https://freeinference.example",
        environment_providers={"freeinference": "freeinference",
                               "openrouter": "openrouter"},
        upstreams={"openrouter": "https://openrouter.example"})
    host.headers = {"Content-Length": str(len(body))}
    host.rfile = BytesIO(body)
    host._send_control_json = mock.Mock()
    host._send_client_error = mock.Mock()
    return host


def test_control_endpoint_create_rotate_revoke_and_list_never_lists_secret():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        body = json.dumps({"name": "muse"}).encode()
        host = _control_host(path, body)
        GatewayControlMixin._handle_client_api_keys(host, "create")
        create_response = host._send_control_json.call_args.args[1]
        secret = create_response["secret"]
        assert create_response["key"]["name"] == "muse"
        assert create_response["key"]["environments"] == [
            "freeinference", "openrouter"]
        assert secret not in path.read_text()

        listed = _control_host(path)
        GatewayControlMixin._handle_client_api_keys(listed, "list")
        list_response = listed._send_control_json.call_args.args[1]
        assert list_response["available"] is True
        assert secret not in json.dumps(list_response)

        rotate_host = _control_host(path, body)
        GatewayControlMixin._handle_client_api_keys(rotate_host, "rotate")
        rotated_secret = rotate_host._send_control_json.call_args.args[1]["secret"]
        store = ClientAPIKeyStore(path)
        assert store.verify(secret) is None
        assert store.verify(rotated_secret) is not None

        revoke_host = _control_host(path, body)
        GatewayControlMixin._handle_client_api_keys(revoke_host, "revoke")
        assert store.verify(rotated_secret) is None


def test_control_endpoint_requires_status_auth_before_reading_body():
    with tempfile.TemporaryDirectory() as temp:
        host = _control_host(Path(temp) / "keys.json", b"{}", authorized=False)
        host.rfile = mock.Mock()
        GatewayControlMixin._handle_client_api_keys(host, "create")
        host.rfile.read.assert_not_called()
        host._send_client_error.assert_called_once()


def test_control_endpoint_rejects_unbounded_or_admin_grants():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        host = _control_host(path, json.dumps({"name": "muse"}).encode())
        config = host._active_config.return_value
        config.client_permissions = {"muse": ("traffic:use", "model:code-fast")}
        GatewayControlMixin._handle_client_api_keys(host, "create")
        assert host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert ClientAPIKeyStore(path).list_keys() == ()

        config.client_permissions = {"muse": (
            "traffic:use", "provider:freeinference", "account:freeinference",
            "model:code-fast", "diagnostics:read")}
        admin_host = _control_host(path, json.dumps({"name": "muse"}).encode())
        admin_host._active_config.return_value.client_permissions = (
            config.client_permissions)
        GatewayControlMixin._handle_client_api_keys(admin_host, "create")
        assert admin_host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")


def test_rotation_revalidates_current_grants_and_leaves_old_key_active_on_rejection():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        _record, token = store.create(
            "muse", ["freeinference"], ["freeinference"])
        host = _control_host(path, json.dumps({"name": "muse"}).encode())
        host._active_config.return_value.client_permissions = {
            "muse": ("traffic:use",)}

        GatewayControlMixin._handle_client_api_keys(host, "rotate")

        assert host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert store.verify(token) is not None

