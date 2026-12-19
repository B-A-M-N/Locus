"""Shared Locus credentials: one secret, several applications, one principal.

A SHARED credential serves more than one application from ONE secret. It
resolves to ONE shared principal and ONE shared quota bucket, and it is
managed independently from the application credentials it fronts.

These tests pin that contract. They complement test_client_api_keys.py, which
covers the application-credential lifecycle.
"""
import json
import tempfile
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
from gateway.security import PermissionSet, PrincipalResolver
from gateway.security.identity import RequestIdentity


def _store(temp):
    return ClientAPIKeyStore(Path(temp) / "keys.json")


def test_shared_credential_serves_several_applications_from_one_secret():
    with tempfile.TemporaryDirectory() as temp:
        store = _store(temp)
        key, secret = store.create(
            "muse-fleet", ["freeinference"], ["freeinference"],
            applications=["muse", "codex"])

        assert key.applications == ("codex", "muse")
        assert key.shared is True
        assert key.public_dict()["applications"] == ["codex", "muse"]
        assert key.public_dict()["shared"] is True
        # ONE secret verifies to that one record, so every served application
        # authenticates with the same secret.
        assert store.verify(secret) == key
        assert secret.startswith(f"locus_{key.key_id}_")
        # The secret is still shown exactly once and never persisted.
        assert secret not in Path(temp).joinpath("keys.json").read_text()


def test_shared_credential_cannot_impersonate_a_served_application():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        _record, secret = store.create(
            "muse-fleet", ["freeinference"], ["freeinference"],
            applications=["muse", "codex"])
        shared_grants = (
            "traffic:use", "provider:freeinference",
            "account:freeinference", "model:code-fast")
        config = SimpleNamespace(
            client_identity_mode="authenticated",
            client_credentials=(), client_key_store_path=str(path),
            production_environments=("freeinference",),
            client_permissions={
                "muse-fleet": shared_grants,
                "muse": ("traffic:use", "provider:freeinference",
                         "account:freeinference", "model:code-fast"),
                "codex": ("traffic:use", "provider:freeinference",
                          "account:freeinference", "model:code-fast",
                          "model:restricted-extra"),
            },
            client_quotas={name: {"max_concurrent_requests": 2}
                           for name in ("muse-fleet", "muse", "codex")},
            provider_id="freeinference", upstream="https://freeinference.test",
            upstreams={}, environment_providers={},
            client_key_mode="unified",
        )

        def identify(as_client):
            class Host(RequestIdentity):
                pass

            host = Host()
            host.headers = {
                "Authorization": "Bearer " + secret,
                "X-Locus-Local-Client": as_client,
            }
            host.route = SimpleNamespace(environment="freeinference")
            host.config = config
            host._ctl = lambda: SimpleNamespace(config=config)
            host.principal_resolver = PrincipalResolver(
                permissions_by_client=config.client_permissions,
                quotas_by_client=config.client_quotas)
            return RequestIdentity._identify_client(host)

        muse_identity = identify("muse")
        codex_identity = identify("codex")

        assert muse_identity.name == codex_identity.name == "muse-fleet"
        assert muse_identity.permissions == codex_identity.permissions
        assert "model:restricted-extra" not in codex_identity.permissions


def test_application_credential_has_its_own_principal_and_is_not_shared():
    with tempfile.TemporaryDirectory() as temp:
        store = _store(temp)
        key, _secret = store.create(
            "muse", ["freeinference"], ["freeinference"])

        assert key.applications == ("muse",)
        assert key.shared is False
        assert key.public_dict()["shared"] is False


def test_shared_credential_identity_must_differ_from_served_applications():
    with tempfile.TemporaryDirectory() as temp:
        store = _store(temp)
        # Sharing under an application's own name would make the shared
        # credential and that application's credential claim the same
        # principal, so revoking one would silently revoke the other.
        with pytest.raises(ClientAPIKeyError, match="must differ"):
            store.create("muse", ["freeinference"], ["freeinference"],
                         applications=["muse", "codex"])


def test_shared_credential_rejects_empty_duplicate_and_invalid_applications():
    with tempfile.TemporaryDirectory() as temp:
        store = _store(temp)
        with pytest.raises(ClientAPIKeyError, match="at least one"):
            store.create("fleet", ["freeinference"], ["freeinference"],
                         applications=[])
        with pytest.raises(ClientAPIKeyError, match="duplicate"):
            store.create("fleet", ["freeinference"], ["freeinference"],
                         applications=["muse", "muse"])
        with pytest.raises(ClientAPIKeyError, match="invalid application name"):
            store.create("fleet", ["freeinference"], ["freeinference"],
                         applications=["bad name!"])
        with pytest.raises(ClientAPIKeyError, match="list of client names"):
            store.create("fleet", ["freeinference"], ["freeinference"],
                         applications="muse")


def test_shared_credential_is_managed_independently_of_application_credentials():
    with tempfile.TemporaryDirectory() as temp:
        store = _store(temp)
        shared, shared_secret = store.create(
            "muse-fleet", ["freeinference"], ["freeinference"],
            applications=["muse", "codex"])
        application, application_secret = store.create(
            "muse", ["freeinference"], ["freeinference"])

        # Revoking the shared credential leaves the application credential
        # active, and the reverse holds.
        store.revoke("muse-fleet")
        assert store.verify(shared_secret) is None
        assert store.verify(application_secret) == application

        shared_again, _ = store.create(
            "muse-fleet", ["freeinference"], ["freeinference"],
            applications=["muse", "codex"])
        store.revoke("muse")
        assert store.verify(application_secret) is None
        assert store.verify(shared_secret) is None
        assert shared_again.applications == ("codex", "muse")


def test_shared_credential_rotation_keeps_scope_and_applications():
    with tempfile.TemporaryDirectory() as temp:
        store = _store(temp)
        first, old_secret = store.create(
            "muse-fleet", ["freeinference"], ["freeinference"],
            applications=["muse", "codex"])

        second, new_secret = store.rotate("muse-fleet", ["freeinference"])

        assert second.environments == first.environments
        assert second.applications == first.applications
        assert store.verify(old_secret) is None
        assert store.verify(new_secret) == second


def test_legacy_store_records_without_applications_still_verify():
    """A store written before shared credentials existed must still load."""
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(path)
        key, secret = store.create("muse", ["freeinference"], ["freeinference"])

        document = json.loads(path.read_text())
        for record in document["keys"]:
            record.pop("applications", None)
        path.write_text(json.dumps(document), encoding="utf-8")

        reloaded = ClientAPIKeyStore(path)
        assert reloaded.verify(secret) == key
        assert reloaded.verify(secret).applications == ("muse",)


def _control_host(path, body=b"", *, authorized=True, permissions=None,
                  quotas=None):
    host = mock.Mock()
    host._authorize_control_endpoint.return_value = authorized
    host._active_config.return_value = SimpleNamespace(
        client_key_store_path=str(path),
        production_environments=("freeinference", "openrouter"),
        client_key_mode="hybrid",
        client_permissions=permissions if permissions is not None else {
            "muse-fleet": (
                "traffic:use", "provider:freeinference", "provider:openrouter",
                "account:freeinference", "account:openrouter", "model:code-fast"),
            "muse": (
                "traffic:use", "provider:freeinference", "account:freeinference",
                "model:code-fast"),
            "codex": (
                "traffic:use", "provider:freeinference", "account:freeinference",
                "model:code-fast"),
        },
        client_quotas=quotas if quotas is not None else {
            "muse-fleet": {"max_concurrent_requests": 4},
            "muse": {"max_concurrent_requests": 4},
            "codex": {"max_concurrent_requests": 4},
        },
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


def test_control_endpoint_issues_a_shared_credential():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        body = json.dumps({"name": "muse-fleet",
                           "applications": ["muse", "codex"]}).encode()
        host = _control_host(path, body)

        GatewayControlMixin._handle_client_api_keys(host, "create")

        response = host._send_control_json.call_args.args[1]
        assert response["key"]["shared"] is True
        assert response["key"]["applications"] == ["codex", "muse"]
        assert response["secret"].startswith("locus_")
        assert ClientAPIKeyStore(path).verify(response["secret"]) is not None


def test_provider_isolated_mode_rejects_a_key_spanning_providers():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        body = json.dumps({"name": "muse-fleet",
                           "applications": ["muse", "codex"]}).encode()
        host = _control_host(path, body)
        host._active_config.return_value.client_key_mode = "provider_isolated"

        GatewayControlMixin._handle_client_api_keys(host, "create")

        assert host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert ClientAPIKeyStore(path).list_keys() == ()


def test_provider_isolated_mode_binds_key_to_its_assigned_provider_and_accounts():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        body = json.dumps({"name": "muse",
                           "environments": ["freeinference"]}).encode()
        host = _control_host(path, body)
        host._active_config.return_value.client_key_mode = "provider_isolated"

        GatewayControlMixin._handle_client_api_keys(host, "create")

        assert host._send_control_json.call_args.args[0] == 200
        result = host._send_control_json.call_args.args[1]
        assert result["key"]["providers"] == ["freeinference"]
        assert result["key"]["accounts"] == ["freeinference"]
        first_secret = result["secret"]

        rotate_host = _control_host(
            path, json.dumps({"name": "muse"}).encode())
        rotate_host._active_config.return_value.client_key_mode = (
            "provider_isolated")
        GatewayControlMixin._handle_client_api_keys(rotate_host, "rotate")
        rotated = rotate_host._send_control_json.call_args.args[1]
        assert rotated["key"]["providers"] == ["freeinference"]
        assert rotated["key"]["accounts"] == ["freeinference"]
        store = ClientAPIKeyStore(path)
        assert store.verify(first_secret) is None
        assert store.verify(rotated["secret"]) is not None


def test_unified_mode_inherits_principal_grants_while_hybrid_allows_narrow_keys():
    body = json.dumps({"name": "muse", "environments": ["freeinference"],
                       "models": ["code-fast"],
                       "providers": ["freeinference"]}).encode()
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        unified_host = _control_host(path, body)
        unified_host._active_config.return_value.client_key_mode = "unified"

        GatewayControlMixin._handle_client_api_keys(unified_host, "create")

        assert unified_host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert ClientAPIKeyStore(path).list_keys() == ()

        hybrid_host = _control_host(path, body)
        hybrid_host._active_config.return_value.client_key_mode = "hybrid"

        GatewayControlMixin._handle_client_api_keys(hybrid_host, "create")

        assert hybrid_host._send_control_json.call_args.args[0] == 200
        assert ClientAPIKeyStore(path).list_keys()[0].models == ("code-fast",)


def test_shared_credential_labels_need_no_independent_grants_or_quota():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        body = json.dumps({"name": "muse-fleet",
                           "applications": ["muse", "unknown-app"],
                           "environments": ["freeinference"]}).encode()
        host = _control_host(path, body)
        config = host._active_config.return_value
        config.client_permissions = {"muse-fleet": (
            "traffic:use", "provider:freeinference",
            "account:freeinference", "model:code-fast")}
        config.client_quotas = {"muse-fleet": {
            "max_concurrent_requests": 4}}

        GatewayControlMixin._handle_client_api_keys(host, "create")

        assert host._send_control_json.call_args.args[0] == 200
        key = ClientAPIKeyStore(path).list_keys()[0]
        assert key.principal_id == "muse-fleet"
        assert key.applications == ("muse", "unknown-app")


def test_shared_credential_issuance_requires_shared_identity_grants():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        body = json.dumps({"name": "muse-fleet",
                           "applications": ["muse"]}).encode()
        host = _control_host(path, body)
        # The shared identity itself must hold explicit grants: an empty
        # scope family is unrestricted, so omission would be a grant of
        # everything.
        host._active_config.return_value.client_permissions = {
            "muse": ("traffic:use", "model:code-fast")}

        GatewayControlMixin._handle_client_api_keys(host, "create")

        assert host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert ClientAPIKeyStore(path).list_keys() == ()


def test_shared_credential_rejects_duplicate_applications_at_the_control_edge():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        body = json.dumps({"name": "muse-fleet",
                           "applications": ["muse", "muse"]}).encode()
        host = _control_host(path, body)

        GatewayControlMixin._handle_client_api_keys(host, "create")

        assert host._send_client_error.call_args.args[:2] == (
            400, "invalid_client_api_key_request")
        assert ClientAPIKeyStore(path).list_keys() == ()
