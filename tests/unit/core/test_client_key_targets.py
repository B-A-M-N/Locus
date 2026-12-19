from types import SimpleNamespace

from gateway.runtime.client_key_targets import client_key_scope_options


def test_scope_options_use_generation_resolutions_and_production_credentials():
    targets = {
        "go-model": SimpleNamespace(
            provider="opencode_go", account="team-go",
            environment="production", credential_id="opaque-go-id"),
        "go-alias": SimpleNamespace(
            provider="opencode_go", account="team-go",
            environment="production", credential_id="opaque-go-id"),
        "zen-model": SimpleNamespace(
            provider="opencode_zen", account="team-zen",
            environment="production", credential_id="opaque-zen-id"),
        "staging-model": SimpleNamespace(
            provider="opencode_zen", account="stage",
            environment="staging", credential_id="opaque-stage-id"),
        "unavailable-model": SimpleNamespace(
            provider="local", account="none",
            environment="production", credential_id="missing"),
        "accountless-model": SimpleNamespace(
            provider="local_provider", account="",
            environment="production", credential_id=""),
    }

    class Router:
        def catalog(self):
            return [SimpleNamespace(
                model_id="go-model", aliases=("go-alias", "staging-model",
                                                "unavailable-model")),
                SimpleNamespace(model_id="zen-model", aliases=()),
                SimpleNamespace(model_id="accountless-model", aliases=())]

        def resolve(self, model_id, *, permissions):
            assert permissions is None
            if model_id == "unavailable-model":
                raise LookupError("not executable")
            return SimpleNamespace(target=targets[model_id])

    class Credentials:
        def credential_eligible(self, provider, account, *, credential_id):
            return credential_id != "missing"

    options = client_key_scope_options(
        SimpleNamespace(model_router=Router(),
                        credential_manager=Credentials()),
        ["production"],
    )

    assert options["available"] is True
    assert options["providers"] == [
        "local_provider", "opencode_go", "opencode_zen"]
    assert options["accounts"] == ["production", "team-go", "team-zen"]
    assert options["models"] == [
        "accountless-model", "go-alias", "go-model", "zen-model"]
    assert "credential_id" not in str(options)


def test_scope_options_fail_closed_without_active_model_router():
    assert client_key_scope_options(None, ["production"]) == {
        "available": False,
        "providers": [], "accounts": [], "models": [],
    }


def test_control_key_list_projects_only_active_generation_targets():
    import json
    import tempfile
    from pathlib import Path
    from types import SimpleNamespace
    from unittest import mock

    from gateway.runtime.handler_control import GatewayControlMixin

    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "keys.json"
        handler = mock.Mock()
        handler._authorize_control_endpoint.return_value = True
        handler._active_config.return_value = SimpleNamespace(
            client_key_store_path=str(path),
            production_environments=("production",),
            client_key_mode="hybrid")
        handler._send_control_json = mock.Mock()
        router = SimpleNamespace(
            catalog=lambda: [SimpleNamespace(
                model_id="active-model", aliases=())],
            resolve=lambda model_id, *, permissions: SimpleNamespace(
                target=SimpleNamespace(
                    provider="opencode_go", account="go-account",
                    environment="production", credential_id="opaque")),
        )
        generation = SimpleNamespace(
            model_router=router, credential_manager=None)
        handler.server = SimpleNamespace(application=SimpleNamespace(
            generation=generation))

        GatewayControlMixin._handle_client_api_keys(handler, "list")

        response = handler._send_control_json.call_args.args[1]
        assert response["scope_options"] == {
            "available": True,
            "target_count": 1,
            "truncated": False,
            "providers": ["opencode_go"],
            "accounts": ["go-account", "production"],
            "models": ["active-model"],
        }
        assert "opaque" not in json.dumps(response)
