import json
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

from gateway.runtime import operator_cli
from gateway.runtime import operator_verification as verification


class _DashboardResponse:
    def __init__(self, *, status, headers, url, body):
        self.status = status
        self.headers = headers
        self.url = url
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def geturl(self):
        return self.url

    def read(self, _limit):
        return self.body


def test_start_alias_passes_gateway_options_unchanged():
    calls = []
    result = operator_cli.run_operator_cli(
        ["start", "--port", "18770"],
        start_gateway=lambda args: calls.append(args) or 0,
        start_dashboard=lambda args: 0,
    )
    assert result == 0
    assert calls == [["--port", "18770"]]


def test_status_captures_and_reuses_private_shadow_window_baseline(
        tmp_path, monkeypatch, capsys):
    baseline = {
        "mirror_instance_id": "mirror-test-1", "process_id": 100,
        "started_monotonic": 2.0, "captured_monotonic": 3.0,
        "counters": {"observed": 4, "preview_responses": 4,
                     "state_incomparable": 4},
    }
    captured_status = {
        "ok": True, "capacity_authority": {"mode": "shadow"},
        "shadow_comparison": {"counter_snapshot": baseline},
    }
    window_status = {
        "ok": True, "capacity_authority": {"mode": "shadow"},
        "shadow_comparison": {
            "preview_integration_ready": True,
            "decision_parity_ready": False,
            "qualification_ready": False,
            "qualification_window": {"counters": {
                "observed": 8, "preview_responses": 8,
                "state_incomparable": 8,
            }},
        },
    }
    calls = []

    def request(command, arguments=None, **_kwargs):
        calls.append((command, arguments))
        return captured_status if arguments is None else window_status

    monkeypatch.setattr(operator_cli, "_control_request", request)
    monkeypatch.setattr(operator_cli, "_authority_client", lambda _mode:
                        SimpleNamespace(describe=lambda _status: {}))
    monkeypatch.setattr(operator_cli, "release_alignment", lambda _status: {})
    baseline_path = tmp_path / "shadow-window.json"

    assert operator_cli.run_operator_cli(
        ["status", "--capture-shadow-baseline", str(baseline_path), "--json"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert calls == [("status", None)]
    assert json.loads(baseline_path.read_text()) == baseline
    assert baseline_path.stat().st_mode & 0o777 == 0o600
    capsys.readouterr()

    assert operator_cli.run_operator_cli(
        ["status", "--shadow-baseline", str(baseline_path), "--json"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert calls[1] == ("status", {
        "shadow_qualification_baseline": baseline,
    })
    result = json.loads(capsys.readouterr().out)
    assert result["shadow_comparison"]["preview_integration_ready"] is True
    assert result["shadow_comparison"]["decision_parity_ready"] is False
    assert result["shadow_comparison"]["qualification_window"]["counters"][
        "state_incomparable"] == 8


def test_config_validate_reuses_shared_validator_without_starting_services(
        tmp_path, capsys):
    config_path = tmp_path / "locus.toml"
    config_path.write_text(
        '[gateway]\nport = 18769\nupstream = "https://provider.invalid"\n',
        encoding="utf-8")
    starts = []
    result = operator_cli.run_operator_cli(
        ["config", "validate", "--config", str(config_path)],
        start_gateway=lambda args: starts.append(("gateway", args)) or 99,
        start_dashboard=lambda args: starts.append(("dashboard", args)) or 99)

    assert result == 0
    assert capsys.readouterr().out == "Locus configuration is valid.\n"
    assert starts == []


def test_config_validate_reports_invalid_config_without_secret_output(
        tmp_path, capsys):
    config_path = tmp_path / "locus-invalid.toml"
    config_path.write_text(
        '[gateway]\nport = 0\n', encoding="utf-8")
    result = operator_cli.run_operator_cli(
        ["config", "validate", "--config", str(config_path)],
        start_gateway=lambda _args: pytest.fail("gateway must not start"),
        start_dashboard=lambda _args: pytest.fail("dashboard must not start"))

    assert result == 1
    output = capsys.readouterr()
    assert "Invalid Locus configuration" in output.err
    assert "port must be between 1 and 65535" in output.err
    assert "secret" not in output.err.lower()


def test_config_validate_redacts_literal_secret_error(tmp_path, capsys):
    literal = "literal-config-secret-do-not-print"
    config_path = tmp_path / "locus-secret.toml"
    config_path.write_text(
        f'[secrets]\nstatus_api_key = "{literal}"\n', encoding="utf-8")

    result = operator_cli.run_operator_cli(
        ["config", "validate", "--config", str(config_path)],
        start_gateway=lambda _args: pytest.fail("gateway must not start"),
        start_dashboard=lambda _args: pytest.fail("dashboard must not start"))

    output = capsys.readouterr()
    assert result == 1
    assert "secret REFERENCE" in output.err
    assert literal not in output.out + output.err


def test_credentials_list_uses_authenticated_safe_control_projection(
        monkeypatch, capsys):
    payload = {
        "available": True,
        "credentials": [{
            "credential_id": "credential-1", "provider": "opencode_go",
            "account": "primary", "version": 3, "status": "active",
            "expires_at": None, "fingerprint": "0123456789abcdef",
        }],
        "total": 1, "truncated": False,
    }
    calls = []

    def request(command, arguments=None, **_kwargs):
        calls.append((command, arguments))
        return {"ok": True, **payload}

    monkeypatch.setattr(operator_cli, "_control_request", request)
    assert operator_cli.run_operator_cli(
        ["credentials", "list"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert calls == [("credentials", None)]
    output = capsys.readouterr().out
    assert "opencode_go" in output and "primary" in output
    assert "0123456789abcdef" in output
    assert "secret_ref" not in output and "one-time-secret" not in output


def test_providers_list_projects_go_and_zen_from_serving_status_without_secrets(
        monkeypatch, capsys):
    calls = []
    status = {
        "ok": True,
        "settings": {
            "provider_id": "legacy-provider",
            "provider_limits": {"opencode_go": 4},
            "environment_providers": {
                "go-prod": "opencode_go", "zen-prod": "opencode_zen",
            },
            "declared_providers": [{"name": "opencode_zen"}],
            "declared_models": [{
                "id": "go-coding-model", "provider": "opencode_go",
                "account": "go-prod",
            }],
        },
    }
    credentials = {
        "ok": True, "available": True,
        "provider_capabilities": {
            "opencode_go": {"can_validate": True,
                             "can_create": False, "protocols": ["responses"]},
        },
        "credential_capability_inventory": [{
            "provider": "opencode_go", "account": "go-prod",
            "capabilities": {"activate": {
                "supported": True, "secret_ref": "must-not-appear",
                "unexpected": "must-not-appear",
            }},
            "evidence": {"managed_versions": [{
                "credential_id": "cred-go", "version": 3, "active": True,
                "secret_ref": "must-not-appear",
            }], "inflight_leases": 1, "unresolved_operations": 0},
        }, {
            "provider": "opencode_zen", "account": "zen-prod",
            "capabilities": {"revoke_upstream": {"supported": False}},
            "evidence": {"managed_versions": [], "inflight_leases": 0,
                         "unresolved_operations": 0},
        }],
    }

    def control(command, *_args, **_kwargs):
        calls.append(command)
        return status if command == "status" else credentials

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert operator_cli.run_operator_cli(
        ["providers", "list", "--json"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0

    result = json.loads(capsys.readouterr().out)["providers"]
    by_id = {item["provider"]: item for item in result}
    assert {"opencode_go", "opencode_zen", "legacy-provider"} <= set(by_id)
    go = by_id["opencode_go"]
    assert go["environments"] == ["go-prod"]
    assert go["models"] == [{"model": "go-coding-model", "account": "go-prod"}]
    assert go["accounts"][0]["managed_key_state"] == "active"
    assert go["provider_capabilities"]["can_validate"] is True
    zen = by_id["opencode_zen"]
    assert zen["accounts"][0]["managed_key_state"] == "no_active_key"
    assert zen["accounts"][0]["capabilities"]["revoke_upstream"]["supported"] is False
    assert "must-not-appear" not in json.dumps(result)
    assert calls == ["status", "credentials"]


def test_providers_list_reports_unknown_capabilities_when_credentials_unavailable(
        monkeypatch, capsys):
    calls = []

    def control(command, *_args, **_kwargs):
        calls.append(command)
        if command == "status":
            return {"ok": True, "settings": {
                "environment_providers": {"zen-prod": "opencode_zen"},
            }}
        raise RuntimeError("credential status unavailable")

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert operator_cli.run_operator_cli(
        ["providers", "list"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    output = capsys.readouterr().out
    assert "opencode_zen" in output and "zen-prod" in output
    assert "validate unknown; create unknown; upstream revoke unknown" in output
    assert calls == ["status", "credentials"]


def test_credentials_table_shows_inflight_count(capsys):
    operator_cli._print_credentials({
        "available": True,
        "credentials": [{"provider": "opencode_go", "account": "primary",
                         "version": 1, "status": "active", "inflight": 2}],
        "total": 1, "truncated": False,
    })
    output = capsys.readouterr().out
    assert "IN-FLIGHT" in output
    assert "2" in output


def test_credentials_list_json_uses_the_safe_projection(monkeypatch, capsys):
    monkeypatch.setattr(operator_cli, "_control_request", lambda *_a, **_kw: {
        "ok": True, "available": True,
        "credentials": [{"provider": "opencode_zen", "account": "zen"}],
        "total": 1, "truncated": False,
    })
    assert operator_cli.run_operator_cli(
        ["credentials", "list", "--json"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert json.loads(capsys.readouterr().out)["credentials"] == [
        {"provider": "opencode_zen", "account": "zen"}]


def test_key_create_previews_policy_then_revalidates_before_store_write(
        monkeypatch, capsys):
    from gateway.runtime import client_key_admin
    from gateway.credentials import client_api_keys

    events = []
    key = SimpleNamespace(public_dict=lambda: {"key_id": "key-1"})
    preview = {"valid": True, "name": "muse", "principals": [
        {"name": "muse", "permissions": ["traffic:use"],
         "quotas": {"max_concurrent_requests": 4}}]}

    class Store:
        def list_keys(self):
            return ()

    class Service:
        def __init__(self, _config, _store):
            pass

        def plan_create(self, _command):
            events.append(("plan", _command))
            return {"ready": True}

        def preview_create(self, command):
            events.append(("preview", command))
            return preview

        def create(self, command):
            events.append(("create", command))
            return key, "one-time-secret"

    def key_context(_path, *, open_store=True):
        events.append(("context", open_store))
        return (SimpleNamespace(production_environments=("prod",),
                                client_key_store_path="test-key-store.json"),
                Store() if open_store else None)

    monkeypatch.setattr(operator_cli, "_application_key_context", key_context)
    monkeypatch.setattr(
        client_api_keys, "client_api_key_store",
        lambda _path: (events.append(("open_store", True)) or Store()))
    monkeypatch.setattr(client_key_admin, "ClientKeyAdministrationService",
                        Service)

    assert operator_cli.run_operator_cli(
        ["keys", "create", "codex-prod", "--principal-id", "muse",
         "--environment", "prod",
         "--application", "codex", "--model", "fast", "--model", "reasoning",
         "--provider", "opencode_go", "--account", "primary", "--yes"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0

    assert [event[0] for event in events] == [
        "context", "plan", "preview", "context", "plan", "preview",
        "open_store", "create"]
    for _action, command in events:
        if not hasattr(command, "name"):
            continue
        assert command.name == "codex-prod"
        assert command.principal_id == "muse"
        assert command.environments == ("prod",)
        assert command.applications == ("codex",)
        assert command.models == ("fast", "reasoning")
        assert command.providers == ("opencode_go",)
        assert command.accounts == ("primary",)
    output = capsys.readouterr().out
    assert "Validated application-key policy" in output
    assert "one-time-secret" in output


def test_key_create_aborts_if_policy_changes_after_confirmation(
        monkeypatch, capsys):
    from gateway.runtime import client_key_admin

    events = []

    class Store:
        def list_keys(self):
            return ()

    class Service:
        def __init__(self, config, _store):
            self.config = config

        def plan_create(self, _command):
            events.append("plan")
            return {"ready": True}

        def preview_create(self, _command):
            events.append("preview")
            return {"valid": True, "version": self.config.version}

        def create(self, _command):
            events.append("create")
            raise AssertionError("stale reviewed policy must not issue a key")

    configs = [SimpleNamespace(production_environments=("prod",), version=1),
               SimpleNamespace(production_environments=("prod",), version=2)]
    store_opens = []
    config_reads = []

    def key_context(_path, *, open_store=True):
        config = configs[min(len(config_reads), 1)]
        config_reads.append(open_store)
        return config, Store() if open_store else None

    monkeypatch.setattr(operator_cli, "_application_key_context", key_context)
    monkeypatch.setattr(
        client_key_admin, "ClientKeyAdministrationService", Service)
    from gateway.credentials import client_api_keys
    monkeypatch.setattr(
        client_api_keys, "client_api_key_store",
        lambda _path: (store_opens.append(True) or Store()))

    assert operator_cli.run_operator_cli(
        ["keys", "create", "muse", "--yes"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1
    output = capsys.readouterr()
    assert events == ["plan", "preview", "plan", "preview"]
    assert store_opens == []
    assert config_reads == [False, False]
    assert "policy changed after confirmation" in output.err


def test_key_create_cancellation_never_calls_store_create(monkeypatch, capsys):
    from gateway.runtime import client_key_admin

    events = []

    class Store:
        def list_keys(self):
            return ()

    class Service:
        def __init__(self, _config, _store):
            pass

        def plan_create(self, _command):
            events.append("plan")
            return {"ready": True}

        def preview_create(self, _command):
            events.append("preview")
            return {"valid": True, "name": "muse"}

        def create(self, _command):
            events.append("create")
            raise AssertionError("cancelled key issuance must not write")

    monkeypatch.setattr(operator_cli, "_application_key_context",
                        lambda _path, **_kwargs: (SimpleNamespace(
                            production_environments=("prod",)), Store()))
    monkeypatch.setattr(client_key_admin, "ClientKeyAdministrationService",
                        Service)
    monkeypatch.setattr(operator_cli.sys, "stdin", SimpleNamespace(
        isatty=lambda: True))
    monkeypatch.setattr("builtins.input", lambda _prompt: "no")

    assert operator_cli.run_operator_cli(
        ["keys", "create", "muse"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0

    assert events == ["plan", "preview"]
    assert "Key issuance cancelled." in capsys.readouterr().out


def test_cli_key_preview_does_not_initialize_a_cold_store(
        tmp_path, monkeypatch, capsys):
    from gateway.credentials.client_api_keys import ClientAPIKeyStore

    store_path = tmp_path / "not-created" / "keys.json"
    config = SimpleNamespace(
        client_key_store_path=str(store_path),
        production_environments=("prod",),
        provider_id="freeinference", upstream="https://provider.invalid",
        upstreams={"prod": "https://provider.invalid"},
        environment_providers={"prod": "freeinference"},
        client_key_mode="hybrid",
        client_permissions={"muse": (
            "traffic:use", "provider:freeinference", "account:prod",
            "model:code-fast")},
        client_quotas={"muse": {"max_concurrent_requests": 1}},
    )
    opened = []

    def context(_path, *, open_store=True):
        opened.append(open_store)
        return config, (ClientAPIKeyStore(store_path) if open_store else None)

    monkeypatch.setattr(operator_cli, "_application_key_context", context)
    monkeypatch.setattr(operator_cli.sys, "stdin", SimpleNamespace(
        isatty=lambda: False))

    assert operator_cli.run_operator_cli(
        ["keys", "create", "muse"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1

    assert opened == [False]
    assert not store_path.exists()
    assert not store_path.parent.exists()
    assert "Validated application-key policy" in capsys.readouterr().out


def test_cli_key_create_reports_missing_policy_without_opening_store(
        tmp_path, monkeypatch, capsys):
    store_path = tmp_path / "not-created" / "keys.json"
    config = SimpleNamespace(
        client_key_store_path=str(store_path),
        production_environments=("prod",),
        provider_id="freeinference", upstream="https://provider.invalid",
        upstreams={"prod": "https://provider.invalid"},
        environment_providers={"prod": "freeinference"},
        client_key_mode="hybrid", client_permissions={}, client_quotas={},
    )
    monkeypatch.setattr(
        operator_cli, "_application_key_context",
        lambda _path, **_kwargs: (config, None))

    assert operator_cli.run_operator_cli(
        ["keys", "create", "muse"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1

    output = capsys.readouterr()
    assert '"ready": false' in output.out
    assert '"missing_permissions"' in output.out
    assert '"traffic:use"' in output.out
    assert "does not publish policy changes" in output.err
    assert not store_path.exists()
    assert not store_path.parent.exists()


def test_cli_key_mutations_require_confirmation_off_tty(
        tmp_path, monkeypatch, capsys):
    from gateway.credentials.client_api_keys import ClientAPIKeyStore

    store = ClientAPIKeyStore(tmp_path / "keys.json")
    root, root_secret = store.create("muse", ["prod"], ["prod"])
    candidate, candidate_secret = store.stage_rotation(
        "muse", ["prod"], key_id=root.key_id)
    config = SimpleNamespace(
        client_key_store_path=str(tmp_path / "keys.json"),
        production_environments=("prod",),
        provider_id="freeinference", upstream="https://provider.invalid",
        upstreams={"prod": "https://provider.invalid"},
        environment_providers={"prod": "freeinference"},
        client_key_mode="hybrid",
        client_permissions={"muse": (
            "traffic:use", "provider:freeinference", "account:prod",
            "model:code-fast")},
        client_quotas={"muse": {"max_concurrent_requests": 1}},
    )
    monkeypatch.setattr(operator_cli, "_application_key_context",
                        lambda _path, **_kwargs: (config, store))
    monkeypatch.setattr(operator_cli.sys, "stdin", SimpleNamespace(
        isatty=lambda: False))
    common = {"start_gateway": lambda _args: 0,
              "start_dashboard": lambda _args: 0}

    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "cancel", candidate.key_id], **common) == 1
    assert "--yes" in capsys.readouterr().err
    assert store.verify(candidate_secret) is not None

    monkeypatch.setattr(operator_cli, "getpass", lambda _prompt: (_ for _ in ()).throw(
        AssertionError("confirmation must happen before successor proof")))
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "commit", candidate.key_id], **common) == 1
    assert "--yes" in capsys.readouterr().err
    assert store.verify(root_secret) is not None
    assert store.verify(candidate_secret) is not None

    assert operator_cli.run_operator_cli(
        ["keys", "rotate", root.key_id], **common) == 1
    assert "--yes" in capsys.readouterr().err
    assert store.verify(root_secret) is not None

    assert operator_cli.run_operator_cli(
        ["keys", "revoke", root.key_id], **common) == 1
    assert "--yes" in capsys.readouterr().err
    assert store.verify(root_secret) is not None

    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "cancel", candidate.key_id, "--yes"],
        **common) == 0
    assert store.verify(candidate_secret) is None
    assert store.verify(root_secret) is not None
    capsys.readouterr()
    assert operator_cli.run_operator_cli(
        ["keys", "revoke", root.key_id, "--yes"], **common) == 0
    assert store.verify(root_secret) is None


def test_empty_invocation_keeps_foreground_gateway_default():
    calls = []
    result = operator_cli.run_operator_cli(
        [],
        start_gateway=lambda args: calls.append(args) or 0,
        start_dashboard=lambda args: 0,
    )
    assert result == 0
    assert calls == [[]]


def test_deployment_history_displays_safe_projection_only(tmp_path, capsys):
    journal = tmp_path / "deployment.json"
    journal.write_text(json.dumps({
        "stage": "candidate_started",
        "candidate": {"release_id": "candidate-123"},
        "previous": {"release_id": "previous-456"},
        "effective_commands": {"gateway": "do-not-display-this-command"},
        "events": [{"sequence": 1, "state": "STAGED", "at": "now",
                    "detail": "do-not-display-this-detail"}],
    }))

    assert operator_cli.run_operator_cli(
        ["deployment", "history", "--journal", str(journal)],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0,
    ) == 0
    output = capsys.readouterr().out
    assert "Operation: upgrade" in output
    assert "candidate-123" in output
    assert "previous-456" in output
    assert "STAGED" in output
    assert "do-not-display" not in output


def test_doctor_reads_safe_credentials_and_redacts_secret_material(monkeypatch, capsys):
    calls = []
    def control_request(command):
        calls.append(command)
        if command == "credentials":
            return {"ok": True, "available": True, "credentials": [{
                "provider": "opencode_go", "account": "primary",
                "status": "active", "secret": "must-not-appear",
            }]}
        return {
            "ok": True,
            "deployment_receipt": {"artifact_state": "verified",
                                   "artifact_identity": "artifact-123"},
            "global_admission_draining": False,
            "controllers": {"primary": {"health_state": "healthy", "draining": False}},
            "client_identity": {"environments": {"primary": {
                "configured_credential_count": 1, "credential": "secret-value"}}},
            "accounting": {"available": True, "degraded": False,
                           "accounting_mode": "enforce", "budget_mode": "enforce"},
            "operational_views": {"ready": True},
        }
    monkeypatch.setattr(operator_cli, "_control_request", control_request)
    monkeypatch.setattr(operator_cli, "_selected_authority_mode", lambda _status=None: "python")
    monkeypatch.setattr(operator_cli, "_authority_client", lambda _mode: SimpleNamespace(
        describe=lambda _status: {"serving_authority": "python", "draining": False}))
    monkeypatch.setattr(operator_cli, "release_alignment", lambda _status: {
        "cli": {"release_id": "release-a"},
        "gateway": {"release_id": "release-a"},
        "dashboard": {"release_id": "release-a"},
    })

    assert operator_cli.run_operator_cli(
        ["doctor", "--json"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 2
    output = capsys.readouterr().out
    report = json.loads(output)
    assert calls == ["status", "credentials"]
    assert report["checks"]["gateway_dashboard_alignment"]["status"] == "PASS"
    assert report["checks"]["admission_readiness"]["status"] == "PASS"
    assert report["checks"]["operator_broker_authorization"]["status"] == "UNKNOWN"
    assert report["checks"]["accounting_runtime_health"]["status"] == "PASS"
    assert report["checks"]["accounting_policy"]["status"] == "UNKNOWN"
    assert "secret-value" not in output
    assert "must-not-appear" not in output


def test_doctor_keeps_opencode_go_and_zen_credential_accounts_separate():
    report = verification.doctor_report({
        "settings": {
            "declared_models": [
                {"provider": "opencode_go", "account": "go-main"},
                {"provider": "opencode_zen", "account": "zen-main"},
            ],
        },
    }, observed_at="now", managed_credentials={
        "available": True,
        "truncated": False,
        "credentials": [
            {"provider": "opencode_go", "account": "go-main",
             "status": "active", "secret": "go-secret"},
            {"provider": "opencode_go", "account": "old-account",
             "status": "expired", "expired_now": True},
            {"provider": "opencode_zen", "account": "zen-main",
             "status": "expired", "expired_now": True,
             "secret": "zen-secret"},
        ],
    })

    go = report["checks"]["opencode_go_credentials"]
    zen = report["checks"]["opencode_zen_credentials"]
    assert go["status"] == "UNKNOWN"
    assert go["evidence"]["configured_accounts"] == ["go-main"]
    assert go["evidence"]["inactive_accounts"] == ["old-account"]
    assert go["evidence"]["failing_inactive_accounts"] == []
    assert go["evidence"]["endpoint_usability"] == "not_tested"
    assert zen["status"] == "FAIL"
    assert zen["evidence"]["configured_accounts"] == ["zen-main"]
    assert "go-secret" not in json.dumps(report)
    assert "zen-secret" not in json.dumps(report)


def test_doctor_keeps_truncated_or_unknown_opencode_credential_evidence_unknown():
    truncated = verification.doctor_report({}, observed_at="now",
        managed_credentials={"available": True, "truncated": True,
                             "credentials": []})
    assert truncated["checks"]["opencode_go_credentials"]["status"] == "UNKNOWN"
    assert truncated["checks"]["opencode_zen_credentials"]["status"] == "UNKNOWN"

    unknown = verification.doctor_report({"settings": {
        "declared_models": [{"provider": "opencode_go", "account": "main"}],
    }}, observed_at="now", managed_credentials={
        "available": True, "truncated": False,
        "credentials": [{"provider": "opencode_go", "account": "main",
                         "status": "future-state"}],
    })
    check = unknown["checks"]["opencode_go_credentials"]
    assert check["status"] == "UNKNOWN"
    assert check["evidence"]["unknown_status_accounts"] == ["main"]


def test_doctor_unknown_report_has_distinct_exit_code(monkeypatch):
    monkeypatch.setattr(operator_cli, "_control_request", lambda _command: {
        "ok": True, "global_admission_draining": None,
    })
    monkeypatch.setattr(operator_cli, "_selected_authority_mode", lambda _status=None: "python")
    monkeypatch.setattr(operator_cli, "_authority_client", lambda _mode: SimpleNamespace(
        describe=lambda _status: {"serving_authority": "python"}))
    monkeypatch.setattr(operator_cli, "release_alignment", lambda _status: {})
    assert operator_cli.run_operator_cli(
        ["doctor", "--json"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 2


def test_doctor_keeps_configured_unavailable_go_authority_in_report(monkeypatch, capsys):
    monkeypatch.setattr(operator_cli, "_control_request", lambda _command: {
        "ok": True,
        "capacity_authority": {"mode": "go", "go": {"live": {
            "unavailable": "sidecar_unavailable"}}},
        "global_admission_draining": False,
    })
    monkeypatch.setattr(operator_cli, "_selected_authority_mode", lambda _status=None: "go")
    monkeypatch.setattr(operator_cli, "_authority_client", lambda _mode: SimpleNamespace(
        describe=lambda _status: (_ for _ in ()).throw(RuntimeError("unavailable"))))
    monkeypatch.setattr(operator_cli, "release_alignment", lambda _status: {})
    assert operator_cli.run_operator_cli(
        ["doctor", "--json"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["checks"]["go_sidecar_reachability"]["status"] == "FAIL"
    assert report["checks"]["admission_readiness"]["status"] == "UNKNOWN"


def test_doctor_does_not_treat_missing_release_ids_as_mismatch():
    report = verification.doctor_report({
        "release_alignment": {
            "cli": {"release_id": "release-a"},
            "gateway": {"release_id": "unknown"},
            "dashboard": {"release_id": "release-b"},
        },
    }, observed_at="now")
    assert report["checks"]["gateway_dashboard_alignment"]["status"] == "UNKNOWN"
    assert report["checks"]["gateway_dashboard_artifact_alignment"]["status"] == "UNKNOWN"


@pytest.mark.parametrize(
    "security,expected",
    [
        ({"profile": "hardened", "client_identity_mode": "authenticated",
          "legacy_credential_passthrough": False}, "PASS"),
        ({"profile": "compatibility", "client_identity_mode": "cooperative",
          "legacy_credential_passthrough": False}, "NOT_CONFIGURED"),
        ({"profile": "hardened", "client_identity_mode": "cooperative",
          "legacy_credential_passthrough": True}, "FAIL"),
        ({"profile": "unknown", "client_identity_mode": "authenticated",
          "legacy_credential_passthrough": False}, "UNKNOWN"),
    ],
)
def test_doctor_reports_effective_security_profile(security, expected):
    report = verification.doctor_report(
        {"security": security}, observed_at="now")
    check = report["checks"]["security_profile"]
    assert check["status"] == expected
    assert check["evidence"]["profile"] == security["profile"]


@pytest.mark.parametrize(
    "gateway_state,gateway_identity,dashboard_identity,expected",
    [
        ("verified", "a" * 64, "a" * 64, "PASS"),
        ("verified", "a" * 64, "b" * 64, "FAIL"),
        ("verified", "a" * 64, "", "UNKNOWN"),
        ("unknown", "a" * 64, "a" * 64, "UNKNOWN"),
    ],
)
def test_doctor_compares_verified_gateway_and_dashboard_artifacts(
        gateway_state, gateway_identity, dashboard_identity, expected):
    report = verification.doctor_report({
        "deployment_receipt": {
            "artifact_state": gateway_state,
            "artifact_identity": gateway_identity,
        },
        "release_alignment": {
            "dashboard": {"artifact_identity": dashboard_identity},
        },
    }, observed_at="now")
    check = report["checks"]["gateway_dashboard_artifact_alignment"]
    assert check["status"] == expected


def test_doctor_separates_gateway_dashboard_from_cli_alignment():
    report = verification.doctor_report({
        "release_alignment": {
            "cli": {"release_id": "release-old"},
            "gateway": {"release_id": "release-current"},
            "dashboard": {"release_id": "release-current"},
        },
    }, observed_at="now")
    assert report["checks"]["gateway_dashboard_alignment"]["status"] == "PASS"
    assert report["checks"]["cli_gateway_alignment"]["status"] == "FAIL"


def test_verify_dashboard_reads_verified_artifact_identity_header(monkeypatch):
    response = _DashboardResponse(
        status=200,
        headers={"Content-Type": "text/html",
                 "X-Locus-Release-ID": "release-a",
                 "X-Locus-Artifact-Identity": "a" * 64,
                 "X-Locus-PID": "42"},
        url="http://127.0.0.1:18800/",
        body=b"<title>Locus \xc2\xb7 Operations</title>",
    )
    monkeypatch.setattr(operator_cli.urllib.request, "urlopen",
                        lambda *_args, **_kwargs: response)
    result = verification.verify_dashboard("http://127.0.0.1:18800/")
    assert result == {"release_id": "release-a",
                      "artifact_identity": "a" * 64, "pid": "42"}


def test_doctor_reports_paused_admission_and_unavailable_go_authority():
    report = verification.doctor_report({
        "serving_authority": "go",
        "authority_live": {"unavailable": "sidecar_unavailable"},
        "capacity_authority": {"go": {"live": {
            "unavailable": "sidecar_unavailable", "recovery_pending": True}}},
        "global_admission_draining": True,
    }, observed_at="now")
    assert report["checks"]["go_sidecar_reachability"]["status"] == "FAIL"
    assert report["checks"]["recovery_gate"]["status"] == "FAIL"
    assert report["checks"]["admission_readiness"]["status"] == "FAIL"


def test_doctor_reports_shutting_down_route_as_failure():
    report = verification.doctor_report({
        "controllers": {"primary": {
            "health_state": "healthy", "availability_state": "CLOSED",
            "draining": False, "shutting_down": True,
        }},
    }, observed_at="now")
    assert report["checks"]["route_readiness"]["status"] == "FAIL"


@pytest.mark.parametrize(
    "broker,expected",
    [
        ({"state": "ready", "required": True, "authorized": True,
          "identity_mode": "split_identity",
          "authority_instance_id": "authority-7", "authority_epoch": 3,
          "socket_path": "/private/broker.sock"}, "PASS"),
        ({"state": "not_configured", "required": False,
          "authorized": None, "identity_mode": "single_identity"}, "NOT_CONFIGURED"),
        ({"state": "not_selected", "required": False,
          "authorized": None}, "NOT_CONFIGURED"),
        ({"state": "unavailable", "required": True,
          "authorized": False}, "FAIL"),
        ({"state": "misconfigured", "required": True,
          "authorized": False}, "FAIL"),
        ({"state": "unauthorized", "required": True,
          "authorized": False}, "FAIL"),
        ({"state": "ready", "required": True, "authorized": True,
          "identity_mode": "split_identity",
          "authority_instance_id": "authority-7", "authority_epoch": 0}, "FAIL"),
        ({"state": "ready", "required": True, "authorized": False,
          "identity_mode": "split_identity",
          "authority_instance_id": "authority-7", "authority_epoch": 3}, "FAIL"),
        ({"state": "not_configured", "required": False,
          "authorized": None, "identity_mode": "unknown"}, "FAIL"),
        ({"state": "ready", "required": True, "authorized": True,
          "identity_mode": "unknown",
          "authority_instance_id": "authority-7", "authority_epoch": 3}, "FAIL"),
        (None, "UNKNOWN"),
    ],
)
def test_doctor_projects_operator_broker_authorization(broker, expected):
    status = {}
    if broker is not None:
        status["operator_broker"] = broker
    report = verification.doctor_report(status, observed_at="now")
    check = report["checks"]["operator_broker_authorization"]
    assert check["status"] == expected
    if broker and "socket_path" in broker:
        assert "socket_path" not in json.dumps(report)


def test_dashboard_opens_existing_managed_listener(monkeypatch, capsys):
    response = _DashboardResponse(
        status=200, headers={"Content-Type": "text/html; charset=utf-8"},
        url="http://127.0.0.1:18800/",
        body=b"<title>Locus \xc2\xb7 Operations</title>",
    )
    monkeypatch.setattr(operator_cli.urllib.request, "urlopen",
                        lambda request, timeout: response)
    opened = []
    monkeypatch.setattr(operator_cli.webbrowser, "open",
                        lambda url: opened.append(url) or True)
    served = []
    assert operator_cli.run_operator_cli(
        ["dashboard"], start_gateway=lambda _args: 0,
        start_dashboard=lambda args: served.append(args) or 0) == 0
    assert opened == ["http://127.0.0.1:18800/"]
    assert served == []
    assert capsys.readouterr().out.strip() == "http://127.0.0.1:18800/"


def test_dashboard_no_open_and_port_override(monkeypatch, capsys):
    response = _DashboardResponse(
        status=200, headers={"Content-Type": "text/html"},
        url="http://127.0.0.1:18881/",
        body=b"<title>Locus \xc2\xb7 Operations</title>",
    )
    monkeypatch.setattr(operator_cli.urllib.request, "urlopen",
                        lambda request, timeout: response)
    monkeypatch.setattr(operator_cli.webbrowser, "open",
                        lambda _url: pytest.fail("--no-open opened a browser"))
    assert operator_cli.run_operator_cli(
        ["dashboard", "--no-open", "--port", "18881"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: pytest.fail("started a dashboard server")) == 0
    assert capsys.readouterr().out.strip() == "http://127.0.0.1:18881/"


@pytest.mark.parametrize("response,expected_error", [
    (None, "unavailable"),
    (_DashboardResponse(status=200, headers={"Content-Type": "text/html"},
                        url="http://127.0.0.1:18800/",
                        body=b"<title>Other service</title>"), "identify itself"),
])
def test_dashboard_rejects_unavailable_or_unrelated_service(
        monkeypatch, capsys, response, expected_error):
    if response is None:
        def unavailable(*_args, **_kwargs):
            raise operator_cli.urllib.error.URLError("connection refused")
        monkeypatch.setattr(operator_cli.urllib.request, "urlopen", unavailable)
    else:
        monkeypatch.setattr(operator_cli.urllib.request, "urlopen",
                            lambda *_args, **_kwargs: response)
    assert operator_cli.run_operator_cli(
        ["dashboard", "--no-open"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1
    assert expected_error in capsys.readouterr().err


def test_dashboard_browser_failure_and_explicit_serve(monkeypatch, capsys):
    response = _DashboardResponse(
        status=200, headers={"Content-Type": "text/html"},
        url="http://127.0.0.1:18800/",
        body=b"<title>Locus \xc2\xb7 Operations</title>",
    )
    monkeypatch.setattr(operator_cli.urllib.request, "urlopen",
                        lambda *_args, **_kwargs: response)
    monkeypatch.setattr(operator_cli.webbrowser, "open", lambda _url: False)
    assert operator_cli.run_operator_cli(
        ["dashboard"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1
    assert "no graphical browser" in capsys.readouterr().err
    served = []
    assert operator_cli.run_operator_cli(
        ["dashboard", "--serve", "--port", "18882"],
        start_gateway=lambda _args: 0,
        start_dashboard=lambda args: served.append(args) or 0) == 0
    assert served == [["--port", "18882"]]


@pytest.mark.parametrize("directory", ["locus-rc-candidate123", "locus-candidate123"])
def test_release_alignment_uses_verified_manifest_id_not_directory_suffix(
        monkeypatch, tmp_path, directory):
    release = tmp_path / directory
    scripts = release / "venv" / "bin"
    scripts.mkdir(parents=True)
    executable = scripts / "locus"
    executable.write_text("#!/bin/sh\n")
    executable.chmod(0o755)
    (release / "gateway").mkdir()
    (release / "gateway" / "dashboard.js").write_text("// entry\n",
                                                      encoding="utf-8")
    manifest = {
        "release_id": "canonical-release-123",
        "source_commit": "abc123", "code_identity": "d" * 64,
        "source_identity": "s" * 64,
        "console_scripts_verified": True,
        "console_scripts": ["locus", "locus-dashboard"],
    }
    # The CLI reports a release identity only when the release proves its
    # own deployed artifacts, so the fixture names them.
    from gateway.runtime.deployment_identity import (
        artifact_digest, deployed_artifacts)

    inventory = deployed_artifacts(release)
    manifest["files"] = [{"path": path, "sha256": digest}
                         for path, digest in sorted(inventory.items())]
    manifest["artifact_identity"] = artifact_digest(
        inventory, source_commit="abc123")
    (release / "release_manifest.json").write_text(json.dumps(manifest))
    monkeypatch.setattr(operator_cli.sys, "argv", [str(executable)])
    monkeypatch.setattr(verification, "verify_dashboard",
                        lambda _url: {"release_id": "canonical-release-123",
                                      "artifact_identity": "a" * 64,
                                      "pid": "44"})
    matching = verification.release_alignment({
        "deployment_receipt": {"release_id": "canonical-release-123",
                               "artifact_state": "verified",
                               "artifact_identity": "a" * 64, "pid": 33},
        "runtime_generation": 1,
    })
    assert matching["cli"]["release_id"] == "canonical-release-123"
    assert matching["aligned"] is True
    assert matching["dashboard"]["artifact_identity"] == "a" * 64
    monkeypatch.setattr(verification, "verify_dashboard",
                        lambda _url: {"release_id": "other-release", "pid": "44"})
    mismatched = verification.release_alignment({
        "deployment_receipt": {"release_id": "canonical-release-123", "pid": 33},
    })
    assert mismatched["aligned"] is False


def test_release_alignment_reports_unverified_cli_identity_as_unknown(
        monkeypatch, tmp_path):
    executable = tmp_path / "locus-rc-unverified" / "venv" / "bin" / "locus"
    executable.parent.mkdir(parents=True)
    executable.write_text("#!/bin/sh\n")
    executable.chmod(0o755)
    monkeypatch.setattr(operator_cli.sys, "argv", [str(executable)])
    monkeypatch.setattr(verification, "verify_dashboard",
                        lambda _url: {"release_id": "release-1", "pid": "44"})
    result = verification.release_alignment({
        "deployment_receipt": {"release_id": "release-1"},
    })
    assert result["cli"]["release_id"] == "unknown"
    assert result["aligned"] is False


def test_release_alignment_does_not_substitute_gateway_commit_for_release_id(
        monkeypatch):
    monkeypatch.setattr(operator_cli.sys, "argv", ["/unpackaged/locus"])
    monkeypatch.setattr(verification, "verify_dashboard",
                        lambda _url: {"release_id": "full-release-id", "pid": "44"})
    result = verification.release_alignment({
        "deployment_receipt": {"deployed_commit": "full-release-id"},
    })
    assert result["gateway"]["release_id"] == "unknown"
    assert result["aligned"] is False


def test_legacy_flags_still_start_gateway():
    calls = []
    result = operator_cli.run_operator_cli(
        ["--port", "18770"],
        start_gateway=lambda args: calls.append(args) or 0,
        start_dashboard=lambda args: 0,
    )
    assert result == 0
    assert calls == [["--port", "18770"]]


@pytest.mark.parametrize("command", ("upgrdae", "install", "upgrade", "rollback"))
def test_unknown_command_does_not_start_gateway(command, capsys):
    calls = []
    with pytest.raises(SystemExit) as error:
        operator_cli.run_operator_cli(
            [command],
            start_gateway=lambda args: calls.append(args) or 0,
            start_dashboard=lambda args: 0,
        )
    assert error.value.code == 2
    assert calls == []
    assert "invalid choice" in capsys.readouterr().err


def test_route_pause_uses_existing_authenticated_control(monkeypatch, capsys):
    calls = []
    disabled = {}

    def control(command, arguments=None, **_kwargs):
        calls.append((command, arguments))
        args = arguments or {}
        if command == "disable_route":
            disabled[args["environment"]] = {"reason": args.get("reason", "")}
            return {"ok": True, "version": 1, "control_peer_pid": 123,
                    "deployment_identity": {"release_id": "test"}}
        if command == "status":
            return {"ok": True, "disabled_routes": dict(disabled),
                    "route_state_versions": {"jev": 1},
                    "control_peer_pid": 123,
                    "deployment_identity": {"release_id": "test"}}
        return {"ok": True, "effective_enabled": True, "version": 1,
                "control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    result = operator_cli.run_operator_cli(
        ["route", "pause", "jev", "--reason", "maintenance"],
        start_gateway=lambda args: 0,
        start_dashboard=lambda args: 0,
    )
    assert result == 0
    assert calls == [
        ("disable_route", {"environment": "jev", "reason": "maintenance"}),
        ("status", None),
    ]
    assert capsys.readouterr().out.strip() == "Route jev is paused."


def test_pause_and_resume_verify_authenticated_readback(monkeypatch, capsys):
    calls = []
    state = {"draining": False}

    def control(command, arguments=None, **_kwargs):
        calls.append(command)
        identity = {"control_peer_pid": 123,
                    "deployment_identity": {"release_id": "test"}}
        if command in {"drain", "undrain"}:
            state["draining"] = command == "drain"
            return {"ok": True, "partial_success": False,
                    "runtime_generation": 4, **identity}
        return {"ok": True, "runtime_generation": 4,
                "global_admission_draining": state["draining"],
                "controllers": {"staging": {"draining": state["draining"]}},
                **identity}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert operator_cli.run_operator_cli(
        ["pause"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert operator_cli.run_operator_cli(
        ["resume"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    # Every mutation is gateway-brokered: status first (serving
    # authority resolution), then drain/undrain, then readback status.
    assert calls == ["status", "drain", "status",
                     "status", "undrain", "status"]
    out = capsys.readouterr().out
    assert "Locus admission resumed." in out
    assert "Global drain: OFF" in out
    assert "Routes accepting admission: 1/1" in out
    assert "does not reset provider rate limits" in out


def test_resume_while_active_reports_without_mutation(monkeypatch, capsys):
    calls = []
    identity = {"control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}

    def control(command, arguments=None, **_kwargs):
        calls.append(command)
        return {"ok": True, "runtime_generation": 4,
                "global_admission_draining": False,
                "controllers": {"staging": {"draining": False}},
                **identity}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert operator_cli.run_operator_cli(
        ["resume"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    # No state-changing command is sent when admission is already open.
    assert calls == ["status"]
    assert "already active" in capsys.readouterr().out


def test_pause_reports_partial_control_failure(monkeypatch, capsys):
    monkeypatch.setattr(operator_cli, "_control_request", lambda command, _args=None: {
        "ok": True, "partial_success": True,
        "failed_routes": ["staging"], "runtime_generation": 4,
    })
    assert operator_cli.run_operator_cli(
        ["pause"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1
    assert "staging" in capsys.readouterr().err


def test_control_readback_is_pinned_to_mutating_peer_and_deployment(monkeypatch):
    calls = []
    identity = {"release_id": "release-a", "code_identity": "a" * 64}

    def control(command, arguments=None, **kwargs):
        calls.append((command, kwargs.get("expected_peer_pid")))
        return {"ok": True, "control_peer_pid": 202,
                "deployment_identity": identity}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    mutation = {"control_peer_pid": 101, "deployment_identity": identity}
    with pytest.raises(RuntimeError, match="different process|ambiguous"):
        operator_cli._control_status_readback(mutation)
    assert calls == [("status", 101)]


def test_route_readback_rejects_stale_route_version(monkeypatch, capsys):
    def control(command, arguments=None, **kwargs):
        if command == "disable_route":
            return {"ok": True, "version": 4, "control_peer_pid": 77,
                    "deployment_identity": {"release_id": "r"}}
        return {"ok": True, "control_peer_pid": 77,
                "deployment_identity": {"release_id": "r"},
                "disabled_routes": {"jev": {"version": 3}},
                "route_state_versions": {"jev": 3}}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert operator_cli.run_operator_cli(
        ["route", "pause", "jev"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1
    assert "did not confirm" in capsys.readouterr().err


def test_status_has_human_and_json_views(monkeypatch, capsys):
    response = {
        "ok": True,
        "uptime_seconds": 65,
        "global_admission_draining": False,
        "controllers": {"freeinference": {
            "draining": False, "active_upstream": 2, "queued": 1,
            "health_state": "degraded", "availability_state": "OPEN"}},
        "upstream_transport_policy": {
            "connection_reuse_enabled_globally": False,
            "connection_reuse_providers": ["freeinference"],
        },
        "client_identity": {"environments": {"freeinference": {
            "mode": "authenticated", "configured_credential_count": 2,
            "independently_authenticated": True,
        }}},
    }
    monkeypatch.setattr(operator_cli, "_control_request", lambda *_args: response)
    assert operator_cli.run_operator_cli(
        ["status"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    human = capsys.readouterr().out
    assert "Locus is running (up 65 seconds)" in human
    assert "Global admission: open" in human
    assert "freeinference: admission accepting, provider health degraded, circuit OPEN" in human
    assert "Upstream connection reuse: freeinference" in human
    assert "Caller identity (freeinference): authenticated, 2 credentials, authenticated" in human


def test_status_reports_drain_provenance(monkeypatch, capsys):
    response = {
        "ok": True,
        "uptime_seconds": 5,
        "global_admission_draining": True,
        "global_admission_drain_provenance": {
            "origin": "startup", "reason_code": "start_paused",
            "since": 1768176000.0, "operator_action_id": "",
            "deployment_release_id": "release-abc",
        },
        "controllers": {"staging": {"draining": True,
                                    "active_upstream": 0, "queued": 0}},
    }
    monkeypatch.setattr(operator_cli, "_control_request", lambda *_args: response)
    assert operator_cli.run_operator_cli(
        ["status"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    human = capsys.readouterr().out
    assert "Global admission: paused" in human
    assert "Pause provenance: origin=startup" in human
    assert "reason=start_paused" in human
    assert "release release-abc" in human


def test_status_provenance_is_absent_when_open(monkeypatch, capsys):
    response = {
        "ok": True, "global_admission_draining": False,
        "global_admission_drain_provenance": None,
        "controllers": {"staging": {"draining": False,
                                    "active_upstream": 0, "queued": 0}},
    }
    monkeypatch.setattr(operator_cli, "_control_request", lambda *_args: response)
    assert operator_cli.run_operator_cli(
        ["status"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert "Pause provenance" not in capsys.readouterr().out


def test_pause_sends_canonical_reason_and_action_id(monkeypatch, capsys):
    arguments_seen = []
    state = {"draining": False}

    def control(command, arguments=None, **_kwargs):
        arguments_seen.append((command, arguments or {}))
        identity = {"control_peer_pid": 123,
                    "deployment_identity": {"release_id": "test"}}
        if command in {"drain", "undrain"}:
            state["draining"] = command == "drain"
            return {"ok": True, "partial_success": False,
                    "runtime_generation": 4, **identity}
        return {"ok": True, "runtime_generation": 4,
                "global_admission_draining": state["draining"],
                "controllers": {"staging": {"draining": state["draining"]}},
                **identity}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert operator_cli.run_operator_cli(
        ["pause"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    drain_calls = [item for item in arguments_seen if item[0] == "drain"]
    assert len(drain_calls) == 1
    arguments = drain_calls[0][1]
    assert arguments.get("reason_code") == "operator_pause"
    action_id = arguments.get("operator_action_id") or ""
    assert action_id and len(action_id) <= 16
    # The action id is content-free and unique per invocation.
    assert operator_cli.run_operator_cli(
        ["pause"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    second = [item for item in arguments_seen if item[0] == "drain"][1][1]
    assert second["operator_action_id"] != action_id


def test_status_json_view_includes_route_totals(monkeypatch, capsys):
    response = {
        "ok": True,
        "uptime_seconds": 65,
        "global_admission_draining": False,
        "controllers": {"freeinference": {
            "draining": False, "active_upstream": 2, "queued": 1,
            "health_state": "degraded", "availability_state": "OPEN"}},
    }
    monkeypatch.setattr(operator_cli, "_control_request", lambda *_args: response)
    assert operator_cli.run_operator_cli(
        ["status", "--json"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert json.loads(capsys.readouterr().out)["controllers"]["freeinference"]["queued"] == 1


def test_capacity_freeze_and_override_use_authenticated_control(monkeypatch, capsys):
    calls = []
    frozen_state = {"value": False}
    overrides = {}

    def control(command, arguments=None, **_kwargs):
        calls.append((command, arguments))
        args = arguments or {}
        identity = {"control_peer_pid": 123,
                    "deployment_identity": {"release_id": "test"}}
        if command == "status":
            return {"ok": True, "runtime_generation": 7,
                    "controllers": {"staging": {
                        "adaptive_frozen": frozen_state["value"],
                        "target_capacity_overrides": list(overrides.values())}},
                    **identity}
        if command == "capacity_freeze":
            frozen_state["value"] = args["frozen"]
            return {"ok": True, "runtime_generation": 7,
                    "partial_success": False, "audit_persisted": True, **identity}
        if command == "capacity_override":
            overrides[args["target_key"]] = {
                "target_key": args["target_key"], "limit": args["limit"],
                "remaining_seconds": 60,
            }
            return {"ok": True, "runtime_generation": 7,
                    "audit_persisted": True, "limit": args["limit"],
                    "expires_in_seconds": args["ttl_seconds"], **identity}
        if command == "capacity_override_clear":
            overrides.pop(args["target_key"], None)
            return {"ok": True, "runtime_generation": 7,
                    "audit_persisted": True, "cleared": True, **identity}
        return {
            "ok": True, "runtime_generation": 7,
            "audit_persisted": True,
            "limit": args.get("limit"),
            "expires_in_seconds": args.get("ttl_seconds"),
            "cleared": True,
        }

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert operator_cli.run_operator_cli(
        ["capacity", "freeze", "--reason", "investigation"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    assert operator_cli.run_operator_cli(
        ["capacity", "override", "--target-key", "p:a:staging:m:/v1",
         "--model", "m", "--limit", "2", "--ttl-seconds", "60",
         "--reason", "bounded probe"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    assert operator_cli.run_operator_cli(
        ["capacity", "clear", "--target-key", "p:a:staging:m:/v1"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    assert calls == [
        ("status", None),
        ("capacity_freeze", {"frozen": True, "reason": "investigation", "expected_generation": 7}),
        ("status", None),
        ("status", None),
        ("capacity_override", {"target_key": "p:a:staging:m:/v1", "model": "m",
                                "limit": 2, "ttl_seconds": 60.0,
                                "reason": "bounded probe", "expected_generation": 7}),
        ("status", None),
        ("status", None),
        ("capacity_override_clear", {"target_key": "p:a:staging:m:/v1",
                                      "reason": "operator cleared",
                                      "expected_generation": 7}),
        ("status", None),
    ]
    assert "Adaptive capacity is frozen." in capsys.readouterr().out


def test_capacity_freeze_rejects_unconfirmed_readback(monkeypatch, capsys):
    calls = []

    def control(command, arguments=None, **_kwargs):
        calls.append(command)
        if command == "status":
            return {"ok": True, "runtime_generation": 3,
                    "controllers": {"staging": {"adaptive_frozen": False}},
                    "control_peer_pid": 123,
                    "deployment_identity": {"release_id": "test"}}
        return {"ok": True, "partial_success": False,
                "runtime_generation": 3, "audit_persisted": True,
                "control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert operator_cli.run_operator_cli(
        ["capacity", "freeze"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1
    assert calls == ["status", "capacity_freeze", "status"]
    assert "did not confirm" in capsys.readouterr().err


def test_control_status_uses_published_generation_transport_policy(monkeypatch):
    from gateway.control import server as control_server
    from gateway.credentials import route_state
    from gateway.runtime.operator_control import start_operator_control
    from gateway.runtime import operator_control, composition_go

    captured = {}

    class FakeControlServer:
        def __init__(self, _path, _token, handlers, **_kwargs):
            captured["handlers"] = handlers

        def start(self):
            return True

    monkeypatch.setattr(control_server, "ControlServer", FakeControlServer)
    monkeypatch.setattr(
        route_state, "sync_known_environments", lambda _routes: None)
    monkeypatch.setattr(operator_control, "capacity_authority_section",
                        lambda *_args, **_kwargs: {"mode": "go", "go": {}})
    monkeypatch.setattr(composition_go, "_operator_broker_client", lambda **_kwargs:
                        composition_go.OperatorBrokerResolution(
                            composition_go.OperatorBrokerState.READY,
                            authority_snapshot={"authority": {
                                "authority_instance_id": "authority-live-4",
                                "authority_epoch": 8,
                                "socket_path": "/private/broker.sock",
                            }}, identity_mode="split_identity"))
    generation = SimpleNamespace(
        generation=1,
        config=SimpleNamespace(
            client_identity_mode="authenticated",
            security_profile="hardened",
            allow_legacy_credential_passthrough=False,
            client_credentials=(SimpleNamespace(secret="private-value"),),
        ),
        controllers={"freeinference": SimpleNamespace(config=SimpleNamespace(
            client_identity_mode="authenticated",
            client_credentials=(SimpleNamespace(secret="private-value"),),
        ))},
        credential_manager=SimpleNamespace(status=lambda: {
            "credentials": [{
                "credential_id": "managed-1", "provider": "opencode_go",
                "account": "primary", "version": 2, "status": "active",
                "created_at": 10.0, "expires_at": None,
                "expired_now": False, "fingerprint": "abcdef012345",
                "inflight": 1, "secret_ref": "private-ref",
            }] + [{
                "credential_id": f"managed-{index}",
                "provider": "opencode_zen", "account": "zen",
                "version": 1,
                "status": {2: "inactive", 3: "quarantined", 4: "expired"}
                .get(index, "active"),
            } for index in range(2, 131)],
        }),
        transport_allow_connection_reuse=False,
        transport_connection_reuse_providers=("freeinference",),
    )
    server = SimpleNamespace(
        application=SimpleNamespace(generation=generation))
    handler = SimpleNamespace(
        deployment_receipt={"startup_time": 1},
        admission_controllers={}, runtime=None)

    start_operator_control(
        SimpleNamespace(status_api_key="test-status-key",
                         provider_id="freeinference"),
        handler, server, lambda *_args: {})

    credentials = captured["handlers"].credential_list()
    assert credentials["available"] is True
    assert credentials["total"] == 130
    assert credentials["truncated"] is True
    assert len(credentials["credentials"]) == 128
    assert [row["status"] for row in credentials["credentials"][1:4]] == [
        "inactive", "quarantined", "expired"]
    assert credentials["credentials"][0] == {
        "credential_id": "managed-1", "provider": "opencode_go",
        "account": "primary", "version": 2, "status": "active",
        "created_at": 10.0, "expires_at": None, "expired_now": False,
        "fingerprint": "abcdef012345", "inflight": 1,
    }
    assert "private-ref" not in json.dumps(credentials)
    assert "private-value" not in json.dumps(credentials)

    def manager_status_failure():
        raise ValueError("manager failure remains distinct")

    generation.credential_manager = SimpleNamespace(
        status=manager_status_failure)
    with pytest.raises(ValueError, match="manager failure remains distinct"):
        captured["handlers"].credential_list()

    status = captured["handlers"].status()
    assert status["upstream_transport_policy"] == {
        "connection_reuse_enabled_globally": False,
        "connection_reuse_providers": ["freeinference"],
    }
    assert status["operator_broker"] == {
        "state": "ready", "required": True, "authorized": True,
        "identity_mode": "split_identity",
        "authority_instance_id": "authority-live-4", "authority_epoch": 8,
    }
    assert status["security"] == {
        "profile": "hardened",
        "client_identity_mode": "authenticated",
        "legacy_credential_passthrough": False,
        "client_key_mode": "unknown",
    }
    assert "/private/broker.sock" not in json.dumps(status)
    assert status["client_identity"]["environments"]["freeinference"] == {
        "mode": "authenticated", "configured_credential_count": 1,
            "client_key_store": {
                "configured": False, "health": "not_configured",
                "active_key_count": 0,
            },
        "independently_authenticated": True,
    }
    assert "private-value" not in json.dumps(status)
    runtime_capacity = status["runtime_capacity"]
    assert runtime_capacity["worker_pool"] == {"available": False}
    assert runtime_capacity["admitted_inflight_streams"] == 0
    assert runtime_capacity["workers_waiting_for_admission"] == 0
    assert runtime_capacity["admission_queue_depth"] == 0
    assert runtime_capacity["last_rejection_by_route"] == {}
    assert runtime_capacity["admission_limits_by_route"] == {}
    assert runtime_capacity["admission_snapshot_available"] is False
    assert runtime_capacity["available_admission_routes"] == 0


def test_capacity_freeze_persists_intent_before_partial_mutation(monkeypatch):
    from gateway.control import server as control_server
    from gateway.credentials import route_state
    from gateway.runtime.operator_control import start_operator_control

    captured = {}

    class FakeControlServer:
        def __init__(self, _path, _token, handlers, **_kwargs):
            captured["handlers"] = handlers

        def start(self):
            return True

    class Audit:
        def __init__(self):
            self.events = []

        def record(self, event, **kwargs):
            self.events.append((event, kwargs))

    class Controller:
        def __init__(self, fail=False):
            self.calls = 0
            self.fail = fail

        def set_adaptive_frozen(self, _frozen, _reason):
            self.calls += 1
            if self.fail:
                raise RuntimeError("controller unavailable")
            return {"adaptive_frozen": True}

    monkeypatch.setattr(control_server, "ControlServer", FakeControlServer)
    monkeypatch.setattr(route_state, "sync_known_environments", lambda _routes: None)
    first, second = Controller(), Controller(fail=True)
    active_audit, stale_handler_audit = Audit(), Audit()
    runtime = SimpleNamespace(
        audit_log=active_audit,
        generation=SimpleNamespace(
            generation=9, controllers={"a": first, "b": second}),
    )
    handler = SimpleNamespace(
        deployment_receipt={}, admission_controllers={"a": first, "b": second},
        operational_audit_log=stale_handler_audit,
    )
    server = SimpleNamespace(application=SimpleNamespace(runtime=runtime))
    start_operator_control(SimpleNamespace(status_api_key="token", provider_id="a"),
                           handler, server, lambda *_args: {})
    result = captured["handlers"].capacity_freeze(True, "incident", 9)
    assert [event for event, _kwargs in active_audit.events] == [
        "capacity.operator_intent", "capacity.operator_outcome"]
    assert stale_handler_audit.events == []
    assert first.calls == second.calls == 1
    assert result["partial_success"] is True
    assert result["audit_intent_persisted"] is True
    assert result["audit_persisted"] is True
    assert active_audit.events[-1][1]["detail"]["outcomes"] == {
        "a": "success", "b": "error:RuntimeError"}


def test_capacity_freeze_audit_intent_failure_prevents_mutation(monkeypatch):
    from gateway.control import server as control_server
    from gateway.control.server import ControlError
    from gateway.credentials import route_state
    from gateway.runtime.operator_control import start_operator_control

    captured = {}

    class FakeControlServer:
        def __init__(self, _path, _token, handlers, **_kwargs):
            captured["handlers"] = handlers

        def start(self):
            return True

    class Audit:
        def record(self, *_args, **_kwargs):
            raise OSError("disk unavailable")

    controller = SimpleNamespace(calls=0)
    stale_handler_audit = SimpleNamespace(events=[])

    def record_stale(event, **kwargs):
        stale_handler_audit.events.append((event, kwargs))

    stale_handler_audit.record = record_stale

    def freeze(_frozen, _reason):
        controller.calls += 1

    controller.set_adaptive_frozen = freeze
    monkeypatch.setattr(control_server, "ControlServer", FakeControlServer)
    monkeypatch.setattr(route_state, "sync_known_environments", lambda _routes: None)
    handler = SimpleNamespace(
        deployment_receipt={}, admission_controllers={"a": controller},
        operational_audit_log=stale_handler_audit,
    )
    runtime = SimpleNamespace(
        audit_log=Audit(),
        generation=SimpleNamespace(generation=2, controllers={"a": controller}),
    )
    server = SimpleNamespace(application=SimpleNamespace(runtime=runtime))
    start_operator_control(SimpleNamespace(status_api_key="token", provider_id="a"),
                           handler, server, lambda *_args: {})
    with pytest.raises(ControlError, match="durable intent"):
        captured["handlers"].capacity_freeze(True, "incident", 2)
    assert controller.calls == 0
    assert stale_handler_audit.events == []


def test_capacity_freeze_fails_closed_without_serving_runtime(monkeypatch):
    from gateway.control import server as control_server
    from gateway.control.server import ControlError
    from gateway.credentials import route_state
    from gateway.runtime.operator_control import start_operator_control

    captured = {}

    class FakeControlServer:
        def __init__(self, _path, _token, handlers, **_kwargs):
            captured["handlers"] = handlers

        def start(self):
            return True

    class Audit:
        def __init__(self):
            self.events = []

        def record(self, event, **kwargs):
            self.events.append((event, kwargs))

    calls = []
    controller = SimpleNamespace(
        set_adaptive_frozen=lambda frozen, reason: (
            calls.append((frozen, reason)) or {"adaptive_frozen": True}))
    audit = Audit()
    monkeypatch.setattr(control_server, "ControlServer", FakeControlServer)
    monkeypatch.setattr(route_state, "sync_known_environments", lambda _routes: None)
    handler = SimpleNamespace(
        deployment_receipt={}, admission_controllers={"a": controller},
        operational_audit_log=audit,
    )
    application = SimpleNamespace(
        runtime=None, generation=SimpleNamespace(generation=4))
    start_operator_control(
        SimpleNamespace(status_api_key="token", provider_id="a"), handler,
        SimpleNamespace(application=application), lambda *_args: {})

    with pytest.raises(ControlError, match="durable intent"):
        captured["handlers"].capacity_freeze(True, "incident", 4)
    assert calls == []
    assert audit.events == []


def test_capacity_freeze_rejects_stale_runtime_audit_for_attached_application(
        monkeypatch):
    from gateway.control import server as control_server
    from gateway.control.server import ControlError
    from gateway.credentials import route_state
    from gateway.runtime.operator_control import start_operator_control

    captured = {}

    class FakeControlServer:
        def __init__(self, _path, _token, handlers, **_kwargs):
            captured["handlers"] = handlers

        def start(self):
            return True

    class Audit:
        def __init__(self):
            self.events = []

        def record(self, event, **kwargs):
            self.events.append((event, kwargs))

    calls = []
    controller = SimpleNamespace(
        set_adaptive_frozen=lambda frozen, reason: (
            calls.append((frozen, reason)) or {"adaptive_frozen": True}))
    stale_audit = Audit()
    stale_runtime = SimpleNamespace(
        audit_log=stale_audit,
        generation=SimpleNamespace(
            generation=4, controllers={"a": controller}),
    )
    monkeypatch.setattr(control_server, "ControlServer", FakeControlServer)
    monkeypatch.setattr(route_state, "sync_known_environments", lambda _routes: None)
    handler = SimpleNamespace(
        deployment_receipt={}, admission_controllers={"a": controller},
        operational_audit_log=stale_audit, runtime=stale_runtime,
    )
    application = SimpleNamespace(
        runtime=None, generation=SimpleNamespace(generation=4))
    start_operator_control(
        SimpleNamespace(status_api_key="token", provider_id="a"), handler,
        SimpleNamespace(application=application), lambda *_args: {})

    with pytest.raises(ControlError, match="durable intent"):
        captured["handlers"].capacity_freeze(True, "incident", 4)
    assert calls == []
    assert stale_audit.events == []


def test_capacity_controls_reject_stale_runtime_generation(monkeypatch):
    from gateway.control import server as control_server
    from gateway.credentials import route_state
    from gateway.runtime.operator_control import start_operator_control

    captured = {}

    class FakeControlServer:
        def __init__(self, _path, _token, handlers, **_kwargs):
            captured["handlers"] = handlers

        def start(self):
            return True

    class Controller:
        def __init__(self):
            self.calls = []

        def set_adaptive_frozen(self, frozen, reason):
            self.calls.append((frozen, reason))
            return {"adaptive_frozen": frozen}

    controller = Controller()
    generation = SimpleNamespace(
        generation=7, config=SimpleNamespace(client_identity_mode="none"),
        controllers={"staging": controller},
        transport_allow_connection_reuse=False,
        transport_connection_reuse_providers=(),
    )
    handler = SimpleNamespace(
        runtime=SimpleNamespace(generation=generation),
        admission_controllers={"staging": controller}, deployment_receipt={})
    server = SimpleNamespace(application=None)
    monkeypatch.setattr(control_server, "ControlServer", FakeControlServer)
    monkeypatch.setattr(route_state, "sync_known_environments", lambda _routes: None)
    start_operator_control(
        SimpleNamespace(status_api_key="test-key", provider_id="p"),
        handler, server, lambda *_args: {})
    handlers = captured["handlers"]
    assert handlers.status()["runtime_generation"] == 7
    with pytest.raises(control_server.ControlError, match="generation changed"):
        handlers.capacity_freeze(True, "stale command", 6)
    assert controller.calls == []


def test_concurrent_stop_requests_run_shutdown_once(monkeypatch):
    from gateway.control import server as control_server
    from gateway.credentials import route_state
    from gateway.runtime import lifecycle_shutdown as runtime_lifecycle
    from gateway.runtime.operator_control import start_operator_control

    captured = {}
    calls = []
    shutdown_entered = threading.Event()
    allow_shutdown_to_finish = threading.Event()

    class FakeControlServer:
        def __init__(self, _path, _token, handlers, **_kwargs):
            captured["handlers"] = handlers

        def start(self):
            return True

    def shutdown(*_args, **_kwargs):
        calls.append("shutdown")
        shutdown_entered.set()
        assert allow_shutdown_to_finish.wait(2)
        return True

    monkeypatch.setattr(control_server, "ControlServer", FakeControlServer)
    monkeypatch.setattr(route_state, "sync_known_environments", lambda _routes: None)
    monkeypatch.setattr(runtime_lifecycle, "shutdown_runtime", shutdown)
    handler = SimpleNamespace(
        deployment_receipt={}, admission_controllers={},
        runtime=SimpleNamespace(generation=SimpleNamespace(controllers={})),
    )
    start_operator_control(
        SimpleNamespace(status_api_key="test-key", provider_id="freeinference"),
        handler, SimpleNamespace(),
        lambda already, drained, grace: {
            "already_stopping": already,
            "drained": drained,
            "grace_seconds": grace,
        },
    )

    first_result = []
    first = threading.Thread(
        target=lambda: first_result.append(captured["handlers"].stop(5)))
    first.start()
    assert shutdown_entered.wait(1)
    second_result = captured["handlers"].stop(5)
    allow_shutdown_to_finish.set()
    first.join(2)

    assert not first.is_alive()
    assert calls == ["shutdown"]
    assert first_result == [{
        "already_stopping": False, "drained": True, "grace_seconds": 5.0,
    }]
    assert second_result == {
        "already_stopping": True, "drained": False, "grace_seconds": 5.0,
    }


def test_route_socket_setting_prefers_locus_name(monkeypatch):
    from gateway.control.handlers import default_socket_path

    monkeypatch.setenv("FI_GW_CONTROL_SOCKET", "/tmp/legacy-control.sock")
    monkeypatch.setenv("LOCUS_CONTROL_SOCKET", "/tmp/locus-control.sock")
    assert default_socket_path() == "/tmp/locus-control.sock"


def test_default_socket_path_finds_live_legacy_socket_with_locus_state_dir(
        monkeypatch):
    import os
    import socket
    import tempfile
    from gateway.control.handlers import default_socket_path

    # A short temp dir keeps the Unix socket path inside the 107-byte
    # AF_UNIX limit; pytest's tmp_path can be long enough to overflow it.
    with tempfile.TemporaryDirectory() as tmpdir:
        home = os.path.join(tmpdir, "home")
        os.makedirs(os.path.join(home, ".local", "state", "locus"))
        legacy_dir = os.path.join(home, ".fi-gateway")
        os.makedirs(legacy_dir)
        legacy_path = os.path.join(legacy_dir, "control.sock")
        monkeypatch.setattr(os.path, "expanduser", lambda _path: home)
        monkeypatch.setenv("LOCUS_ACTIVE_RELEASE_DESCRIPTOR", os.path.join(tmpdir, "no-descriptor.json"))
        monkeypatch.setenv("LOCUS_SYSTEM_OPERATOR_SOCKET", os.path.join(tmpdir, "no-sys-op.sock"))
        monkeypatch.delenv("LOCUS_CONTROL_SOCKET", raising=False)
        monkeypatch.delenv("FI_GW_CONTROL_SOCKET", raising=False)
        monkeypatch.delenv("FI_GATEWAY_CONTROL_SOCKET", raising=False)

        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            server.bind(legacy_path)
            server.listen()
            assert default_socket_path() == legacy_path


def test_control_cli_uses_secret_for_live_legacy_socket_with_both_states(
        monkeypatch):
    import os
    import socket
    import tempfile
    from pathlib import Path
    from gateway.control.server import ControlServer

    # A short temp dir keeps the Unix socket path inside the 107-byte
    # AF_UNIX limit; pytest's tmp_path can be long enough to overflow it.
    with tempfile.TemporaryDirectory() as tmpdir:
        home = Path(tmpdir) / "home"
        locus_state = home / ".local" / "state" / "locus"
        legacy_state = home / ".fi-gateway"
        locus_state.mkdir(parents=True)
        legacy_state.mkdir()
        (locus_state / "status_secret").write_text("new-style-secret\n")
        (legacy_state / "status_secret").write_text("legacy-secret\n")
        (locus_state / "status_secret").chmod(0o600)
        (legacy_state / "status_secret").chmod(0o600)
        monkeypatch.setattr(operator_cli.Path, "home", lambda: home)
        monkeypatch.setattr(os.path, "expanduser", lambda _path: str(home))
        monkeypatch.setenv("LOCUS_ACTIVE_RELEASE_DESCRIPTOR", os.path.join(tmpdir, "no-descriptor.json"))
        monkeypatch.setenv("LOCUS_SYSTEM_OPERATOR_SOCKET", os.path.join(tmpdir, "no-sys-op.sock"))
        for name in ("LOCUS_CONTROL_SOCKET", "FI_GW_CONTROL_SOCKET",
                     "FI_GATEWAY_CONTROL_SOCKET", "LOCUS_STATUS_API_KEY",
                     "FI_GW_STATUS_API_KEY", "FI_GATEWAY_STATUS_API_KEY"):
            monkeypatch.delenv(name, raising=False)

        path = str(legacy_state / "control.sock")
        handlers = SimpleNamespace(
            status=lambda: {"uptime_seconds": 12},
            drain=lambda: {"draining": True},
            undrain=lambda: {"draining": False},
            disable_route=lambda name, reason: {"environment": name},
            enable_route=lambda name: {"environment": name},
            stop=lambda grace: {"shutdown_complete": True},
        )
        server = ControlServer(path, "legacy-secret", handlers)
        server.start()
        try:
            assert operator_cli._control_request("status") == {
                "ok": True, "uptime_seconds": 12,
                "control_peer_pid": os.getpid(), "deployment_identity": None}
            assert operator_cli._control_request(
                "status", expected_peer_pid=os.getpid()) == {
                    "ok": True, "uptime_seconds": 12,
                    "control_peer_pid": os.getpid(), "deployment_identity": None}
            with pytest.raises(RuntimeError, match="different process"):
                operator_cli._control_request("status", expected_peer_pid=-1)
        finally:
            server.stop()


def test_cli_control_client_uses_authenticated_local_socket(monkeypatch):
    import os
    import tempfile
    from gateway.control.server import ControlServer

    # A short temp dir keeps the Unix socket path inside the 107-byte
    # AF_UNIX limit; pytest's tmp_path can be long enough to overflow it.
    with tempfile.TemporaryDirectory() as tmpdir:
        path = str(tmpdir) + "/operator.sock"
        handlers = SimpleNamespace(
            status=lambda: {"uptime_seconds": 12},
            drain=lambda: {"draining": True},
            undrain=lambda: {"draining": False},
            disable_route=lambda name, reason: {"environment": name, "reason": reason},
            enable_route=lambda name: {"environment": name},
            stop=lambda grace: {"shutdown_complete": grace == 5},
        )
        server = ControlServer(path, "cli-test-token", handlers)
        server.start()
        monkeypatch.setattr(operator_cli, "_status_key",
                            lambda _socket_path=None: "cli-test-token")
        monkeypatch.setenv("LOCUS_CONTROL_SOCKET", path)
        try:
            assert operator_cli._control_request("status") == {
                "ok": True, "uptime_seconds": 12,
                "control_peer_pid": os.getpid(), "deployment_identity": None}
            assert operator_cli._control_request("stop", {"grace_seconds": 5}) == {
                "ok": True, "shutdown_complete": True,
                "control_peer_pid": os.getpid(), "deployment_identity": None}
        finally:
            server.stop()


def test_stop_waits_longer_than_five_seconds_for_requested_grace(monkeypatch, capsys):
    import os
    import socket
    import tempfile
    import time
    from gateway.control.server import ControlServer

    with tempfile.TemporaryDirectory() as tmpdir:
        path = os.path.join(tmpdir, "control.sock")
        calls = []

        def stop(grace):
            calls.append(grace)
            time.sleep(5.5)
            return {"shutdown_complete": True, "grace_seconds": grace}

        handlers = SimpleNamespace(
            status=lambda: {}, drain=lambda: {}, undrain=lambda: {},
            disable_route=lambda *_args: {}, enable_route=lambda *_args: {},
            stop=stop,
        )
        server = ControlServer(path, "test-token", handlers)
        server.start()
        monkeypatch.setenv("LOCUS_CONTROL_SOCKET", path)
        monkeypatch.setattr(operator_cli, "_status_key", lambda _path=None: "test-token")
        try:
            assert operator_cli.run_operator_cli(
                ["stop", "--grace", "30"], start_gateway=lambda _args: 0,
                start_dashboard=lambda _args: 0) == 0
            assert calls == [30.0]
            assert "stopped cleanly" in capsys.readouterr().out
        finally:
            server.stop()


def test_interrupted_stop_reports_unknown_and_does_not_retry(monkeypatch, capsys):
    calls = []

    def lost_receipt(command, arguments=None, **kwargs):
        calls.append((command, arguments, kwargs.get("response_deadline")))
        raise RuntimeError(
            "The Locus control command was submitted, but its receipt was not received; "
            "the outcome is unknown. Inspect status before taking further action.")

    monkeypatch.setattr(operator_cli, "_control_request", lost_receipt)
    assert operator_cli.run_operator_cli(
        ["stop", "--grace", "30"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 1
    assert calls == [("stop", {"grace_seconds": 30.0}, 40.0)]
    assert "outcome is unknown" in capsys.readouterr().err


def test_help_shows_everyday_commands(capsys):
    assert operator_cli.run_operator_cli(
        ["help"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    output = capsys.readouterr().out
    assert "locus status" in output
    assert "dashboard" in output


def test_admin_create_and_password_use_hidden_input_and_local_account_store(
        monkeypatch, capsys, tmp_path):
    from gateway.dashboard_auth import AdminAccountStore

    path = tmp_path / "dashboard-admin.json"
    monkeypatch.setenv("LOCUS_DASHBOARD_ADMIN_FILE", str(path))
    monkeypatch.setattr("builtins.input", lambda _prompt: "operator")
    passwords = iter(("Cedar7!bridge-lantern-Quartz",
                      "Cedar7!bridge-lantern-Quartz"))
    monkeypatch.setattr(operator_cli, "getpass", lambda _prompt: next(passwords))
    assert operator_cli.run_operator_cli(
        ["admin", "create"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert "Dashboard administrator created." in capsys.readouterr().out
    store = AdminAccountStore(str(path))
    assert store.authenticate("operator", "Cedar7!bridge-lantern-Quartz")[0]
    audit_path = Path(str(path) + ".audit.jsonl")
    events = [json.loads(line) for line in audit_path.read_text().splitlines()]
    assert [event["action"] for event in events] == ["admin_created"]

    passwords = iter(("Marble9!quiet-valley-October",
                      "Marble9!quiet-valley-October"))
    monkeypatch.setattr(operator_cli, "getpass", lambda _prompt: next(passwords))
    assert operator_cli.run_operator_cli(
        ["admin", "password"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    output = capsys.readouterr().out
    assert "password changed" in output
    assert "Marble9!quiet-valley-October" not in output
    assert not store.authenticate("operator", "Cedar7!bridge-lantern-Quartz")[0]
    assert store.authenticate("operator", "Marble9!quiet-valley-October")[0]
    events = [json.loads(line) for line in audit_path.read_text().splitlines()]
    assert [event["action"] for event in events] == [
        "admin_created", "password_changed"]


def test_cli_keys_stage_and_retire_use_hidden_proof_input(
        tmp_path, monkeypatch, capsys):
    import re
    from gateway.credentials.client_api_keys import ClientAPIKeyStore

    store = ClientAPIKeyStore(tmp_path / "keys.json")
    config = SimpleNamespace(
        client_key_store_path=str(tmp_path / "keys.json"),
        production_environments=("prod",),
        provider_id="freeinference",
        upstream="https://provider.invalid",
        upstreams={"prod": "https://provider.invalid"},
        environment_providers={"prod": "freeinference"},
        client_key_mode="hybrid",
        client_permissions={"muse": (
            "traffic:use", "provider:freeinference", "account:prod",
            "model:code-fast")},
        client_quotas={"muse": {"max_concurrent_requests": 1}},
    )
    monkeypatch.setattr(operator_cli, "_application_key_context",
                        lambda _path, **_kwargs: (config, store))

    assert operator_cli.run_operator_cli(
        ["keys", "create", "muse", "--environment", "prod", "--yes"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    create_output = capsys.readouterr().out
    original_secret = re.search(r"locus_[0-9a-f]{32}_[A-Za-z0-9_-]{43}",
                                create_output).group(0)
    predecessor = store.verify(original_secret)

    assert operator_cli.run_operator_cli(
        ["keys", "rotate", predecessor.key_id, "--stage", "--yes"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    stage_output = capsys.readouterr().out
    successor_secret = re.search(r"locus_[0-9a-f]{32}_[A-Za-z0-9_-]{43}",
                                 stage_output).group(0)
    successor = store.verify(successor_secret)
    assert store.verify(original_secret) is not None

    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "status", successor.key_id],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    status = json.loads(capsys.readouterr().out)
    assert status == {
        "rotation_id": successor.key_id,
        "predecessor_key_id": predecessor.key_id,
        "successor_key_id": successor.key_id,
        "state": "staged",
    }

    prompts = []
    monkeypatch.setattr(operator_cli, "getpass",
                        lambda prompt: prompts.append(prompt) or successor_secret)
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "commit", successor.key_id, "--yes"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    retire_output = capsys.readouterr().out
    assert prompts and "hidden" in prompts[0]
    assert successor_secret not in retire_output
    assert json.loads(retire_output)["state"] == "committed"
    assert store.verify(original_secret) is None
    assert store.verify(successor_secret) is not None
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "status", successor.key_id],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "committed"
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "cancel", successor.key_id, "--yes"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 1
    assert "uncompleted staged rotation" in capsys.readouterr().err
    assert store.verify(successor_secret) is not None

    assert operator_cli.run_operator_cli(
        ["keys", "rotate", successor.key_id, "--stage", "--yes"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    second_candidate_secret = re.search(
        r"locus_[0-9a-f]{32}_[A-Za-z0-9_-]{43}",
        capsys.readouterr().out).group(0)
    second_candidate = store.verify(second_candidate_secret)
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "cancel", second_candidate.key_id, "--yes"],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    cancelled = json.loads(capsys.readouterr().out)
    assert cancelled["state"] == "cancelled"
    assert second_candidate_secret not in json.dumps(cancelled)
    assert store.verify(successor_secret) is not None
    assert store.verify(second_candidate_secret) is None

    assert operator_cli.run_operator_cli(
        ["keys", "list", "--json"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    listed = capsys.readouterr().out
    assert successor_secret not in listed
    assert predecessor.key_family_id in listed

    from dataclasses import replace
    records = store._read()
    records[successor.key_id] = replace(
        records[successor.key_id], expires_at=operator_cli.time.time() - 1)
    store._write(records)
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "status", successor.key_id],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "expired_after_commit"
    monkeypatch.setattr(
        operator_cli, "getpass",
        lambda _prompt: (_ for _ in ()).throw(AssertionError("proof prompt must not run")))
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "commit", successor.key_id],
        start_gateway=lambda _args: 0, start_dashboard=lambda _args: 0) == 1
    assert "live staged rotation" in capsys.readouterr().err
    assert next(key for key in store.list_keys()
                if key.key_id == successor.key_id).revoked_at is None


def test_cli_rotation_commit_reconciles_visible_retirement_after_uncertain_ack(
        tmp_path, monkeypatch, capsys):
    import re
    from gateway.credentials.client_api_keys import (
        ClientAPIKeyStore, ClientAPIKeyStoreCommitUncertain,
    )

    store = ClientAPIKeyStore(tmp_path / "keys.json")
    config = SimpleNamespace(
        client_key_store_path=str(tmp_path / "keys.json"),
        production_environments=("prod",), provider_id="freeinference",
        upstream="https://provider.invalid",
        upstreams={"prod": "https://provider.invalid"},
        environment_providers={"prod": "freeinference"},
        client_key_mode="hybrid",
        client_permissions={"muse": (
            "traffic:use", "provider:freeinference", "account:prod",
            "model:code-fast")},
        client_quotas={"muse": {"max_concurrent_requests": 1}},
    )
    monkeypatch.setattr(operator_cli, "_application_key_context",
                        lambda _path, **_kwargs: (config, store))
    common = {"start_gateway": lambda _args: 0,
              "start_dashboard": lambda _args: 0}

    assert operator_cli.run_operator_cli(
        ["keys", "create", "muse", "--environment", "prod", "--yes"],
        **common) == 0
    original_secret = re.search(
        r"locus_[0-9a-f]{32}_[A-Za-z0-9_-]{43}",
        capsys.readouterr().out).group(0)
    predecessor = store.verify(original_secret)
    assert operator_cli.run_operator_cli(
        ["keys", "rotate", predecessor.key_id, "--stage", "--yes"],
        **common) == 0
    successor_secret = re.search(
        r"locus_[0-9a-f]{32}_[A-Za-z0-9_-]{43}",
        capsys.readouterr().out).group(0)
    successor = store.verify(successor_secret)

    class ApplyThenLoseAck:
        def __init__(self):
            self.retire_calls = 0

        def list_keys(self):
            return store.list_keys()

        def retire_rotation(self, *args, **kwargs):
            self.retire_calls += 1
            result = store.retire_rotation(*args, **kwargs)
            raise ClientAPIKeyStoreCommitUncertain(key=result)

    uncertain_store = ApplyThenLoseAck()
    context_calls = []

    def context_factory(_path, *, open_store=True):
        context_calls.append(open_store)
        return config, uncertain_store if len(context_calls) == 1 else store

    monkeypatch.setattr(operator_cli, "_application_key_context",
                        context_factory)
    monkeypatch.setattr(operator_cli, "getpass", lambda _prompt: successor_secret)
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "commit", successor.key_id, "--yes"],
        **common) == 0

    output = capsys.readouterr().out
    result = json.loads(output.split("Retirement is visible", 1)[0])
    assert result["state"] == "committed"
    assert result["durability_status"] == "uncertain"
    assert "refresh rotation status before relying on it or retrying" in output
    assert successor_secret not in output
    assert uncertain_store.retire_calls == 1
    assert context_calls == [True, True]
    assert store.verify(original_secret) is None
    assert store.verify(successor_secret) is not None

    # A later CLI invocation must not take the idempotent already-retired
    # store path and relabel the earlier uncertain durability result durable.
    monkeypatch.setattr(operator_cli, "_application_key_context",
                        lambda _path, **_kwargs: (config, store))
    monkeypatch.setattr(
        operator_cli, "getpass",
        lambda _prompt: pytest.fail("committed rotation must not ask for proof"))
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "commit", successor.key_id, "--yes"],
        **common) == 1
    assert "Only a live staged rotation" in capsys.readouterr().err
    assert uncertain_store.retire_calls == 1


def test_cli_keys_delivers_secret_when_directory_durability_is_uncertain(
        tmp_path, monkeypatch, capsys):
    import os
    import re
    import stat
    from gateway.credentials.client_api_keys import ClientAPIKeyStore

    store = ClientAPIKeyStore(tmp_path / "keys.json")
    config = SimpleNamespace(
        client_key_store_path=str(tmp_path / "keys.json"),
        production_environments=("prod",),
        provider_id="freeinference", upstream="https://provider.invalid",
        upstreams={"prod": "https://provider.invalid"},
        environment_providers={"prod": "freeinference"},
        client_key_mode="hybrid",
        client_permissions={"muse": (
            "traffic:use", "provider:freeinference", "account:prod",
            "model:code-fast")},
        client_quotas={"muse": {"max_concurrent_requests": 1}},
    )
    monkeypatch.setattr(operator_cli, "_application_key_context",
                        lambda _path, **_kwargs: (config, store))
    real_fsync = os.fsync

    def fail_directory_fsync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError("injected directory durability failure")
        return real_fsync(fd)

    monkeypatch.setattr("gateway.credentials.client_api_keys.os.fsync",
                        fail_directory_fsync)
    common = {"start_gateway": lambda _args: 0,
              "start_dashboard": lambda _args: 0}

    assert operator_cli.run_operator_cli(
        ["keys", "create", "muse", "--environment", "prod", "--yes"],
        **common) == 0
    create_output = capsys.readouterr().out
    assert '"durability_status": "uncertain"' in create_output
    created_secret = re.search(
        r"locus_[0-9a-f]{32}_[A-Za-z0-9_-]{43}", create_output).group(0)
    created_key = store.verify(created_secret)
    assert created_key is not None

    assert operator_cli.run_operator_cli(
        ["keys", "rotate", created_key.key_id, "--yes"], **common) == 0
    rotate_output = capsys.readouterr().out
    assert '"durability_status": "uncertain"' in rotate_output
    rotated_secret = re.search(
        r"locus_[0-9a-f]{32}_[A-Za-z0-9_-]{43}", rotate_output).group(0)
    assert store.verify(created_secret) is None
    assert store.verify(rotated_secret) is not None
    rotated = store.verify(rotated_secret)
    assert operator_cli.run_operator_cli(
        ["keys", "rotation", "status", rotated.key_id], **common) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "predecessor_revoked"


def test_cli_capacity_inspect_prints_the_limit_columns(monkeypatch, capsys):
    import json
    import os
    import tempfile
    from types import SimpleNamespace

    from gateway.control.server import ControlServer

    report = {
        "authority_mode": "python",
        "generated_at": 1.0,
        "authority": {"reported": False, "gateway_capacity": None},
        "targets": [{
            "target_key": "freeinference:staging:staging:model-a:/v1",
            "scope": "model-a", "provider_id": "freeinference",
            "account_id": "freeinference", "environment": "staging",
            "endpoint": "/v1", "model": "model-a",
            "configured_limit": 5, "configured_source": "provider_ceiling",
            "qualified_limit": 5, "qualified_source": "declared_limit",
            "learned_limit": 2, "learned_source": "adaptive_limit",
            "effective_limit": 2, "effective_source": "python_admission_limit",
            "adjustment_reason": "availability_failure",
            "recovery_state": "contracted", "recovery_reason": "",
            "operator_override_limit": None, "operator_override_reason": "",
            "active": 1, "queued": 0, "adaptive_frozen": False,
            "adaptive_mode": "enforce", "mutation_authority": "phase2_planner",
            "experiment": None, "authority_enforced": False,
        }],
        "summary": {"targets": 1, "overridden": 0, "contracted": 1,
                    "recovering": 0, "probing": 0, "frozen": 0, "at_floor": 0,
                    "unqualified": 0, "authority_enforced": 0},
    }
    with tempfile.TemporaryDirectory() as tmpdir:
        path = os.path.join(tmpdir, "control.sock")
        handlers = SimpleNamespace(
            status=lambda: {}, drain=lambda: {}, undrain=lambda: {},
            disable_route=lambda *_a, **_k: {},
            enable_route=lambda *_a, **_k: {},
            stop=lambda *_a, **_k: {},
            capacity_inspect=lambda: report,
        )
        server = ControlServer(path, "cli-test-token", handlers)
        server.start()
        monkeypatch.setenv("LOCUS_CONTROL_SOCKET", path)
        monkeypatch.setattr(operator_cli, "_status_key",
                            lambda _p=None: "cli-test-token")
        try:
            assert operator_cli.run_operator_cli(
                ["capacity", "inspect"],
                start_gateway=lambda _a: 0, start_dashboard=lambda _a: 0) == 0
            out = capsys.readouterr().out
            assert "CONFIGURED" in out and "QUALIFIED" in out
            assert "LEARNED" in out and "EFFECTIVE" in out
            assert "availability_failure" in out
            assert "contracted" in out

            assert operator_cli.run_operator_cli(
                ["capacity", "inspect", "--json"],
                start_gateway=lambda _a: 0, start_dashboard=lambda _a: 0) == 0
            payload = json.loads(capsys.readouterr().out)
            assert payload["summary"]["targets"] == 1
            assert payload["targets"][0]["effective_limit"] == 2
        finally:
            server.stop()
