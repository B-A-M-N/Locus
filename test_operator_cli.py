import json
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

from gateway.runtime import operator_cli


def test_start_alias_passes_gateway_options_unchanged():
    calls = []
    result = operator_cli.run_operator_cli(
        ["start", "--port", "18770"],
        start_gateway=lambda args: calls.append(args) or 0,
        start_dashboard=lambda args: 0,
    )
    assert result == 0
    assert calls == [["--port", "18770"]]


def test_legacy_flags_still_start_gateway():
    calls = []
    result = operator_cli.run_operator_cli(
        ["--port", "18770"],
        start_gateway=lambda args: calls.append(args) or 0,
        start_dashboard=lambda args: 0,
    )
    assert result == 0
    assert calls == [["--port", "18770"]]


def test_route_pause_uses_existing_authenticated_control(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(operator_cli, "_control_request", lambda command, arguments=None:
                        calls.append((command, arguments)) or {"ok": True})
    result = operator_cli.run_operator_cli(
        ["route", "pause", "jev", "--reason", "maintenance"],
        start_gateway=lambda args: 0,
        start_dashboard=lambda args: 0,
    )
    assert result == 0
    assert calls == [("disable_route", {
        "environment": "jev", "reason": "maintenance"})]
    assert capsys.readouterr().out.strip() == "Route jev is paused."


def test_status_has_human_and_json_views(monkeypatch, capsys):
    response = {
        "ok": True,
        "uptime_seconds": 65,
        "controllers": {"freeinference": {
            "draining": False, "active_upstream": 2, "queued": 1}},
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
    assert "Upstream connection reuse: freeinference" in human
    assert "Caller identity (freeinference): authenticated, 2 credentials, authenticated" in human

    assert operator_cli.run_operator_cli(
        ["status", "--json"], start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0) == 0
    assert json.loads(capsys.readouterr().out)["controllers"]["freeinference"]["queued"] == 1


def test_control_status_uses_published_generation_transport_policy(monkeypatch):
    from gateway.control import server as control_server
    from gateway.credentials import route_state
    from gateway.runtime.operator_control import start_operator_control

    captured = {}

    class FakeControlServer:
        def __init__(self, _path, _token, handlers):
            captured["handlers"] = handlers

        def start(self):
            return True

    monkeypatch.setattr(control_server, "ControlServer", FakeControlServer)
    monkeypatch.setattr(
        route_state, "sync_known_environments", lambda _routes: None)
    generation = SimpleNamespace(
        config=SimpleNamespace(
            client_identity_mode="authenticated",
            client_credentials=(SimpleNamespace(secret="private-value"),),
        ),
        controllers={"freeinference": SimpleNamespace(config=SimpleNamespace(
            client_identity_mode="authenticated",
            client_credentials=(SimpleNamespace(secret="private-value"),),
        ))},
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

    status = captured["handlers"].status()
    assert status["upstream_transport_policy"] == {
        "connection_reuse_enabled_globally": False,
        "connection_reuse_providers": ["freeinference"],
    }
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


def test_concurrent_stop_requests_run_shutdown_once(monkeypatch):
    from gateway.control import server as control_server
    from gateway.credentials import route_state
    from gateway.runtime import server as runtime_server
    from gateway.runtime.operator_control import start_operator_control

    captured = {}
    calls = []
    shutdown_entered = threading.Event()
    allow_shutdown_to_finish = threading.Event()

    class FakeControlServer:
        def __init__(self, _path, _token, handlers):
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
    monkeypatch.setattr(runtime_server, "shutdown_runtime", shutdown)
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
                "ok": True, "uptime_seconds": 12}
            assert operator_cli._control_request(
                "status", expected_peer_pid=os.getpid()) == {
                    "ok": True, "uptime_seconds": 12}
            with pytest.raises(RuntimeError, match="different process"):
                operator_cli._control_request("status", expected_peer_pid=-1)
        finally:
            server.stop()


def test_cli_control_client_uses_authenticated_local_socket(monkeypatch):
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
        monkeypatch.setattr(operator_cli, "default_socket_path", lambda: path)
        try:
            assert operator_cli._control_request("status") == {
                "ok": True, "uptime_seconds": 12}
            assert operator_cli._control_request("stop", {"grace_seconds": 5}) == {
                "ok": True, "shutdown_complete": True}
        finally:
            server.stop()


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
