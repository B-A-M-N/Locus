"""Operator CLI is authority-aware: pause/resume/status/capacity act on the
SERVING capacity authority and label it, and fail closed.

Pause/resume are always gateway-brokered: the CLI resolves the serving
authority from authenticated gateway status (never its own
environment), sends drain/undrain over the authenticated control
socket, and verifies generation + authority identity on readback. The
gateway fans the mutation out to the sidecar when Go is authoritative.
A fake gateway proves the CLI never addresses a sidecar instance
itself; gateway-side fan-out is proved separately against a real
control socket.
"""

import json

import pytest

from gateway.runtime import operator_cli


def _install_dual(monkeypatch, python_authority, go_authority):
    mapping = {"python": python_authority, "shadow": python_authority,
               "go": go_authority}

    def _client(mode):
        try:
            return mapping[mode]
        except KeyError:
            raise AssertionError(f"unexpected authority mode {mode!r}")

    monkeypatch.setattr(operator_cli, "_authority_client", _client)


def _python_control(monkeypatch, draining=False):
    """Control-socket double serving the python path (drain + readback)."""
    calls = []
    state = {"draining": draining}
    identity = {"control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}

    def control(command, arguments=None, **kwargs):
        calls.append(command)
        if command in {"drain", "undrain"}:
            state["draining"] = command == "drain"
            return {"ok": True, "partial_success": False,
                    "runtime_generation": 4, **identity}
        if command == "status":
            return {"ok": True, "runtime_generation": 4,
                    "global_admission_draining": state["draining"],
                    "controllers": {"staging": {
                        "draining": state["draining"],
                        "active_upstream": 1, "queued": 0}},
                    **identity}
        raise AssertionError(f"unexpected control command {command!r}")

    monkeypatch.setattr(operator_cli, "_control_request", control)
    return calls


def _go_section(draining, generation=4, instance="auth-1", epoch=5,
                revision=3, fp="fp-three", unavailable=None):
    if unavailable is not None:
        live = {"unavailable": unavailable}
    else:
        live = {"authority_instance_id": instance, "authority_epoch": epoch,
                "policy_revision": revision, "policy_fingerprint": fp,
                "draining": draining, "active": 2, "queued": 1,
                "retained": 0, "uncertain": 0}
    return {"mode": "go", "runtime_generation": generation,
            "go": {"receipt": {"runtime_generation": generation,
                               "policy_revision": revision,
                               "fingerprint": fp, "dropped": 0,
                               "authority_epoch": epoch},
                   "live": live}}


def _go_brokered_control(monkeypatch, draining=False, unavailable=None,
                         generation=4):
    """Gateway double for go mode: brokered drain + sectioned status."""
    calls = []
    state = {"draining": draining}
    identity = {"control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}

    def control(command, arguments=None, **kwargs):
        calls.append(command)
        if command in {"drain", "undrain"}:
            state["draining"] = command == "drain"
            return {"ok": True, "partial_success": False,
                    "runtime_generation": generation, **identity}
        assert command == "status", f"unexpected command {command!r}"
        return {"ok": True, "runtime_generation": generation,
                "capacity_authority": _go_section(
                    state["draining"], generation=generation,
                    unavailable=unavailable),
                "global_admission_draining": False,
                "controllers": {}, **identity}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    return calls


def _run(argv):
    return operator_cli.run_operator_cli(
        argv, start_gateway=lambda _args: 0,
        start_dashboard=lambda _args: 0)


def _explode_direct_sidecar(monkeypatch):
    """Prove the CLI never touches a sidecar instance itself."""
    def _boom(self=None):
        raise AssertionError(
            "CLI must not address the sidecar directly; "
            "mutations are gateway-brokered")
    monkeypatch.setattr(operator_cli._GoOperatorAuthority,
                        "snapshot_live", _boom)
    monkeypatch.setattr(operator_cli._GoOperatorAuthority,
                        "set_drain", _boom)


def test_pause_brokers_go_drain_through_gateway(monkeypatch, capsys):
    _explode_direct_sidecar(monkeypatch)
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    calls = _go_brokered_control(monkeypatch)
    assert _run(["pause"]) == 0
    assert calls == ["status", "drain", "status"]
    out = capsys.readouterr().out
    assert "Locus is paused" in out
    assert "Capacity authority: go" in out
    assert "paused" in out


def test_pause_resolves_serving_authority_from_status_not_env(monkeypatch,
                                                              capsys):
    _explode_direct_sidecar(monkeypatch)
    # CLI env says python; the serving gateway says go. The gateway wins.
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    calls = _go_brokered_control(monkeypatch)
    assert _run(["pause"]) == 0
    assert calls == ["status", "drain", "status"]
    assert "Capacity authority: go" in capsys.readouterr().out


def test_pause_drains_python_control_path_when_selected(monkeypatch, capsys):
    py = operator_cli._PythonOperatorAuthority("python")
    _install_dual(monkeypatch, py, operator_cli._GoOperatorAuthority())
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    calls = _python_control(monkeypatch)
    assert _run(["pause"]) == 0
    assert calls == ["status", "drain", "status"]
    assert "Capacity authority: python" in capsys.readouterr().out


def test_resume_brokers_go_undrain_through_gateway(monkeypatch, capsys):
    _explode_direct_sidecar(monkeypatch)
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    calls = _go_brokered_control(monkeypatch, draining=True)
    assert _run(["resume"]) == 0
    assert calls == ["status", "undrain", "status"]
    out = capsys.readouterr().out
    assert "Locus admission resumed." in out
    assert "Capacity authority: go" in out


def test_resume_while_go_authority_open_sends_no_mutation(monkeypatch, capsys):
    _explode_direct_sidecar(monkeypatch)
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    calls = _go_brokered_control(monkeypatch, draining=False)
    assert _run(["resume"]) == 0
    assert calls == ["status"]
    assert "already active" in capsys.readouterr().out


def test_go_pause_rejects_authority_change_mid_mutation(monkeypatch, capsys):
    _explode_direct_sidecar(monkeypatch)
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    identity = {"control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}
    reads = {"n": 0}

    def control(command, arguments=None, **kwargs):
        if command == "drain":
            return {"ok": True, "partial_success": False,
                    "runtime_generation": 4, **identity}
        assert command == "status"
        reads["n"] += 1
        # The sidecar rotated between the pre-read and the readback.
        instance = "auth-1" if reads["n"] == 1 else "auth-2"
        return {"ok": True, "runtime_generation": 4,
                "capacity_authority": _go_section(
                    True, instance=instance),
                "controllers": {}, **identity}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert _run(["pause"]) == 1
    assert "ambiguous" in capsys.readouterr().err
    assert "Locus is paused" not in capsys.readouterr().out


@pytest.mark.parametrize("mode", ["python", "go"])
def test_status_names_serving_authority(monkeypatch, capsys, mode):
    real_python = operator_cli._PythonOperatorAuthority("python")
    _install_dual(monkeypatch, real_python,
                   operator_cli._GoOperatorAuthority())
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", mode)
    if mode == "go":
        _go_brokered_control(monkeypatch)
    else:
        _python_control(monkeypatch)
    assert _run(["status"]) == 0
    assert f"Capacity authority: {mode}" in capsys.readouterr().out
    assert _run(["status", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["serving_authority"] == mode
    if mode == "go":
        # Live state comes from the authenticated status section, never
        # a direct sidecar read.
        assert payload["authority_live"]["active"] == 2
        assert payload["authority_live"]["epoch"] == 5
    else:
        # Python path derives live totals from the published controllers.
        assert payload["authority_live"]["active"] == 1
        assert payload["authority_live"]["queued"] == 0


def test_gateway_named_authority_wins_over_local_env(monkeypatch, capsys):
    _install_dual(monkeypatch, operator_cli._PythonOperatorAuthority("python"),
                   operator_cli._GoOperatorAuthority())
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    identity = {"control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}

    def control(command, arguments=None, **kwargs):
        assert command == "status"
        return {"ok": True, "runtime_generation": 4,
                "capacity_authority": _go_section(False),
                "global_admission_draining": False,
                "controllers": {}, **identity}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert _run(["status"]) == 0
    assert "Capacity authority: go" in capsys.readouterr().out


def test_status_unavailable_go_authority_surfaces_error(monkeypatch, capsys):
    _install_dual(monkeypatch, operator_cli._PythonOperatorAuthority("python"),
                   operator_cli._GoOperatorAuthority())
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    _go_brokered_control(monkeypatch, unavailable="socket_down")
    assert _run(["status"]) == 1
    err = capsys.readouterr().err
    assert "go authority" in err and "unavailable" in err
    # No silent default: no authority line and no healthy claim on stdout.
    out = capsys.readouterr().out
    assert "Capacity authority:" not in out


def test_pause_unavailable_readback_surfaces_error(monkeypatch, capsys):
    _explode_direct_sidecar(monkeypatch)
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    _go_brokered_control(monkeypatch, unavailable="socket_down")
    assert _run(["pause"]) == 1
    captured = capsys.readouterr()
    assert "unavailable" in captured.err
    assert "Locus is paused" not in captured.out
    assert "Capacity authority:" not in captured.out


def test_unknown_authority_mode_fails_closed(monkeypatch, capsys):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "bogus")

    def _no_control(command, arguments=None, **kwargs):
        raise AssertionError("pause must fail before any control use")

    monkeypatch.setattr(operator_cli, "_control_request", _no_control)
    assert _run(["pause"]) == 1
    assert "Unknown capacity authority" in capsys.readouterr().err

    # Status must fetch the payload first, then refuse to interpret it:
    # no serving authority is named and no state is guessed.
    def _status_only(command, arguments=None, **kwargs):
        assert command == "status", f"unexpected command {command!r}"
        return {"ok": True, "runtime_generation": 4,
                "global_admission_draining": False,
                "controllers": {"staging": {"draining": False}}}

    monkeypatch.setattr(operator_cli, "_control_request", _status_only)
    assert _run(["status"]) == 1
    captured = capsys.readouterr()
    assert "Unknown capacity authority" in captured.err
    assert "Capacity authority:" not in captured.out


def test_capacity_override_readback_names_go_authority(monkeypatch, capsys):
    # CLI override in Go mode: Python bookkeeping mirrors for readback
    # while the sidecar enforces; the authority line comes from the
    # authenticated status go section.
    _install_dual(monkeypatch, operator_cli._PythonOperatorAuthority("python"),
                   operator_cli._GoOperatorAuthority())
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    target = "openai:test-acct:staging:test-model:v1"
    identity = {"control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}

    def control(command, arguments=None, **kwargs):
        if command == "capacity_override":
            return {"ok": True, "target_key": target, "model": "test-model",
                    "limit": 3, "expires_in_seconds": 60.0,
                    "reason": "probe", "runtime_generation": 4,
                    "go_policy": {"policy_revision": 13,
                                 "fingerprint": "fp-13"},
                    "audit_persisted": True,
                    "audit_intent_persisted": True, **identity}
        assert command == "status", f"unexpected command {command!r}"
        return {"ok": True, "runtime_generation": 4,
                "capacity_authority": _go_section(False, generation=4),
                "controllers": {"staging": {
                    "target_capacity_overrides": [{
                        "target_key": target, "limit": 3,
                        "remaining_seconds": 55.0}]}},
                "global_admission_draining": False, **identity}

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert _run(["capacity", "override", "--target-key", target,
                 "--model", "test-model", "--limit", "3",
                 "--ttl-seconds", "60", "--reason", "probe"]) == 0
    out = capsys.readouterr().out
    assert "Capacity target override set to 3" in out
    assert "Capacity authority: go" in out


def test_capacity_freeze_labels_serving_authority(monkeypatch, capsys):
    _install_dual(monkeypatch, operator_cli._PythonOperatorAuthority("python"),
                   operator_cli._GoOperatorAuthority())
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    frozen = {"value": False}
    identity = {"control_peer_pid": 123,
                "deployment_identity": {"release_id": "test"}}

    def control(command, arguments=None, **kwargs):
        args = arguments or {}
        if command == "status":
            return {"ok": True, "runtime_generation": 7,
                    "capacity_authority": _go_section(False, generation=7),
                    "controllers": {"staging": {
                        "adaptive_frozen": frozen["value"],
                        "target_capacity_overrides": []}},
                    **identity}
        if command == "capacity_freeze":
            frozen["value"] = args["frozen"]
            return {"ok": True, "runtime_generation": 7,
                    "partial_success": False, "audit_persisted": True,
                    **identity}
        raise AssertionError(f"unexpected control command {command!r}")

    monkeypatch.setattr(operator_cli, "_control_request", control)
    assert _run(["capacity", "freeze", "--reason", "probe"]) == 0
    out = capsys.readouterr().out
    assert "Adaptive capacity is frozen." in out
    assert "Capacity authority: go" in out
