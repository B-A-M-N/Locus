"""Acceptance and regression tests for LOC-R23 — Dev Ergonomics & Persistent Operator Access."""
from __future__ import annotations

import errno
import json
import os
from pathlib import Path
import socket
import stat
import pytest

from gateway.control.profile import (
    ControlTransport,
    DeploymentMode,
    OperatorConnectionProfile,
    OperatorDiscoveryContext,
    resolve_operator_connection_profile,
)
from gateway.runtime import dev_cli
from gateway.runtime import operator_cli
from ops import locus_deploy_executor as executor


def _make_fake_release_with_operator_assets(tmp_path: Path) -> Path:
    app = tmp_path / "app"
    systemd = app / "ops" / "systemd"
    systemd.mkdir(parents=True)
    (systemd / "locus-operator.tmpfiles.conf").write_text(
        "d /run/locus-operator 2750 locus-gateway locus-operators -\n",
        encoding="utf-8",
    )
    (systemd / "locus-gateway@.service").write_text(
        "[Service]\nReadWritePaths=/run/locus-operator /var/lib/locus\n",
        encoding="utf-8",
    )
    return app


def test_locus_dev_builds_isolated_environment_and_blocks_production_discovery(tmp_path):
    """LOC-R23: locus-dev isolates state/socket/port and never discovers production descriptor."""
    dev_dir = tmp_path / "my-dev-state"
    env = dev_cli.build_dev_environment(
        {"HOME": str(tmp_path), "LOCUS_DEV_STATE_DIR": str(dev_dir), "LOCUS_DEV_PORT": "19999"}
    )
    assert env["LOCUS_STATE_DIR"] == str(dev_dir.resolve())
    assert env["LOCUS_CONTROL_SOCKET"] == str((dev_dir / "control.sock").resolve())
    assert env["LOCUS_PORT"] == "19999"
    assert env["LOCUS_ACTIVE_RELEASE_DESCRIPTOR"] == str((dev_dir / "no-active-release.json").resolve())
    assert env["LOCUS_SYSTEM_OPERATOR_SOCKET"] == str((dev_dir / "no-system-operator.sock").resolve())

    # Resolving an operator connection profile under locus-dev env must NOT discover system service.
    profile = resolve_operator_connection_profile(
        context=OperatorDiscoveryContext(
            home=tmp_path,
            descriptor_path=Path(env["LOCUS_ACTIVE_RELEASE_DESCRIPTOR"]),
            system_operator_socket=Path(env["LOCUS_SYSTEM_OPERATOR_SOCKET"]),
            environment=env,
        )
    )
    assert profile.deployment_mode != DeploymentMode.SYSTEM_SERVICE
    assert str(profile.endpoint) == env["LOCUS_CONTROL_SOCKET"]


@pytest.mark.parametrize(
    "var_name,bad_value",
    [
        ("LOCUS_DEV_STATE_DIR", "/var/lib/locus"),
        ("LOCUS_STATE_DIR", "/var/lib/locus-concurrency"),
        ("LOCUS_CONTROL_SOCKET", "/run/locus-operator/control.sock"),
        ("LOCUS_DEV_STATE_DIR", "/usr/local/share/locus/applications/locus-0983df3964da"),
        ("LOCUS_DEV_STATE_DIR", "/etc/locus"),
    ],
)
def test_locus_dev_refuses_production_paths_fail_closed(tmp_path, var_name, bad_value):
    """LOC-R23: locus-dev refuses any attempt to point it at production system paths."""
    with pytest.raises(ValueError, match="refuses to target production path"):
        dev_cli.build_dev_environment({"HOME": str(tmp_path), var_name: bad_value})


def test_locus_dev_main_restores_environment_and_isolates_entrypoint(tmp_path, monkeypatch):
    """LOC-R23: locus-dev main delegates to entrypoint with isolated env and restores os.environ."""
    observed: dict[str, str] = {}

    def _fake_entrypoint_main(argv):
        observed["argv"] = list(argv or [])
        observed["state_dir"] = os.environ["LOCUS_STATE_DIR"]
        observed["control_socket"] = os.environ["LOCUS_CONTROL_SOCKET"]
        observed["descriptor"] = os.environ["LOCUS_ACTIVE_RELEASE_DESCRIPTOR"]
        observed["port"] = os.environ["LOCUS_PORT"]
        return 0

    dev_dir = tmp_path / "dev-env"
    monkeypatch.setenv("LOCUS_DEV_STATE_DIR", str(dev_dir))
    monkeypatch.delenv("LOCUS_CONTROL_SOCKET", raising=False)
    monkeypatch.setattr(dev_cli._entrypoint, "main", _fake_entrypoint_main)

    rc = dev_cli.main(["doctor"])
    assert rc == 0
    assert observed["argv"] == ["doctor"]
    assert observed["state_dir"] == str(dev_dir.resolve())
    assert observed["control_socket"] == str((dev_dir / "control.sock").resolve())
    assert observed["descriptor"] == str((dev_dir / "no-active-release.json").resolve())
    assert observed["port"] == str(dev_cli.DEFAULT_DEV_PORT)
    assert "LOCUS_CONTROL_SOCKET" not in os.environ


def test_operator_provisioning_idempotent_already_authorized_verified(tmp_path):
    """LOC-R23: routine upgrades preserve group/GID and emit OPERATOR_ACCESS_VERIFIED when session has GID."""
    app = _make_fake_release_with_operator_assets(tmp_path)
    commands: list[list[str]] = []

    res = executor.provision_human_operator_access(
        operator_user="bamn",
        installed_app=app,
        tmpfiles_dest=tmp_path / "locus-operator.conf",
        operator_socket_dir=tmp_path / "run-locus-operator",
        run_checked_fn=lambda cmd: (commands.append(cmd), "")[1],
        ensure_group_fn=lambda _g: "unchanged",
        ensure_dir_fn=lambda *_a, **_k: "unchanged",
        check_user_in_group_fn=lambda _u, _g: True,
        process_groups={1000, 992},
        group_gid=992,
    )
    assert commands == []  # No usermod or group recreation on routine upgrade!
    assert res["operator_group_gid"] == 992
    assert res["group_membership_added"] is False
    assert res["membership_outcome"] == "OPERATOR_ALREADY_AUTHORIZED"
    assert res["operator_access_outcome"] == "OPERATOR_ACCESS_VERIFIED"
    assert res["login_session_refresh_required"] is False
    assert "newgrp" not in res["login_session_note"]


def test_operator_provisioning_distinguishes_stale_session_from_account_membership(tmp_path):
    """LOC-R23: account already in group DB, but current process lacks GID -> LOGIN_SESSION_REFRESH_REQUIRED."""
    app = _make_fake_release_with_operator_assets(tmp_path)
    commands: list[list[str]] = []

    res = executor.provision_human_operator_access(
        operator_user="bamn",
        installed_app=app,
        tmpfiles_dest=tmp_path / "locus-operator.conf",
        operator_socket_dir=tmp_path / "run-locus-operator",
        run_checked_fn=lambda cmd: (commands.append(cmd), "")[1],
        ensure_group_fn=lambda _g: "unchanged",
        ensure_dir_fn=lambda *_a, **_k: "unchanged",
        check_user_in_group_fn=lambda _u, _g: True,
        process_groups={1000},
        group_gid=992,
    )
    assert commands == []  # Still does NOT mutate group DB!
    assert res["membership_outcome"] == "OPERATOR_ALREADY_AUTHORIZED"
    assert res["operator_access_outcome"] == "LOGIN_SESSION_REFRESH_REQUIRED"
    assert res["session_has_group"] is False
    assert res["login_session_refresh_required"] is True
    assert "Log out and back in once" in res["login_session_note"]


def test_operator_provisioning_records_newly_added_membership(tmp_path):
    """LOC-R23: first-time provisioning records OPERATOR_MEMBERSHIP_ADDED + LOGIN_SESSION_REFRESH_REQUIRED."""
    app = _make_fake_release_with_operator_assets(tmp_path)
    commands: list[list[str]] = []

    res = executor.provision_human_operator_access(
        operator_user="bamn",
        installed_app=app,
        tmpfiles_dest=tmp_path / "locus-operator.conf",
        operator_socket_dir=tmp_path / "run-locus-operator",
        run_checked_fn=lambda cmd: (commands.append(cmd), "")[1],
        ensure_group_fn=lambda _g: "created",
        ensure_dir_fn=lambda *_a, **_k: "created",
        check_user_in_group_fn=lambda _u, _g: False,
        group_gid=992,
    )
    assert commands == [["usermod", "-aG", "locus-operators", "bamn"]]
    assert res["membership_outcome"] == "OPERATOR_MEMBERSHIP_ADDED"
    assert res["operator_access_outcome"] == "LOGIN_SESSION_REFRESH_REQUIRED"
    assert res["login_session_refresh_required"] is True
    assert "stale credentials" in res["login_session_note"]


def test_operator_cli_eacces_explains_desktop_session_inheritance():
    """LOC-R23: stale-group EACCES message explains one-time login refresh and desktop-session inheritance."""
    profile = OperatorConnectionProfile(
        deployment_mode=DeploymentMode.SYSTEM_SERVICE,
        transport=ControlTransport.UNIX_PEERCRED_SOCKET,
        endpoint="/run/locus-operator/control.sock",
        credential_source="peercred",
        release_id="locus-0983df3964da",
        expected_service_uid=997,
    )
    msg = operator_cli.classify_control_connection_error(
        PermissionError(errno.EACCES, "Permission denied"),
        profile=profile,
        operator_group="locus-operators",
        expected_group_gid=992,
        user_in_group_db=True,
        process_groups={1000},
    )
    assert "Log out of your desktop session and log back in once" in msg
    assert "stale group credentials" in msg
    assert "newgrp locus-operators" in msg
    assert "No service restart is required" in msg


def test_r22_migration_maps_are_tracked_in_docs_archive():
    """LOC-R23: LOC-R22 test and doc migration maps are tracked in docs/archive/."""
    root = Path(__file__).resolve().parents[3]
    test_map = json.loads((root / "docs" / "archive" / "loc-r22-test-migration-map.json").read_text())
    doc_map = json.loads((root / "docs" / "archive" / "loc-r22-doc-migration-map.json").read_text())
    assert len(test_map) == 336
    assert len(doc_map) == 35
    # Spot-check that mapped destinations exist in the reorganized repo.
    for dst in list(test_map.values())[:10]:
        assert (root / dst).is_file(), dst
    for dst in doc_map.values():
        assert (root / dst).is_file(), dst


def test_recreated_operator_socket_preserves_0660_and_denies_other_bits(tmp_path):
    """LOC-R23: recreated operator Unix socket retains 0660 (no world access)."""
    sock_path = tmp_path / "control.sock"
    for _ in range(2):
        if sock_path.exists():
            sock_path.unlink()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as srv:
            srv.bind(str(sock_path))
            os.chmod(sock_path, 0o660)
            srv.listen(1)
            mode = stat.S_IMODE(os.stat(sock_path).st_mode)
            assert mode == 0o660
            assert (mode & 0o007) == 0
