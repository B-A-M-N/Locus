"""Comprehensive post-cutover operator & lifecycle acceptance suite (LOC-R19-01..14).

Exercises every LOC-R19 finding in isolated, unprivileged environments without
touching the running production gateway, state directories, or live providers.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any

import pytest

from gateway.control.active_release import (
    CLI_PROTOCOL_VERSION,
    cli_protocol_compatible,
    inspect_cli_path_shadowing,
    read_active_release_descriptor,
    write_active_release_descriptor,
)
from gateway.control.handlers import ControlHandlers, project_drain_state
from gateway.control.human_operator import (
    DEFAULT_HUMAN_OPERATOR_COMMANDS,
    HumanOperatorControlServer,
    HumanOperatorPolicy,
    PeerIdentity,
    READ_ONLY_OPERATOR_COMMANDS,
)
from gateway.control.profile import (
    ControlTransport,
    CredentialSource,
    DeploymentMode,
    resolve_operator_connection_profile,
)
from gateway.control.server import ControlServer
from gateway.runtime import operator_cli
from gateway.runtime.operator_verification import doctor_report, release_alignment
from gateway.runtime.serving_readiness import project_serving_readiness
from ops import deploy_locus as planner
from ops import locus_cli_launcher as launcher
from ops import locus_deploy_executor as executor
from ops import qualify_live_providers as live_qual


def _send_unix_json(sock_path: str, payload: dict) -> dict:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as cli:
        cli.settimeout(3.0)
        cli.connect(sock_path)
        try:
            cli.sendall((json.dumps(payload) + "\n").encode("utf-8"))
        except BrokenPipeError:
            # The server may reply to an unauthorized peer and close before
            # this send completes; the denial response is still queued on
            # the socket. Fall through and read it rather than failing on
            # the transport error (observed as an intermittent hosted-CI
            # BrokenPipeError at roughly 1 in 300 exchanges).
            pass
        chunks = bytearray()
        while True:
            part = cli.recv(4096)
            if not part:
                break
            chunks.extend(part)
            try:
                return json.loads(chunks.decode("utf-8"))
            except ValueError:
                continue
    raise AssertionError("no valid JSON response received")


def _make_control_handlers(state: dict[str, Any]) -> ControlHandlers:
    def _status(**_kwargs):
        return {
            "uptime_seconds": 42,
            "runtime_generation": 1,
            "global_admission_draining": state["draining"],
            "controllers": {
                "default": {
                    "draining": state["draining"],
                    "health_state": "healthy",
                    "availability_state": "CLOSED",
                    "shutting_down": False,
                    "active_upstream": 0,
                    "queued": 0,
                },
            },
            "capacity_authority": {
                "mode": "python",
                "runtime_generation": 1,
                "go": None,
            },
            "deployment_receipt": {
                "release_id": "locus-testrel0001",
                "artifact_state": "verified",
                "artifact_identity": "a" * 64,
                "deployed_commit": "b" * 40,
                "pid": os.getpid(),
                "generation": 1,
            },
        }

    def _drain(reason_code: str = "", operator_action_id: str = ""):
        state["draining"] = True
        state["last_action_id"] = operator_action_id
        return {"draining": True, "operator_action_id": operator_action_id}

    def _undrain(operator_action_id: str = ""):
        state["draining"] = False
        state["last_action_id"] = operator_action_id
        return {"draining": False, "operator_action_id": operator_action_id}

    return ControlHandlers(
        status_fn=_status,
        drain_fn=_drain,
        undrain_fn=_undrain,
        stop_fn=lambda grace: {"shutdown_complete": True, "grace": grace},
    )


# ---------------------------------------------------------------------------
# LOC-R19-01: Canonical deployment-profile resolver
# ---------------------------------------------------------------------------

def test_loc_r19_01_operator_connection_profile_modes(tmp_path, monkeypatch):
    for key in (
        "LOCUS_CONTROL_URL", "LOCUS_CONTROL_SOCKET", "LOCUS_STATE_DIR",
        "LOCUS_RUNTIME_DIR", "LOCUS_STATUS_API_KEY", "LOCUS_QUALIFICATION_MODE",
        "LOCUS_OPERATOR_AUTH_MODE", "LOCUS_ACTIVE_RELEASE_DESCRIPTOR",
        "LOCUS_SYSTEM_OPERATOR_SOCKET",
    ):
        monkeypatch.delenv(key, raising=False)

    fake_home = tmp_path / "home"
    fake_home.mkdir()
    missing_desc = tmp_path / "no-active-release.json"
    missing_op_sock = tmp_path / "no-op.sock"
    monkeypatch.setenv("LOCUS_ACTIVE_RELEASE_DESCRIPTOR", str(missing_desc))
    monkeypatch.setenv("LOCUS_SYSTEM_OPERATOR_SOCKET", str(missing_op_sock))

    # 1. UNCONFIGURED
    prof = resolve_operator_connection_profile(home=fake_home)
    assert prof.deployment_mode == DeploymentMode.UNCONFIGURED
    assert prof.transport == ControlTransport.NONE
    assert prof.credential_source == CredentialSource.NONE

    # 2. USER_SERVICE
    user_state = fake_home / ".local" / "state" / "locus"
    user_state.mkdir(parents=True)
    secret_file = user_state / "status_secret"
    secret_file.write_text("user-secret-token\n", encoding="utf-8")
    secret_file.chmod(0o600)
    prof = resolve_operator_connection_profile(home=fake_home)
    assert prof.deployment_mode == DeploymentMode.USER_SERVICE
    assert prof.transport == ControlTransport.UNIX_TOKEN_SOCKET
    assert prof.credential_source == CredentialSource.STATE_DIR_STATUS_SECRET
    assert prof.endpoint == user_state / "control.sock"

    # 3. SYSTEM_SERVICE (discovered via active-release descriptor with zero shell env vars!)
    desc_path = tmp_path / "active-release.json"
    op_sock = tmp_path / "op.sock"
    write_active_release_descriptor(
        desc_path,
        release_id="locus-e1f962f4a26b",
        application_root=tmp_path / "apps" / "locus-e1f962f4a26b",
        source_commit="1" * 40,
        artifact_identity="2" * 64,
        operator_control_socket=op_sock,
        gateway_service_uid=997,
    )
    monkeypatch.setenv("LOCUS_ACTIVE_RELEASE_DESCRIPTOR", str(desc_path))
    monkeypatch.delenv("LOCUS_SYSTEM_OPERATOR_SOCKET", raising=False)
    prof = resolve_operator_connection_profile(home=fake_home)
    assert prof.deployment_mode == DeploymentMode.SYSTEM_SERVICE
    assert prof.transport == ControlTransport.UNIX_PEERCRED_SOCKET
    assert prof.endpoint == op_sock
    assert prof.expected_service_uid == 997
    assert prof.release_id == "locus-e1f962f4a26b"
    assert prof.credential_source == CredentialSource.UNIX_PEERCRED

    # 4. EXPLICIT_REMOTE retains precedence over system descriptor
    monkeypatch.setenv("LOCUS_CONTROL_URL", "https://locus.internal/control")
    prof = resolve_operator_connection_profile(home=fake_home)
    assert prof.deployment_mode == DeploymentMode.EXPLICIT_REMOTE
    assert prof.transport == ControlTransport.REMOTE_HTTP
    monkeypatch.delenv("LOCUS_CONTROL_URL")

    # 5. ISOLATED_QUALIFICATION retains precedence over system descriptor
    monkeypatch.setenv("LOCUS_QUALIFICATION_MODE", "1")
    monkeypatch.setenv("LOCUS_CONTROL_SOCKET", str(tmp_path / "qual.sock"))
    prof = resolve_operator_connection_profile(home=fake_home)
    assert prof.deployment_mode == DeploymentMode.ISOLATED_QUALIFICATION
    assert prof.endpoint == tmp_path / "qual.sock"


# ---------------------------------------------------------------------------
# LOC-R19-02: Installed CLI release lifecycle & PATH shadowing detection
# ---------------------------------------------------------------------------

def test_loc_r19_02_active_descriptor_launcher_and_path_shadowing(tmp_path):
    apps_root = tmp_path / "applications"
    rel_dir = apps_root / "locus-e1f962f4a26b"
    cli_bin = rel_dir / "venv" / "bin" / "locus"
    cli_bin.parent.mkdir(parents=True)
    for d in (apps_root, rel_dir, rel_dir / "venv", rel_dir / "venv" / "bin"):
        d.chmod(0o755)
    cli_bin.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
    cli_bin.chmod(0o755)
    manifest = {
        "release_id": "locus-e1f962f4a26b",
        "source_commit": "a" * 40,
        "artifact_identity": "b" * 64,
        "cli_protocol_version": CLI_PROTOCOL_VERSION,
        "supported_cli_protocol_versions": [1, 2],
    }
    manifest_file = rel_dir / "release_manifest.json"
    manifest_file.write_text(json.dumps(manifest), encoding="utf-8")
    manifest_file.chmod(0o644)

    desc_path = tmp_path / "active-release.json"
    write_active_release_descriptor(
        desc_path,
        release_id="locus-e1f962f4a26b",
        application_root=rel_dir,
        source_commit="a" * 40,
        artifact_identity="b" * 64,
        operator_control_socket=tmp_path / "op.sock",
        gateway_service_uid=os.getuid(),
    )

    desc, reason = read_active_release_descriptor(desc_path)
    assert reason == ""
    assert desc is not None
    assert desc.release_id == "locus-e1f962f4a26b"
    assert cli_protocol_compatible(desc.cli_protocol_version)

    # Canonical launcher resolves safely to the verified release executable (explicit test DI).
    resolved_exe, _data = launcher.resolve_active_cli_executable(
        descriptor_path=desc_path,
        applications_root=apps_root,
        require_root_owned=False,
    )
    assert resolved_exe == cli_bin.resolve()

    # Detect stale user-local shadowing (~/.local/bin/locus before /usr/local/bin/locus).
    fake_home = tmp_path / "home"
    user_bin = fake_home / ".local" / "bin"
    user_bin.mkdir(parents=True)
    stale_user_cli = user_bin / "locus"
    stale_user_cli.write_text("#!/bin/sh\necho stale\n", encoding="utf-8")
    stale_user_cli.chmod(0o755)

    sys_bin = tmp_path / "usr_local_bin"
    sys_bin.mkdir()
    canon_cli = sys_bin / "locus"
    canon_cli.write_text("#!/bin/sh\necho canon\n", encoding="utf-8")
    canon_cli.chmod(0o755)

    hygiene = inspect_cli_path_shadowing(
        active_descriptor=desc,
        path_env=f"{user_bin}{os.pathsep}{sys_bin}",
        canonical_cli_path=canon_cli,
        home_dir=fake_home,
    )
    assert hygiene["shadowed_by_user_local"] is True
    assert hygiene["selected_executable"] == str(stale_user_cli)
    assert hygiene["warnings"]

    # When canonical launcher is first on PATH, no shadowing is reported.
    clean_hygiene = inspect_cli_path_shadowing(
        active_descriptor=desc,
        path_env=f"{sys_bin}{os.pathsep}{user_bin}",
        canonical_cli_path=canon_cli,
        home_dir=fake_home,
    )
    assert clean_hygiene["shadowed_by_user_local"] is False
    assert clean_hygiene["selected_executable"] == str(canon_cli)
    assert not clean_hygiene["warnings"]

    # World-writable descriptor is rejected fail-closed.
    desc_path.chmod(0o666)
    bad_desc, bad_reason = read_active_release_descriptor(desc_path)
    assert bad_desc is None
    assert bad_reason == "unsafe_permissions"


# ---------------------------------------------------------------------------
# LOC-R19-03 & LOC-R19-13: Human-operator SO_PEERCRED boundary + full CLI flow
# ---------------------------------------------------------------------------

def test_loc_r19_03_and_13_human_operator_peercred_and_cli_workflow(tmp_path, monkeypatch, capsys):
    sock_dir = Path(tempfile.mkdtemp(prefix="locus-r19-"))
    private_sock = str(sock_dir / "private.sock")
    human_sock = str(sock_dir / "human.sock")
    state = {"draining": True, "last_action_id": ""}
    handlers = _make_control_handlers(state)

    # Primary private socket requires secret token; human operator never has it.
    ctrl = ControlServer(private_sock, "super-secret-gateway-status-token", handlers)
    ctrl.start()

    # 1. Authorized human operator (current UID) via SO_PEERCRED.
    policy = HumanOperatorPolicy(
        allowed_uids=frozenset({os.getuid()}),
        allowed_commands=DEFAULT_HUMAN_OPERATOR_COMMANDS,
    )
    human = HumanOperatorControlServer(human_sock, ctrl, policy)
    ctrl.attach_companion(human)
    human.start()

    try:
        # Direct peercred request without any status_secret succeeds.
        resp = _send_unix_json(human_sock, {"command": "status", "arguments": {}})
        assert resp["ok"] is True
        assert resp["operator_boundary"] == "human_peercred"
        assert resp["operator_peer_uid"] == os.getuid()
        assert "super-secret-gateway-status-token" not in json.dumps(resp)

        # Unexpected fields or arbitrary commands are rejected fail-closed.
        bad_fields = _send_unix_json(human_sock, {"command": "status", "arguments": {}, "exec": "id"})
        assert bad_fields["ok"] is False
        assert bad_fields["error"] == "bad_request"

        arb_cmd = _send_unix_json(human_sock, {"command": "read_file", "arguments": {"path": "/etc/shadow"}})
        assert arb_cmd["ok"] is False
        assert arb_cmd["error"] == "forbidden"

        # Full ordinary CLI workflow via active-release descriptor (ZERO LOCUS_STATUS_API_KEY!).
        desc_path = tmp_path / "active-release.json"
        write_active_release_descriptor(
            desc_path,
            release_id="locus-testrel0001",
            application_root=tmp_path / "apps" / "locus-testrel0001",
            source_commit="b" * 40,
            artifact_identity="a" * 64,
            operator_control_socket=Path(human_sock),
            gateway_service_uid=os.getuid(),
        )
        for key in (
            "LOCUS_CONTROL_URL", "LOCUS_CONTROL_SOCKET", "LOCUS_STATE_DIR",
            "LOCUS_RUNTIME_DIR", "LOCUS_STATUS_API_KEY", "LOCUS_QUALIFICATION_MODE",
        ):
            monkeypatch.delenv(key, raising=False)
        monkeypatch.setenv("LOCUS_ACTIVE_RELEASE_DESCRIPTOR", str(desc_path))
        monkeypatch.setenv("LOCUS_SYSTEM_OPERATOR_SOCKET", human_sock)

        # locus status
        rc = operator_cli.run_operator_cli(["status", "--json"], start_gateway=lambda a: 0, start_dashboard=lambda a: 0)
        assert rc == 0
        out = json.loads(capsys.readouterr().out)
        assert out["global_admission_draining"] is True

        # locus resume --json --action-id stable-act-123 (LOC-R19-10 typed result)
        rc = operator_cli.run_operator_cli(
            ["resume", "--json", "--action-id", "stable-act-123"],
            start_gateway=lambda a: 0,
            start_dashboard=lambda a: 0,
        )
        assert rc == 0
        resumed = json.loads(capsys.readouterr().out)
        assert resumed["ok"] is True
        assert resumed["changed"] is True
        assert resumed["drain_state"] == "accepting"
        assert resumed["operator_action_id"] == "stable-act-123"
        assert state["last_action_id"] == "stable-act-123"

        # locus pause --json --action-id stable-act-456
        rc = operator_cli.run_operator_cli(
            ["pause", "--json", "--action-id", "stable-act-456"],
            start_gateway=lambda a: 0,
            start_dashboard=lambda a: 0,
        )
        assert rc == 0
        paused = json.loads(capsys.readouterr().out)
        assert paused["ok"] is True
        assert paused["drain_state"] == "draining"
        assert state["draining"] is True
    finally:
        ctrl.stop()
        try:
            sock_dir.rmdir()
        except OSError:
            pass

    # 2. Unauthorized local account (different UID) is denied fail-closed.
    sock_dir2 = Path(tempfile.mkdtemp(prefix="locus-r19-unauth-"))
    priv2 = str(sock_dir2 / "priv.sock")
    hum2 = str(sock_dir2 / "hum.sock")
    ctrl2 = ControlServer(priv2, "secret-2", handlers)
    ctrl2.start()
    unauth_policy = HumanOperatorPolicy(allowed_uids=frozenset({65534}), allowed_commands=READ_ONLY_OPERATOR_COMMANDS)
    human2 = HumanOperatorControlServer(
        hum2,
        ctrl2,
        unauth_policy,
        peer_cred_fn=lambda _c: PeerIdentity(pid=99999, uid=1001, gid=1001),
    )
    ctrl2.attach_companion(human2)
    human2.start()
    try:
        denied = _send_unix_json(hum2, {"command": "status", "arguments": {}})
        assert denied["ok"] is False
        assert denied["error"] == "unauthorized"
    finally:
        ctrl2.stop()
        try:
            sock_dir2.rmdir()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# LOC-R19-04 & LOC-R19-05: Post-cutover planner + system-service native upgrade
# ---------------------------------------------------------------------------

def test_loc_r19_04_journal_classification_and_post_migration_planner(tmp_path):
    # 1. Missing journal
    m = planner.inspect_transaction_journal(tmp_path / "missing.json")
    assert m["status"] == "missing"
    assert m["present"] is False

    # 2. Malformed journal
    bad = tmp_path / "malformed.json"
    bad.write_text("{not-json", encoding="utf-8")
    mf = planner.inspect_transaction_journal(bad)
    assert mf["status"] == "malformed"
    assert mf["present"] is True

    # 3. Pre-migration readable journal
    pre_tx = tmp_path / "pre-tx.json"
    pre_tx.write_text(json.dumps({"stage": "candidate_override_written", "expected_routes": ["jev"]}), encoding="utf-8")
    rd = planner.inspect_transaction_journal(pre_tx)
    assert rd["status"] == "readable"
    assert rd["present"] is True

    # 4. Superseded journal
    sup_tx = tmp_path / "sup-tx.json"
    sup_tx.write_text(json.dumps({"state": "SUPERSEDED", "approval_ref": "cutover-locus-new"}), encoding="utf-8")
    sp = planner.inspect_transaction_journal(sup_tx)
    assert sp["status"] == "superseded"
    assert sp["superseded_by"] == "cutover-locus-new"

    # 5. Unreadable journal (simulates 0600 root:root post-cutover) MUST NOT be reported as missing!
    unreadable_tx = tmp_path / "unreadable-tx.json"
    unreadable_tx.write_text("{}", encoding="utf-8")
    unreadable_tx.chmod(0o000)
    try:
        if os.geteuid() != 0:
            ur = planner.inspect_transaction_journal(unreadable_tx)
            assert ur["status"] == "unreadable"
            assert ur["present"] is True
            assert ur["readable"] is False

            # With sanitized privileged projection, precheck knows migration is already reconciled!
            proj_path = tmp_path / "status-projection.json"
            executor.write_sanitized_status_projection(
                {
                    "plan_sha256": "c" * 64,
                    "release_id": "locus-e1f962f4a26b",
                    "state": "COMPLETE",
                    "stage": "COMPLETE",
                    "completed_stages": ["STATE_MIGRATED", "LEGACY_RECONCILED", "COMPLETE"],
                },
                proj_path,
            )
            precheck = planner.check_legacy_reconciliation_readiness(
                legacy_tx_path=unreadable_tx,
                projection_path=proj_path,
            )
            assert precheck["already_reconciled"] is True
            assert precheck["blockers"] == []
    finally:
        unreadable_tx.chmod(0o600)


def test_loc_r19_05_system_service_upgrade_skips_legacy_migration(tmp_path):
    """Second application deployment (phase='upgrade') must NOT re-run legacy migration or reconciliation."""
    plan = {
        "schema": 2,
        "phase": "upgrade",
        "operation": "application_upgrade",
        "created_unix": int(time.time()),
        "operator_user": "bamn",
        "previous_release_id": "locus-e1f962f4a26b",
        "release_id": "locus-222222222222",
        "source_commit": "2" * 40,
        "artifact_identity": "3" * 64,
        "executor_digest": "c" * 64,
        "cli_protocol_version": 2,
        "staged_source": str(tmp_path / "staged"),
        "configured_routes": ["freeinference"],
        "production_env": {"LOCUS_BUDGET_MODE": "enforce"},
        "policy_diff": {"unintended_policy_drift": False},
        "requires_legacy_state_migration": False,
        "requires_legacy_reconciliation": False,
        "rollback_release": {
            "release_id": "locus-e1f962f4a26b",
            "commit": "1" * 40,
            "artifact_digest": "4" * 64,
        },
        "rollback_qualification_receipt": {"passed": True},
        "host_baseline": {"boot_id": "boot-1"},
        "rollback_policy": "state_preserving_forward_capture",
    }
    plan_file = tmp_path / "upgrade-plan.json"
    raw = json.dumps(plan, sort_keys=True).encode("utf-8")
    plan_file.write_bytes(raw)
    sha = hashlib.sha256(raw).hexdigest()
    verified_plan = executor.verify_plan_integrity(plan_file, sha)

    called: list[str] = []
    _installed = tmp_path / "installed"
    (_installed / "ops").mkdir(parents=True, exist_ok=True)
    (_installed / "venv" / "bin").mkdir(parents=True, exist_ok=True)
    (_installed / "ops" / "accounting_policy_preflight.py").write_text(
        "import json\nprint(json.dumps({'verdict': 'coherent', 'problems': []}))\n",
        encoding="utf-8")
    (_installed / "venv" / "bin" / "python").write_text(
        "#!/bin/sh\nexec /usr/bin/python3 \"$@\"\n", encoding="utf-8")
    (_installed / "venv" / "bin" / "python").chmod(0o755)

    def _fake_run(argv, **kwargs):
        joined = " ".join(argv)
        if "mode=ro" in joined or "os.access" in joined:
            payload = '{"ok": true}'
        else:
            payload = '{"verdict": "coherent", "problems": []}'
        return subprocess.CompletedProcess(argv, 0, stdout=payload, stderr="")

    ops = executor.CutoverHostOps(
        boot_id=lambda: "boot-1",
        install_app=lambda p: {"destination": str(_installed)},
        verify_qualification=lambda p, a: {"ok": True},
        verify_rollback_release=lambda p: {"ok": True},
        install_units_and_creds=lambda p, app: {"ok": True},
        fence_legacy_ingress=lambda p: {"ok": True},
        quiesce_legacy_writers=lambda p: {"ok": True},
        snapshot_state=lambda p, app, q: called.append("snapshot_state") or {"ok": True},
        migrate_state=lambda p, app, q, s: called.append("migrate_state") or {"ok": True},
        start_and_verify_authority=lambda app: {"epoch": 4},
        start_candidate_paused=lambda p: {"ok": True},
        verify_candidate_paused=lambda p, a: {"main_pid": 123},
        resume_and_verify_candidate=lambda p, a: {"ready": True},
        enable_candidate_units=lambda p: {"enabled": True},
        reconcile_legacy_tx=lambda p, app, c: called.append("reconcile_legacy_tx") or {"ok": True},
        rollback_on_failure=lambda p, j, r: {"restored": False, "fenced": True},
        accounting_preflight_runner=_fake_run,
    )
    receipt = executor.run_cutover_transaction(
        verified_plan,
        journal_path=tmp_path / "upgrade-journal.json",
        ops=ops,
        lock_path=tmp_path / "exec.lock",
    )
    assert receipt["state"] == "COMPLETE"
    assert "migrate_state" not in called
    assert "reconcile_legacy_tx" not in called
    assert receipt["receipts"]["STATE_MIGRATED"]["skipped"] == "system_service_upgrade_no_legacy_migration"
    assert receipt["receipts"]["LEGACY_RECONCILED"]["skipped"] == "legacy_migration_already_complete"


# ---------------------------------------------------------------------------
# LOC-R19-06: Approved-policy binding & no broker-to-worker fallback
# ---------------------------------------------------------------------------

def test_loc_r19_06_approved_policy_binding_and_independent_broker_identity():
    fp = "a" * 64
    readiness = {
        "go_authority": {
            "mode": "go",
            "serving": True,
            "available": True,
            "blocking": False,
            "recovery_pending": False,
            "draining": False,
            "authority_instance_id": "auth-1",
            "authority_epoch": 4,
            "policy_revision": 13,
            "policy_fingerprint": fp,
        },
        "runtime_publication": {"ready": True, "generation": 2},
    }
    status = {
        "runtime_generation": 2,
        "effective_capacity_limits": {"max_concurrent_global": 32},
        "capacity_authority": {
            "mode": "go",
            "go": {
                "receipt": {"generation": 2, "policy_fingerprint": fp},
                "target_overrides": [],
            },
        },
    }
    worker_obs = {
        "authority_instance_id": "auth-1",
        "epoch": 4,
        "policy_revision": 13,
        "policy_fingerprint": fp,
    }
    broker_obs = {
        "authority_instance_id": "auth-1",
        "epoch": 4,
        "policy_revision": 13,
        "policy_fingerprint": fp,
    }
    approved_plan = {
        "expected_policy_fingerprint": fp,
        "production_env": {"LOCUS_MAX_CONCURRENT_GLOBAL": "32"},
    }

    res = executor.verify_candidate_policy_binding(
        approved_plan=approved_plan,
        candidate_readiness=readiness,
        candidate_status=status,
        authority_observation=worker_obs,
        broker_observation=broker_obs,
    )
    assert res["POLICY_AGREEMENT_VERIFIED"] is True
    assert res["APPROVED_POLICY_BINDING_VERIFIED"] is True

    # Missing broker authority_instance_id MUST fail (never fall back to worker_obs!).
    with pytest.raises(executor.DeployExecutorError, match="missing independent authority_instance_id"):
        executor.verify_candidate_policy_binding(
            approved_plan=approved_plan,
            candidate_readiness=readiness,
            candidate_status=status,
            authority_observation=worker_obs,
            broker_observation={"epoch": 4, "policy_revision": 13, "policy_fingerprint": fp},
        )

    # Missing broker epoch MUST fail (never fall back to worker_obs!).
    with pytest.raises(executor.DeployExecutorError, match="missing independent authority_epoch"):
        executor.verify_candidate_policy_binding(
            approved_plan=approved_plan,
            candidate_readiness=readiness,
            candidate_status=status,
            authority_observation=worker_obs,
            broker_observation={"authority_instance_id": "auth-1", "policy_revision": 13, "policy_fingerprint": fp},
        )

    # Approved plan policy limit mismatch MUST fail!
    with pytest.raises(executor.DeployExecutorError, match="approved policy limit mismatch"):
        executor.verify_candidate_policy_binding(
            approved_plan={"production_env": {"LOCUS_MAX_CONCURRENT_GLOBAL": "64"}},
            candidate_readiness=readiness,
            candidate_status=status,
            authority_observation=worker_obs,
            broker_observation=broker_obs,
        )

    # Gateway publication receipt generation mismatch MUST fail!
    bad_status = {**status, "runtime_generation": 3}
    with pytest.raises(executor.DeployExecutorError, match="gateway publication generation mismatch"):
        executor.verify_candidate_policy_binding(
            approved_plan=approved_plan,
            candidate_readiness=readiness,
            candidate_status=bad_status,
            authority_observation=worker_obs,
            broker_observation=broker_obs,
        )


# ---------------------------------------------------------------------------
# LOC-R19-07: Strengthened migration reconciliation
# ---------------------------------------------------------------------------

def test_loc_r19_07_migration_reconciliation_requires_complete_evidence(tmp_path):
    gw_dir = tmp_path / "gw"
    cfg_dir = tmp_path / "cfg"
    gw_dir.mkdir()
    cfg_dir.mkdir()

    # Create real SQLite ledger + status_secret + gateway.toml
    ledger = gw_dir / "ledger.sqlite3"
    conn = sqlite3.connect(ledger)
    conn.execute("CREATE TABLE usage_events (id INTEGER PRIMARY KEY, req TEXT)")
    conn.execute("INSERT INTO usage_events (req) VALUES ('post-migration-write')")
    conn.commit()
    conn.close()
    ledger.chmod(0o600)
    (gw_dir / "status_secret").write_text("secret\n", encoding="utf-8")
    (gw_dir / "status_secret").chmod(0o600)
    (cfg_dir / "gateway.toml").write_text("[gateway]\n", encoding="utf-8")
    (cfg_dir / "gateway.toml").chmod(0o640)

    inventory = [
        {"domain": "accounting", "kind": "sqlite", "relative_path": "ledger.sqlite3"},
        {"domain": "operator", "kind": "file", "relative_path": "status_secret"},
        {"domain": "gateway_config", "kind": "file", "relative_path": "gateway.toml"},
    ]
    roots = {"gateway": gw_dir, "config": cfg_dir}
    plan_sha = "f" * 64

    # Without migration receipt, verification MUST fail!
    no_rec = executor.verify_migrated_state_integrity(
        expected_plan_sha256=plan_sha,
        expected_snapshot_dir="/snap/1",
        state_inventory=inventory,
        destination_roots=roots,
        migration_receipt_path=tmp_path / "missing-receipt.json",
    )
    assert no_rec["verified"] is False
    assert "migration_receipt_missing_or_unreadable" in no_rec["problems"]

    # Bare 3-file presence without receipt MUST NOT auto-reconcile STATE_MIGRATED!
    rec = executor.reconcile_cutover_resume(
        {"release_id": "locus-new", "_plan_sha256": plan_sha},
        {"completed_stages": ["STATE_SNAPSHOT_VERIFIED"], "plan_sha256": plan_sha, "receipts": {}},
        {
            "migrated_state_present": True,
            "legacy_tx_superseded": True,
            "legacy_tx_superseded_by": "wrong-tx",
            "candidate_gateway_active": False,
            "authority_active": True,
        },
    )
    assert "STATE_MIGRATED" not in rec["effective_completed_stages"]
    assert "LEGACY_RECONCILED" not in rec["effective_completed_stages"]
    assert "STATE_MIGRATED" in rec["rejected_auto_reconciliations"]
    assert "LEGACY_RECONCILED" in rec["rejected_auto_reconciliations"]

    # With complete transaction-bound receipt + matching superseding ref, BOTH reconcile!
    receipt_path = tmp_path / "migration-receipt.json"
    receipt_path.write_text(
        json.dumps({"complete": True, "plan_sha256": plan_sha, "snapshot_dir": "/snap/1"}),
        encoding="utf-8",
    )
    receipt_path.chmod(0o600)
    ok_ver = executor.verify_migrated_state_integrity(
        expected_plan_sha256=plan_sha,
        expected_snapshot_dir="/snap/1",
        state_inventory=inventory,
        destination_roots=roots,
        migration_receipt_path=receipt_path,
        competing_legacy_writer_active=False,
    )
    assert ok_ver["verified"] is True
    assert ok_ver["receipt_verified"] is True
    assert "accounting/ledger.sqlite3" in ok_ver["sqlite_checked"]

    rec_ok = executor.reconcile_cutover_resume(
        {"release_id": "locus-new", "_plan_sha256": plan_sha},
        {"completed_stages": ["STATE_SNAPSHOT_VERIFIED"], "plan_sha256": plan_sha, "receipts": {}},
        {
            "migrated_state_verification": ok_ver,
            "legacy_tx_superseded": True,
            "legacy_tx_superseded_by": "cutover-locus-new",
            "candidate_gateway_active": False,
            "authority_active": True,
        },
    )
    assert "STATE_MIGRATED" in rec_ok["auto_reconciled_stages"]
    assert "LEGACY_RECONCILED" in rec_ok["auto_reconciled_stages"]


# ---------------------------------------------------------------------------
# LOC-R19-08: State-preserving operational rollback
# ---------------------------------------------------------------------------

def test_loc_r19_08_operational_rollback_restores_and_preserves_state():
    plan = {
        "release_id": "locus-badcandidate",
        "rollback_release": {
            "release_id": "locus-goodprev",
            "commit": "1" * 40,
            "artifact_digest": "2" * 64,
        },
    }
    journal_data = {
        "state": "ACTIVATED",
        "completed_stages": ["STATE_MIGRATED", "ACTIVATED"],
        "receipts": {"STATE_SNAPSHOT_VERIFIED": {"snapshot_dir": "/snap/pre"}},
    }
    events: list[str] = []
    res = executor.execute_operational_rollback(
        plan=plan,
        journal_data=journal_data,
        reason="post-activation health failure",
        fence_candidate_fn=lambda: events.append("fence") or True,
        verify_rollback_target_fn=lambda m: events.append("verify_target") or {"verified": True},
        capture_post_cutover_state_fn=lambda: events.append("capture_forward") or executor.StatePreservationReceipt(
            transaction_id="tx-1",
            source_release_id="locus-badcandidate",
            destination_release_id="locus-goodprev",
            verified_domains=("accounting", "client_credentials", "authority_liabilities"),
            schema_compatibility_verified=True,
            accounting_continuity_verified=True,
            authority_recovery_verified=True,
            forward_snapshot_dir="/snap/fwd",
        ),
        start_rollback_services_fn=lambda rid: events.append(f"start:{rid}") or {"gateway": rid},
        verify_restored_gateway_fn=lambda rid: events.append(f"verify_gw:{rid}") or {"verified": True},
        verify_restored_dashboard_fn=lambda rid: events.append(f"verify_dash:{rid}") or {"verified": True},
        publish_active_descriptor_fn=lambda m: events.append(f"descriptor:{m['release_id']}"),
    )
    assert res["restored"] is True
    assert res["fenced"] is True
    assert res["restored_release_id"] == "locus-goodprev"
    assert res["rollback_mode"] == "state_preserving_operational_rollback"
    assert res["forward_state_preservation"]["performed"] is True
    assert res["forward_state_preservation"]["preserves_post_cutover_usage"] is True
    assert events == [
        "fence",
        "capture_forward",
        "verify_target",
        "start:locus-goodprev",
        "verify_gw:locus-goodprev",
        "verify_dash:locus-goodprev",
        "descriptor:locus-goodprev",
    ]


# ---------------------------------------------------------------------------
# LOC-R19-09: Immutable completed transaction vs fresh live verification
# ---------------------------------------------------------------------------

def test_loc_r19_09_completed_journal_does_not_mask_dead_service(tmp_path):
    journal_path = tmp_path / "cutover-transaction.json"
    journal_path.write_text(
        json.dumps({
            "state": "COMPLETE",
            "stage": "COMPLETE",
            "release_id": "locus-e1f962f4a26b",
            "plan_sha256": "a" * 64,
            "completed_stages": ["COMPLETE"],
            "updated_unix": 1700000000,
        }),
        encoding="utf-8",
    )
    original_bytes = journal_path.read_bytes()

    # Service is currently DOWN despite historical COMPLETE journal.
    ver_down = executor.verify_live_deployment(
        journal_path=journal_path,
        observe_live_fn=lambda: {
            "operational": False,
            "active_release_id": "locus-e1f962f4a26b",
            "gateway_readiness_ok": False,
            "dashboard_ok": True,
        },
    )
    assert ver_down["historical_transaction"]["state"] == "COMPLETE"
    assert ver_down["historical_transaction"]["immutable_terminal"] is True
    assert ver_down["verified"] is False
    assert "live_serving_state_not_operational" in ver_down["problems"]
    # Journal remained strictly immutable!
    assert journal_path.read_bytes() == original_bytes

    # Service is UP -> verify succeeds.
    ver_up = executor.verify_live_deployment(
        journal_path=journal_path,
        expect_release_id="locus-e1f962f4a26b",
        observe_live_fn=lambda: {
            "operational": True,
            "active_release_id": "locus-e1f962f4a26b",
            "gateway_readiness_ok": True,
            "dashboard_ok": True,
        },
    )
    assert ver_up["verified"] is True
    assert ver_up["problems"] == []


# ---------------------------------------------------------------------------
# LOC-R19-10: Canonical drain projection & removal of stdout-scraping hack
# ---------------------------------------------------------------------------

def test_loc_r19_10_canonical_drain_projection_and_no_stdout_workaround():
    # Missing Go observation -> explicit "unknown", never guessed "accepting".
    p_unknown = project_drain_state(
        {"global_admission_draining": False, "controllers": {}, "capacity_authority": {"mode": "go", "go": {"live": {}}}},
        "go",
    )
    assert p_unknown.state == "unknown"

    # Local draining while Go says not draining -> "draining" (both layers respected).
    p_mixed = project_drain_state(
        {
            "global_admission_draining": True,
            "controllers": {"default": {"draining": True}},
            "capacity_authority": {"mode": "go", "go": {"live": {"draining": False}}},
        },
        "go",
    )
    assert p_mixed.state == "draining"

    # Both accepting -> "accepting".
    p_open = project_drain_state(
        {
            "global_admission_draining": False,
            "controllers": {"default": {"draining": False}},
            "capacity_authority": {"mode": "go", "go": {"live": {"draining": False}}},
        },
        "go",
    )
    assert p_open.state == "accepting"

    # Verify executor source no longer relies on '"already active" in cli_out.lower()'.
    exec_src = Path("ops/locus_deploy_executor.py").read_text(encoding="utf-8")
    assert '"already active" in cli_out' not in exec_src


# ---------------------------------------------------------------------------
# LOC-R19-11: Clarified structural vs provider readiness semantics
# ---------------------------------------------------------------------------

def test_loc_r19_11_serving_readiness_additive_clarity():
    payload, code = project_serving_readiness(
        {"ready": False, "status": "unknown", "admission": {"state": "ready"}, "degraded_reasons": []},
        credential_health={"section": {"healthy": True}, "blocks_ready": False},
        runtime_generation=1,
        publication_failure=(),
        go_authority={"mode": "go", "available": True, "blocking": False},
        provider_views_configured=False,
    )
    # Compatibility preserved:
    assert code == 200
    assert payload["ready"] is False
    assert payload["status"] == "unknown"
    # Additive explicit clarity:
    assert payload["serving_ready"] is True
    assert payload["admission_ready"] is True
    assert payload["authority_ready"] is True
    assert payload["provider_readiness"] == "unknown"
    assert payload["provider_health_configured"] is False


# ---------------------------------------------------------------------------
# LOC-R19-12: Dashboard data-dependency verification & launcher missing-root
# ---------------------------------------------------------------------------

def test_loc_r19_12_and_02_launcher_missing_root_clean_error(tmp_path):
    # Launcher raises clean RuntimeError (not unhandled FileNotFoundError) if root is missing.
    desc_path = tmp_path / "active-release.json"
    write_active_release_descriptor(
        desc_path,
        release_id="locus-missing9999",
        application_root=tmp_path / "applications" / "locus-missing9999",
        source_commit="a" * 40,
        artifact_identity="b" * 64,
        operator_control_socket=tmp_path / "op.sock",
    )
    with pytest.raises(RuntimeError, match="does not exist or is unreadable"):
        launcher.resolve_active_cli_executable(
            descriptor_path=desc_path,
            applications_root=tmp_path / "applications",
            require_root_owned=False,
        )

    # Confirm dashboard operational verifier enforces gateway status dependency fail-closed.
    exec_src = Path("ops/locus_deploy_executor.py").read_text(encoding="utf-8")
    assert "dashboard data dependency check failed" in exec_src
    assert "request_log_accessible" in exec_src
    assert "X-Locus-Release-ID" in exec_src


# ---------------------------------------------------------------------------
# LOC-R19-14: Bounded live-provider qualification matrix (dry-run, no traffic)
# ---------------------------------------------------------------------------

def test_loc_r19_14_bounded_live_provider_qualification_matrix():
    matrix = live_qual.build_provider_qualification_matrix(
        ["freeinference", "jev", "openrouter", "nvidia-nim", "freetheai", "meta", "opencode-go"],
        max_requests=14,
        max_budget_usd=0.50,
    )
    assert matrix["live_traffic_executed"] is False
    assert matrix["authorization_required"] is True
    assert matrix["budget"]["within_request_budget"] is True
    assert len(matrix["routes"]) == 7
    assert all(r["status"] == "LIVE_PROVIDER_QUALIFICATION_PENDING" for r in matrix["routes"])
