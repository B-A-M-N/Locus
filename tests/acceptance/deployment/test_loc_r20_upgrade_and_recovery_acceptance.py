"""Comprehensive acceptance & integration rehearsal tests for LOC-R20-01 through LOC-R20-16.

Exercises real planner CLI, real executor validation/replacement/rollback/journal
machinery, human-operator peercred authorization & audit wiring, profile/launcher
trust, and multi-release A -> B -> C upgrade + rollback lifecycles without touching
production services or sending live provider traffic.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys

import pytest

from gateway.control.active_release import (
    CLI_PROTOCOL_VERSION,
    transition_shadowing_user_cli,
    write_active_release_descriptor,
)
from gateway.control.human_operator import (
    DEFAULT_HUMAN_OPERATOR_COMMANDS,
    HumanOperatorControlServer,
    HumanOperatorPolicy,
    OPERATOR_PERMISSIONS,
    PeerIdentity,
    commands_for_permissions,
    parse_allowed_permissions,
    policy_from_environment,
)
from gateway.control.profile import (
    ControlTransport,
    DeploymentMode,
    resolve_operator_connection_profile,
)
from gateway.control.handlers import ControlHandlers
from gateway.control.server import ControlError, ControlServer
from gateway.runtime import operator_cli
from ops import deploy_locus as planner
from ops import locus_cli_launcher as launcher
from ops import locus_deploy_executor as executor
from ops import qualify_live_providers as live_qual


def _make_staged_release(
    root: Path,
    release_id: str,
    commit: str,
    *,
    gateway_unit_text: str,
    dashboard_unit_text: str = "[Unit]\nDescription=Dash\n[Service]\nExecStart=/bin/true\n",
    include_venv: bool = True,
    exec_env_digest: str | None = None,
) -> tuple[Path, str]:
    rel_dir = root / release_id
    (rel_dir / "ops" / "systemd").mkdir(parents=True, exist_ok=True)
    (rel_dir / "ops" / "systemd" / "locus-gateway@.service").write_text(gateway_unit_text, encoding="utf-8")
    (rel_dir / "ops" / "systemd" / "locus-dashboard@.service").write_text(dashboard_unit_text, encoding="utf-8")
    (rel_dir / "ops" / "systemd" / "locus-operator.tmpfiles.conf").write_text(
        "d /run/locus-operator 2750 locus-gateway locus-operators -\n", encoding="utf-8"
    )
    launcher_src = Path(__file__).resolve().parents[3] / "ops" / "locus_cli_launcher.py"
    (rel_dir / "ops" / "locus_cli_launcher.py").write_text(
        launcher_src.read_text(encoding="utf-8"), encoding="utf-8"
    )
    (rel_dir / "locus_gateway.py").write_text(f"# {release_id}\n", encoding="utf-8")
    (rel_dir / "fi_gateway.py").write_text(f"# shim {release_id}\n", encoding="utf-8")

    if include_venv:
        venv_bin = rel_dir / "venv" / "bin"
        venv_bin.mkdir(parents=True, exist_ok=True)
        for name in ("python", "locus"):
            exe = venv_bin / name
            exe.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
            exe.chmod(0o755)
        for d in (rel_dir, rel_dir / "venv", venv_bin):
            d.chmod(0o755)

    # Build canonical deployed_artifacts inventory using the real deployment_identity owner.
    from gateway.runtime.deployment_identity import (
        artifact_digest as compute_artifact_digest,
        deployed_artifacts as compute_deployed_artifacts,
    )
    inv = compute_deployed_artifacts(rel_dir)
    artifact_identity = compute_artifact_digest(inv, source_commit=commit)
    manifest = {
        "schema_version": 2,
        "release_id": release_id,
        "source_commit": commit,
        "artifact_identity": artifact_identity,
        "artifact_identity_algorithm": executor.ARTIFACT_IDENTITY_ALGORITHM,
        "cli_protocol_version": CLI_PROTOCOL_VERSION,
        "supported_cli_protocol_versions": [1, 2],
        "files": [{"path": k, "sha256": v} for k, v in sorted(inv.items())],
    }
    mf = rel_dir / "release_manifest.json"
    mf.write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    mf.chmod(0o644)

    if exec_env_digest:
        ee = rel_dir / "execution_environment.json"
        ee.write_text(json.dumps({"execution_environment_digest": exec_env_digest}), encoding="utf-8")
        ee.chmod(0o644)
    return rel_dir, artifact_identity


# ---------------------------------------------------------------------------
# LOC-R20-01 & LOC-R20-14: Planner CLI route discovery & config preservation
# ---------------------------------------------------------------------------

def test_loc_r20_01_planner_cli_preserves_serving_routes_and_refuses_empty(tmp_path):
    """Invoke the actual planner CLI and assert it discovers all 7 serving routes and refuses empty."""
    apps_root = tmp_path / "apps"
    staging_root = tmp_path / "staging"
    systemd_dir = tmp_path / "systemd"
    systemd_dir.mkdir(parents=True)

    gw_unit_a = "[Service]\nReadWritePaths=/var/lib/locus-gateway /run/locus-gateway\n"
    gw_unit_b = "[Service]\nEnvironment=LOCUS_OPERATOR_GROUP=locus-operators\nReadWritePaths=/var/lib/locus-gateway /run/locus-gateway -/run/locus-operator\n"
    (systemd_dir / "locus-gateway@.service").write_text(gw_unit_a, encoding="utf-8")
    (systemd_dir / "locus-dashboard@.service").write_text("[Unit]\nDescription=Dash\n[Service]\nExecStart=/bin/true\n", encoding="utf-8")

    rel_a, dig_a = _make_staged_release(
        apps_root, "locus-relA0001", "a" * 40,
        gateway_unit_text=gw_unit_a, exec_env_digest="e" * 64,
    )
    rel_b, _dig_b = _make_staged_release(
        staging_root, "locus-relB0002", "b" * 40,
        gateway_unit_text=gw_unit_b, exec_env_digest="f" * 64,
    )

    # Create active system drop-ins for release A (7 routes including staging, no opencode-go).
    dropin_dir = systemd_dir / "locus-gateway@locus-relA0001.service.d"
    dropin_dir.mkdir(parents=True)
    seven_routes = ["freeinference", "staging", "jev", "openrouter", "nvidia-nim", "freetheai", "meta"]
    (dropin_dir / "10-provider-credentials.conf").write_text(
        executor.render_typed_credentials_dropin(seven_routes), encoding="utf-8"
    )
    (dropin_dir / "20-production-env.conf").write_text(
        executor.render_typed_production_env_dropin({
            "LOCUS_BUDGET_MODE": "enforce",
            "LOCUS_ACCOUNTING_MODE": "enforce",
            "LOCUS_MAX_CONCURRENT_GLOBAL": "16",
        }),
        encoding="utf-8",
    )

    desc_path = tmp_path / "active-release.json"
    write_active_release_descriptor(
        desc_path,
        release_id="locus-relA0001",
        application_root=rel_a,
        source_commit="a" * 40,
        artifact_identity=dig_a,
        gateway_service_uid=997,
    )

    # Write a minimal config file with the 7 routes as well.
    cfg_path = tmp_path / "gateway.toml"
    cfg_path.write_text(
        "".join(f"[environments.{r}]\nenabled = true\n" for r in seven_routes),
        encoding="utf-8",
    )

    plan_out = tmp_path / "upgrade-plan.json"
    # Run the actual planner CLI subprocess!
    proc = subprocess.run(
        [
            sys.executable,
            str(Path(__file__).resolve().parents[3] / "ops" / "deploy_locus.py"),
            "plan",
            "--phase", "upgrade",
            "--staged", str(rel_b),
            "--active-release-id", "locus-relA0001",
            "--config", str(cfg_path),
            "--systemd-dir", str(systemd_dir),
            "--app-parent", str(apps_root),
            "--descriptor", str(desc_path),
            "--output", str(plan_out),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"planner CLI failed: {proc.stderr}"
    plan = json.loads(plan_out.read_text(encoding="utf-8"))
    assert sorted(plan["configured_routes"]) == sorted(seven_routes)
    assert plan["credential_source"] == "system_credential_inventory"
    assert plan["production_env"]["LOCUS_BUDGET_MODE"] == "enforce"
    assert plan["expected_capacity_policy"]["budget_mode"] == "enforce"
    assert plan["expected_capacity_policy"]["limits"]["max_concurrent_global"] == 16
    assert plan["unit_template_baselines"]["locus-gateway@.service"]["changed"] is True
    assert plan["rollback_release"]["release_id"] == "locus-relA0001"
    # LOC-R21-03: Without explicit release-pair rehearsal, operational qualification stays False.
    assert plan["rollback_qualification_receipt"]["ROLLBACK_ARTIFACT_VERIFIED"] is True
    assert plan["rollback_qualification_receipt"]["STATE_PRESERVATION_ALGORITHM_VERIFIED"] is True
    assert plan["rollback_qualification_receipt"]["rollback_release_operationally_qualified"] is False

    # Executor plan validator MUST accept this CLI-generated plan.
    plan_sha = hashlib.sha256(plan_out.read_bytes()).hexdigest()
    verified = executor.verify_plan_integrity(plan_out, plan_sha)
    assert verified["phase"] == "upgrade"

    # Executor plan validator MUST REJECT an empty-route upgrade plan!
    bad_plan = dict(plan)
    bad_plan["configured_routes"] = []
    bad_path = tmp_path / "bad-upgrade.json"
    bad_bytes = json.dumps(bad_plan).encode("utf-8")
    bad_path.write_bytes(bad_bytes)
    with pytest.raises(executor.DeployExecutorError, match="non-empty configured_routes"):
        executor.verify_plan_integrity(bad_path, hashlib.sha256(bad_bytes).hexdigest())

    # Planner CLI MUST REFUSE when route discovery fails (no config, no drop-in).
    empty_cfg = tmp_path / "empty.toml"
    empty_cfg.write_text("", encoding="utf-8")
    (dropin_dir / "10-provider-credentials.conf").unlink()
    proc_fail = subprocess.run(
        [
            sys.executable,
            str(Path(__file__).resolve().parents[3] / "ops" / "deploy_locus.py"),
            "plan",
            "--phase", "upgrade",
            "--staged", str(rel_b),
            "--active-release-id", "locus-relA0001",
            "--config", str(empty_cfg),
            "--systemd-dir", str(systemd_dir),
            "--app-parent", str(apps_root),
            "--descriptor", str(desc_path),
            "--output", str(tmp_path / "should-not-exist.json"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_fail.returncode != 0
    assert "cannot discover effective configured routes" in proc_fail.stderr


# ---------------------------------------------------------------------------
# LOC-R20-02: Authorized managed systemd unit replacement & rollback restore
# ---------------------------------------------------------------------------

def test_loc_r20_02_managed_unit_replacement_and_rollback_restore(tmp_path):
    systemd_dir = tmp_path / "systemd"
    archive_dir = tmp_path / "archives"
    systemd_dir.mkdir()
    dest = systemd_dir / "locus-gateway@.service"

    src_a = tmp_path / "a.service"
    src_b = tmp_path / "b.service"
    src_a.write_text("[Service]\nUser=locus-gateway\n# release A\n", encoding="utf-8")
    src_b.write_text("[Service]\nUser=locus-gateway\nEnvironment=LOCUS_OPERATOR_GROUP=locus-operators\n# release B\n", encoding="utf-8")
    sha_a = hashlib.sha256(src_a.read_bytes()).hexdigest()
    sha_b = hashlib.sha256(src_b.read_bytes()).hexdigest()

    # Initial install via strict install_or_reuse_file
    assert executor.install_or_reuse_file(source=src_a, destination=dest, mode=0o644) == "installed"
    # Strict install_or_reuse_file STILL refuses conflicting bytes!
    with pytest.raises(executor.DeployExecutorError, match="conflicting file already exists"):
        executor.install_or_reuse_file(source=src_b, destination=dest, mode=0o644)

    # Wrong baseline SHA fails closed!
    with pytest.raises(executor.DeployExecutorError, match="expected baseline"):
        executor.replace_managed_unit(
            source=src_b,
            destination=dest,
            expected_previous_sha256="0" * 64,
            approved_candidate_sha256=sha_b,
            archive_dir=archive_dir,
        )

    # Authorized replacement with matching baseline SHA succeeds, archives A, and records receipt in journal.
    plan = {
        "_plan_sha256": "1" * 64,
        "phase": "upgrade",
        "release_id": "locus-relB",
        "source_commit": "b" * 40,
        "artifact_identity": "c" * 64,
        "rollback_release": {"release_id": "locus-relA"},
    }
    journal = executor.CutoverTransactionJournal.open_or_create(
        tmp_path / "deploy" / "cutover-transaction.json", plan, "boot-1"
    )
    receipt = executor.replace_managed_unit(
        source=src_b,
        destination=dest,
        expected_previous_sha256=sha_a,
        approved_candidate_sha256=sha_b,
        transaction=journal,
        archive_dir=archive_dir,
    )
    assert receipt.action == "replaced"
    assert receipt.previous_sha256 == sha_a
    assert receipt.installed_sha256 == sha_b
    assert receipt.archive_path is not None and Path(receipt.archive_path).is_file()
    assert dest.read_bytes() == src_b.read_bytes()
    assert "locus-gateway@.service" in journal.data["unit_replacements"]

    # Rollback restores exact release A template from archived receipt!
    restored = executor.restore_managed_unit_from_receipt(receipt.to_dict())
    assert restored.action == "restored"
    assert restored.installed_sha256 == sha_a
    assert dest.read_bytes() == src_a.read_bytes()


# ---------------------------------------------------------------------------
# LOC-R20-03: Executable cli_upgrade vs explicit planning-only authority_upgrade
# ---------------------------------------------------------------------------

def test_loc_r20_03_cli_upgrade_executable_and_authority_upgrade_planning_only(tmp_path):
    staging_root = tmp_path / "staging"
    rel_b, _dig_b = _make_staged_release(
        staging_root, "locus-cli0001", "b" * 40,
        gateway_unit_text="[Service]\nReadWritePaths=/run/locus-operator\n",
    )
    cli_plan = planner.build_cli_upgrade_plan(staged_source=rel_b)
    assert cli_plan["planning_only"] is False
    assert cli_plan["executable_by_locus_deploy"] is True

    cli_plan_path = tmp_path / "cli-plan.json"
    raw = json.dumps(cli_plan).encode("utf-8")
    cli_plan_path.write_bytes(raw)
    verified = executor.verify_plan_integrity(cli_plan_path, hashlib.sha256(raw).hexdigest())
    launcher_dest = tmp_path / "bin" / "locus"
    exec_res = executor.execute_cli_upgrade_phase(verified, launcher_dest=launcher_dest, require_root=False)
    assert exec_res["phase"] == "cli_upgrade"
    assert launcher_dest.is_file() and os.access(launcher_dest, os.X_OK)

    # Authority upgrade is explicitly marked planning-only and refused by executor.
    fake_bin = tmp_path / "concurrencyd"
    fake_bin.write_text("#!/bin/sh\n", encoding="utf-8")
    fake_bin.chmod(0o755)
    auth_plan = planner.build_authority_upgrade_plan(authority_binary=fake_bin)
    assert auth_plan["planning_only"] is True
    assert auth_plan["executable_by_locus_deploy"] is False
    auth_path = tmp_path / "auth-plan.json"
    auth_raw = json.dumps(auth_plan).encode("utf-8")
    auth_path.write_bytes(auth_raw)
    with pytest.raises(executor.DeployExecutorError, match="planning-only"):
        executor.verify_plan_integrity(auth_path, hashlib.sha256(auth_raw).hexdigest())


# ---------------------------------------------------------------------------
# LOC-R20-04, 05, 06, 07: Rollback verification, 9-step ordering, forward capture, gate
# ---------------------------------------------------------------------------

def test_loc_r20_04_and_05_rollback_negative_matrix_and_ordering():
    plan = {
        "release_id": "locus-bad",
        "rollback_release": {
            "release_id": "locus-good",
            "commit": "1" * 40,
            "artifact_digest": "2" * 64,
        },
    }
    journal_data = {"state": "ACTIVATED", "completed_stages": ["ACTIVATED"]}

    full_cap = lambda: {
        "accounting_continuity_verified": True,
        "schema_compatibility_verified": True,
        "authority_recovery_verified": True,
        "required_domains_verified": True,
        "verified_domains": ["accounting", "client_credentials", "authority_liabilities"],
    }

    # 1. Gateway verifier returns verified=False -> restoration MUST fail!
    res_gw = executor.execute_operational_rollback(
        plan=plan,
        journal_data=journal_data,
        reason="test",
        fence_candidate_fn=lambda: True,
        verify_rollback_target_fn=lambda m: {"verified": True},
        capture_post_cutover_state_fn=full_cap,
        start_rollback_services_fn=lambda r: {"started_paused": True},
        verify_restored_gateway_fn=lambda r: {"verified": False},
        verify_restored_dashboard_fn=lambda r: {"verified": True},
        inspect_failure_state_fn=lambda r: {"fenced": True, "gateway_port_unbound": True},
    )
    assert res_gw["restored"] is False
    assert "restored gateway verification failed" in res_gw["restoration_error"]

    # 2. Dashboard verifier returns verified=False -> restoration MUST fail!
    res_dash = executor.execute_operational_rollback(
        plan=plan,
        journal_data=journal_data,
        reason="test",
        fence_candidate_fn=lambda: True,
        verify_rollback_target_fn=lambda m: {"verified": True},
        capture_post_cutover_state_fn=full_cap,
        start_rollback_services_fn=lambda r: {"started_paused": True},
        verify_restored_gateway_fn=lambda r: {"verified": True},
        verify_restored_dashboard_fn=lambda r: {"verified": False},
        inspect_failure_state_fn=lambda r: {"fenced": False, "gateway_port_unbound": False},
    )
    assert res_dash["restored"] is False
    # LOC-R20-05: Failure host state is actually observed (not hardcoded fenced=True)!
    assert res_dash["fenced"] is False
    assert res_dash["gateway_port_unbound"] is False

    # 3. State capture omitted -> BLOCKED (LOC-R21-04) & NO preservation claims!
    res_omit = executor.execute_operational_rollback(
        plan=plan,
        journal_data=journal_data,
        reason="test",
        fence_candidate_fn=lambda: True,
        verify_rollback_target_fn=lambda m: {"verified": True},
        capture_post_cutover_state_fn=None,
        start_rollback_services_fn=lambda r: {"started_paused": True},
        verify_restored_gateway_fn=lambda r: {"verified": True},
        verify_restored_dashboard_fn=lambda r: {"verified": True},
    )
    assert res_omit["restored"] is False
    assert res_omit["forward_state_preservation"]["performed"] is False
    assert res_omit["forward_state_preservation"]["capture_omitted"] is True
    assert res_omit["forward_state_preservation"]["preserves_post_cutover_usage"] is False
    assert res_omit["forward_state_preservation"]["preserves_client_credentials"] is False
    assert res_omit["forward_state_preservation"]["preserves_authority_liabilities"] is False

    # 4. State capture fails -> recovery blocked/fenced!
    def _boom_cap():
        raise RuntimeError("disk full")

    res_cap_fail = executor.execute_operational_rollback(
        plan=plan,
        journal_data=journal_data,
        reason="test",
        fence_candidate_fn=lambda: True,
        verify_rollback_target_fn=lambda m: {"verified": True},
        capture_post_cutover_state_fn=_boom_cap,
        start_rollback_services_fn=lambda r: {"started_paused": True},
        verify_restored_gateway_fn=lambda r: {"verified": True},
        verify_restored_dashboard_fn=lambda r: {"verified": True},
    )
    assert res_cap_fail["restored"] is False
    assert "disk full" in res_cap_fail["restoration_error"]

    # 5. Descriptor publication fails -> NO false terminal success!
    def _boom_desc(m):
        raise OSError("read-only fs")

    res_desc_fail = executor.execute_operational_rollback(
        plan=plan,
        journal_data=journal_data,
        reason="test",
        fence_candidate_fn=lambda: True,
        verify_rollback_target_fn=lambda m: {"verified": True},
        capture_post_cutover_state_fn=full_cap,
        start_rollback_services_fn=lambda r: {"started_paused": True},
        verify_restored_gateway_fn=lambda r: {"verified": True},
        verify_restored_dashboard_fn=lambda r: {"verified": True},
        publish_active_descriptor_fn=_boom_desc,
    )
    assert res_desc_fail["restored"] is False
    assert "read-only fs" in res_desc_fail["restoration_error"]

    # 6. Full 9-step probationary rollback ordering verified.
    order: list[str] = []
    res_ok = executor.execute_operational_rollback(
        plan=plan,
        journal_data=journal_data,
        reason="test",
        fence_candidate_fn=lambda: order.append("1_fence") or True,
        capture_post_cutover_state_fn=lambda: order.append("2_capture") or executor.StatePreservationReceipt(
            transaction_id="tx-1",
            source_release_id="locus-bad",
            destination_release_id="locus-good",
            verified_domains=("accounting", "client_credentials", "authority_liabilities"),
            schema_compatibility_verified=True,
            accounting_continuity_verified=True,
            authority_recovery_verified=True,
        ),
        verify_rollback_target_fn=lambda m: order.append("3_verify_target") or {"verified": True},
        restore_units_fn=lambda j: order.append("4_restore_units") or {},
        start_rollback_services_fn=lambda r: order.append("5_start_paused") or {"started_paused": True},
        verify_restored_gateway_fn=lambda r: order.append("6_verify_gw_paused") or {"verified": True},
        verify_restored_dashboard_fn=lambda r: order.append("6_verify_dash") or {"verified": True},
        resume_rollback_gateway_fn=lambda r: order.append("7_resume_gw") or {"ready": True},
        enable_rollback_services_fn=lambda r: order.append("8_enable") or {"enabled": True},
        publish_active_descriptor_fn=lambda m: order.append("9_publish_desc"),
    )
    assert res_ok["restored"] is True
    assert order == [
        "1_fence", "2_capture", "3_verify_target", "4_restore_units",
        "5_start_paused", "6_verify_gw_paused", "6_verify_dash",
        "7_resume_gw", "8_enable", "9_publish_desc",
    ]


def test_loc_r20_06_multi_domain_forward_state_capture(tmp_path):
    gw_dir = tmp_path / "gw"
    dash_dir = tmp_path / "dash"
    cfg_dir = tmp_path / "cfg"
    auth_dir = tmp_path / "auth"
    snap_parent = tmp_path / "snaps"
    for d in (gw_dir, dash_dir, cfg_dir, auth_dir, snap_parent):
        d.mkdir()

    # Accounting ledger with post-cutover write
    c = sqlite3.connect(gw_dir / "ledger.sqlite3")
    c.execute("CREATE TABLE usage_events (id INTEGER PRIMARY KEY, req TEXT)")
    c.execute("INSERT INTO usage_events (req) VALUES ('post-cutover-write')")
    c.commit()
    c.close()

    # Client keys DB + batch DB + dashboard admin DB + gateway.toml + authority WAL
    for db_path, ddl in (
        (gw_dir / "client_keys.sqlite3", "CREATE TABLE client_keys (id TEXT PRIMARY KEY)"),
        (gw_dir / "batch_jobs.sqlite3", "CREATE TABLE batch_jobs (id TEXT PRIMARY KEY)"),
        (dash_dir / "admin.sqlite3", "CREATE TABLE admin_users (id TEXT PRIMARY KEY)"),
    ):
        cc = sqlite3.connect(db_path)
        cc.execute(ddl)
        cc.commit()
        cc.close()
    (cfg_dir / "gateway.toml").write_text("[gateway]\n", encoding="utf-8")
    (auth_dir / "wal.log").write_bytes(b"wal-entry")

    receipt = executor.capture_and_verify_forward_state(
        transaction_id="tx-42",
        source_release_id="locus-B",
        destination_release_id="locus-A",
        gateway_state_dir=gw_dir,
        dashboard_state_dir=dash_dir,
        config_dir=cfg_dir,
        authority_state_dir=auth_dir,
        snapshot_parent=snap_parent,
        authority_observation={"ok": True, "epoch": 4, "recovery_pending": False, "policy_fingerprint": "a" * 64},
        broker_observation={"detail": {"epoch": 4, "policy_fingerprint": "a" * 64}},
    )
    assert receipt.accounting_continuity_verified is True
    assert receipt.schema_compatibility_verified is True
    assert receipt.authority_recovery_verified is True
    for domain in ("accounting", "client_credentials", "batch", "configuration", "dashboard_state", "authority_liabilities"):
        assert domain in receipt.verified_domains

    # Verify backed-up ledger preserved the post-cutover row!
    bk = Path(receipt.forward_snapshot_dir) / "ledger.sqlite3"
    bc = sqlite3.connect(bk)
    rows = bc.execute("SELECT req FROM usage_events").fetchall()
    bc.close()
    assert rows == [("post-cutover-write",)]


def test_loc_r20_07_rollback_qualification_gate_rejects_unqualified():
    unqualified_plan = {
        "phase": "upgrade",
        "previous_release_id": "locus-prev",
        "rollback_release": {"release_id": "locus-prev"},
        "rollback_qualification_receipt": {
            "passed": True,
            "state_preserving_verified": True,
            "rollback_release_operationally_qualified": False,
            # LOC-R35-005: a receipt without an OPERATIONAL rehearsal receipt
            # (schema>=2, operational_rollback_verified=true) is compatibility-
            # only and must be refused at this gate before the operational
            # qualification check is even reached.
            "rehearsal_receipt": {
                "schema_version": 2,
                "operational_rollback_verified": True,
            },
        },
    }
    with pytest.raises(executor.DeployExecutorError, match="NOT operationally qualified|receipt is contradictory|rehearsal receipt passed"):
        executor.verify_rollback_qualification_gate(unqualified_plan)

    wrong_target = {
        **unqualified_plan,
        "rollback_release": {"release_id": "locus-other"},
        "rollback_qualification_receipt": {
            "passed": True,
            "state_preserving_verified": True,
            "rollback_release_operationally_qualified": True,
            "rehearsal_receipt": {
                "schema_version": 2,
                "operational_rollback_verified": True,
            },
        },
    }
    with pytest.raises(executor.DeployExecutorError, match="does not match previous serving release|receipt is contradictory|rehearsal receipt passed"):
        executor.verify_rollback_qualification_gate(wrong_target)


# ---------------------------------------------------------------------------
# LOC-R20-08: Approved-policy verification fail-closed (all 3 scenarios)
# ---------------------------------------------------------------------------

def test_loc_r20_08_approved_policy_three_scenarios():
    fp = "a" * 64
    readiness = {
        "go_authority": {
            "mode": "go", "serving": True, "available": True, "blocking": False,
            "recovery_pending": False, "draining": False,
            "authority_instance_id": "inst-1", "authority_epoch": 1,
            "policy_revision": 5, "policy_fingerprint": fp,
        },
        "runtime_publication": {"generation": 2, "ready": True},
    }
    status = {
        "runtime_generation": 2,
        "capacity_policy": {"budget_mode": "enforce", "limits": {"max_concurrent_global": 16}},
        "effective_capacity_limits": {"max_concurrent_global": 16},
    }
    worker = {"authority_instance_id": "inst-1", "epoch": 1, "policy_revision": 5, "policy_fingerprint": fp}
    broker = {"detail": {"authority_instance_id": "inst-1", "epoch": 1, "policy_revision": 5, "policy_fingerprint": fp}}

    # Scenario 1: All components agree with approved policy -> PASS
    ok_res = executor.verify_candidate_policy_binding(
        approved_plan={"expected_policy_fingerprint": fp, "production_env": {"LOCUS_MAX_CONCURRENT_GLOBAL": "16"}},
        candidate_readiness=readiness,
        candidate_status=status,
        authority_observation=worker,
        broker_observation=broker,
    )
    assert ok_res["APPROVED_POLICY_BINDING_VERIFIED"] is True
    assert "expected_policy_fingerprint" in ok_res["affirmative_policy_checks"]

    # Scenario 2: All components agree with an UNAUTHORIZED policy -> FAIL
    with pytest.raises(executor.DeployExecutorError, match="!= approved"):
        executor.verify_candidate_policy_binding(
            approved_plan={"expected_policy_fingerprint": "b" * 64},
            candidate_readiness=readiness,
            candidate_status=status,
            authority_observation=worker,
            broker_observation=broker,
        )

    # Scenario 3: All components agree, but approval evidence is MISSING -> FAIL!
    with pytest.raises(executor.DeployExecutorError, match="approved capacity-policy evidence is missing"):
        executor.verify_candidate_policy_binding(
            approved_plan={"release_id": "locus-x"},
            candidate_readiness=readiness,
            candidate_status=status,
            authority_observation=worker,
            broker_observation=broker,
        )


# ---------------------------------------------------------------------------
# LOC-R20-09, 10, 11, 12: Human-operator least privilege, profile trust, launcher, provisioning
# ---------------------------------------------------------------------------

def test_loc_r20_09_narrow_defaults_fail_closed_socket_and_audit(tmp_path):
    # Default commands exclude stop and capacity/route admin!
    assert "status" in DEFAULT_HUMAN_OPERATOR_COMMANDS
    assert "drain" in DEFAULT_HUMAN_OPERATOR_COMMANDS
    assert "undrain" in DEFAULT_HUMAN_OPERATOR_COMMANDS
    for privileged in ("stop", "capacity_freeze", "capacity_override", "capacity_reconcile", "disable_route"):
        assert privileged not in DEFAULT_HUMAN_OPERATOR_COMMANDS

    assert "stop" in commands_for_permissions(parse_allowed_permissions("observe,lifecycle_admin"))
    assert "capacity_override" in OPERATOR_PERMISSIONS["capacity_admin"]

    # Fail closed if configured allowed_group does not exist!
    ctrl_sock = tmp_path / "ctrl.sock"
    ctrl = ControlServer(
        str(ctrl_sock),
        "secret-token",
        ControlHandlers(
            status_fn=lambda: {"draining": False},
            drain_fn=lambda **kw: {"draining": True},
            undrain_fn=lambda **kw: {"draining": False},
            stop_fn=lambda **kw: {"stopping": True},
        ),
    )
    ctrl.start()
    try:
        bad_policy = HumanOperatorPolicy(allowed_group="nonexistent-locus-group-99999")
        bad_srv = HumanOperatorControlServer(str(tmp_path / "op-bad.sock"), ctrl, bad_policy)
        with pytest.raises(ControlError, match="does not exist"):
            bad_srv.start()

        # Valid UID policy + audit wiring records command_denied for 'stop' and command_executed for 'status'.
        audit_events: list[tuple] = []
        ok_policy = HumanOperatorPolicy(allowed_uids=frozenset({os.getuid()}))
        op_sock = tmp_path / "op-ok.sock"
        srv = HumanOperatorControlServer(
            str(op_sock), ctrl, ok_policy,
            audit_fn=lambda ev, peer, cmd, ok, aid=None: audit_events.append((ev, peer.uid, cmd, ok, aid)),
        )
        srv.start()
        try:
            def _rpc(payload: dict) -> dict:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as c:
                    c.connect(str(op_sock))
                    c.sendall((json.dumps(payload) + "\n").encode("utf-8"))
                    return json.loads(c.recv(65536).decode("utf-8"))

            r_ok = _rpc({"command": "status", "arguments": {}})
            assert r_ok["ok"] is True
            r_denied = _rpc({"command": "stop", "arguments": {"operator_action_id": "act-1"}})
            assert r_denied["ok"] is False
            assert r_denied.get("error") == "forbidden"
            assert any(e[0] == "command_executed" and e[2] == "status" and e[3] is True for e in audit_events)
            assert any(e[0] == "command_denied" and e[2] == "stop" and e[4] == "act-1" for e in audit_events)
        finally:
            srv.stop()
    finally:
        ctrl.stop()


def test_loc_r20_10_profile_never_weakens_identity_and_rejects_remote_http(tmp_path, monkeypatch):
    # System socket exists without active-release descriptor -> explicit configuration_error (NOT expected_service_uid=None).
    sys_sock = tmp_path / "sys-op.sock"
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.bind(str(sys_sock))
    s.listen(1)
    try:
        monkeypatch.setenv("LOCUS_SYSTEM_OPERATOR_SOCKET", str(sys_sock))
        monkeypatch.setenv("LOCUS_ACTIVE_RELEASE_DESCRIPTOR", str(tmp_path / "missing-desc.json"))
        for k in ("LOCUS_CONTROL_URL", "LOCUS_CONTROL_SOCKET", "LOCUS_STATE_DIR", "LOCUS_RUNTIME_DIR"):
            monkeypatch.delenv(k, raising=False)
        prof = resolve_operator_connection_profile()
        assert prof.deployment_mode == DeploymentMode.UNCONFIGURED
        assert prof.configuration_error is not None
        with pytest.raises(RuntimeError, match="configuration error"):
            operator_cli._control_request("status")

        # REMOTE_HTTP is explicitly rejected as unsupported.
        monkeypatch.setenv("LOCUS_CONTROL_URL", "http://127.0.0.1:18769")
        with pytest.raises(RuntimeError, match="unsupported"):
            operator_cli._control_request("status")
    finally:
        s.close()


def test_loc_r20_11_launcher_trust_and_path_transition(tmp_path):
    launcher_file = Path(__file__).resolve().parents[3] / "ops" / "locus_cli_launcher.py"
    first_line = launcher_file.read_text(encoding="utf-8").splitlines()[0]
    assert first_line == "#!/usr/bin/python3"

    apps_root = tmp_path / "apps"
    rel_dir, dig = _make_staged_release(
        apps_root, "locus-launch1", "a" * 40,
        gateway_unit_text="[Service]\n",
    )
    apps_root.chmod(0o755)
    desc_path = tmp_path / "active-release.json"
    write_active_release_descriptor(
        desc_path,
        release_id="locus-launch1",
        application_root=rel_dir,
        source_commit="a" * 40,
        artifact_identity=dig,
    )

    # Default require_root_owned=True rejects non-root descriptor in production mode!
    if os.geteuid() != 0:
        with pytest.raises(RuntimeError, match="not owned by root"):
            launcher.resolve_active_cli_executable(descriptor_path=desc_path, applications_root=apps_root)

    # Missing artifact_identity is rejected even when require_root_owned=False!
    bad_desc = tmp_path / "bad-desc.json"
    bad_desc.write_text(json.dumps({
        "schema_version": 1,
        "deployment_mode": "system_service",
        "release_id": "locus-launch1",
        "application_root": str(rel_dir),
        "cli_protocol_version": 2,
        "artifact_identity": "",
    }), encoding="utf-8")
    bad_desc.chmod(0o644)
    with pytest.raises(RuntimeError, match="artifact_identity"):
        launcher.resolve_active_cli_executable(
            descriptor_path=bad_desc, applications_root=apps_root, require_root_owned=False
        )

    # PATH transition safely renames shadowing ~/.local/bin/locus while preserving backup!
    local_bin = tmp_path / "home" / ".local" / "bin"
    sys_bin = tmp_path / "usr" / "local" / "bin"
    local_bin.mkdir(parents=True)
    sys_bin.mkdir(parents=True)
    old_cli = local_bin / "locus"
    old_cli.write_text("#!/bin/sh\necho old\n", encoding="utf-8")
    old_cli.chmod(0o755)
    canon_cli = sys_bin / "locus"
    canon_cli.write_text("#!/bin/sh\necho canon\n", encoding="utf-8")
    canon_cli.chmod(0o755)

    tr = transition_shadowing_user_cli(
        user_cli_path=old_cli,
        canonical_cli_path=canon_cli,
        path_env=f"{local_bin}:{sys_bin}",
    )
    assert tr["transitioned"] is True
    assert not old_cli.exists()
    assert Path(tr["preserved_backup_path"]).is_file()
    assert tr["post_transition_selected"] == str(canon_cli)
    assert tr["shadowed_by_user_local"] is False


def test_loc_r20_12_human_operator_provisioning_before_startup(tmp_path):
    app_dir, _ = _make_staged_release(
        tmp_path / "apps", "locus-prov1", "a" * 40,
        gateway_unit_text="[Service]\nReadWritePaths=/var/lib/locus-gateway /run/locus-gateway -/run/locus-operator\n",
    )
    cmds: list[list[str]] = []
    res = executor.provision_human_operator_access(
        operator_user="bamn",
        installed_app=app_dir,
        operator_group="locus-operators",
        tmpfiles_dest=tmp_path / "tmpfiles.d" / "locus-operator.conf",
        operator_socket_dir=tmp_path / "run" / "locus-operator",
        run_checked_fn=lambda argv: cmds.append(argv) or "",
        ensure_group_fn=lambda g: "created",
        ensure_dir_fn=lambda p, **kw: p.mkdir(parents=True, exist_ok=True) or "created",
        check_user_in_group_fn=lambda u, g: False,
    )
    assert res["provisioned"] is True
    assert res["group_membership_added"] is True
    assert res["login_session_refresh_required"] is True
    assert ["usermod", "-aG", "locus-operators", "bamn"] in cmds
    assert (tmp_path / "tmpfiles.d" / "locus-operator.conf").is_file()


# ---------------------------------------------------------------------------
# LOC-R20-13: Sequential A -> B -> C deployments preserve historical journals
# ---------------------------------------------------------------------------

def test_loc_r20_13_sequential_deployments_preserve_historical_journals(tmp_path):
    deploy_dir = tmp_path / "locus-deploy"
    journal_path = deploy_dir / "cutover-transaction.json"

    tx_ids = []
    for idx, rel in enumerate(("locus-relA", "locus-relB", "locus-relC"), start=1):
        plan = {
            "_plan_sha256": str(idx) * 64,
            "phase": "upgrade",
            "release_id": rel,
            "source_commit": "a" * 40,
            "artifact_identity": "b" * 64,
            "rollback_release": {"release_id": "locus-prev"},
        }
        j = executor.CutoverTransactionJournal.open_or_create(journal_path, plan, "boot-1")
        j.complete_stage("COMPLETE", {"done": idx})
        tx_ids.append(j.data["transaction_id"])

    # All 3 terminal transaction journals remain immutably preserved in transactions/!
    tx_dir = deploy_dir / "transactions"
    for tid in tx_ids:
        p = tx_dir / f"{tid}.json"
        assert p.is_file(), f"historical journal lost: {p}"
        data = json.loads(p.read_text(encoding="utf-8"))
        assert data["state"] == "COMPLETE"

    cur = json.loads((deploy_dir / "current-transaction.json").read_text(encoding="utf-8"))
    assert cur["transaction_id"] == tx_ids[-1]

    # Projection writer reports OSError instead of silently swallowing it!
    bad_proj = executor.write_sanitized_status_projection(
        {"release_id": "locus-relC", "state": "COMPLETE"},
        tmp_path / "nonexistent-parent-file",
    )
    # Create a file where parent dir would be to force OSError.
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("x", encoding="utf-8")
    err_proj = executor.write_sanitized_status_projection(
        {"release_id": "locus-relC", "state": "COMPLETE"},
        blocker / "status.json",
    )
    assert err_proj["published"] is False
    assert err_proj["error"] is not None


# ---------------------------------------------------------------------------
# LOC-R20-15: Stronger migration verification & completed-checkpoint reconciliation
# ---------------------------------------------------------------------------

def test_loc_r20_15_migration_verification_modes_schema_and_completed_reconcile(tmp_path):
    gw_dir = tmp_path / "gw"
    gw_dir.mkdir()
    ledger = gw_dir / "ledger.sqlite3"
    c = sqlite3.connect(ledger)
    c.execute("CREATE TABLE wrong_unrelated_table (id INTEGER PRIMARY KEY)")
    c.commit()
    c.close()
    ledger.chmod(0o600)

    cred = gw_dir / "status_secret"
    cred.write_text("secret\n", encoding="utf-8")
    cred.chmod(0o640)  # Group-readable credential MUST fail!

    receipt = tmp_path / "rec.json"
    plan_sha = "e" * 64
    receipt.write_text(json.dumps({"complete": True, "plan_sha256": plan_sha}), encoding="utf-8")
    receipt.chmod(0o600)

    inv = [
        {"domain": "accounting", "kind": "sqlite", "relative_path": "ledger.sqlite3"},
        {"domain": "operator", "kind": "file", "relative_path": "status_secret"},
        {"domain": "operator", "kind": "file", "relative_path": "../escape"},
    ]
    ver = executor.verify_migrated_state_integrity(
        expected_plan_sha256=plan_sha,
        expected_snapshot_dir=None,
        state_inventory=inv,
        destination_roots={"gateway": gw_dir},
        migration_receipt_path=receipt,
    )
    assert ver["verified"] is False
    assert any("sqlite_schema_incompatible" in p for p in ver["problems"])
    assert any("unsafe_destination_mode:operator" in p for p in ver["problems"])
    assert any("destination_escapes_root" in p for p in ver["problems"])

    # Previously completed STATE_MIGRATED is invalidated when current verification fails!
    rec = executor.reconcile_cutover_resume(
        {"phase": "cutover", "release_id": "locus-x", "_plan_sha256": plan_sha},
        {"completed_stages": ["STATE_SNAPSHOT_VERIFIED", "STATE_MIGRATED"], "plan_sha256": plan_sha, "receipts": {}},
        {"migrated_state_verification": ver, "candidate_gateway_active": False, "authority_active": True},
    )
    assert "STATE_MIGRATED" in rec["invalidated_stages"]
    assert "STATE_MIGRATED" not in rec["effective_completed_stages"]


# ---------------------------------------------------------------------------
# LOC-R20-16: Live-provider qualification honest classification & route inventory
# ---------------------------------------------------------------------------

def test_loc_r20_16_provider_qualification_honest_classification(tmp_path):
    cfg = tmp_path / "gateway.toml"
    routes = ["freeinference", "staging", "jev", "openrouter", "nvidia-nim", "freetheai", "meta"]
    cfg.write_text("".join(f"[environments.{r}]\nenabled = true\n" for r in routes), encoding="utf-8")

    out_path = tmp_path / "matrix.json"
    rc = live_qual.main(["--config", str(cfg), "--output", str(out_path)])
    assert rc == 0
    data = json.loads(out_path.read_text(encoding="utf-8"))
    assert data["matrix_status"] == "PROVIDER_QUALIFICATION_MATRIX_READY"
    assert data["runner_status"] == "PROVIDER_QUALIFICATION_RUNNER_READY"
    assert data["qualification_status"] == "LIVE_PROVIDER_QUALIFICATION_PENDING"
    assert data["live_traffic_executed"] is False
    discovered = sorted(item["route"] for item in data["routes"])
    assert discovered == sorted(routes)
    assert "staging" in discovered
    assert "opencode-go" not in discovered

    # --authorize-live-traffic without --execute + --confirm-live-budget is refused (zero live traffic sent).
    rc_auth = live_qual.main(["--config", str(cfg), "--authorize-live-traffic"])
    assert rc_auth == 2
