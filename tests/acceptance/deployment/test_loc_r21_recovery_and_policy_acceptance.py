"""Comprehensive acceptance & regression tests for LOC-R21-01 through LOC-R21-10."""
from __future__ import annotations

import errno
import json
from pathlib import Path
import sqlite3

import pytest

from gateway.control.profile import (
    ControlTransport,
    CredentialSource,
    DeploymentMode,
    OperatorConnectionProfile,
    OperatorDiscoveryContext,
    resolve_operator_connection_profile,
)
from gateway.runtime import operator_cli
from ops import deploy_locus as planner
from ops import locus_deploy_executor as executor


# ---------------------------------------------------------------------------
# LOC-R21-01: Explicit connection-error classification (no false "offline")
# ---------------------------------------------------------------------------

def test_loc_r21_01_connection_error_classification():
    sys_profile = OperatorConnectionProfile(
        deployment_mode=DeploymentMode.SYSTEM_SERVICE,
        transport=ControlTransport.UNIX_PEERCRED_SOCKET,
        endpoint=Path("/run/locus-operator/control.sock"),
        expected_service_uid=997,
        release_id="locus-test",
        credential_source=CredentialSource.UNIX_PEERCRED,
    )

    # EACCES with stale supplementary group -> exact newgrp remediation (NEVER "Is Locus running?").
    msg_stale = operator_cli.classify_control_connection_error(
        PermissionError(errno.EACCES, "Permission denied"),
        profile=sys_profile,
        operator_group="locus-operators",
        process_groups={1000},
        user_in_group_db=True,
        expected_group_gid=992,
    )
    assert "newgrp locus-operators" in msg_stale
    assert "No service restart is required" in msg_stale
    assert "Is Locus running?" not in msg_stale

    # EACCES when user is NOT in group DB -> permission denied, NOT newgrp suggestion.
    msg_denied = operator_cli.classify_control_connection_error(
        PermissionError(errno.EACCES, "Permission denied"),
        profile=sys_profile,
        operator_group="locus-operators",
        process_groups={1000},
        user_in_group_db=False,
        expected_group_gid=992,
    )
    assert "permission denied" in msg_denied.lower()
    assert "newgrp" not in msg_denied

    # ENOENT, ECONNREFUSED, TimeoutError are distinct diagnostics.
    assert "unavailable" in operator_cli.classify_control_connection_error(
        FileNotFoundError(errno.ENOENT, "No such file"), profile=sys_profile
    ).lower()
    assert "not accepting connections" in operator_cli.classify_control_connection_error(
        ConnectionRefusedError(errno.ECONNREFUSED, "Refused"), profile=sys_profile
    ).lower()
    assert "did not respond" in operator_cli.classify_control_connection_error(
        TimeoutError("timed out"), profile=sys_profile
    ).lower()


# ---------------------------------------------------------------------------
# LOC-R21-02: Injectable OperatorDiscoveryContext isolates from installed host
# ---------------------------------------------------------------------------

def test_loc_r21_02_discovery_context_isolates_from_host(tmp_path):
    fake_home = tmp_path / "home"
    (fake_home / ".local" / "state" / "locus").mkdir(parents=True)
    ctx = OperatorDiscoveryContext(
        home=fake_home,
        descriptor_path=tmp_path / "absent-descriptor.json",
        system_operator_socket=tmp_path / "absent-sys.sock",
        environment={},
    )
    prof = resolve_operator_connection_profile(context=ctx)
    assert prof.deployment_mode == DeploymentMode.USER_SERVICE
    assert str(prof.endpoint).startswith(str(fake_home))


# ---------------------------------------------------------------------------
# LOC-R21-03: Separate rollback evidence classes & rehearsal receipt binding
# ---------------------------------------------------------------------------

def test_loc_r21_03_rollback_rehearsal_validation():
    good_rehearsal = {
        "schema_version": 1,
        "passed": True,
        "candidate_release_id": "locus-cand",
        "rollback_release_id": "locus-prev",
        "rollback_artifact_digest": "a" * 64,
        "rollback_execution_environment_digest": "b" * 64,
        "state_schema_compatible": True,
        "authority_protocol_compatible": True,
        "post_rollback_gateway_ready": True,
        "post_rollback_dashboard_ready": True,
        "accounting_continuity_verified": True,
    }
    validated = planner.validate_rollback_rehearsal_receipt(
        good_rehearsal,
        expected_candidate_release_id="locus-cand",
        expected_rollback_release_id="locus-prev",
        expected_rollback_artifact_digest="a" * 64,
        expected_rollback_exec_env_digest="b" * 64,
    )
    assert validated["passed"] is True

    # Missing required predicate fails closed!
    bad = dict(good_rehearsal, post_rollback_dashboard_ready=False)
    with pytest.raises(ValueError, match="missing required verified predicates"):
        planner.validate_rollback_rehearsal_receipt(
            bad,
            expected_candidate_release_id="locus-cand",
            expected_rollback_release_id="locus-prev",
            expected_rollback_artifact_digest="a" * 64,
        )


# ---------------------------------------------------------------------------
# LOC-R21-04 & LOC-R21-05: Mandatory preservation gate + traffic exposure classes
# ---------------------------------------------------------------------------

def test_loc_r21_04_and_05_traffic_exposure_and_mandatory_preservation_gate():
    # Pre-authorization -> TRAFFIC_NOT_POSSIBLE
    assert executor.classify_candidate_traffic_exposure({
        "state": "ACTIVATED_PAUSED",
        "completed_stages": ["CANDIDATE_VERIFIED"],
    }) == "TRAFFIC_NOT_POSSIBLE"

    # Admission-opening intent persisted before crash -> TRAFFIC_MAY_HAVE_OCCURRED!
    assert executor.classify_candidate_traffic_exposure({
        "state": "ACTIVATION_AUTHORIZED",
        "completed_stages": ["CANDIDATE_VERIFIED", "ACTIVATION_AUTHORIZED"],
        "admission_open_intent_persisted": True,
    }) == "TRAFFIC_MAY_HAVE_OCCURRED"

    # Completed ACTIVATED -> TRAFFIC_OBSERVED
    assert executor.classify_candidate_traffic_exposure({
        "state": "SERVING",
        "completed_stages": ["ACTIVATED"],
    }) == "TRAFFIC_OBSERVED"

    plan = {
        "release_id": "locus-bad",
        "rollback_release": {"release_id": "locus-prev", "commit": "1" * 40, "artifact_digest": "2" * 64},
    }
    uncertain_journal = {
        "state": "ACTIVATION_AUTHORIZED",
        "pending_stage": "ACTIVATED",
        "admission_open_intent_persisted": True,
        "completed_stages": ["CANDIDATE_VERIFIED", "ACTIVATION_AUTHORIZED"],
    }
    # Failed schema compatibility MUST block restoration even when services would start!
    res = executor.execute_operational_rollback(
        plan=plan,
        journal_data=uncertain_journal,
        reason="crash mid-activation",
        fence_candidate_fn=lambda: True,
        verify_rollback_target_fn=lambda m: {"verified": True},
        capture_post_cutover_state_fn=lambda: {
            "accounting_continuity_verified": True,
            "schema_compatibility_verified": False,
            "authority_recovery_verified": True,
            "required_domains_verified": True,
        },
        start_rollback_services_fn=lambda r: {"started": True},
        verify_restored_gateway_fn=lambda r: {"verified": True},
        verify_restored_dashboard_fn=lambda r: {"verified": True},
    )
    assert res["restored"] is False
    assert "schema compatibility" in res["restoration_error"]


# ---------------------------------------------------------------------------
# LOC-R21-06: Authority dir existence alone is NOT authority recovery verification
# ---------------------------------------------------------------------------

def test_loc_r21_06_authority_observation_required_and_backup_verified(tmp_path):
    gw_dir = tmp_path / "gw"
    dash_dir = tmp_path / "dash"
    cfg_dir = tmp_path / "cfg"
    auth_dir = tmp_path / "auth"
    snap_parent = tmp_path / "snaps"
    for d in (gw_dir, dash_dir, cfg_dir, auth_dir, snap_parent):
        d.mkdir()
    c = sqlite3.connect(gw_dir / "ledger.sqlite3")
    c.execute("CREATE TABLE usage_events (id INTEGER PRIMARY KEY, req TEXT)")
    c.commit()
    c.close()
    (cfg_dir / "gateway.toml").write_text("[gateway]\n", encoding="utf-8")
    (auth_dir / "wal.log").write_bytes(b"wal")

    # Without authority_observation, authority_recovery_verified MUST be False!
    r_no_obs = executor.capture_and_verify_forward_state(
        transaction_id="tx-1",
        source_release_id="locus-B",
        destination_release_id="locus-A",
        gateway_state_dir=gw_dir,
        dashboard_state_dir=dash_dir,
        config_dir=cfg_dir,
        authority_state_dir=auth_dir,
        snapshot_parent=snap_parent,
    )
    assert r_no_obs.authority_recovery_verified is False
    assert r_no_obs.required_domains_verified is False
    assert r_no_obs.domain_details["accounting"]["backup_verified"] is True


# ---------------------------------------------------------------------------
# LOC-R21-07: Accounting-mode agreement alone MUST NOT satisfy concurrency policy
# ---------------------------------------------------------------------------

def test_loc_r21_07_accounting_mode_alone_rejected():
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
        "accounting": {"available": True, "accounting_mode": "durable", "budget_mode": "observe"},
    }
    worker = {"authority_instance_id": "inst-1", "epoch": 1, "policy_revision": 5, "policy_fingerprint": fp}
    broker = {"detail": {"authority_instance_id": "inst-1", "epoch": 1, "policy_revision": 5, "policy_fingerprint": fp}}

    # Only budget_mode + accounting_mode with empty limits & no fingerprint -> MUST FAIL!
    with pytest.raises(executor.DeployExecutorError, match="physical concurrency policy coverage is missing"):
        executor.verify_candidate_policy_binding(
            approved_plan={
                "expected_capacity_policy": {
                    "budget_mode": "observe",
                    "accounting_mode": "durable",
                    "limits": {},
                    "adaptive_bounds": {},
                }
            },
            candidate_readiness=readiness,
            candidate_status=status,
            authority_observation=worker,
            broker_observation=broker,
        )


# ---------------------------------------------------------------------------
# LOC-R21-09 & LOC-R21-10: Recovery profile isolation & pending-disruptive resume
# ---------------------------------------------------------------------------

def test_loc_r21_09_and_10_recovery_profile_and_disruptive_reconciliation():
    candidate_plan = {
        "release_id": "locus-cand",
        "source_commit": "b" * 40,
        "artifact_identity": "c" * 64,
        "configured_routes": ["freeinference", "meta", "openrouter"],
        "production_env": {"LOCUS_BUDGET_MODE": "enforce"},
        "rollback_release": {"release_id": "locus-prev", "commit": "a" * 40, "artifact_digest": "d" * 64},
        "recovery_profile": {
            "release_id": "locus-prev",
            "source_commit": "a" * 40,
            "artifact_identity": "d" * 64,
            "configured_routes": ["freeinference", "meta"],
            "production_env": {"LOCUS_BUDGET_MODE": "observe"},
        },
    }
    rb_plan = executor.build_rollback_verification_plan(candidate_plan)
    assert rb_plan["release_id"] == "locus-prev"
    assert rb_plan["configured_routes"] == ["freeinference", "meta"]
    assert rb_plan["production_env"]["LOCUS_BUDGET_MODE"] == "observe"

    # Reconcile journal interrupted mid-INGRESS_FENCED (pending_stage set, not yet in completed_stages)
    rec = executor.reconcile_cutover_resume(
        {"phase": "upgrade", "release_id": "locus-cand", "_plan_sha256": "1" * 64},
        {
            "completed_stages": ["PLAN_VERIFIED", "CANDIDATE_QUALIFIED", "ROLLBACK_VERIFIED"],
            "pending_stage": "INGRESS_FENCED",
            "unit_replacements": {"locus-gateway@.service": {"action": "replaced"}},
            "recovery_in_progress": False,
        },
        {"candidate_gateway_active": False, "authority_active": True, "previous_gateway_active": False},
    )
    assert rec["disruptive_reconciliation"]["interrupted_during_disruptive_stage"] is True
    assert "locus-gateway@.service" in rec["disruptive_reconciliation"]["unit_replacements_recorded"]
