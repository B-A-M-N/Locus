"""Comprehensive integration & interruption tests for Phase 2 cutover executor (LOC-R01..R17)."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess

import pytest

from ops import locus_deploy_executor as executor
from ops import deploy_locus as planner
from ops import qualify_system_go as qsg


def _valid_cutover_plan(tmp_path: Path, **overrides) -> dict:
    plan = {
        "schema": executor.PLAN_SCHEMA,
        "phase": "cutover",
        "created_unix": 1796160000,
        "operator_user": "bamn",
        "release_id": "locus-abc123456789",
        "source_commit": "a" * 40,
        "artifact_identity": "b" * 64,
        "executor_digest": "c" * 64,
        "staged_source": str(tmp_path / "staged"),
        "configured_routes": ["freeinference", "openrouter"],
        "production_env": {
            "LOCUS_BUDGET_MODE": "observe",
            "LOCUS_ACCOUNTING_MODE": "durable",
            "LOCUS_LEDGER_PATH": "/var/lib/locus-gateway/ledger.sqlite3",
        },
        "policy_diff": {"preserved_keys": ["LOCUS_BUDGET_MODE"], "translated_path_keys": ["LOCUS_LEDGER_PATH"], "changes": {}, "unintended_policy_drift": False},
        "state_inventory": [
            {"domain": "accounting", "kind": "sqlite", "source": "/home/bamn/.local/state/locus/ledger.sqlite3", "relative_path": "ledger.sqlite3"},
        ],
        "domain_classification": {"accounting": "present"},
        "rollback_release": {
            "verified": True,
            "recoverable": True,
            "release_id": "locus-rollback0001",
            "commit": "c" * 40,
            "artifact_digest": "d" * 64,
            "recovery_reference": "/usr/local/share/locus/applications/locus-rollback0001",
        },
        "rollback_qualification_receipt": {"passed": True, "state_preserving_verified": True},
        "legacy_journal_sha256": "e" * 64,
        "host_baseline": {"boot_id": "boot-1"},
        "rollback_policy": "state_preserving_forward_capture",
    }
    plan.update(overrides)
    raw = json.dumps(plan, sort_keys=True).encode("utf-8")
    plan["_plan_sha256"] = hashlib.sha256(raw).hexdigest()
    return plan


def _install_stub_app(destination: Path) -> dict:
    """Materialize a minimal installed candidate carrying the accounting
    preflight script (LOC-R35-001: the transaction stage requires it)."""
    (destination / "ops").mkdir(parents=True, exist_ok=True)
    (destination / "venv" / "bin").mkdir(parents=True, exist_ok=True)
    (destination / "ops" / "accounting_policy_preflight.py").write_text(
        "import json\nprint(json.dumps({'verdict': 'coherent', 'problems': []}))\n",
        encoding="utf-8",
    )
    (destination / "venv" / "bin" / "python").write_text(
        "#!/bin/sh\nexec /usr/bin/python3 \"$@\"\n", encoding="utf-8")
    (destination / "venv" / "bin" / "python").chmod(0o755)
    return {
        "action": "installed",
        "destination": str(destination),
        "execution_environment": {"execution_environment_digest": "f" * 64},
    }


def _fake_service_identity_run(argv, **kwargs):
    """Simulate runuser service-identity execution for the preflight."""
    joined = " ".join(argv)
    if "mode=ro" in joined or "os.access" in joined:
        payload = '{"ok": true}'
    else:
        payload = '{"verdict": "coherent", "problems": []}'
    return subprocess.CompletedProcess(argv, 0, stdout=payload, stderr="")


def _make_stub_ops(tmp_path: Path, calls: list[str], *, fail_on: dict[str, Exception] | None = None) -> executor.CutoverHostOps:
    fail_on = fail_on or {}

    def _step(name: str, ret: dict):
        calls.append(name)
        if name in fail_on:
            raise fail_on[name]
        return ret

    return executor.CutoverHostOps(
        boot_id=lambda: "boot-1",
        install_app=lambda p: _step("install_app", _install_stub_app(tmp_path / "installed_app")),
        verify_qualification=lambda p, a: _step("verify_qualification", {"passed": True}),
        verify_rollback_release=lambda p: _step("verify_rollback_release", {"verified": True}),
        install_units_and_creds=lambda p, app: _step("install_units_and_creds", {"credentials": {}}),
        fence_legacy_ingress=lambda p: _step("fence_legacy_ingress", {"fenced": True, "active": 0, "queued": 0}),
        quiesce_legacy_writers=lambda p: _step("quiesce_legacy_writers", {"writers_stopped": True, "live_writer_pids": []}),
        snapshot_state=lambda p, app, q: _step("snapshot_state", {"snapshot_dir": str(tmp_path / "snap"), "verified": True}),
        migrate_state=lambda p, app, q, s: _step("migrate_state", {"applied_count": 1}),
        start_and_verify_authority=lambda app: _step("start_and_verify_authority", {
            "authority_instance_id": "auth-1", "epoch": 3, "policy_revision": 8, "policy_fingerprint": "1" * 64,
        }),
        start_candidate_paused=lambda p: _step("start_candidate_paused", {"gateway_unit": f"locus-gateway@{p['release_id']}.service"}),
        verify_candidate_paused=lambda p, a: _step("verify_candidate_paused", {
            "unit": f"locus-gateway@{p['release_id']}.service", "main_pid": 9001,
            "executable": "/usr/local/share/locus/applications/locus-abc123456789/venv/bin/python",
            "release_id": p["release_id"], "commit": p["source_commit"], "artifact_digest": p["artifact_identity"],
            "live_routes": p["configured_routes"], "config_digest": "2" * 64,
        }),
        resume_and_verify_candidate=lambda p, a: _step("resume_and_verify_candidate", {"ready": True, "http_status": 200}),
        enable_candidate_units=lambda p: _step("enable_candidate_units", {"enabled_units": [f"locus-gateway@{p['release_id']}.service"]}),
        reconcile_legacy_tx=lambda p, app, obs: _step("reconcile_legacy_tx", {"state": "SUPERSEDED"}),
        rollback_on_failure=lambda p, j, r: _step("rollback_on_failure", {"restored": True, "reason": r}),
        accounting_preflight_runner=_fake_service_identity_run,
    )


def test_cutover_full_happy_path_and_idempotent_reapplication(tmp_path):
    """LOC-R04, R16: full lifecycle succeeds; repeated application of same plan is idempotent."""
    plan = _valid_cutover_plan(tmp_path)
    journal = tmp_path / "cutover.json"
    lock = tmp_path / "exec.lock"
    calls: list[str] = []
    ops = _make_stub_ops(tmp_path, calls)

    result = executor.run_cutover_transaction(plan, journal_path=journal, ops=ops, lock_path=lock)
    assert result["state"] == "COMPLETE"
    assert "enable_candidate_units" in calls
    # Verify enable happened AFTER resume_and_verify_candidate (LOC-R05).
    assert calls.index("resume_and_verify_candidate") < calls.index("enable_candidate_units")

    # Re-applying the exact same completed plan is a safe idempotent no-op.
    calls.clear()
    second = executor.run_cutover_transaction(plan, journal_path=journal, ops=ops, lock_path=lock)
    assert second["state"] == "COMPLETE"
    assert calls == []


def test_cutover_interruption_after_migration_resumes_without_duplicating_migration(tmp_path):
    """LOC-R04, R16: process killed after migration resumes deterministically without re-migrating."""
    plan = _valid_cutover_plan(tmp_path)
    journal = tmp_path / "cutover.json"
    lock = tmp_path / "exec.lock"

    # Simulate abrupt crash (SystemExit) right before authority verification (after STATE_MIGRATED).
    calls1: list[str] = []
    ops1 = _make_stub_ops(tmp_path, calls1, fail_on={"start_and_verify_authority": SystemExit(137)})
    with pytest.raises(SystemExit):
        executor.run_cutover_transaction(plan, journal_path=journal, ops=ops1, lock_path=lock)

    saved = json.loads(journal.read_text())
    assert "STATE_MIGRATED" in saved["completed_stages"]
    assert "ACTIVATED" not in saved["completed_stages"]
    # Units must NEVER be enabled before activation predicates pass (reboot safety!).
    assert "enable_candidate_units" not in calls1

    # Resume with the same plan: MUST NOT re-run snapshot_state or migrate_state!
    calls2: list[str] = []
    ops2 = _make_stub_ops(tmp_path, calls2)
    resumed = executor.run_cutover_transaction(plan, journal_path=journal, ops=ops2, lock_path=lock)
    assert resumed["state"] == "COMPLETE"
    assert "snapshot_state" not in calls2
    assert "migrate_state" not in calls2
    assert "start_and_verify_authority" in calls2
    assert "enable_candidate_units" in calls2


def test_cutover_rejects_conflicting_plan_while_unfinished_transaction_exists(tmp_path):
    """LOC-R04, R16: conflicting deployment plan is rejected while a transaction is in progress."""
    plan1 = _valid_cutover_plan(tmp_path, release_id="locus-plan-one")
    plan2 = _valid_cutover_plan(tmp_path, release_id="locus-plan-two")
    journal = tmp_path / "cutover.json"
    lock = tmp_path / "exec.lock"

    ops1 = _make_stub_ops(tmp_path, [], fail_on={"migrate_state": SystemExit(137)})
    with pytest.raises(SystemExit):
        executor.run_cutover_transaction(plan1, journal_path=journal, ops=ops1, lock_path=lock)

    ops2 = _make_stub_ops(tmp_path, [])
    with pytest.raises(executor.DeployExecutorError, match="DIFFERENT plan"):
        executor.run_cutover_transaction(plan2, journal_path=journal, ops=ops2, lock_path=lock)


def test_cutover_dashboard_or_readiness_failure_triggers_rollback_without_enabling(tmp_path):
    """LOC-R05, R16: failure during activation triggers rollback and never enables units."""
    plan = _valid_cutover_plan(tmp_path)
    journal = tmp_path / "cutover.json"
    lock = tmp_path / "exec.lock"
    calls: list[str] = []
    ops = _make_stub_ops(
        tmp_path, calls,
        fail_on={"resume_and_verify_candidate": executor.DeployExecutorError("HTTP 503")},
    )
    with pytest.raises(executor.DeployExecutorError, match="HTTP 503"):
        executor.run_cutover_transaction(plan, journal_path=journal, ops=ops, lock_path=lock)

    assert "rollback_on_failure" in calls
    assert "enable_candidate_units" not in calls
    saved = json.loads(journal.read_text())
    assert saved["state"] == "ROLLED_BACK"


def test_canonical_readiness_predicate_rejects_503_and_unhealthy_go_authority_loc_r06():
    """LOC-R06: HTTP 503 with admission=ready & go serving=True MUST fail cutover."""
    expected_auth = {
        "authority_instance_id": "auth-inst-1",
        "epoch": 4,
        "policy_revision": 10,
        "policy_fingerprint": "a" * 64,
    }
    good_payload = {
        "admission": {"state": "ready"},
        "go_authority": {
            "mode": "go",
            "serving": True,
            "available": True,
            "blocking": False,
            "recovery_pending": False,
            "draining": False,
            "authority_instance_id": "auth-inst-1",
            "authority_epoch": 4,
            "policy_revision": 10,
            "policy_fingerprint": "a" * 64,
        },
    }
    assert executor.check_canonical_readiness_predicate(200, good_payload, expected_authority=expected_auth)["ready"] is True

    # HTTP 503 MUST fail even when admission=ready and serving=True!
    with pytest.raises(executor.DeployExecutorError, match="HTTP status is 503"):
        executor.check_canonical_readiness_predicate(503, good_payload, expected_authority=expected_auth)

    # available=False MUST fail!
    bad_avail = json.loads(json.dumps(good_payload))
    bad_avail["go_authority"]["available"] = False
    with pytest.raises(executor.DeployExecutorError, match="available is not True"):
        executor.check_canonical_readiness_predicate(200, bad_avail, expected_authority=expected_auth)

    # Authority instance mismatch MUST fail!
    bad_inst = json.loads(json.dumps(good_payload))
    bad_inst["go_authority"]["authority_instance_id"] = "other-instance"
    with pytest.raises(executor.DeployExecutorError, match="authority_instance_id"):
        executor.check_canonical_readiness_predicate(200, bad_inst, expected_authority=expected_auth)


def test_plan_validation_enforces_mandatory_sha_and_rejects_unknown_fields_loc_r02(tmp_path):
    """LOC-R02: mandatory plan digest, unknown-field rejection, disallowed env keys."""
    plan = _valid_cutover_plan(tmp_path)
    plan.pop("_plan_sha256")
    pfile = tmp_path / "plan.json"
    raw = json.dumps(plan, sort_keys=True).encode("utf-8")
    pfile.write_bytes(raw)
    sha = hashlib.sha256(raw).hexdigest()

    assert executor.verify_plan_integrity(pfile, sha)["phase"] == "cutover"

    # Empty SHA refused.
    with pytest.raises(executor.DeployExecutorError, match="mandatory"):
        executor.verify_plan_integrity(pfile, "")

    # Unknown field refused.
    plan["arbitrary_exec"] = "/bin/sh"
    raw2 = json.dumps(plan, sort_keys=True).encode("utf-8")
    pfile.write_bytes(raw2)
    with pytest.raises(executor.DeployExecutorError, match="unknown fields"):
        executor.verify_plan_integrity(pfile, hashlib.sha256(raw2).hexdigest())

    # Empty state_inventory refused (LOC-R10).
    plan.pop("arbitrary_exec")
    plan["state_inventory"] = []
    raw3 = json.dumps(plan, sort_keys=True).encode("utf-8")
    pfile.write_bytes(raw3)
    with pytest.raises(executor.DeployExecutorError, match="state_inventory must be non-empty"):
        executor.verify_plan_integrity(pfile, hashlib.sha256(raw3).hexdigest())


def test_execution_environment_verification_catches_tampering_and_relocation_loc_r01_r11(tmp_path):
    """LOC-R01, R11: detects modified site-packages, relocated shebangs, and symlinks."""
    rel = tmp_path / "locus-test"
    venv = rel / "venv"
    (venv / "bin").mkdir(parents=True)
    sp = venv / "lib" / "python3.10" / "site-packages"
    sp.mkdir(parents=True)
    (venv / "bin" / "python").symlink_to("/usr/bin/python3")
    for s in ("locus", "locus-dashboard"):
        p = venv / "bin" / s
        p.write_text(f"#!{rel}/venv/bin/python\nprint('ok')\n")
        p.chmod(0o755)
    dep = sp / "mod.py"
    dep.write_text("X = 1\n")

    meta = executor.compute_execution_environment_digest(venv, expected_final_root=rel)
    (rel / executor.EXECUTION_ENV_NAME).write_text(json.dumps(meta))
    assert executor.verify_execution_environment(rel)["execution_environment_digest"] == meta["execution_environment_digest"]

    # 1. Modified dependency MUST fail!
    dep.write_text("X = 2  # tampered\n")
    with pytest.raises(executor.DeployExecutorError, match="digest mismatch"):
        executor.verify_execution_environment(rel)
    dep.write_text("X = 1\n")

    # 2. Relocated shebang pointing to staging dir MUST fail!
    (venv / "bin" / "locus-dashboard").write_text("#!/home/bamn/Locus/.qualification/staged/x/venv/bin/python\n")
    (venv / "bin" / "locus-dashboard").chmod(0o755)
    with pytest.raises(executor.DeployExecutorError, match="relocated venv detected"):
        executor.compute_execution_environment_digest(venv, expected_final_root=rel)
    (venv / "bin" / "locus-dashboard").write_text(f"#!{rel}/venv/bin/python\nprint('ok')\n")
    (venv / "bin" / "locus-dashboard").chmod(0o755)

    # 3. Malicious symlink inside site-packages MUST fail!
    (sp / "evil.py").symlink_to("/etc/passwd")
    with pytest.raises(executor.DeployExecutorError, match="symlink"):
        executor.compute_execution_environment_digest(venv, expected_final_root=rel)


def test_reused_file_validates_mode_loc_r13(tmp_path):
    """LOC-R13: reused file with wrong permissions must be refused."""
    src = tmp_path / "cred"
    src.write_text("secret-bytes")
    dst = tmp_path / "dst_cred"
    dst.write_text("secret-bytes")
    dst.chmod(0o644)
    with pytest.raises(executor.DeployExecutorError, match="has mode 0o644, expected 0o400"):
        executor.install_or_reuse_file(source=src, destination=dst, mode=0o400)


def test_authority_verifier_refuses_missing_liability_fields_loc_r09():
    """LOC-R09: missing liability counters must NOT default to zero."""
    health = {
        "ok": True,
        "authority_instance_id": "inst-1",
        "epoch": 2,
        "policy_revision": 5,
        "policy_fingerprint": "a" * 64,
        "recovery_pending": False,
        "draining": False,
        "active": 0,
        "queued": 0,
        "retained": 0,
        # 'uncertain' intentionally omitted!
    }
    broker = {"detail": {"authority_instance_id": "inst-1", "epoch": 2, "policy_revision": 5, "policy_fingerprint": "a" * 64}}
    with pytest.raises(qsg.QualificationError, match="missing required integer field: uncertain"):
        qsg.verify_authority_and_broker_state(authority_health=health, broker_snapshot=broker)


def test_production_env_preserves_serving_policy_without_hardcoded_limits_loc_r12(tmp_path):
    """LOC-R12: never imposes hardcoded LOCUS_MAX_PER_CLIENT=8; preserves actual serving env."""
    env_file = tmp_path / "gateway.env"
    env_file.write_text(
        "LOCUS_BUDGET_MODE=observe\n"
        "LOCUS_LEDGER_PATH=/home/bamn/.local/state/locus/ledger.sqlite3\n"
    )
    after, diff = planner.extract_effective_production_env(
        systemd_unit_env={"LOCUS_MAX_PER_CLIENT": "12"},
        gateway_env_path=env_file,
    )
    assert after["LOCUS_MAX_PER_CLIENT"] == "12"
    assert after["LOCUS_LEDGER_PATH"] == "/var/lib/locus-gateway/ledger.sqlite3"
    assert diff["translated_path_keys"] == ["LOCUS_LEDGER_PATH"]
    assert diff["unintended_policy_drift"] is False


def test_verify_candidate_policy_binding_allows_legitimate_revision_advance_loc_r18_01():
    """LOC-R18-01: revision 10 -> 12 publication passes when gateway == worker == broker; fails on mismatch."""
    fp = "f" * 64
    plan = {"release_id": "locus-test12345678", "expected_policy_fingerprint": fp}
    readiness = {
        "go_authority": {
            "mode": "go",
            "serving": True,
            "available": True,
            "blocking": False,
            "recovery_pending": False,
            "draining": False,
            "authority_instance_id": "inst-prod",
            "authority_epoch": 1,
            "policy_revision": 12,
            "policy_fingerprint": fp,
        },
        "runtime_publication": {"generation": 1, "ready": True, "failed_effects": []},
    }
    status = {"draining": True, "generation": 1}
    worker_obs = {
        "authority_instance_id": "inst-prod",
        "epoch": 1,
        "policy_revision": 12,
        "policy_fingerprint": fp,
    }
    broker_obs = {
        "detail": {
            "authority_instance_id": "inst-prod",
            "epoch": 1,
            "policy_revision": 12,
            "policy_fingerprint": fp,
        }
    }

    res = executor.verify_candidate_policy_binding(
        approved_plan=plan,
        candidate_readiness=readiness,
        candidate_status=status,
        authority_observation=worker_obs,
        broker_observation=broker_obs,
    )
    assert res["verified"] is True
    assert res["policy_revision"] == 12
    assert res["three_way_agreement"] is True

    # Broker disagreement MUST fail
    bad_broker = {"detail": {**broker_obs["detail"], "policy_revision": 10}}
    with pytest.raises(executor.DeployExecutorError, match="policy_revision mismatch"):
        executor.verify_candidate_policy_binding(
            approved_plan=plan,
            candidate_readiness=readiness,
            candidate_status=status,
            authority_observation=worker_obs,
            broker_observation=bad_broker,
        )

    # Wrong fingerprint MUST fail
    bad_fp_worker = {**worker_obs, "policy_fingerprint": "a" * 64}
    with pytest.raises(executor.DeployExecutorError, match="policy_fingerprint mismatch"):
        executor.verify_candidate_policy_binding(
            approved_plan=plan,
            candidate_readiness=readiness,
            candidate_status=status,
            authority_observation=bad_fp_worker,
            broker_observation=broker_obs,
        )

    # Paused readiness requires draining=True (LOC-R18-05)
    paused = executor.check_paused_candidate_readiness(
        status,
        readiness,
        approved_plan=plan,
        authority_observation=worker_obs,
        broker_observation=broker_obs,
    )
    assert paused["paused_ready"] is True
    with pytest.raises(executor.DeployExecutorError, match="not admission-fenced"):
        executor.check_paused_candidate_readiness(
            {"draining": False, "generation": 1},
            readiness,
            approved_plan=plan,
            authority_observation=worker_obs,
            broker_observation=broker_obs,
        )


def test_reconcile_cutover_resume_and_safe_recovery_from_failed_journal_loc_r18_02_06_12(tmp_path):
    """LOC-R18-02, R18-06, R18-12: resume invalidates stopped candidate checkpoints but preserves STATE_MIGRATED."""
    plan = _valid_cutover_plan(tmp_path)
    journal_path = tmp_path / "cutover.json"
    lock_path = tmp_path / "lock"

    # Simulate exact production failure state: completed through ACTIVATION_AUTHORIZED,
    # then FAILED on stale policy_revision during ACTIVATED, leaving candidate stopped.
    pre_journal = {
        "schema": 1,
        "plan_sha256": plan["_plan_sha256"],
        "release_id": plan["release_id"],
        "boot_id": "boot-1",
        "state": "FAILED",
        "stage": "ACTIVATED",
        "revision": 12,
        "completed_stages": [
            "PLAN_VERIFIED",
            "CANDIDATE_QUALIFIED",
            "ROLLBACK_VERIFIED",
            "INGRESS_FENCED",
            "WRITERS_QUIESCED",
            "STATE_SNAPSHOT_VERIFIED",
            "STATE_MIGRATED",
            "AUTHORITY_VERIFIED",
            "CANDIDATE_STARTED_PAUSED",
            "CANDIDATE_VERIFIED",
            "ACTIVATION_AUTHORIZED",
        ],
        "pending_stage": "ACTIVATED",
        "receipts": {
            "PLAN_VERIFIED": {"destination": str(tmp_path / "app")},
            "WRITERS_QUIESCED": {"quiesced": True},
            "STATE_SNAPSHOT_VERIFIED": {"snapshot_dir": str(tmp_path / "snap")},
            "STATE_MIGRATED": {"migrated": True},
            "AUTHORITY_VERIFIED": {"authority_instance_id": "inst-1", "epoch": 1, "policy_revision": 10, "policy_fingerprint": "a" * 64},
            "CANDIDATE_VERIFIED": {"main_pid": 9999},
        },
        "rollback_reference": plan["rollback_release"],
        "updated_unix": 1700000000,
    }
    journal_path.write_text(json.dumps(pre_journal), encoding="utf-8")
    # LOC-R35-001: the resumed transaction runs the accounting preflight
    # against the recorded install destination; materialize it.
    _install_stub_app(tmp_path / "app")

    # Unit check of reconcile_cutover_resume directly
    rec = executor.reconcile_cutover_resume(
        plan,
        pre_journal,
        {
            "candidate_gateway_active": False,
            "candidate_gateway_pid": 0,
            "authority_active": True,
            "migrated_state_present": True,
            "legacy_tx_superseded": False,
        },
    )
    assert "STATE_MIGRATED" in rec["effective_completed_stages"]
    assert "CANDIDATE_STARTED_PAUSED" in rec["invalidated_stages"]
    assert "CANDIDATE_VERIFIED" in rec["invalidated_stages"]
    assert "AUTHORITY_VERIFIED" in rec["effective_completed_stages"]

    # Now execute full resume through run_cutover_transaction
    calls: list[str] = []
    ops = _make_stub_ops(tmp_path, calls)
    ops.observe_host_for_resume = lambda p: {
        "candidate_gateway_active": False,
        "candidate_gateway_pid": 0,
        "authority_active": True,
        "migrated_state_present": True,
        "legacy_tx_superseded": False,
    }
    ops.observe_live_authority = lambda app: {
        "authority_instance_id": "inst-1",
        "epoch": 1,
        "policy_revision": 12,
        "policy_fingerprint": "a" * 64,
    }
    ops.verify_dashboard = lambda p: {"verified": True, "http_status": 200}

    result = executor.run_cutover_transaction(plan, journal_path=journal_path, ops=ops, lock_path=lock_path)
    assert result["state"] == "COMPLETE"
    # MUST NOT re-run state migration or quiescence!
    assert "migrate_state" not in calls
    assert "snapshot_state" not in calls
    assert "quiesce_legacy_writers" not in calls
    # MUST re-run candidate startup, verification, and activation!
    assert "start_candidate_paused" in calls
    assert "verify_candidate_paused" in calls
    assert "resume_and_verify_candidate" in calls
    assert "enable_candidate_units" in calls
    assert "reconcile_legacy_tx" in calls


def test_structured_recovery_report_and_bounded_retry_on_stale_policy_loc_r18_03_16(tmp_path):
    """LOC-R18-03, R18-16: bounded retry recovers transient stale policy; unrecoverable emits recovery_report."""
    plan = _valid_cutover_plan(tmp_path)
    journal_path = tmp_path / "cutover.json"
    lock_path = tmp_path / "lock"
    calls: list[str] = []
    attempts = {"resume": 0}

    def flaky_resume(p, auth):
        attempts["resume"] += 1
        if attempts["resume"] == 1:
            raise executor.DeployExecutorError("candidate readiness predicate failed: policy_revision 12 != verified 10")
        calls.append("resume_and_verify_candidate")
        return {"ready": True}

    ops = _make_stub_ops(tmp_path, calls)
    ops.resume_and_verify_candidate = flaky_resume
    res = executor.run_cutover_transaction(plan, journal_path=journal_path, ops=ops, lock_path=lock_path)
    assert res["state"] == "COMPLETE"
    assert attempts["resume"] == 2

    # Unrecoverable failure emits structured recovery_report even if rollback raises
    journal_path2 = tmp_path / "cutover2.json"
    ops2 = _make_stub_ops(
        tmp_path,
        [],
        fail_on={"resume_and_verify_candidate": executor.DeployExecutorError("fatal readiness error")},
    )

    def broken_rollback(p, j, r):
        raise RuntimeError("systemctl dbus unavailable")

    ops2.rollback_on_failure = broken_rollback
    with pytest.raises(executor.DeployExecutorError):
        executor.run_cutover_transaction(plan, journal_path=journal_path2, ops=ops2, lock_path=lock_path)

    saved = json.loads(journal_path2.read_text())
    assert saved["state"] == "FAILED"
    assert saved["recovery_in_progress"] is False
    report = saved["recovery_report"]
    assert report["failed_stage"] == "ACTIVATED"
    assert report["retry_class"] in ("RECOVERABLE", "RECONCILE_AND_RETRY", "UNSAFE_FENCE")
    assert saved["rollback_receipt"]["rollback_error"] == "systemctl dbus unavailable"


def test_fresh_cutover_enforces_host_baseline_preconditions_loc_r18_11(tmp_path):
    """LOC-R18-11: fresh cutover rejects host_baseline boot_id drift or already-active candidate."""
    plan = _valid_cutover_plan(tmp_path)
    plan["host_baseline"] = {"boot_id": "expected-boot-1"}
    journal_path = tmp_path / "cutover.json"
    lock_path = tmp_path / "lock"
    ops = _make_stub_ops(tmp_path, [])
    ops.boot_id = lambda: "different-boot-2"
    ops.observe_host_for_resume = lambda p: {"candidate_gateway_active": False}

    with pytest.raises(executor.DeployExecutorError, match="host_baseline boot_id drift"):
        executor.run_cutover_transaction(plan, journal_path=journal_path, ops=ops, lock_path=lock_path)

    ops.boot_id = lambda: "expected-boot-1"
    ops.observe_host_for_resume = lambda p: {"candidate_gateway_active": True}
    with pytest.raises(executor.DeployExecutorError, match="candidate gateway is already active"):
        executor.run_cutover_transaction(plan, journal_path=tmp_path / "cutover2.json", ops=ops, lock_path=lock_path)


def test_recover_and_resume_rejects_mismatched_executor_sha256_loc_r18_15(tmp_path, monkeypatch):
    """LOC-R18-15: recover-and-resume refuses execution when executor SHA-256 disagrees."""
    monkeypatch.setattr(executor.os, "geteuid", lambda: 0)
    rc = executor.main([
        "recover-and-resume",
        "--expect-executor-sha256", "0" * 64,
        "--plan", str(tmp_path / "missing.json"),
        "--expect-plan-sha256", "1" * 64,
        "--expect-release-id", "locus-test12345678",
    ])
    assert rc == 2


def test_rollback_qualification_distinguishes_algorithm_vs_operational_loc_r18_10(tmp_path, monkeypatch):
    """LOC-R18-10: rollback receipt explicitly distinguishes algorithm verification from operational qualification."""
    app_parent = tmp_path / "apps"
    rb_dir = app_parent / "locus-rollback0001"
    (rb_dir / "venv" / "bin").mkdir(parents=True)
    py = rb_dir / "venv" / "bin" / "python"
    py.write_text("#!/bin/sh\n")
    py.chmod(0o755)
    f = rb_dir / "locus_gateway.py"
    f.write_text("# rollback\n")
    h = hashlib.sha256(f.read_bytes()).hexdigest()
    (rb_dir / "release_manifest.json").write_text(json.dumps({
        "release_id": "locus-rollback0001",
        "source_commit": "c" * 40,
        "artifact_identity": h,
        "files": [{"path": "locus_gateway.py", "sha256": h}],
    }))
    monkeypatch.setattr(
        planner,
        "verified_release_artifacts",
        lambda d: {"state": "verified", "artifact_identity": h},
    )
    _, receipt = planner.qualify_rollback_release(
        exclude_release_ids={"locus-cand"},
        exclude_commits={"a" * 40},
        exclude_digests={"b" * 64},
        app_parent=app_parent,
    )
    assert receipt["state_migration_algorithm_verified"] is True
    assert receipt["rollback_release_operationally_qualified"] is False


def test_operator_cli_status_draining_detects_local_start_paused_in_go_mode():
    """Live rehearsal regression: LOCUS_START_PAUSED=1 in Go mode MUST report draining=True."""
    from gateway.runtime import operator_cli

    status = {
        "global_admission_draining": True,
        "controllers": {"freeinference": {"draining": True}},
        "capacity_authority": {
            "mode": "go",
            "go": {"live": {"draining": False}},
        },
    }
    assert operator_cli._status_draining(status, "go") is True
    status["global_admission_draining"] = False
    status["controllers"]["freeinference"]["draining"] = False
    assert operator_cli._status_draining(status, "go") is False
