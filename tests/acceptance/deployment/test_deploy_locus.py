"""Tests for consolidated deployment planner & trusted root executor (LOC-D01..D04, D15)."""
from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path
import pytest

from ops import locus_deploy_executor as executor
from ops import deploy_locus as planner


def _make_fake_release(root: Path, release_id: str = "locus-abc123", commit: str = "a" * 40) -> tuple[Path, str]:
    root.mkdir(parents=True, exist_ok=True)
    (root / "locus_gateway.py").write_text("# entry\n")
    (root / "gateway").mkdir()
    (root / "gateway" / "__init__.py").write_text("")
    (root / "ops").mkdir()
    (root / "ops" / "launch_locus.py").write_text("# launcher\n")

    inv = executor._deployed_artifacts_inventory(root)
    art_id = executor._compute_artifact_digest(inv, commit)
    manifest = {
        "release_id": release_id,
        "source_commit": commit,
        "code_identity": "b" * 64,
        "source_identity": "c" * 64,
        "console_scripts": ["locus", "locus-dashboard"],
        "console_scripts_verified": True,
        "files": [{"path": k, "sha256": v} for k, v in sorted(inv.items())],
        "artifact_identity": art_id,
    }
    (root / "release_manifest.json").write_text(json.dumps(manifest, sort_keys=True))
    return root, art_id


def test_executor_is_strictly_stdlib_only_loc_d02():
    """LOC-D02: privileged executor must never import candidate gateway code."""
    src = (Path(__file__).resolve().parents[3] / "ops" / "locus_deploy_executor.py").read_text()
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith(("gateway", "ops")), alias.name
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert not mod.startswith(("gateway", "ops")), mod


def test_independent_verification_and_idempotent_install_loc_d02_d03(tmp_path):
    src, art_id = _make_fake_release(tmp_path / "staged" / "cand")
    app_parent = tmp_path / "applications"
    app_parent.mkdir()
    # Simulate an interrupted prior staging directory.
    leftover = app_parent / ".locus-abc123.stage.old123"
    leftover.mkdir()
    (leftover / "junk").write_text("interrupted")

    # 1. Absent -> install verified artifact & clean up interrupted staging dir.
    first = executor.install_or_reuse_application(
        source_root=src,
        app_parent=app_parent,
        release_id="locus-abc123",
        expected_commit="a" * 40,
        expected_artifact_identity=art_id,
        require_root_ownership=False,
        build_venv=False,
    )
    assert first["action"] == "installed"
    assert not leftover.exists()
    assert (app_parent / "locus-abc123" / "locus_gateway.py").is_file()

    # 2. Existing and matching -> reuse.
    second = executor.install_or_reuse_application(
        source_root=src,
        app_parent=app_parent,
        release_id="locus-abc123",
        expected_commit="a" * 40,
        expected_artifact_identity=art_id,
        require_root_ownership=False,
        build_venv=False,
    )
    assert second["action"] == "reused"

    # 3. Conflicting existing artifact -> refuse!
    (app_parent / "locus-abc123" / "locus_gateway.py").write_text("# tampered\n")
    with pytest.raises(executor.DeployExecutorError, match="inventory mismatch"):
        executor.install_or_reuse_application(
            source_root=src,
            app_parent=app_parent,
            release_id="locus-abc123",
            expected_commit="a" * 40,
            expected_artifact_identity=art_id,
            require_root_ownership=False,
            build_venv=False,
        )


def test_install_or_reuse_file_idempotent_and_conflict_refusal_loc_d03(tmp_path):
    src = tmp_path / "unit.service"
    src.write_text("[Unit]\nDescription=Test\n")
    dst = tmp_path / "etc" / "unit.service"

    assert executor.install_or_reuse_file(source=src, destination=dst, mode=0o644) == "installed"
    assert executor.install_or_reuse_file(source=src, destination=dst, mode=0o644) == "reused"

    dst.write_text("[Unit]\nDescription=Conflicting\n")
    with pytest.raises(executor.DeployExecutorError, match="conflicting file"):
        executor.install_or_reuse_file(source=src, destination=dst, mode=0o644)


def test_plan_integrity_pinning_loc_d01(tmp_path):
    plan_file = tmp_path / "plan.json"
    plan_obj = {
        "schema": executor.PLAN_SCHEMA,
        "phase": "qualification",
        "created_unix": 1796160000,
        "operator_user": "bamn",
        "release_id": "locus-abc123",
        "source_commit": "a" * 40,
        "artifact_identity": "b" * 64,
        "executor_digest": "c" * 64,
        "staged_source": "/tmp/staged",
        "authority_binary": "/usr/local/share/locus/current/bin/concurrencyd",
        "host_baseline": {},
    }
    raw = json.dumps(plan_obj, sort_keys=True).encode("utf-8")
    plan_file.write_bytes(raw)
    sha = hashlib.sha256(raw).hexdigest()

    loaded = executor.verify_plan_integrity(plan_file, expected_plan_sha256=sha)
    assert loaded["_plan_sha256"] == sha

    with pytest.raises(executor.DeployExecutorError, match="plan sha256 mismatch"):
        executor.verify_plan_integrity(plan_file, expected_plan_sha256="0" * 64)


def test_unprivileged_baseline_and_legacy_precheck_loc_d04_d15():
    baseline = planner.collect_host_baseline()
    assert baseline["schema"] == 1
    assert baseline["boot_id"]
    precheck = planner.check_legacy_reconciliation_readiness()
    assert precheck["schema"] == 1
    assert isinstance(precheck["blockers"], list)


def test_reconcile_legacy_accepts_instantiated_systemd_template_unit(tmp_path):
    """Ensure LOC-D15 accepts locus-gateway@<release>.service during Phase 2 cutover."""
    from ops.deployment_recovery import reconcile_legacy_checkpoint

    tx_path = tmp_path / "deployment-transaction.json"
    tx = {
        "stage": "candidate_override_written",
        "candidate": {"release_id": "locus-a1f972c99d32"},
        "candidate_override_written": True,
        "candidate_started": False,
        "activation_authorized": False,
        "expected_routes": ["freeinference", "openrouter"],
        "previous": {"pid": 1387, "release_id": "locus-4bdf26844e7f"},
    }
    raw = json.dumps(tx, sort_keys=True).encode("utf-8")
    tx_path.write_bytes(raw)
    sha = hashlib.sha256(raw).hexdigest()

    evidence = {
        "current_unit": {
            "unit": "locus-gateway@locus-newrelease123.service",
            "main_pid": 4242,
            "executable": "/usr/local/share/locus/applications/locus-newrelease123/venv/bin/python",
            "active_state": "active",
        },
        "current_release": {
            "release_id": "locus-newrelease123",
            "commit": "1" * 40,
            "artifact_digest": "2" * 64,
            "verified": True,
            "pid": 4242,
        },
        "candidate_overrides": {
            "checked": True,
            "inspected_paths": ["/home/bamn/.config/systemd/user/fi-gateway.service.d/30-candidate.conf"],
            "active_paths": [],
        },
        "configuration": {
            "verified": True,
            "digest": "3" * 64,
            "live_routes": ["freeinference", "openrouter"],
            "configured_routes": ["freeinference", "openrouter"],
        },
        "rollback": {
            "verified": True,
            "recoverable": True,
            "release_id": "locus-rollback456",
            "commit": "4" * 40,
            "artifact_digest": "5" * 64,
            "recovery_reference": "/usr/local/share/locus/applications/locus-rollback456",
        },
    }
    receipt = reconcile_legacy_checkpoint(
        tx_path,
        expected_sha256=sha,
        expected_stage="candidate_override_written",
        evidence=evidence,
        reason="Superseded by authorized system-service cutover",
        operator_id="bamn",
        approval_ref="cutover-locus-newrelease123",
        authorized=True,
    )
    assert receipt["state"] == "SUPERSEDED"
    assert receipt["reconciliation"]["disposition"] == "SUPERSEDED"


def test_render_production_env_dropin_translates_paths_safely(tmp_path):
    env_file = tmp_path / "gateway.env"
    env_file.write_text(
        'LOCUS_BUDGET_MODE=observe\n'
        'LOCUS_ACCOUNTING_MODE=durable\n'
        'LOCUS_LEDGER_PATH=/home/bamn/.local/state/locus/ledger.sqlite3\n'
        'LOCUS_PRICES_PATH=/home/bamn/.config/locus/prices.json\n'
        'LOCUS_BATCH_PROVIDER_PROFILES={"openrouter":{"max_background_inflight":2}}\n'
        'LOCUS_API_KEY=DO_NOT_COPY\n'
    )
    after, diff = planner.extract_effective_production_env(
        systemd_unit_env={},
        gateway_env_path=env_file,
    )
    dropin = executor.render_typed_production_env_dropin(after)
    assert "LOCUS_LEDGER_PATH=/var/lib/locus-gateway/ledger.sqlite3" in dropin
    assert "LOCUS_PRICES_PATH=/etc/locus/prices.json" in dropin
    assert "LOCUS_BUDGET_MODE=observe" in dropin
    assert "LOCUS_ACCOUNTING_MODE=durable" in dropin
    assert "DO_NOT_COPY" not in dropin
    assert "/home/bamn" not in dropin
    assert diff["unintended_policy_drift"] is False
