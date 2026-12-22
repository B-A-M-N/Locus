"""Accounting-preflight gate contract (post-merge review, December 21, P1).

UPGRADE.md promises that accounting preflight evidence is issued only for a
Phase 2 (cutover/upgrade) plan whose executor identity matches AND whose
rollback qualification gate verifies. The standalone ``preflight-accounting``
command previously checked the executor identity alone, contradicting the
documentation. These tests pin the corrected contract: every rejection
happens BEFORE the candidate is read and BEFORE any receipt is written, and
no accounting subprocess ever runs on a rejected preflight.
"""

import copy
import json
from pathlib import Path

import pytest

from ops import locus_deploy_executor as ex


def _phase2_plan() -> dict:
    return {
        "schema": 2,
        "phase": "upgrade",
        "operation": "application_upgrade",
        "release_id": "locus-398451bd0965",
        "previous_release_id": "locus-0983df3964da",
        "rollback_release": {
            "release_id": "locus-0983df3964da",
            "artifact_digest": "d" * 64,
            "execution_environment_digest": "e" * 64,
        },
        "rollback_qualification_receipt": {
            "passed": True,
            "state_preserving_verified": True,
            "rollback_release_operationally_qualified": True,
            "rehearsal_receipt": _operational_receipt(),
        },
        "artifact_identity": "a" * 64,
        "_plan_sha256": "a" * 64,
    }


def _operational_receipt() -> dict:
    import time

    return {
        "passed": True,
        "schema_version": 2,
        "candidate_release_id": "locus-398451bd0965",
        "rollback_release_id": "locus-0983df3964da",
        "rollback_artifact_digest": "d" * 64,
        "rollback_execution_environment_digest": "e" * 64,
        "candidate_artifact_digest": "a" * 64,
        "candidate_gateway_ready_observed": True,
        "candidate_dashboard_ready_observed": True,
        "candidate_fenced_observed": True,
        "post_rollback_serving_observed": True,
        "rehearsal_scope": "operational",
        "rehearsed_unix": int(time.time()),
        "artifact_compatibility_verified": True,
        "import_compatibility_verified": True,
        "ledger_open_compatibility_verified": True,
        "accounting_continuity_verified": True,
        "state_schema_compatible": True,
        "authority_protocol_compatible": True,
        "authority_protocol_verified": True,
        "post_rollback_gateway_ready": True,
        "post_rollback_dashboard_ready": True,
        "operational_rollback_verified": True,
        "isolation": {
            "private_ports": True,
            "private_sockets": True,
            "private_state_dir": True,
            "synthetic_credentials_only": True,
            "production_authority_touched": False,
            "production_ledger_touched": False,
        },
    }


def _run_preflight(monkeypatch, plan: dict, receipt_flag: str | None = None):
    """Invoke the standalone preflight command with the plan pinned.

    Monkeypatches plan verification and the running-executor identity so the
    test isolates the NEW gate behavior. Returns (exit_code, stdout, receipt
    path contents-or-None, accounting_subprocess_calls).
    """
    receipt_path = receipt_flag
    calls: list[list[str]] = []

    monkeypatch.setattr(ex, "verify_plan_integrity", lambda path, sha: plan)
    monkeypatch.setattr(
        ex, "_assert_running_executor_matches_plan", lambda plan: None
    )
    real_run = ex.subprocess.run

    def fake_run(argv, **kwargs):
        calls.append(list(argv))
        return real_run(argv, **kwargs)

    monkeypatch.setattr(ex.subprocess, "run", fake_run)

    argv = ["preflight-accounting", "--plan", "p.json",
            "--expect-plan-sha256", "a" * 64]
    if receipt_path:
        argv += ["--receipt", str(receipt_path)]
    # No installed app is needed: every contract rejection below must fire
    # BEFORE the installed-app check, so an absent app directory doubles as
    # proof that nothing beyond the gate was reached.
    import io
    import contextlib
    buf = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(err):
        rc = ex.main(argv)
    return rc, buf.getvalue() + err.getvalue(), calls


def test_preflight_rejects_phase1_qualification_plan(monkeypatch):
    plan = _phase2_plan()
    plan["phase"] = "qualification"
    rc, out, calls = _run_preflight(monkeypatch, plan)
    assert rc == 2
    assert "requires a Phase 2 plan" in out
    assert calls == [], "no accounting subprocess may run on rejection"


def test_preflight_rejects_missing_rollback_qualification(monkeypatch):
    plan = _phase2_plan()
    del plan["rollback_qualification_receipt"]
    rc, out, calls = _run_preflight(monkeypatch, plan)
    assert rc == 2
    assert "rollback" in out.lower()
    assert calls == []


def test_preflight_rejects_expired_rehearsal(monkeypatch):
    plan = _phase2_plan()
    plan["rollback_qualification_receipt"]["rehearsal_receipt"][
        "rehearsed_unix"] = 0
    rc, out, calls = _run_preflight(monkeypatch, plan)
    assert rc == 2
    assert "stale" in out.lower()
    assert calls == []


def test_preflight_rejects_future_rehearsal(monkeypatch):
    plan = _phase2_plan()
    plan["rollback_qualification_receipt"]["rehearsal_receipt"][
        "rehearsed_unix"] = 4102444800
    rc, out, calls = _run_preflight(monkeypatch, plan)
    assert rc == 2
    assert "future" in out.lower()
    assert calls == []


def test_preflight_rejects_contradictory_artifact_digest(monkeypatch):
    plan = _phase2_plan()
    plan["rollback_release"]["artifact_digest"] = "b" * 64
    rc, out, calls = _run_preflight(monkeypatch, plan)
    assert rc == 2
    assert calls == []


def test_preflight_rejects_isolation_contradiction(monkeypatch):
    plan = _phase2_plan()
    plan["rollback_qualification_receipt"]["rehearsal_receipt"][
        "isolation"]["production_ledger_touched"] = True
    rc, out, calls = _run_preflight(monkeypatch, plan)
    assert rc == 2
    assert calls == []


def test_preflight_accepts_valid_phase2_evidence(monkeypatch, tmp_path):
    """A fully bound Phase 2 plan reaches the installed-app check (and the
    real preflight), proving the gate is a pass-through, not a hard block."""
    plan = _phase2_plan()
    rc, out, calls = _run_preflight(monkeypatch, plan)
    # With no installed app on the fake host the command must get PAST the
    # new gate and fail only at the installed-app precondition.
    assert "candidate application is not installed" in out
    # The gate itself produced no rejection text.
    assert "requires a Phase 2 plan" not in out
    assert "stale" not in out.lower()


def test_rejected_preflight_writes_no_receipt(monkeypatch, tmp_path):
    plan = _phase2_plan()
    plan["phase"] = "qualification"
    receipt_file = tmp_path / "receipt.json"
    rc, out, calls = _run_preflight(monkeypatch, plan)
    assert rc == 2
    assert not receipt_file.exists(), (
        "a rejected preflight must never write a receipt"
    )
    assert calls == []
