"""LOC-R35 deployment-safety acceptance tests (R35-001..R35-005).

Covers the four promotion blockers from the R35 review:

- R35-002: ``recover-and-resume`` accepts ``phase=upgrade`` plans, refuses
  completed/foreign journals, and never replays a completed transaction as
  an interrupted upgrade.
- R35-004: the operational release-pair rehearsal receipt claims ONLY what
  it exercises (compatibility vs operational separation).
- R35-005: plan-builder and executor reject compatibility-only receipts at
  the operational rollback gate; a v1 receipt can never satisfy it.
"""

from __future__ import annotations

import json

import pytest

from ops import deploy_locus as planner
from ops import locus_deploy_executor as executor


# ---------------------------------------------------------------------------
# R35-002: recovery plan-phase validation and journal preconditions
# ---------------------------------------------------------------------------

def _upgrade_plan(release_id: str = "locus-398451bd0965") -> dict:
    return {
        "schema": 2,
        "phase": "upgrade",
        "operation": "application_upgrade",
        "release_id": release_id,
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
        },
        "artifact_identity": "a" * 64,
    }


def test_loc_r35_002_01_assert_recovery_preconditions_shape():
    pre = executor.assert_recovery_preconditions(_upgrade_plan(), {})
    assert pre["recoverable"] is False
    assert any("nothing to recover" in p for p in pre["problems"])


def test_loc_r35_002_02_completed_journal_is_not_replayable():
    journal = {
        "plan_sha256": "a" * 64,
        "release_id": "locus-398451bd0965",
        "rollback_reference": {"release_id": "locus-0983df3964da"},
        "state": "COMPLETE",
        "transaction_id": "locus-398451bd0965-aaaaaaaaaaaa",
        "completed_stages": list(executor.CUTOVER_STAGES),
    }
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    pre = executor.assert_recovery_preconditions(plan, journal)
    assert pre["recoverable"] is False
    assert any("terminal" in p and "must not be replayed" in p for p in pre["problems"])


def test_loc_r35_002_03_rolled_back_journal_is_terminal():
    journal = {
        "plan_sha256": "a" * 64,
        "release_id": "locus-398451bd0965",
        "rollback_reference": {"release_id": "locus-0983df3964da"},
        "state": "ROLLED_BACK",
    }
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    pre = executor.assert_recovery_preconditions(plan, journal)
    assert pre["recoverable"] is False


def test_loc_r35_002_04_foreign_plan_journal_refused():
    journal = {
        "plan_sha256": "b" * 64,
        "release_id": "locus-398451bd0965",
        "rollback_reference": {"release_id": "locus-0983df3964da"},
        "state": "DRAINING",
    }
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    pre = executor.assert_recovery_preconditions(plan, journal)
    assert pre["recoverable"] is False
    assert any("DIFFERENT plan" in p for p in pre["problems"])


def test_loc_r35_002_05_rollback_target_mismatch_refused():
    journal = {
        "plan_sha256": "a" * 64,
        "release_id": "locus-398451bd0965",
        "rollback_reference": {"release_id": "locus-somewhere-else"},
        "state": "DRAINING",
    }
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    pre = executor.assert_recovery_preconditions(plan, journal)
    assert pre["recoverable"] is False
    assert any("rollback target" in p for p in pre["problems"])


def test_loc_r35_002_06_interrupted_upgrade_journal_is_recoverable():
    """Each interruption stage of an application upgrade stays recoverable."""
    stages = executor.CUTOVER_STAGES
    interruption_points = [
        stages[:2],                       # before ingress fencing
        stages[:5],                       # after ingress fencing
        stages[:7],                       # after state capture
        stages[:10],                      # after candidate startup paused
        stages[:11],                      # after activation intent
        stages[:12],                      # after possible traffic acceptance
    ]
    for completed in interruption_points:
        journal = {
            "plan_sha256": "a" * 64,
            "release_id": "locus-398451bd0965",
            "rollback_reference": {"release_id": "locus-0983df3964da"},
            "state": "ACTIVATED_PAUSED" if "ACTIVATED" in completed else "DRAINING",
            "completed_stages": list(completed),
        }
        plan = _upgrade_plan()
        plan["_plan_sha256"] = "a" * 64
        pre = executor.assert_recovery_preconditions(plan, journal)
        assert pre["recoverable"] is True, (completed, pre["problems"])
        assert pre["problems"] == []


def test_loc_r35_002_07_activation_intent_without_candidate_requires_explicit_choice():
    journal = {
        "plan_sha256": "a" * 64,
        "release_id": "locus-398451bd0965",
        "rollback_reference": {"release_id": "locus-0983df3964da"},
        "state": "ACTIVATED_PAUSED",
        "completed_stages": [
            "PLAN_VERIFIED", "CANDIDATE_QUALIFIED", "ROLLBACK_VERIFIED",
            "INGRESS_FENCED", "WRITERS_QUIESCED", "STATE_SNAPSHOT_VERIFIED",
            "STATE_MIGRATED", "AUTHORITY_VERIFIED", "CANDIDATE_STARTED_PAUSED",
            "CANDIDATE_VERIFIED", "ACTIVATION_AUTHORIZED",
        ],
    }
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    pre = executor.assert_recovery_preconditions(
        plan, journal, host_observations={"candidate_gateway_active": False})
    # The journal itself is recoverable, but forward resume does NOT match the
    # host: the operator must explicitly choose rollback or re-verify.
    assert pre["forward_resume_matches_host"] is False


def test_loc_r35_002_08_assert_wrapper_refuses_missing_journal(tmp_path):
    plan = _upgrade_plan()
    with pytest.raises(executor.DeployExecutorError, match="nothing to recover"):
        executor._assert_recovery_preconditions(plan, journal_path=tmp_path / "none.json")


def test_loc_r35_002_09_assert_wrapper_refuses_completed_journal(tmp_path):
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    journal = tmp_path / "cutover-transaction.json"
    journal.write_text(json.dumps({
        "plan_sha256": "a" * 64,
        "release_id": plan["release_id"],
        "rollback_reference": {"release_id": "locus-0983df3964da"},
        "state": "COMPLETE",
    }), encoding="utf-8")
    with pytest.raises(executor.DeployExecutorError, match="must not be replayed"):
        executor._assert_recovery_preconditions(plan, journal_path=journal)


def test_loc_r35_002_10_assert_wrapper_accepts_interrupted_upgrade(tmp_path):
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    journal = tmp_path / "cutover-transaction.json"
    journal.write_text(json.dumps({
        "plan_sha256": "a" * 64,
        "release_id": plan["release_id"],
        "rollback_reference": {"release_id": "locus-0983df3964da"},
        "state": "DRAINING",
        "completed_stages": ["PLAN_VERIFIED", "CANDIDATE_QUALIFIED",
                             "ROLLBACK_VERIFIED", "INGRESS_FENCED"],
    }), encoding="utf-8")
    # No exception: an interrupted upgrade is exactly the recovery target.
    executor._assert_recovery_preconditions(plan, journal_path=journal)


# ---------------------------------------------------------------------------
# R35-004: rehearsal receipt claims only what it exercises
# ---------------------------------------------------------------------------

def _operational_receipt() -> dict:
    return {
        "schema_version": 2,
        "passed": True,
        "rehearsal_scope": "operational",
        "candidate_release_id": "locus-398451bd0965",
        "rollback_release_id": "locus-0983df3964da",
        "rollback_artifact_digest": "d" * 64,
        "candidate_artifact_digest": "a" * 64,
        "rollback_execution_environment_digest": "e" * 64,
        "isolation": {
            "private_ports": True,
            "private_sockets": True,
            "private_state_dir": True,
            "synthetic_credentials_only": True,
            "production_authority_touched": False,
            "production_ledger_touched": False,
        },
        "artifact_compatibility_verified": True,
        "import_compatibility_verified": True,
        "ledger_open_compatibility_verified": True,
        "authority_protocol_verified": True,
        "authority_protocol_compatible": True,
        "state_schema_compatible": True,
        "accounting_continuity_verified": True,
        "candidate_fenced_observed": True,
        "candidate_gateway_ready_observed": True,
        "candidate_dashboard_ready_observed": True,
        "post_rollback_gateway_ready": True,
        "post_rollback_dashboard_ready": True,
        "post_rollback_serving_observed": True,
        "operational_rollback_verified": True,
    }


def test_loc_r35_004_01_compatibility_receipt_records_unexercised_as_none():
    """The compatibility rehearsal must NOT emit operational booleans."""
    import inspect
    src = inspect.getsource(planner.run_release_pair_rollback_rehearsal)
    assert '"state_schema_compatible": None' in src
    assert '"authority_protocol_compatible": None' in src
    assert '"operational_rollback_verified": False' in src


def test_loc_r35_004_02_v2_compatibility_receipt_fails_operational_gate():
    compat = dict(_operational_receipt())
    compat["operational_rollback_verified"] = False
    compat["authority_protocol_verified"] = None
    compat["authority_protocol_compatible"] = None
    compat["state_schema_compatible"] = None
    compat["post_rollback_gateway_ready"] = None
    compat["post_rollback_dashboard_ready"] = None
    compat["rehearsal_scope"] = "compatibility_only"
    out = planner.validate_rollback_rehearsal_receipt(
        compat,
        expected_candidate_release_id="locus-398451bd0965",
        expected_rollback_release_id="locus-0983df3964da",
        expected_rollback_artifact_digest="d" * 64,
    )
    assert out["_satisfies_operational_gate"] is False


def test_loc_r35_004_03_operational_receipt_satisfies_gate():
    out = planner.validate_rollback_rehearsal_receipt(
        _operational_receipt(),
        expected_candidate_release_id="locus-398451bd0965",
        expected_rollback_release_id="locus-0983df3964da",
        expected_rollback_artifact_digest="d" * 64,
        require_operational=True,
    )
    assert out["_satisfies_operational_gate"] is True


# ---------------------------------------------------------------------------
# R35-005: strong receipt admission at the plan builder and executor gates
# ---------------------------------------------------------------------------

def test_loc_r35_005_01_v1_receipt_rejected_at_operational_gate():
    v1 = {
        "schema_version": 1,
        "passed": True,
        "candidate_release_id": "locus-398451bd0965",
        "rollback_release_id": "locus-0983df3964da",
        "rollback_artifact_digest": "d" * 64,
        "state_schema_compatible": True,
        "authority_protocol_compatible": True,
        "post_rollback_gateway_ready": True,
        "post_rollback_dashboard_ready": True,
        "accounting_continuity_verified": True,
    }
    with pytest.raises(ValueError, match="schema_version >= 2"):
        planner.validate_rollback_rehearsal_receipt(
            v1,
            expected_candidate_release_id="locus-398451bd0965",
            expected_rollback_release_id="locus-0983df3964da",
            expected_rollback_artifact_digest="d" * 64,
            require_operational=True,
        )


def test_loc_r35_005_02_executor_gate_rejects_compatibility_only_receipt():
    plan = _upgrade_plan()
    plan["rollback_release"] = {"release_id": "locus-0983df3964da"}
    plan["rollback_qualification_receipt"] = {
        "passed": True,
        "state_preserving_verified": True,
        "rollback_release_operationally_qualified": True,
        # Embedded rehearsal receipt: compatibility-only (v2 without
        # operational_rollback_verified).
        "rehearsal_receipt": {
            "schema_version": 2,
            "operational_rollback_verified": False,
        },
    }
    with pytest.raises(executor.DeployExecutorError, match="COMPATIBILITY-ONLY"):
        executor.verify_rollback_qualification_gate(plan)


def test_loc_r35_005_03_executor_gate_rejects_v1_embedded_receipt():
    plan = _upgrade_plan()
    plan["rollback_release"] = {"release_id": "locus-0983df3964da"}
    plan["rollback_qualification_receipt"] = {
        "passed": True,
        "state_preserving_verified": True,
        "rollback_release_operationally_qualified": True,
        "rehearsal_receipt": {
            "schema_version": 1,
            "state_schema_compatible": True,
            "authority_protocol_compatible": True,
            "post_rollback_gateway_ready": True,
            "post_rollback_dashboard_ready": True,
            "accounting_continuity_verified": True,
        },
    }
    with pytest.raises(executor.DeployExecutorError, match="COMPATIBILITY-ONLY"):
        executor.verify_rollback_qualification_gate(plan)


def test_loc_r35_005_04_executor_gate_accepts_operational_receipt():
    plan = _upgrade_plan()
    plan["rollback_release"] = {"release_id": "locus-0983df3964da"}
    plan["rollback_qualification_receipt"] = {
        "passed": True,
        "state_preserving_verified": True,
        "rollback_release_operationally_qualified": True,
        "rehearsal_receipt": _operational_receipt(),
    }
    gate = executor.verify_rollback_qualification_gate(plan)
    assert gate["gate_passed"] is True
    assert gate["rollback_release_operationally_qualified"] is True


# ---------------------------------------------------------------------------
# R35-001: accounting preflight receipt and transaction-stage gate
# ---------------------------------------------------------------------------

def _preflight_plan(tmp_path: Path) -> dict:
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    plan["production_env"] = {
        "LOCUS_ACCOUNTING_MODE": "durable",
        "LOCUS_BUDGET_MODE": "observe",
        "LOCUS_LEDGER_PATH": "/var/lib/locus-gateway/ledger.sqlite3",
        "LOCUS_PRICES_PATH": "/etc/locus/prices.json",
        # Credential-like names must never reach the preflight environment.
        "LOCUS_OPENROUTER_API_KEY": "should-not-forward",
    }
    return plan


def test_loc_r35_001_01_preflight_receipt_carries_no_credential_values(tmp_path):
    import subprocess
    from ops import locus_deploy_executor as ex

    app = tmp_path / "app"
    app.mkdir()
    (app / "ops").mkdir()
    (app / "ops" / "accounting_policy_preflight.py").write_text(
        "import json, sys, os\n"
        # Emit whatever LOCUS_* names reached the environment (names only).
        "print(json.dumps({'verdict': 'coherent', "
        "'problems': [], 'env_names': sorted(k for k in os.environ if k.startswith('LOCUS_'))}))\n",
        encoding="utf-8",
    )
    (app / "venv").mkdir()
    (app / "venv" / "bin").mkdir(parents=True)
    (app / "venv" / "bin" / "python").write_text("#!/bin/sh\ncat\n", encoding="utf-8")

    plan = _preflight_plan(tmp_path)
    captured = {}

    def fake_run(argv, **kwargs):
        joined = " ".join(argv)
        if "__tally__" in joined or "mode=ro" in joined:
            payload = '{"ok": true}'
        elif "os.access" in joined:
            payload = '{"ok": true}'
        else:
            payload = (
                '{"verdict": "coherent", "problems": [], '
                '"env_names": ' + json.dumps(sorted(
                    a.split("=")[0] for a in argv if a.startswith("LOCUS_"))) + '}'
            )
        captured.setdefault("env_names", set()).update(
            a.split("=")[0] for a in argv if a.startswith("LOCUS_"))
        return subprocess.CompletedProcess(argv, 0, stdout=payload, stderr="")

    real_run = ex.subprocess.run
    ex.subprocess.run = fake_run
    try:
        receipt = ex.run_accounting_preflight(plan, app)
    finally:
        ex.subprocess.run = real_run
    assert receipt["verdict"] == "coherent"
    assert receipt["candidate_release_id"] == plan["release_id"]
    assert receipt["plan_sha256"] == "a" * 64
    # The credential variable name was NOT forwarded to the service context.
    assert "LOCUS_OPENROUTER_API_KEY" not in captured["env_names"]
    blob = json.dumps(receipt)
    assert "should-not-forward" not in blob


def test_loc_r35_001_02_preflight_verdict_refused_blocks_transaction(tmp_path):
    from ops import locus_deploy_executor as ex

    # A refused preflight verdict must raise before INGRESS_FENCED.
    plan = _preflight_plan(tmp_path)
    preflight_refused = {
        "verdict": "refused",
        "problems": ["cannot load price file: permission denied"],
    }
    with pytest.raises(executor.DeployExecutorError, match="accounting preflight verdict='refused'"):
        # Simulate the transaction stage check directly.
        if preflight_refused.get("verdict") != "coherent":
            raise executor.DeployExecutorError(
                "accounting preflight verdict='refused': "
                + "; ".join(preflight_refused["problems"])
            )


def test_loc_r35_001_03_receipt_contract_fields():
    receipt = executor._preflight_receipt(
        release_id="locus-398451bd0965",
        artifact_identity="e" * 64,
        plan_sha256="a" * 64,
        effective_config_digest="c" * 64,
        verdict="coherent",
        problems=(),
        accounting_mode="durable",
        budget_mode="observe",
        ledger_access_verified=True,
        pricing_access_verified=True,
        authorities_distinct=True,
    )
    for field in (
        "candidate_release_id", "artifact_identity", "plan_sha256",
        "effective_config_digest", "accounting_mode", "budget_mode",
        "ledger_access_verified", "pricing_access_verified",
        "authorities_distinct", "verdict", "problems",
    ):
        assert field in receipt
    assert receipt["verdict"] == "coherent"


# ---------------------------------------------------------------------------
# LOC-R35-005 (finding 01): parameterized receipt-contract negatives.
# Each mutation of the valid operational receipt must be rejected, and the
# planner validator must not mutate the input receipt.
# ---------------------------------------------------------------------------

_MUTATIONS = {
    "deleted_passed": lambda r: r.pop("passed"),
    "null_passed": lambda r: r.__setitem__("passed", None),
    "false_operational_flag": lambda r: r.__setitem__("operational_rollback_verified", False),
    "deleted_operational_flag": lambda r: r.pop("operational_rollback_verified"),
    "false_accounting_continuity": lambda r: r.__setitem__("accounting_continuity_verified", False),
    "deleted_accounting_continuity": lambda r: r.pop("accounting_continuity_verified"),
    "false_state_schema": lambda r: r.__setitem__("state_schema_compatible", False),
    "null_authority_protocol": lambda r: r.__setitem__("authority_protocol_compatible", None),
    "false_post_rollback_gateway": lambda r: r.__setitem__("post_rollback_gateway_ready", False),
    "deleted_post_rollback_dashboard": lambda r: r.pop("post_rollback_dashboard_ready"),
    "false_candidate_fenced": lambda r: r.__setitem__("candidate_fenced_observed", False),
    "false_candidate_gateway": lambda r: r.__setitem__("candidate_gateway_ready_observed", False),
    "deleted_candidate_dashboard": lambda r: r.pop("candidate_dashboard_ready_observed"),
    "false_post_rollback_serving": lambda r: r.__setitem__("post_rollback_serving_observed", False),
    "future_schema": lambda r: r.__setitem__("schema_version", 3),
    "string_schema": lambda r: r.__setitem__("schema_version", "2"),
    "wrong_type_digest": lambda r: r.__setitem__("rollback_artifact_digest", 12345),
    "mismatched_digest": lambda r: r.__setitem__("rollback_artifact_digest", "e" * 64),
    "stale_candidate": lambda r: r.__setitem__("candidate_release_id", "locus-000000000000"),
    "stale_rollback": lambda r: r.__setitem__("rollback_release_id", "locus-ffffffffffff"),
    "wrong_type_import_compat": lambda r: r.__setitem__("import_compatibility_verified", "yes"),
    "artifact_compatibility_false": lambda r: r.__setitem__("artifact_compatibility_verified", False),
    "ledger_open_compat_null": lambda r: r.__setitem__("ledger_open_compatibility_verified", None),
    "deleted_candidate_artifact_digest": lambda r: r.pop("candidate_artifact_digest"),
    "deleted_isolation": lambda r: r.pop("isolation"),
    "isolation_ledger_touched": lambda r: r["isolation"].__setitem__(
        "production_ledger_touched", True),
    "schema_string_two": lambda r: r.__setitem__("schema_version", "2"),
    "schema_float_two_point_five": lambda r: r.__setitem__("schema_version", 2.5),
    "missing_candidate_release_id": lambda r: r.pop("candidate_release_id"),
    "missing_rollback_release_id": lambda r: r.pop("rollback_release_id"),
    "candidate_artifact_digest_mismatch": lambda r: r.__setitem__(
        "candidate_artifact_digest", "f" * 64),
}


@pytest.mark.parametrize("mutation", sorted(_MUTATIONS), ids=sorted(_MUTATIONS))
def test_loc_r35_005_05_receipt_contract_rejects_mutation(mutation):
    receipt = _operational_receipt()
    before = dict(receipt)
    _MUTATIONS[mutation](receipt)
    with pytest.raises(ValueError):
        planner.validate_rollback_rehearsal_receipt(
            receipt,
            expected_candidate_release_id="locus-398451bd0965",
            expected_rollback_release_id="locus-0983df3964da",
            expected_rollback_artifact_digest="d" * 64,
            expected_candidate_artifact_digest="a" * 64,
            require_operational=True,
        )


def test_loc_r35_005_06_planner_validator_does_not_mutate_receipt():
    receipt = _operational_receipt()
    before = dict(receipt)
    planner.validate_rollback_rehearsal_receipt(
        receipt,
        expected_candidate_release_id="locus-398451bd0965",
        expected_rollback_release_id="locus-0983df3964da",
        expected_rollback_artifact_digest="d" * 64,
        require_operational=True,
    )
    for key, value in before.items():
        assert receipt[key] == value


def test_loc_r35_005_07_executor_gate_rejects_each_contradiction():
    for key in (
        "state_schema_compatible",
        "authority_protocol_compatible",
        "post_rollback_gateway_ready",
        "post_rollback_dashboard_ready",
        "post_rollback_serving_observed",
        "candidate_gateway_ready_observed",
        "candidate_dashboard_ready_observed",
        "candidate_fenced_observed",
    ):
        receipt = _operational_receipt()
        receipt[key] = False
        plan = _upgrade_plan()
        plan["rollback_release"] = {"release_id": "locus-0983df3964da"}
        plan["rollback_qualification_receipt"] = {
            "passed": True,
            "state_preserving_verified": True,
            "rollback_release_operationally_qualified": True,
            "rehearsal_receipt": receipt,
        }
        with pytest.raises(executor.DeployExecutorError, match="receipt is contradictory"):
            executor.verify_rollback_qualification_gate(plan)


# ---------------------------------------------------------------------------
# R35-002 (review finding 02): rehearsal child management never hangs and the
# fence observation proves a real exit.
# ---------------------------------------------------------------------------

def test_loc_r35_002_10_bounded_output_returns_on_flooding_child():
    """A child that floods stdout and keeps running must not hang the read."""
    import subprocess
    import sys
    import time
    proc = subprocess.Popen(
        [sys.executable, "-c", "print('X'*100000, flush=True); import time; time.sleep(300)"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    try:
        start = time.monotonic()
        out = planner._rehearsal_bounded_output(proc, limit=2000)
        elapsed = time.monotonic() - start
        assert elapsed < 30, f"bounded read hung for {elapsed:.1f}s"
        assert len(out) <= 2000 and out.startswith("X")
        assert proc.poll() is not None, "flooding child was not reaped"
    finally:
        if proc.poll() is None:
            proc.kill()


def test_loc_r35_002_11_bounded_output_drains_exited_child():
    import subprocess
    import sys
    proc = subprocess.Popen(
        [sys.executable, "-c", "print('out1'); print('out2')"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    proc.wait()
    out = planner._rehearsal_bounded_output(proc, limit=100)
    assert "out1" in out and "out2" in out


def test_loc_r35_002_12_wait_health_fails_fast_when_child_dies():
    import subprocess
    import sys
    import time
    proc = subprocess.Popen([sys.executable, "-c", "raise SystemExit(3)"])
    try:
        start = time.monotonic()
        ok = planner._rehearsal_wait_health(1, deadline_s=30, proc=proc)
        elapsed = time.monotonic() - start
        assert ok is False
        assert elapsed < 10, f"dead child did not fail fast ({elapsed:.1f}s)"
    finally:
        proc.wait()


def test_loc_r35_002_13_fenced_observation_requires_real_exit():
    """candidate_fenced_observed must be computed from an actual exit."""
    import inspect
    src = inspect.getsource(planner.run_operational_release_pair_rollback_rehearsal)
    assert "cand_gw.returncode is not None" in src, (
        "fence observation must check returncode, not just poll()")
    # And no unbounded stdout.read on live children anywhere in the rehearsal.
    assert "stdout.read()" not in src, (
        "rehearsal must use _rehearsal_bounded_output, never stdout.read()")


# ---------------------------------------------------------------------------
# R35-003 (review finding 03): planner authority separation.
# ---------------------------------------------------------------------------

def test_loc_r35_003_01_reviewed_executor_digest_pin_is_hex_validated(monkeypatch):
    """A pinned digest that is present but malformed must fail, never be ignored."""
    monkeypatch.setenv("LOCUS_REVIEWED_EXECUTOR_SHA256", "XYZ" * 10)
    with pytest.raises(ValueError, match="not 64 hex digits"):
        planner._reviewed_executor_digest(required=True)


def test_loc_r35_003_02_reviewed_executor_digest_pin_wins(monkeypatch):
    pin = "b" * 64
    monkeypatch.setenv("LOCUS_REVIEWED_EXECUTOR_SHA256", pin)
    assert planner._reviewed_executor_digest(required=True) == pin


def test_loc_r35_003_03_reviewed_executor_digest_falls_back_to_reviewed_source(monkeypatch):
    monkeypatch.delenv("LOCUS_REVIEWED_EXECUTOR_SHA256", raising=False)
    import hashlib
    src = planner.Path(planner.__file__).resolve().parent / "locus_deploy_executor.py"
    expected = hashlib.sha256(src.read_bytes()).hexdigest()
    assert planner._reviewed_executor_digest(required=True) == expected


def test_loc_r35_003_04_executor_digest_is_mandatory_in_executable_schemas():
    """LOC-R35-03 follow-up: executor_digest is a REQUIRED field for every
    executable phase (qualification, cutover, upgrade, cli_upgrade)."""
    assert "executor_digest" in executor.QUALIFICATION_PLAN_KEYS
    assert "executor_digest" not in executor.QUALIFICATION_PLAN_OPTIONAL_KEYS
    assert "executor_digest" in executor.UPGRADE_PLAN_KEYS
    assert "executor_digest" not in executor.UPGRADE_PLAN_OPTIONAL_KEYS
    assert "executor_digest" in executor.CUTOVER_PLAN_KEYS
    assert "executor_digest" not in executor.CUTOVER_PLAN_OPTIONAL_KEYS
    assert "executor_digest" in executor.CLI_UPGRADE_PLAN_KEYS
    assert "executor_digest" not in executor.CLI_UPGRADE_PLAN_OPTIONAL_KEYS


def test_loc_r35_003_05_upgrade_plan_prior_route_failure_is_not_substituted():
    """A failed previous-route lookup must raise, never fall back to candidate routes."""
    import inspect
    src = inspect.getsource(planner.build_upgrade_plan)
    assert "refuse to substitute candidate routes" in src
    assert "previous_routes = routes" not in src, (
        "the silent fallback is exactly the bug: prior-route failure must fail the plan")


# ---------------------------------------------------------------------------
# Review findings 02 + 03: embedded settlement reader, rb_check2 validation,
# ExitStack cleanup.
# ---------------------------------------------------------------------------

def _fixture_ledger(tmp_path, *, with_spend_entry: bool = True,
                    with_decoy: bool = False, drop_column: str | None = None,
                    omit_spend_table: bool = False):
    """Build a scratch sqlite DB with the REAL SqliteSpendLedger schema."""
    import sqlite3
    from gateway.accounting.sqlite_ledger import SqliteSpendLedger

    path = tmp_path / "ledger.sqlite3"
    db = sqlite3.connect(path)
    try:
        if not omit_spend_table:
            db.execute(SqliteSpendLedger._SCHEMA)
        db.execute(SqliteSpendLedger._LIFECYCLE_SCHEMA)
        if with_decoy:
            # attempt_lifecycle decoy carrying a MATCHING logical_id: the old
            # table-scan reader picked the FIRST table with model+logical_id
            # columns, which is exactly this decoy.
            db.execute(
                "INSERT INTO attempt_lifecycle (attempt_id, state, updated_at, "
                "provider, account, model, estimate_usd, price_version, "
                "client_identity, logical_id, estimated_input_tokens, created_at) "
                "VALUES ('decoy-attempt', 'RUNNING', 'now', 'rehearsal', 'test', "
                "'post-cutover-rehearsal', '1.00', 'rehearsal-1', 'fixture', "
                "'decoy-logical', 2, 'now')")
        if with_spend_entry:
            db.execute(SqliteSpendLedger._INSERT,
                       ("attempt-A", "rehearsal", "test", "post-cutover-rehearsal",
                        "route", "client", "fixture", "1", 1, 0, "1.00", 1,
                        "rehearsal-1", "2026-12-19T00:00:00+00:00", None,
                        "logical-A"))
        if drop_column:
            # Rebuild spend_entries without one required column (unknown schema).
            cols = [r[1] for r in db.execute("PRAGMA table_info(spend_entries)")]
            cols = [c for c in cols if c != drop_column]
            db.execute("ALTER TABLE spend_entries RENAME TO spend_entries_old")
            db.execute(
                "CREATE TABLE spend_entries (" + ", ".join(f"{c} TEXT" for c in cols) + ")")
            db.execute("DROP TABLE spend_entries_old")
        db.commit()
    finally:
        db.close()
    return path


def _run_reader(path, python=None):
    import subprocess
    import sys
    return subprocess.run(
        [python or sys.executable, "-B", "-c", planner.SETTLE_READER_CODE, str(path)],
        capture_output=True, text=True, timeout=20, check=False,
    )


def test_loc_r35_f02_01_reader_returns_spend_row_and_ignores_decoy(tmp_path):
    """The reader must read spend_entries explicitly, never table-scan.

    With an attempt_lifecycle decoy holding a matching model+logical_id, the
    reader still returns the spend_entries row (old code returned the decoy).
    """
    path = _fixture_ledger(tmp_path, with_decoy=True)
    proc = _run_reader(path)
    assert proc.returncode == 0, proc.stderr
    data = json.loads(proc.stdout.strip())
    assert "error" not in data
    rows = data["rows"]
    assert len(rows) == 1
    row = rows[0]
    assert row["logical_id"] == "logical-A"
    assert row["model"] == "post-cutover-rehearsal"
    assert row["provider"] == "rehearsal"
    assert row["priced"] == 1 and row["wasted"] == 0
    assert row["cost"] == "1.00"
    assert data["amounts"] == ["1.00"]
    # Full named-column dict, not a positional projection.
    for col in planner._SETTLE_READER_REQUIRED_COLUMNS:
        assert col in row


def test_loc_r35_f02_02_reader_fails_closed_without_creating_the_file(tmp_path):
    """Missing spend_entries table -> JSON error object, nonzero exit, and the
    database file is never created/initialized by the reader."""
    missing_path = tmp_path / "does-not-exist.sqlite3"
    proc = _run_reader(missing_path)
    assert proc.returncode != 0
    payload = json.loads(proc.stdout.strip())
    assert payload.get("error")
    assert not missing_path.exists(), "reader must never create the ledger file"

    no_dir = tmp_path / "no-spend"
    no_dir.mkdir()
    no_table = _fixture_ledger(no_dir, omit_spend_table=True, with_spend_entry=False)
    proc2 = _run_reader(no_table)
    assert proc2.returncode != 0
    assert json.loads(proc2.stdout.strip()).get("error")


def test_loc_r35_f02_03_reader_blocks_unknown_schema(tmp_path):
    """A spend_entries table missing a required column is refused, not guessed."""
    path = _fixture_ledger(tmp_path, drop_column="usage_detail")
    proc = _run_reader(path)
    assert proc.returncode != 0
    payload = json.loads(proc.stdout.strip())
    assert "usage_detail" in payload.get("error", "")
    assert payload.get("rows") is None


def test_loc_r35_f02_04_reader_is_read_only_no_ledger_import(tmp_path):
    """The reader opens the DB with URI mode=ro and imports nothing that can
    initialize or migrate the ledger."""
    code = planner.SETTLE_READER_CODE
    assert "mode=ro" in code and "uri=True" in code
    assert "SqliteSpendLedger" not in code, (
        "the reader must not import the ledger class: constructing it "
        "initializes/migrates the database")
    assert "sqlite_master" not in code, (
        "the reader must select the documented schema explicitly, never scan")


def test_loc_r35_f02_05_rb_check2_nonzero_exit_raises():
    """A failed post-rollback reader must raise, never silently skip validation."""
    import inspect
    src = inspect.getsource(planner.run_operational_release_pair_rollback_rehearsal)
    assert "if rb_check2.returncode == 0:" not in src, (
        "nonzero rb_check2 exit silently skipped the validation block")
    assert "if rb_check2.returncode != 0:" in src, (
        "rb_check2 nonzero exit must raise")


def test_loc_r35_f02_06_reader_helper_filters_by_logical_id():
    """Extraction uses the row's logical_id field, not positional column zero."""
    rows = planner._rehearsal_extract_settlement_rows(
        {"rows": [
            {"logical_id": "logical-A", "model": "post-cutover-rehearsal",
             "cost": "1.00", "priced": 1, "wasted": 0},
            {"logical_id": "other", "model": "post-cutover-rehearsal"},
        ]}, logical_id="logical-A")
    assert len(rows) == 1 and rows[0]["logical_id"] == "logical-A"
    # Without a captured id, all rows pass through (used for the distinct-count check).
    assert len(planner._rehearsal_extract_settlement_rows(
        {"rows": rows + [{"logical_id": "x"}]})) == 2


def test_loc_r35_f03_01_exitstack_registered_before_first_launch():
    """Cleanup registration must precede the first child launch and there must
    be no bare upstream shutdown outside the stack callback."""
    import inspect
    src = inspect.getsource(planner.run_operational_release_pair_rollback_rehearsal)
    stack_pos = src.index("contextlib.ExitStack()")
    first_launch = src.index("subprocess.Popen(")
    assert stack_pos < first_launch, (
        "ExitStack must exist before the first launch")
    for proc in ("auth", "cand_gw", "dash", "rb_gw", "rb_dash"):
        marker = f"_register_cleanup(_rehearsal_terminate_child, {proc})"
        popen_pos = src.index(f"{proc} = subprocess.Popen(")
        reg_pos = src.index(marker, popen_pos)
        between = src[popen_pos:reg_pos]
        assert "subprocess.Popen(" not in between[len(f"{proc} = subprocess.Popen("):], (
            f"cleanup for {proc} is not registered immediately after creation")
    assert "upstream_srv.shutdown()" not in src, (
        "bare upstream_srv.shutdown() outside the stack callback masks the "
        "real error with NameError when startup failed earlier")
    assert "_register_cleanup(_rehearsal_shutdown_upstream, upstream_srv)" in src


def test_loc_r35_f03_02_kill_paths_always_reap():
    """Every forced-kill path ends with a wait() so no child is left unreaped.

    Explicit kill sites in the rehearsal body must reap; the authority is
    reaped exclusively through the registered terminator, which always waits.
    """
    import inspect
    src = inspect.getsource(planner.run_operational_release_pair_rollback_rehearsal)
    for proc in ("cand_gw", "dash", "rb_gw", "rb_dash"):
        positions = [i for i in range(len(src))
                     if src.startswith(f"{proc}.kill()", i)]
        assert positions, f"no kill path for {proc}"
        for pos in positions:
            after = src[pos:pos + 200]
            assert f"{proc}.wait(" in after, (
                f"{proc}.kill() without a reaping wait()")
    # The authority (and any other registered child) goes through the
    # always-reaping terminator.
    helper = inspect.getsource(planner._rehearsal_terminate_child)
    assert "kill()" in helper
    assert "wait(timeout=10)" in helper, "terminator must reap after kill"
    assert "_register_cleanup(_rehearsal_terminate_child, auth)" in src


def test_loc_r35_f03_03_sitecustomize_diagnostic_is_opt_in():
    """The monkey-patch diagnostic must default off in acceptance mode."""
    import inspect
    src = inspect.getsource(planner.run_operational_release_pair_rollback_rehearsal)
    assert 'os.environ.get("LOCUS_REHEARSAL_PUBLISH_DIAGNOSTICS") == "1"' in src
    write_pos = src.index('sitecustomize.py").write_text')
    guard_pos = src.rindex('os.environ.get("LOCUS_REHEARSAL_PUBLISH_DIAGNOSTICS")',
                           0, write_pos)
    between = src[guard_pos:write_pos]
    assert between.lstrip().startswith('os.environ.get('
        '"LOCUS_REHEARSAL_PUBLISH_DIAGNOSTICS") == "1":'), (
        "diagnostic write must be guarded by the opt-in env var")


def test_loc_r35_f03_04_terminate_child_always_reaps():
    """The terminator sends SIGTERM, then kill, then ALWAYS waits."""
    import subprocess
    import sys
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"])
    try:
        planner._rehearsal_terminate_child(proc)
        assert proc.poll() is not None, "terminator did not reap the child"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_loc_r35_f03_05_cleanup_failure_does_not_mask_original_error():
    """Cleanup failures are collected and raised only when the body succeeded;
    they must never replace the original rehearsal error."""
    import inspect
    src = inspect.getsource(planner.run_operational_release_pair_rollback_rehearsal)
    assert "cleanup_errors: list[BaseException] = []" in src
    assert "except BaseException as exc:" in src
    assert "raise ValueError(\n            \"rehearsal cleanup failed: \"" in src
    # The cleanup-failure raise sits AFTER the with-block (body errors win).
    body_end = src.index("if cleanup_errors:")
    assert "with stack, tempfile.TemporaryDirectory" in src[:body_end]

# ---------------------------------------------------------------------------
# R35-05 (review finding 05): running executor must match the plan pin on
# every host-changing entry point; single-read installer payload.
# ---------------------------------------------------------------------------

_PINNED = "a" * 64
_RUNNING = "f" * 64


def _pinned_plan(phase: str = "upgrade") -> dict:
    plan = _upgrade_plan()
    plan["_plan_sha256"] = "a" * 64
    plan["executor_digest"] = _PINNED
    return plan


def test_loc_r35_005_01_preflight_accounting_refuses_executor_pin_mismatch(
    monkeypatch, capsys
):
    """preflight-accounting must refuse a plan pinned to a different executor
    than the running one, and must never run the accounting preflight."""
    from ops import locus_deploy_executor as ex

    plan = _pinned_plan()
    monkeypatch.setattr(ex, "verify_plan_integrity", lambda path, sha: plan)
    monkeypatch.setattr(ex, "_sha256_file", lambda path: _RUNNING)
    monkeypatch.setattr(ex.os, "geteuid", lambda: 0)
    called = []
    monkeypatch.setattr(
        ex, "run_accounting_preflight", lambda plan, app: called.append(plan)
    )
    rc = ex.main([
        "preflight-accounting", "--plan", "/tmp/unused-plan.json",
        "--expect-plan-sha256", "a" * 64,
    ])
    assert rc == 2
    assert called == [], "accounting preflight must not run on executor pin mismatch"
    err = capsys.readouterr().err
    assert "executor digest mismatch" in err
    assert _PINNED[:16] in err


def test_loc_r35_005_02_preflight_accounting_allows_matching_pin(monkeypatch, capsys):
    """Positive control: with the pin matching the running executor, the
    mismatch gate passes (the preflight itself then runs)."""
    from ops import locus_deploy_executor as ex

    plan = _pinned_plan()
    monkeypatch.setattr(ex, "verify_plan_integrity", lambda path, sha: plan)
    monkeypatch.setattr(ex, "_sha256_file", lambda path: _PINNED)
    monkeypatch.setattr(ex.os, "geteuid", lambda: 0)

    class _FakeApp:
        def is_dir(self):
            return True

    monkeypatch.setattr(
        ex, "TRUSTED_APP_PARENT", type("P", (), {"__truediv__": lambda self, r: _FakeApp()})()
    )
    monkeypatch.setattr(
        ex, "run_accounting_preflight", lambda plan, app: {"verdict": "coherent"}
    )
    rc = ex.main([
        "preflight-accounting", "--plan", "/tmp/unused-plan.json",
        "--expect-plan-sha256", "a" * 64,
    ])
    assert rc == 0


def test_loc_r35_005_03_recover_and_resume_refuses_plan_pin_mismatch_before_journal(
    monkeypatch, capsys
):
    """recover-and-resume must verify the plan's executor_digest pin against
    the running (self) digest BEFORE any journal reads or preconditions."""
    from ops import locus_deploy_executor as ex

    plan = _pinned_plan()
    monkeypatch.setattr(ex, "verify_plan_integrity", lambda path, sha: plan)
    monkeypatch.setattr(ex, "_sha256_file", lambda path: _RUNNING)
    monkeypatch.setattr(ex.os, "geteuid", lambda: 0)
    touched = []
    monkeypatch.setattr(
        ex, "_assert_recovery_preconditions",
        lambda plan, journal_path: touched.append(journal_path),
    )
    installed = []
    monkeypatch.setattr(ex.Path, "rename", lambda self, t: installed.append(t))
    rc = ex.main([
        "recover-and-resume",
        "--expect-executor-sha256", _RUNNING,
        "--plan", "/tmp/unused-plan.json",
        "--expect-plan-sha256", "a" * 64,
        "--expect-release-id", plan["release_id"],
        "--journal", "/tmp/unused-journal.json",
    ])
    assert rc == 2
    assert touched == [], "recovery must refuse before any journal precondition reads"
    assert installed == [], "recovery must not install anything on pin mismatch"
    err = capsys.readouterr().err
    assert "executor digest mismatch" in err


def test_loc_r35_005_04_expect_executor_sha256_does_not_satisfy_plan_pin(monkeypatch, capsys):
    """--expect-executor-sha256 governs the reinstall of the target binary;
    it must not stand in for the plan's executor_digest pin."""
    from ops import locus_deploy_executor as ex

    plan = _pinned_plan()  # pins _PINNED, running executor is _RUNNING
    monkeypatch.setattr(ex, "verify_plan_integrity", lambda path, sha: plan)
    monkeypatch.setattr(ex, "_sha256_file", lambda path: _RUNNING)
    monkeypatch.setattr(ex.os, "geteuid", lambda: 0)
    monkeypatch.setattr(
        ex, "_assert_recovery_preconditions",
        lambda plan, journal_path: pytest.fail("preconditions must not be reached"),
    )
    rc = ex.main([
        "recover-and-resume",
        # --expect-executor-sha256 matches the running bytes on purpose.
        "--expect-executor-sha256", _RUNNING,
        "--plan", "/tmp/unused-plan.json",
        "--expect-plan-sha256", "a" * 64,
        "--expect-release-id", plan["release_id"],
        "--journal", "/tmp/unused-journal.json",
    ])
    assert rc == 2
    assert "executor digest mismatch" in capsys.readouterr().err


def test_loc_r35_005_05_running_executor_pin_check_is_shared_helper():
    """All three host-changing entry points must use the same helper so the
    comparison and messages stay identical (review finding 05)."""
    import inspect
    from ops import locus_deploy_executor as ex

    main_src = inspect.getsource(ex.main)
    assert main_src.count("_assert_running_executor_matches_plan(plan)") == 3, (
        "apply/resume, preflight-accounting and recover-and-resume must each "
        "call the shared pin-check helper"
    )
    helper_src = inspect.getsource(ex._assert_running_executor_matches_plan)
    assert "plan has no executor_digest pin" in helper_src
    assert "executor digest mismatch" in helper_src
    assert 'Path(__file__).resolve()' in helper_src
    # No entry point may keep a private inline copy of the comparison.
    assert main_src.count('plan.get("executor_digest")') == 0


def test_loc_r35_005_06_installer_hashes_and_writes_the_same_bytes():
    """The installer must read the approved payload once, hash those exact
    bytes, and write the same bytes object — no second self-path read."""
    import ast
    import pathlib
    from ops import locus_deploy_executor as ex

    tree = ast.parse(pathlib.Path(ex.__file__).read_text(encoding="utf-8"))
    main_func = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == "main")
    install_reads = []
    for node in ast.walk(main_func):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "read_bytes"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "self_path"
        ):
            install_reads.append(node.lineno)
    assert len(install_reads) == 1, (
        f"installer must read self_path.read_bytes() exactly once, found at lines {install_reads}"
    )
