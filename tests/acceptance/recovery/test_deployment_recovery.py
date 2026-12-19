import json
import hashlib
import os
import pytest

from ops.deployment_recovery import (
    candidate_dropin,
    main as deployment_recovery_main,
    activation_decision,
    recovery_decision,
    reconcile_live,
    verify_activation_live,
    write_transaction,
    write_candidate_dropin,
    promote_cli_link,
    restore_cli_link,
    validate_cli_promotion,
    reconcile_legacy_checkpoint,
)


ROUTES = ["jev", "freeinference", "openrouter", "nim", "together", "groq", "meta"]


def interrupted_cutover():
    return {
        "stage": "candidate_override_written",
        "candidate_override_written": True,
        "candidate_started": False,
        "previous": {
            "pid": 1499,
            "executable": "/releases/rollback/venv/bin/python",
            "release_id": "rollback-release",
        },
        "candidate": {"release_id": "candidate-release"},
        "expected_routes": list(ROUTES),
    }


def old_runtime_observation():
    return {
        "main_pid": 1499,
        "executable": "/releases/rollback/venv/bin/python",
        "deployment_receipt": {"release_id": "rollback-release", "pid": 1499},
        "shutdown_complete": False,
        "controllers": {
            name: {"draining": True, "shutting_down": False,
                   "active_upstream": 0, "queued": 0}
            for name in ROUTES
        },
    }


def legacy_supersession_evidence():
    return {
        "current_unit": {
            "unit": "fi-gateway.service", "main_pid": 202,
            "executable": "/usr/local/share/locus/applications/current/venv/bin/python",
            "active_state": "active",
        },
        "current_release": {
            "release_id": "serving-release", "commit": "d" * 40,
            "artifact_digest": "a" * 64, "verified": True, "pid": 202,
        },
        "candidate_overrides": {
            "checked": True,
            "inspected_paths": ["/etc/systemd/system/fi-gateway.service.d"],
            "active_paths": [],
        },
        "configuration": {
            "verified": True, "digest": "c" * 64,
            "live_routes": list(ROUTES), "configured_routes": list(ROUTES),
        },
        "rollback": {
            "verified": True, "recoverable": True,
            "release_id": "independent-rollback", "commit": "b" * 40,
            "artifact_digest": "e" * 64,
            "recovery_reference": "/var/lib/locus/rollback/manifest.json",
        },
    }


def _reconcile_legacy(path, record, *, evidence=None, **overrides):
    write_transaction(path, record)
    kwargs = {
        "expected_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "expected_stage": "candidate_override_written",
        "evidence": legacy_supersession_evidence() if evidence is None else evidence,
        "reason": "Host release and override state were independently verified.",
        "operator_id": "operator-1",
        "approval_ref": "approval-1",
        "authorized": True,
    }
    kwargs.update(overrides)
    return reconcile_legacy_checkpoint(path, **kwargs)


def test_interrupted_cutover_recovers_only_same_idle_drained_runtime():
    decision = recovery_decision(interrupted_cutover(), old_runtime_observation())
    assert decision == {"action": "resume_previous", "reasons": []}


def test_unknown_runtime_identity_blocks_interrupted_cutover_recovery():
    observed = old_runtime_observation()
    observed["deployment_receipt"] = {"release_id": "unknown"}
    decision = recovery_decision(interrupted_cutover(), observed)
    assert decision["action"] == "blocked"
    assert "startup receipt identity is missing or changed" in decision["reasons"]


def test_legacy_checkpoint_supersession_archives_original_and_is_idempotent(tmp_path):
    path = tmp_path / "legacy-transaction.json"
    original = interrupted_cutover()
    original["activation_authorized"] = False
    result = _reconcile_legacy(path, original)
    digest = result["reconciliation"]["original_sha256"]
    archive = path.parent / (path.name + ".history") / (
        "legacy-original." + digest + ".json")

    assert result["state"] == "SUPERSEDED"
    assert result["stage"] == "candidate_override_written"
    assert archive.read_bytes() == json.dumps(
        original, sort_keys=True, indent=2).encode() + b"\n"
    retry = reconcile_legacy_checkpoint(
        path,
        expected_sha256=digest,
        expected_stage="candidate_override_written",
        evidence=legacy_supersession_evidence(),
        reason="Host release and override state were independently verified.",
        operator_id="operator-1", approval_ref="approval-1", authorized=True,
    )
    assert retry == result


@pytest.mark.parametrize("change", [
    "candidate_started", "activation_authorized", "active_override",
    "route_mismatch", "unverified_release", "unrecoverable_rollback",
    "rollback_matches_serving_artifact", "malformed_candidate",
])
def test_legacy_supersession_refuses_ambiguous_state_without_mutation(
        tmp_path, change):
    path = tmp_path / "legacy-transaction.json"
    transaction = interrupted_cutover()
    transaction["activation_authorized"] = False
    evidence = legacy_supersession_evidence()
    if change == "candidate_started":
        transaction["candidate_started"] = True
    elif change == "activation_authorized":
        transaction["activation_authorized"] = True
    elif change == "active_override":
        evidence["candidate_overrides"]["active_paths"] = [
            "/etc/systemd/system/fi-gateway.service.d/90-candidate.conf"]
    elif change == "route_mismatch":
        evidence["configuration"]["live_routes"].pop()
    elif change == "unverified_release":
        evidence["current_release"]["verified"] = False
    elif change == "unrecoverable_rollback":
        evidence["rollback"]["recoverable"] = False
    elif change == "rollback_matches_serving_artifact":
        evidence["rollback"]["artifact_digest"] = (
            evidence["current_release"]["artifact_digest"])
    elif change == "malformed_candidate":
        transaction["candidate"] = "not-an-identity-object"

    write_transaction(path, transaction)
    before = path.read_bytes()
    with pytest.raises(ValueError):
        reconcile_legacy_checkpoint(
            path,
            expected_sha256=hashlib.sha256(before).hexdigest(),
            expected_stage="candidate_override_written",
            evidence=evidence,
            reason="Host release and override state were independently verified.",
            operator_id="operator-1", approval_ref="approval-1", authorized=True,
        )
    assert path.read_bytes() == before
    assert not list((tmp_path / "legacy-transaction.json.history").glob(
        "legacy-original.*.json"))


def test_legacy_supersession_normalizes_uppercase_expected_hash(tmp_path):
    path = tmp_path / "legacy-transaction.json"
    transaction = interrupted_cutover()
    transaction["activation_authorized"] = False
    write_transaction(path, transaction)
    digest = hashlib.sha256(path.read_bytes()).hexdigest().upper()
    result = reconcile_legacy_checkpoint(
        path, expected_sha256=digest,
        expected_stage="candidate_override_written",
        evidence=legacy_supersession_evidence(),
        reason="Host release and override state were independently verified.",
        operator_id="operator-1", approval_ref="approval-1", authorized=True,
    )
    assert result["reconciliation"]["original_sha256"] == digest.lower()


def test_legacy_supersession_requires_authorization_and_exact_hash(tmp_path):
    path = tmp_path / "legacy-transaction.json"
    transaction = interrupted_cutover()
    transaction["activation_authorized"] = False
    write_transaction(path, transaction)
    before = path.read_bytes()
    kwargs = {
        "expected_sha256": hashlib.sha256(before).hexdigest(),
        "expected_stage": "candidate_override_written",
        "evidence": legacy_supersession_evidence(),
        "reason": "Host release and override state were independently verified.",
        "operator_id": "operator-1", "approval_ref": "approval-1",
        "authorized": True,
    }
    with pytest.raises(PermissionError, match="authorization"):
        reconcile_legacy_checkpoint(path, **{**kwargs, "authorized": False})
    with pytest.raises(ValueError, match="hash changed"):
        reconcile_legacy_checkpoint(path, **{**kwargs, "expected_sha256": "0" * 64})
    assert path.read_bytes() == before


def test_superseded_legacy_transaction_cannot_resume_verify_or_checkpoint(tmp_path):
    path = tmp_path / "legacy-transaction.json"
    transaction = interrupted_cutover()
    transaction["activation_authorized"] = False
    terminal = _reconcile_legacy(path, transaction)
    before = path.read_bytes()

    assert recovery_decision(terminal, old_runtime_observation()) == {
        "action": "blocked",
        "reasons": ["transaction has a terminal superseded disposition"],
    }
    assert activation_decision(terminal, {
        "controllers": {}, "global_admission_draining": False,
    })["action"] == "blocked"
    calls = []
    receipt = verify_activation_live(
        terminal, lambda: calls.append("unit") or "", lambda _pid: [],
        lambda *_args, **_kwargs: {}, apply=True, transaction_path=str(path))
    assert receipt["action"] == "blocked"
    assert calls == []

    result = deployment_recovery_main([
        "checkpoint", "--path", str(path), "--stage",
        "candidate_override_written", "--previous-pid", "1499",
        "--previous-executable", "/releases/rollback/venv/bin/python",
        "--previous-release-id", "rollback-release",
        "--candidate-release-id", "candidate-release",
        *sum((["--expected-route", route] for route in ROUTES), []),
    ])
    assert result == 1
    assert path.read_bytes() == before


def test_unsettled_or_changed_route_set_blocks_recovery():
    observed = old_runtime_observation()
    observed["controllers"][ROUTES[0]]["active_upstream"] = 1
    observed["controllers"].pop(ROUTES[-1])
    decision = recovery_decision(interrupted_cutover(), observed)
    assert decision["action"] == "blocked"
    assert any("controller set" in reason for reason in decision["reasons"])
    assert any("unsettled work" in reason for reason in decision["reasons"])


def test_candidate_started_or_pid_changed_blocks_previous_runtime_recovery():
    transaction = interrupted_cutover()
    transaction["candidate_started"] = True
    observed = old_runtime_observation()
    observed["main_pid"] = 1888
    decision = recovery_decision(transaction, observed)
    assert decision["action"] == "blocked"
    assert any("candidate may have started" in reason for reason in decision["reasons"])
    assert any("PID does not match" in reason for reason in decision["reasons"])


def test_live_reconciliation_resumes_only_matching_control_peer():
    transaction = interrupted_cutover()
    resumed = False
    calls = []

    def control_request(command, arguments=None, *, expected_pid):
        nonlocal resumed
        assert expected_pid == 1499
        calls.append(command)
        if command == "undrain":
            resumed = True
        status = old_runtime_observation()
        if resumed:
            for route in status["controllers"].values():
                route["draining"] = False
        return {"deployment_receipt": {"pid": 1499,
                                        "release_id": "rollback-release"},
                "controllers": status["controllers"]}

    decision = reconcile_live(
        transaction,
        lambda: "MainPID=1499\nActiveState=active\n",
        lambda pid: ["/releases/rollback/venv/bin/python"],
        control_request,
        apply=True,
    )
    assert decision["action"] == "previous_resumed"
    assert decision["applied"] is True
    assert calls == ["status", "undrain", "status"]


def test_live_reconciliation_does_not_resume_unknown_identity():
    calls = []

    def control_request(command, arguments=None, *, expected_pid):
        calls.append(command)
        status = old_runtime_observation()
        status["deployment_receipt"]["release_id"] = "unknown"
        return {"deployment_receipt": status["deployment_receipt"],
                "controllers": status["controllers"]}

    decision = reconcile_live(
        interrupted_cutover(),
        lambda: "MainPID=1499\nActiveState=active\n",
        lambda pid: ["/releases/rollback/venv/bin/python"],
        control_request,
        apply=True,
    )
    assert decision["action"] == "blocked"
    assert calls == ["status"]


def test_checkpoint_is_atomic_private_and_round_trips(tmp_path):
    target = tmp_path / "state" / "deployment.json"
    record = interrupted_cutover()
    write_transaction(target, record)
    assert json.loads(target.read_text()) == record
    assert os.stat(target).st_mode & 0o777 == 0o600
    assert {item.name for item in target.parent.iterdir()} == {
        target.name, target.name + ".lock",
    }


def test_checkpoint_rejects_mismatched_route_inventory(tmp_path):
    target = str(tmp_path / "deployment.json")
    base = ["checkpoint", "--path", target, "--stage", "prepared",
            "--previous-pid", "1499",
            "--previous-executable", "/releases/rollback/venv/bin/python",
            "--previous-release-id", "rollback-release",
            "--candidate-release-id", "candidate-release",
            "--expected-route", "jev", "--expected-route", "meta"]
    assert deployment_recovery_main(base) == 0
    # Identical route set (any order) advances the stage.
    drained = ["checkpoint", "--path", target, "--stage", "drained",
               "--previous-pid", "1499",
               "--previous-executable", "/releases/rollback/venv/bin/python",
               "--previous-release-id", "rollback-release",
               "--candidate-release-id", "candidate-release",
               "--expected-route", "meta", "--expected-route", "jev"]
    assert deployment_recovery_main(drained) == 0
    # A changed route set fails closed and leaves the checkpoint intact.
    mismatched = ["checkpoint", "--path", target, "--stage",
                  "candidate_override_written", "--previous-pid", "1499",
                  "--previous-executable", "/releases/rollback/venv/bin/python",
                  "--previous-release-id", "rollback-release",
                  "--candidate-release-id", "candidate-release",
                  "--expected-route", "jev"]
    assert deployment_recovery_main(mismatched) == 1
    assert json.loads(open(target).read())["stage"] == "drained"


def test_next_candidate_override_replaces_stale_environment_and_execstart():
    rendered = candidate_dropin("/releases/new-candidate")
    assert "ExecStart=\nExecStart=/releases/new-candidate/venv/bin/python" in rendered
    assert "Environment=LOCUS_START_PAUSED=1\n" in rendered
    assert "OLD_RELEASE" not in rendered
    assert rendered.count("ExecStart=") == 2


def test_candidate_override_atomically_replaces_existing_stale_content(tmp_path):
    target = tmp_path / "systemd" / "30-candidate.conf"
    target.parent.mkdir()
    target.write_text(
        "Environment=OLD_RELEASE=rollback\n"
        "LoadCredential=jev-api-key:/run/credentials/jev\n"
        "LoadCredential=meta-api-key:/run/credentials/meta\n"
        "Environment=LOCUS_API_KEY=do-not-copy\n"
        "ExecStart=/old\n")
    write_candidate_dropin(target, "/releases/new-candidate")
    rendered = target.read_text()
    assert rendered == candidate_dropin(
        "/releases/new-candidate",
        credential_directives=(
            "LoadCredential=jev-api-key:/run/credentials/jev",
            "LoadCredential=meta-api-key:/run/credentials/meta",
        ),
    )
    assert "LOCUS_API_KEY=do-not-copy" not in rendered
    assert list(target.parent.iterdir()) == [target]


def _cli_promotion_fixture(tmp_path):
    release = tmp_path / "releases" / "candidate"
    scripts = release / "venv" / "bin"
    scripts.mkdir(parents=True)
    for name in ("locus", "locus-dashboard"):
        script = scripts / name
        script.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        script.chmod(0o755)
    (release / "gateway").mkdir()
    (release / "gateway" / "dashboard.js").write_text("// entry\n",
                                                      encoding="utf-8")
    manifest = {
        "release_id": "candidate-1", "console_scripts_verified": True,
        "console_scripts": ["locus", "locus-dashboard"],
        "source_commit": "abc123", "code_identity": "c" * 64,
        "source_identity": "s" * 64,
    }
    # The candidate must PROVE its own contents: the manifest names the
    # deployed artifacts it ships.
    from gateway.runtime.deployment_identity import (
        artifact_digest, deployed_artifacts)

    inventory = deployed_artifacts(release)
    manifest["files"] = [{"path": path, "sha256": digest}
                         for path, digest in sorted(inventory.items())]
    manifest["artifact_identity"] = artifact_digest(
        inventory, source_commit="abc123")
    (release / "release_manifest.json").write_text(json.dumps(manifest),
                                                    encoding="utf-8")
    evidence = {
        "gateway": {"release_id": "candidate-1", "readiness_status": 200,
                    "publication_complete": True},
        "dashboard": {"release_id": "candidate-1"},
        "units": {"gateway_exec_start": str(release / "venv/bin/python") + " " +
                  str(release / "ops/launch_locus.py"),
                  "dashboard_exec_start": str(release / "venv/bin/locus-dashboard")},
    }
    return release, evidence


def test_global_cli_promotion_is_generation_aligned_and_reversible(tmp_path):
    release, evidence = _cli_promotion_fixture(tmp_path)
    assert validate_cli_promotion(release, evidence)["release_id"] == "candidate-1"
    link = tmp_path / "bin" / "locus"
    link.parent.mkdir()
    os.symlink("/old/release/venv/bin/locus", link)
    transaction_path = tmp_path / "state" / "cli-promotion.json"
    promoted = promote_cli_link(release, evidence, link, transaction_path)
    assert promoted["state"] == "promoted"
    assert promoted["path_verified"] is True
    assert os.readlink(link) == str(release.resolve() / "venv/bin/locus")
    restored = restore_cli_link(transaction_path)
    assert restored["state"] == "restored"
    assert os.readlink(link) == "/old/release/venv/bin/locus"


def test_global_cli_promotion_rejects_skew_without_changing_link(tmp_path):
    release, evidence = _cli_promotion_fixture(tmp_path)
    evidence["dashboard"]["release_id"] = "old-release"
    link = tmp_path / "bin" / "locus"
    link.parent.mkdir()
    os.symlink("/old/release/venv/bin/locus", link)
    try:
        promote_cli_link(release, evidence, link, tmp_path / "transaction.json")
    except ValueError as exc:
        assert "dashboard release" in str(exc)
    else:
        raise AssertionError("misaligned dashboard release should be rejected")
    assert os.readlink(link) == "/old/release/venv/bin/locus"


def test_prepared_cli_promotion_reconciles_candidate_link_after_interruption(tmp_path):
    link = tmp_path / "bin" / "locus"
    link.parent.mkdir()
    previous = "/old/release/venv/bin/locus"
    candidate = "/candidate/release/venv/bin/locus"
    os.symlink(candidate, link)
    transaction = tmp_path / "state" / "transaction.json"
    write_transaction(transaction, {
        "operation": "global_cli_promotion", "state": "prepared",
        "link": str(link), "previous_target": previous,
        "candidate_target": candidate,
    })

    result = restore_cli_link(transaction)
    assert result["state"] == "restored"
    assert os.readlink(link) == previous


def test_prepared_cli_promotion_does_not_overwrite_concurrent_link(tmp_path):
    link = tmp_path / "bin" / "locus"
    link.parent.mkdir()
    os.symlink("/other/actor/locus", link)
    transaction = tmp_path / "transaction.json"
    write_transaction(transaction, {
        "operation": "global_cli_promotion", "state": "prepared",
        "link": str(link), "previous_target": "/old/locus",
        "candidate_target": "/candidate/locus",
    })
    try:
        restore_cli_link(transaction)
    except ValueError as exc:
        assert "changed" in str(exc)
    else:
        raise AssertionError("reconciliation must refuse a third link target")
    assert os.readlink(link) == "/other/actor/locus"


# ---- activation transaction: candidate_started -> ... -> complete -----


def activated_transaction():
    return {
        "stage": "activation_authorized",
        "candidate_override_written": True,
        "candidate_started": True,
        "paused_verified": True,
        "activation_authorized": True,
        "serving_verified": False,
        "activation_stage": "activation_authorized",
        "activation_since": 1.0,
        "previous": {
            "pid": 1499,
            "executable": "/releases/rollback/venv/bin/python",
            "release_id": "rollback-release",
        },
        "candidate": {"release_id": "candidate-release", "pid": 1888},
        "expected_routes": list(ROUTES),
        "expected_runtime_generation": 5,
        "approval": {"state": "approved", "manifest_path": "/manifests/m.json",
                     "release_id": "candidate-release", "source_commit": "abc123"},
    }


def serving_observation():
    return {
        "active_state": "active",
        "main_pid": 1888,
        "executable": "/releases/candidate/venv/bin/python",
        "deployment_receipt": {"release_id": "candidate-release", "pid": 1888},
        "controllers": {
            name: {"draining": False, "shutting_down": False,
                   "active_upstream": 0, "queued": 0}
            for name in ROUTES
        },
        "global_admission_draining": False,
        "runtime_generation": 5,
        "shutdown_complete": False,
    }


def test_paused_candidate_is_never_serving_verified(tmp_path):
    observed = serving_observation()
    observed["global_admission_draining"] = True
    decision = activation_decision(activated_transaction(), observed)
    assert decision["action"] == "blocked"
    assert any("global admission is still paused" in reason
               for reason in decision["reasons"])


def test_still_draining_routes_block_activation():
    observed = serving_observation()
    observed["controllers"][ROUTES[0]]["draining"] = True
    decision = activation_decision(activated_transaction(), observed)
    assert decision["action"] == "blocked"
    assert any("still draining" in reason for reason in decision["reasons"])


def test_unauthorized_activation_blocks_serving_verification():
    transaction = activated_transaction()
    transaction["activation_authorized"] = False
    decision = activation_decision(transaction, serving_observation())
    assert decision["action"] == "blocked"
    assert any("never authorized" in reason for reason in decision["reasons"])


def test_candidate_identity_or_generation_mismatch_blocks_activation():
    transaction = activated_transaction()
    observed = serving_observation()
    observed["main_pid"] = 4242
    decision = activation_decision(transaction, observed)
    assert decision["action"] == "blocked"
    transaction["expected_runtime_generation"] = 6
    decision = activation_decision(transaction, serving_observation())
    assert decision["action"] == "blocked"
    assert any("runtime generation" in reason for reason in decision["reasons"])


def test_verify_activation_persists_a_recovery_action_when_blocked(tmp_path):
    """An interrupted activation is surfaced persistently, never abandoned."""
    transaction_path = str(tmp_path / "deployment.json")
    write_transaction(transaction_path, activated_transaction())
    observed = serving_observation()
    observed["global_admission_draining"] = True
    decision = verify_activation_live(
        activated_transaction(),
        lambda: "MainPID=1888\nActiveState=active\n",
        lambda pid: ["/releases/candidate/venv/bin/python"],
        lambda command, arguments=None, *, expected_pid: {
            "deployment_receipt": serving_observation()["deployment_receipt"],
            "controllers": serving_observation()["controllers"],
            "global_admission_draining": True,
            "runtime_generation": 5,
        },
        apply=True, transaction_path=transaction_path)
    assert decision["action"] == "blocked"
    assert decision["recovery_action_recorded"] is True
    persisted = json.loads(open(transaction_path).read())
    assert persisted["stage"] == "activation_authorized"
    assert persisted["recovery_action"]["action"] == "activation_blocked"
    assert any("still paused" in reason
               for reason in persisted["recovery_action"]["reasons"])


def test_verify_activation_advances_only_when_serving(tmp_path):
    transaction_path = str(tmp_path / "deployment.json")
    write_transaction(transaction_path, activated_transaction())

    def control(command, arguments=None, *, expected_pid):
        status = serving_observation()
        return {"deployment_receipt": status["deployment_receipt"],
                "controllers": status["controllers"],
                "global_admission_draining": False,
                "runtime_generation": 5}

    # Dry run: serving verdict without mutating the transaction.
    decision = verify_activation_live(
        activated_transaction(),
        lambda: "MainPID=1888\nActiveState=active\n",
        lambda pid: ["/releases/candidate/venv/bin/python"],
        control, apply=False, transaction_path=transaction_path)
    assert decision == {
        "action": "serving", "reasons": [], "applied": False,
        "observed": decision["observed"],
    }
    assert json.loads(open(transaction_path).read())["stage"] == (
        "activation_authorized")

    decision = verify_activation_live(
        activated_transaction(),
        lambda: "MainPID=1888\nActiveState=active\n",
        lambda pid: ["/releases/candidate/venv/bin/python"],
        control, apply=True, transaction_path=transaction_path)
    assert decision["action"] == "serving"
    assert decision["applied"] is True
    persisted = json.loads(open(transaction_path).read())
    assert persisted["stage"] == "serving_verified"
    assert persisted["serving_verified"] is True
    assert persisted["serving_evidence"]["verified_pid"] == 1888
    assert "recovery_action" not in persisted


def _checkpoint_cmd(target, stage, extra=()):
    return (["checkpoint", "--path", target, "--stage", stage,
             "--previous-pid", "1499",
             "--previous-executable", "/releases/rollback/venv/bin/python",
             "--previous-release-id", "rollback-release",
             "--candidate-release-id", "candidate-release",
             "--expected-route", "jev"] + list(extra))


def test_checkpoint_complete_requires_verified_serving(tmp_path):
    target = str(tmp_path / "deployment.json")
    base = _checkpoint_cmd(
        target, "candidate_started",
        ("--candidate-pid", "1888", "--runtime-generation", "5"))
    assert deployment_recovery_main(base) == 0
    assert deployment_recovery_main(_checkpoint_cmd(
        target, "complete",
        ("--candidate-pid", "1888", "--runtime-generation", "5"))) == 1
    persisted = json.loads(open(target).read())
    assert persisted["stage"] == "candidate_started"
    assert persisted["candidate"]["pid"] == 1888
    assert persisted["expected_runtime_generation"] == 5


def test_checkpoint_stages_never_move_backwards(tmp_path):
    target = str(tmp_path / "deployment.json")
    assert deployment_recovery_main(
        _checkpoint_cmd(target, "paused_verified")) == 0
    assert deployment_recovery_main(_checkpoint_cmd(target, "drained")) == 1
    assert json.loads(open(target).read())["stage"] == "paused_verified"


def test_checkpoint_activation_authorization_requires_matching_manifest(tmp_path):
    target = str(tmp_path / "deployment.json")
    assert deployment_recovery_main(
        _checkpoint_cmd(target, "candidate_started")) == 0
    manifest = tmp_path / "release_manifest.json"
    manifest.write_text(json.dumps({
        "release_id": "candidate-release", "source_commit": "abc123"}))
    other = tmp_path / "other_manifest.json"
    other.write_text(json.dumps({
        "release_id": "different-release", "source_commit": "abc123"}))
    assert deployment_recovery_main(_checkpoint_cmd(
        target, "activation_authorized")) == 1
    assert deployment_recovery_main(_checkpoint_cmd(
        target, "activation_authorized",
        ("--approved-manifest", str(other)))) == 1
    assert json.loads(open(target).read())["stage"] == "candidate_started"
    assert deployment_recovery_main(_checkpoint_cmd(
        target, "activation_authorized",
        ("--approved-manifest", str(manifest)))) == 0
    persisted = json.loads(open(target).read())
    assert persisted["activation_authorized"] is True
    assert persisted["approval"]["state"] == "approved"
    assert persisted["approval"]["release_id"] == "candidate-release"
