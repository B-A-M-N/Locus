import json
import os

from ops.deployment_recovery import (
    candidate_dropin,
    main as deployment_recovery_main,
    recovery_decision,
    reconcile_live,
    write_transaction,
    write_candidate_dropin,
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


def test_interrupted_cutover_recovers_only_same_idle_drained_runtime():
    decision = recovery_decision(interrupted_cutover(), old_runtime_observation())
    assert decision == {"action": "resume_previous", "reasons": []}


def test_unknown_runtime_identity_blocks_interrupted_cutover_recovery():
    observed = old_runtime_observation()
    observed["deployment_receipt"] = {"release_id": "unknown"}
    decision = recovery_decision(interrupted_cutover(), observed)
    assert decision["action"] == "blocked"
    assert "startup receipt identity is missing or changed" in decision["reasons"]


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

    def control_request(command, *, expected_pid):
        nonlocal resumed
        assert expected_pid == 1499
        calls.append(command)
        if command == "resume":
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
    assert calls == ["status", "resume", "status"]


def test_live_reconciliation_does_not_resume_unknown_identity():
    calls = []

    def control_request(command, *, expected_pid):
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
    assert list(target.parent.iterdir()) == [target]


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
