"""Release staging must be bound to one complete qualification pair."""
from __future__ import annotations

import concurrent.futures
import hashlib
import json
import os
import pathlib
import subprocess
import sys

import pytest

from ops import qualify, stage_release
from ops import probe_isolated_readiness
from gateway.deployment import preflight
from gateway.deployment import staging as deployment_staging
from gateway.deployment.staging import (
    ReleaseStagingError,
    deployed_artifact_inventory,
    install_wheels,
    stage_qualified_release,
    service_python_executable,
    verify_application_release_layout,
    verify_staged_release_identity,
)


BASE_COMMIT = "a" * 40
SOURCE_ID = "b" * 64
GUARD_COMMIT = "c" * 40
GATEWAY_BYTES = b"qualified gateway wheel"
GUARD_BYTES = b"qualified guard wheel"

CANDIDATE_GATES = (
    "packaging-manifest", "runaway-guard-source", "runaway-guard-wheel",
    "pytest-full", "standalone-acceptance", "candidate-wheel",
    "wheel-reproducibility", "installed-wheel-environment",
    "installed-wheel-install", "installed-wheel-smoke", "browser-smoke",
    "snapshot-integrity",
)
ENDURANCE_GATES = (
    "mixed-provider-soak", "cancellation-regressions",
    "resource-leak-regressions",
)


def _report(profile: str, source_id: str = SOURCE_ID,
            base_commit: str = BASE_COMMIT) -> dict:
    gates = CANDIDATE_GATES if profile == "candidate" else ENDURANCE_GATES
    report = {
        "schema_version": 1,
        "profile": profile,
        "qualification_level": "locally release-qualified",
        "source_identity": source_id,
        "passed": len(gates),
        "failed": 0,
        "missing_or_unqualified_gates": [],
        "required_skipped_test_ids": [],
        "not_run_tests": 0,
        "environment_unavailable": [],
        "gates": [{"name": name, "status": "PASS"} for name in gates],
        "artifacts": {
            "base_commit": base_commit,
            "source_dependencies": {"runaway_guard": {
                "version": "0.1.0", "commit": GUARD_COMMIT,
                "archive_sha256": "d" * 64,
            }},
        },
    }
    if profile == "candidate":
        report["artifacts"].update({
            "gateway_wheel": {
                "path": "gateway.whl",
                "sha256": hashlib.sha256(GATEWAY_BYTES).hexdigest(),
            },
            "runaway_guard_wheel": {
                "path": "guard.whl",
                "sha256": hashlib.sha256(GUARD_BYTES).hexdigest(),
                "source_commit": GUARD_COMMIT,
                "source_archive_sha256": "d" * 64,
            },
            "release_metadata": {
                "base_commit": base_commit,
                "source_identity": source_id,
                "wheel_sha256": hashlib.sha256(GATEWAY_BYTES).hexdigest(),
                "runaway_guard_wheel_sha256": hashlib.sha256(GUARD_BYTES).hexdigest(),
                "runaway_guard_source_commit": GUARD_COMMIT,
            },
        })
    return report


def _write_pair(tmp_path: pathlib.Path, *, candidate=None, endurance=None):
    candidate = candidate or _report("candidate")
    endurance = endurance or _report("endurance")
    candidate_path = tmp_path / "candidate.json"
    endurance_path = tmp_path / "endurance.json"
    candidate_path.write_text(json.dumps(candidate), encoding="utf-8")
    endurance_path.write_text(json.dumps(endurance), encoding="utf-8")
    gateway = tmp_path / "gateway.whl"
    guard = tmp_path / "guard.whl"
    gateway.write_bytes(GATEWAY_BYTES)
    guard.write_bytes(GUARD_BYTES)
    return candidate_path, endurance_path, gateway, guard


def test_staging_rejects_different_candidate_and_endurance_source_ids(tmp_path):
    assert stage_release.validate_qualification_pair is preflight.validate_qualification_pair
    pair = _write_pair(tmp_path, endurance=_report("endurance", "e" * 64))
    with pytest.raises(ValueError, match="source identity"):
        stage_release.validate_qualification_pair(
            *pair[:2], BASE_COMMIT, SOURCE_ID, *pair[2:])


def test_staging_rejects_candidate_from_before_a_tracked_edit(tmp_path):
    pair = _write_pair(tmp_path, candidate=_report("candidate", base_commit="f" * 40),
                        endurance=_report("endurance", base_commit="f" * 40))
    with pytest.raises(ValueError, match="base commit"):
        stage_release.validate_qualification_pair(
            *pair[:2], BASE_COMMIT, SOURCE_ID, *pair[2:])


def test_staging_rejects_wheel_artifact_hash_mismatch(tmp_path):
    pair = _write_pair(tmp_path)
    pair[2].write_bytes(b"replaced after qualification")
    with pytest.raises(ValueError, match="gateway wheel.*hash"):
        stage_release.validate_qualification_pair(
            *pair[:2], BASE_COMMIT, SOURCE_ID, *pair[2:])


def test_staging_rejects_a_missing_required_qualification_gate(tmp_path):
    candidate = _report("candidate")
    candidate["gates"] = [g for g in candidate["gates"]
                          if g["name"] != "browser-smoke"]
    pair = _write_pair(tmp_path, candidate=candidate)
    with pytest.raises(ValueError, match="browser-smoke"):
        stage_release.validate_qualification_pair(
            *pair[:2], BASE_COMMIT, SOURCE_ID, *pair[2:])


def test_staged_release_verifies_both_console_scripts_and_venv_import(tmp_path, monkeypatch):
    scripts = tmp_path / "venv" / "bin"
    scripts.mkdir(parents=True)
    for name in ("python", "locus", "locus-dashboard"):
        path = scripts / name
        path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        path.chmod(0o755)
    calls = []
    monkeypatch.setenv("OPENAI_API_KEY", "must-not-reach-staged-entrypoint")

    def fake_run(args, cwd=None, env=None):
        calls.append((args, cwd, env))
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(stage_release, "_run", fake_run)
    assert stage_release.verify_release_console_scripts(tmp_path) == (
        "locus", "locus-dashboard")
    assert [call[0][1] for call in calls[:2]] == ["--help", "--help"]
    assert "assert venv in origin.parents" in calls[2][0][2]
    assert all("PYTHONPATH" not in call[2] and "OPENAI_API_KEY" not in call[2]
               for call in calls)


def test_release_python_falls_back_outside_protected_home(tmp_path, monkeypatch):
    home = tmp_path / "home"
    private_runtime = home / ".runtime" / "python"
    home.mkdir()
    private_runtime.parent.mkdir()
    private_runtime.write_text("private runtime marker", encoding="utf-8")
    private_runtime.chmod(0o755)
    monkeypatch.setattr(
        deployment_staging.Path, "home",
        classmethod(lambda _cls: home))
    monkeypatch.setattr(
        deployment_staging.sys, "_base_executable", str(private_runtime),
        raising=False)
    calls = []

    def fake_run(args, **kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(
            args, 0,
            json.dumps({"version": [3, 10, 12],
                        "base_executable": "/usr/bin/python3.10",
                        "base_prefix": "/usr"}),
            "")

    selected = service_python_executable(run=fake_run)
    assert pathlib.Path(selected) == pathlib.Path("/usr/bin/python3").resolve()
    assert len(calls) == 1
    assert calls[0][:2] == [selected, "-c"]


def test_release_python_rejects_requested_interpreter_under_protected_home(
        tmp_path, monkeypatch):
    home = tmp_path / "home"
    executable = home / "bin" / "python"
    executable.parent.mkdir(parents=True)
    executable.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    executable.chmod(0o755)
    monkeypatch.setattr(
        deployment_staging.Path, "home",
        classmethod(lambda _cls: home))
    with pytest.raises(ReleaseStagingError, match="outside protected home"):
        service_python_executable(executable)


def test_release_python_rejects_base_prefix_under_protected_home():
    def fake_run(args, **kwargs):
        return subprocess.CompletedProcess(
            args, 0,
            json.dumps({"version": [3, 11, 15],
                        "base_executable": "/usr/bin/python3.11",
                        "base_prefix": "/home/build/python"}),
            "")

    with pytest.raises(ReleaseStagingError, match="outside protected home"):
        service_python_executable("/usr/bin/python3", run=fake_run)


def test_install_wheels_uses_service_accessible_interpreter(tmp_path, monkeypatch):
    home = tmp_path / "home"
    private_runtime = home / "python"
    private_runtime.parent.mkdir(parents=True)
    private_runtime.write_text("private runtime marker", encoding="utf-8")
    private_runtime.chmod(0o755)
    monkeypatch.setattr(
        deployment_staging.Path, "home",
        classmethod(lambda _cls: home))
    monkeypatch.setattr(
        deployment_staging.sys, "_base_executable", str(private_runtime),
        raising=False)
    calls = []

    def fake_run(args, **kwargs):
        calls.append(args)
        if len(args) > 1 and args[1] == "-c":
            return subprocess.CompletedProcess(
                args, 0,
                json.dumps({"version": [3, 10, 12],
                            "base_executable": "/usr/bin/python3.10",
                            "base_prefix": "/usr"}),
                "")
        return subprocess.CompletedProcess(args, 0, "", "")

    destination = tmp_path / "release"
    destination.mkdir()
    wheel, guard = tmp_path / "gateway.whl", tmp_path / "guard.whl"
    wheel.write_bytes(b"gateway")
    guard.write_bytes(b"guard")
    install_wheels(destination, wheel, guard, run=fake_run)
    assert calls[1] == [str(pathlib.Path("/usr/bin/python3").resolve()),
                        "-m", "venv", str(destination / "venv")]


def test_package_owned_staging_workflow_pins_the_qualified_artifacts(tmp_path):
    wheel = tmp_path / "gateway.whl"
    guard = tmp_path / "guard.whl"
    wheel.write_bytes(b"gateway")
    guard.write_bytes(b"guard")
    destination = tmp_path / "releases" / "candidate"
    calls = []

    def stage_source(commit, target):
        calls.append(("source", commit))
        for relative in (
                "locus_gateway.py", "ops/launch_locus.py",
                "ops/systemd/locus-gateway@.service",
                "ops/systemd/locus-dashboard@.service",
                "ops/migrate_client_api_keys.py",
                "ops/migrate_locus_state.py", "gateway/dashboard.html",
                "gateway/dashboard.css", "gateway/dashboard.js"):
            path = target / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("candidate", encoding="utf-8")

    manifest = stage_qualified_release(
        "HEAD", destination, wheel, guard, tmp_path / "latest.json",
        repo=tmp_path,
        run=lambda argv: subprocess.CompletedProcess(argv, 0, BASE_COMMIT, ""),
        load_pair=lambda _path: (tmp_path / "candidate.json",
                                 tmp_path / "endurance.json",
                                 {"source_identity": SOURCE_ID}),
        validate_pair=lambda *args: {
            "source_identity": SOURCE_ID,
            "gateway_wheel_sha256": hashlib.sha256(b"gateway").hexdigest(),
            "runaway_guard_wheel_sha256": hashlib.sha256(b"guard").hexdigest(),
        },
        source_identity_for_commit=lambda _commit: SOURCE_ID,
        stage_source_fn=stage_source,
        code_identity_fn=lambda _root: "e" * 64,
        install_wheels_fn=lambda *_args: calls.append(("wheels",)),
        verify_console_scripts_fn=lambda _root: ("locus", "locus-dashboard"),
        artifact_inventory_fn=lambda _root, commit: {
            "files": [{"path": "gateway.py", "sha256": "f" * 64}],
            "artifact_identity": "d" * 64,
        },
        verify_release_identity_fn=lambda _root: {
            "release_id": "locus-" + BASE_COMMIT[:12],
            "source_commit": BASE_COMMIT,
            "artifact_identity": "d" * 64,
        },
    )

    written = json.loads((destination / "release_manifest.json").read_text())
    assert manifest == written
    assert manifest["source_commit"] == BASE_COMMIT
    assert manifest["release_id"] == "locus-" + BASE_COMMIT[:12]
    assert manifest["artifact_identity"] == "d" * 64
    assert manifest["console_scripts"] == ["locus", "locus-dashboard"]
    assert calls == [("source", BASE_COMMIT), ("wheels",)]


def test_application_release_requires_launcher_units_assets_and_migration_tool(
        tmp_path):
    root = tmp_path / "candidate"
    root.mkdir()
    with pytest.raises(ReleaseStagingError, match="application artifacts"):
        verify_application_release_layout(root)

    for relative in (
            "locus_gateway.py", "ops/launch_locus.py",
            "ops/systemd/locus-gateway@.service",
            "ops/systemd/locus-dashboard@.service",
            "ops/migrate_client_api_keys.py",
            "ops/migrate_locus_state.py", "gateway/dashboard.html",
            "gateway/dashboard.css", "gateway/dashboard.js"):
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("candidate", encoding="utf-8")
    verify_application_release_layout(root)

    (root / "ops/launch_locus.py").unlink()
    (root / "ops/launch_locus.py").symlink_to(root / "locus_gateway.py")
    with pytest.raises(ReleaseStagingError, match="application artifacts"):
        verify_application_release_layout(root)


def test_staging_rejects_unsafe_release_id_before_writing(tmp_path):
    wheel, guard = tmp_path / "gateway.whl", tmp_path / "guard.whl"
    wheel.write_bytes(b"gateway")
    guard.write_bytes(b"guard")
    destination = tmp_path / "release-out"
    with pytest.raises(ValueError, match="safe application path component"):
        stage_qualified_release(
            "HEAD", destination, wheel, guard, tmp_path / "latest.json",
            repo=tmp_path, release_id="../outside",
            run=lambda argv: subprocess.CompletedProcess(
                argv, 0, BASE_COMMIT, ""),
            load_pair=lambda _path: (
                tmp_path / "candidate.json", tmp_path / "endurance.json",
                {"source_identity": SOURCE_ID}),
            validate_pair=lambda *_args: {"source_identity": SOURCE_ID},
            source_identity_for_commit=lambda _commit: SOURCE_ID,
        )
    assert not destination.exists()


def test_candidate_identity_code_runs_isolated_from_cached_active_module(
        tmp_path, monkeypatch):
    import gateway.runtime.deployment_identity  # Prime the active-release module cache.
    monkeypatch.setenv("OPENAI_API_KEY", "must-not-reach-candidate-probe")

    candidate = tmp_path / "candidate"
    runtime = candidate / "gateway" / "runtime"
    runtime.mkdir(parents=True)
    (candidate / "gateway" / "__init__.py").write_text("", encoding="utf-8")
    (runtime / "__init__.py").write_text("", encoding="utf-8")
    (runtime / "deployment_identity.py").write_text(
        "import os\n"
        "def deployed_artifacts(root):\n"
        "    return {'candidate-only': 'b' * 64 if os.getenv('OPENAI_API_KEY') else 'a' * 64}\n"
        "def artifact_digest(inventory, source_commit=''):\n"
        "    return 'candidate-' + source_commit[:8]\n"
        "def verified_release_identity(root):\n"
        "    return {'release_id': 'candidate-runtime', 'source_commit': 'b' * 40,\n"
        "            'artifact_identity': 'candidate-verified'}\n",
        encoding="utf-8")

    inventory = deployed_artifact_inventory(candidate, "b" * 40,
                                            repo=pathlib.Path(__file__).resolve().parents[3])
    verified = verify_staged_release_identity(candidate)

    assert inventory == {
        "files": [{"path": "candidate-only", "sha256": "a" * 64}],
        "artifact_identity": "candidate-bbbbbbbb",
    }
    assert verified["release_id"] == "candidate-runtime"
    assert verified["artifact_identity"] == "candidate-verified"


def test_stage_release_script_delegates_to_package_owned_workflow(tmp_path, monkeypatch,
                                                                 capsys):
    output = tmp_path / "release"
    wheel = tmp_path / "gateway.whl"
    guard = tmp_path / "guard.whl"
    pair = tmp_path / "qualification.json"
    calls = []

    def stage(*args, **kwargs):
        calls.append((args, kwargs))
        return {"release_id": "candidate-release"}

    monkeypatch.setattr(stage_release._staging, "stage_qualified_release", stage)
    monkeypatch.setattr(stage_release.sys, "argv", [
        "stage_release.py", "--commit", BASE_COMMIT, "--out", str(output),
        "--wheel", str(wheel), "--guard-wheel", str(guard),
        "--qualification-pair", str(pair), "--python", "/usr/bin/python3",
    ])

    assert stage_release.main() == 0
    args, kwargs = calls[0]
    assert args == (BASE_COMMIT, str(output), str(wheel), str(guard), str(pair))
    assert kwargs["repo"] == stage_release.REPO
    assert kwargs["python_executable"] == "/usr/bin/python3"
    assert "candidate-release" in capsys.readouterr().out


def test_stage_release_documented_script_entrypoint_bootstraps_checkout_imports(
        tmp_path):
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    result = subprocess.run(
        [sys.executable, str(pathlib.Path(stage_release.__file__).resolve()),
         "--help"],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=10)

    assert result.returncode == 0, result.stderr
    assert "Stage an immutable, self-describing Locus release" in result.stdout


def test_concurrent_latest_publication_never_mixes_incompatible_reports(tmp_path):
    report_dir = tmp_path / "reports"
    report_dir.mkdir()
    pairs = []
    for suffix in ("1", "2", "3"):
        source = suffix * 64
        candidate = _report("candidate", source)
        endurance_source = "1" * 64 if suffix == "3" else source
        endurance = _report("endurance", endurance_source)
        cpath = report_dir / f"{suffix}-candidate.json"
        epath = report_dir / f"{suffix}-endurance.json"
        cpath.write_text(json.dumps(candidate), encoding="utf-8")
        epath.write_text(json.dumps(endurance), encoding="utf-8")
        pairs.append((cpath, epath))

    def publish(pair):
        try:
            return qualify._promote_latest_pair(report_dir, *pair)
        except ValueError:
            return False

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(publish, pairs))

    latest = json.loads((report_dir / "latest-qualification.json").read_text())
    assert sorted(outcomes) == [False, True, True]
    assert latest["source_identity"] in {"1" * 64, "2" * 64}
    assert latest["candidate"]["source_identity"] == latest["endurance"]["source_identity"]
    candidate_path, endurance_path, _ = stage_release.load_promoted_pair(
        report_dir / "latest-qualification.json")
    assert json.loads(candidate_path.read_text())["source_identity"] == latest["source_identity"]
    assert json.loads(endurance_path.read_text())["source_identity"] == latest["source_identity"]


def test_promotion_pairs_candidate_pending_endurance_with_complete_soak(tmp_path):
    candidate = _report("candidate")
    candidate["missing_or_unqualified_gates"] = [qualify.ENDURANCE_PENDING_GATE]
    candidate["endurance_required_before_deployment"] = True
    candidate["qualification_level"] = "locally-qualified-with-open-gates"
    pair = _write_pair(tmp_path, candidate=candidate)

    assert qualify._promote_latest_pair(tmp_path, *pair[:2])

    pointer = json.loads((tmp_path / "latest-qualification.json").read_text())
    assert pointer["candidate_run"]["path"] == pair[0].name
    qualified_path, endurance_path, _ = stage_release.load_promoted_pair(
        tmp_path / "latest-qualification.json")
    qualified = json.loads(qualified_path.read_text())
    original = json.loads(pair[0].read_text())
    assert qualified["qualification_level"] == "locally release-qualified"
    assert qualified["missing_or_unqualified_gates"] == []
    assert qualified["paired_endurance"]["report"]["path"] == endurance_path.name
    assert original["missing_or_unqualified_gates"] == [qualify.ENDURANCE_PENDING_GATE]
    assert json.loads((tmp_path / "latest-candidate.json").read_text()) == qualified


def test_promotion_does_not_ignore_other_candidate_open_gates(tmp_path):
    candidate = _report("candidate")
    candidate["missing_or_unqualified_gates"] = [
        qualify.ENDURANCE_PENDING_GATE, "browser smoke unavailable"]
    candidate["endurance_required_before_deployment"] = True
    pair = _write_pair(tmp_path, candidate=candidate)

    with pytest.raises(ValueError, match="missing or unqualified gates"):
        qualify._promote_latest_pair(tmp_path, *pair[:2])


def test_commit_digest_changes_after_a_tracked_source_edit(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    source = repo / "tracked.py"
    source.write_text("value = 1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "tracked.py"], check=True)
    qualified_commit = subprocess.run(
        ["git", "-C", str(repo), "write-tree"], check=True,
        text=True, capture_output=True).stdout.strip()
    qualified_identity = stage_release.commit_source_identity(qualified_commit, repo)

    source.write_text("value = 2\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "tracked.py"], check=True)
    later_commit = subprocess.run(
        ["git", "-C", str(repo), "write-tree"], check=True,
        text=True, capture_output=True).stdout.strip()

    assert stage_release.commit_source_identity(later_commit, repo) != qualified_identity


def test_isolated_probe_requires_receipt_identity_to_match_staged_manifest():
    manifest = {"source_commit": BASE_COMMIT, "release_id": "release-a",
                "code_identity": SOURCE_ID}
    receipt = {"deployment": {"deployed_commit": BASE_COMMIT,
                              "release_id": "release-a",
                              "code_identity": SOURCE_ID}}
    assert probe_isolated_readiness.release_identity_failures(manifest, receipt) == []
    receipt["deployment"]["release_id"] = "release-b"
    assert probe_isolated_readiness.release_identity_failures(manifest, receipt) == [
        "status receipt release_id does not match staged manifest"]
