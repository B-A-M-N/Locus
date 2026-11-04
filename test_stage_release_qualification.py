"""Release staging must be bound to one complete qualification pair."""
from __future__ import annotations

import concurrent.futures
import hashlib
import json
import pathlib
import subprocess

import pytest

from ops import qualify, stage_release
from ops import probe_isolated_readiness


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
