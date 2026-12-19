"""Validation of candidate and endurance evidence before release staging."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path


QUALIFICATION_GATESETS = {
    "candidate": {
        "packaging-manifest", "runaway-guard-source", "runaway-guard-wheel",
        "pytest-full", "standalone-acceptance", "candidate-wheel",
        "wheel-reproducibility", "installed-wheel-environment",
        "installed-wheel-install", "installed-wheel-smoke", "browser-smoke",
        "snapshot-integrity",
    },
    "endurance": {"mixed-provider-soak", "cancellation-regressions",
                  "resource-leak-regressions"},
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_report(path: Path, profile: str) -> dict:
    try:
        report = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError("cannot read %s qualification report" % profile) from exc
    if not isinstance(report, dict) or report.get("profile") != profile:
        raise ValueError("qualification report is not a %s report" % profile)
    return report


def _require_successful_gates(report: dict, profile: str) -> None:
    gates = {gate.get("name"): gate.get("status") for gate in report.get("gates", [])
             if isinstance(gate, dict)}
    missing = QUALIFICATION_GATESETS[profile] - gates.keys()
    failed = {name for name in QUALIFICATION_GATESETS[profile]
              if gates.get(name) not in {"PASS", "PASS_WITH_OPTIONAL_SKIPS"}}
    if missing or failed:
        names = sorted(missing | failed)
        raise ValueError("%s qualification has missing or unqualified gates: %s" %
                         (profile, ", ".join(names)))
    if report.get("failed") or report.get("missing_or_unqualified_gates"):
        raise ValueError("%s qualification report is not successful" % profile)
    if report.get("qualification_level") not in {
            "locally release-qualified", "locally release-qualified-with-skips"}:
        raise ValueError("%s qualification level is not release-qualified" % profile)
    if report.get("required_skipped_test_ids") or report.get("not_run_tests"):
        raise ValueError("%s qualification has required skips or tests not run" % profile)
    if report.get("environment_unavailable"):
        raise ValueError("%s qualification has unavailable test dependencies" % profile)
    counts = report.get("test_counts", {})
    if counts.get("failed", 0) or counts.get("timed_out", 0):
        raise ValueError("%s qualification has failed or timed-out tests" % profile)
    optional = set(report.get("optional_skipped_test_ids", []))
    skipped = set(report.get("skipped_test_ids", []))
    if (report.get("skipped_tests", 0) != len(skipped)
            or skipped != optional):
        raise ValueError("%s qualification has unaccounted skipped tests" % profile)


def validate_qualification_pair(candidate_path: Path,
                                endurance_path: Path, commit: str,
                                source_identity: str, wheel: Path,
                                guard_wheel: Path) -> dict:
    """Bind both qualification profiles and wheel bytes to one source identity."""
    candidate = _read_report(Path(candidate_path), "candidate")
    endurance = _read_report(Path(endurance_path), "endurance")
    candidate_artifacts = candidate.get("artifacts", {})
    endurance_artifacts = endurance.get("artifacts", {})
    candidate_identity = candidate.get("source_identity")
    if not candidate_identity or candidate_identity != endurance.get("source_identity"):
        raise ValueError("candidate and endurance source identity mismatch")
    if source_identity and candidate_identity != source_identity:
        raise ValueError("qualification source identity does not match requested identity")
    if candidate_artifacts.get("base_commit") != endurance_artifacts.get("base_commit"):
        raise ValueError("candidate and endurance base commit mismatch")
    if candidate_artifacts.get("base_commit") != commit:
        raise ValueError("qualification base commit does not match release commit")

    candidate_dependency = candidate_artifacts.get("source_dependencies", {}).get(
        "runaway_guard")
    endurance_dependency = endurance_artifacts.get("source_dependencies", {}).get(
        "runaway_guard")
    if not candidate_dependency or candidate_dependency != endurance_dependency:
        raise ValueError("candidate and endurance dependency provenance mismatch")
    metadata = candidate_artifacts.get("release_metadata", {})
    if (metadata.get("source_identity") != candidate_identity
            or metadata.get("base_commit") != commit):
        raise ValueError("candidate release metadata does not identify the qualified source")

    _require_successful_gates(candidate, "candidate")
    _require_successful_gates(endurance, "endurance")

    def check_artifact(label: str, path: Path, recorded_hash: str) -> str:
        if not recorded_hash or not path.is_file():
            raise ValueError("qualified %s artifact is missing" % label)
        actual = sha256_file(path)
        if actual != recorded_hash:
            raise ValueError("%s wheel artifact hash mismatch" % label)
        return actual

    gateway_artifact = candidate_artifacts.get("gateway_wheel", {})
    guard_artifact = candidate_artifacts.get("runaway_guard_wheel", {})
    gateway_hash = check_artifact(
        "gateway", Path(wheel), gateway_artifact.get("sha256", ""))
    guard_hash = check_artifact(
        "runaway_guard", Path(guard_wheel), guard_artifact.get("sha256", ""))
    if (metadata.get("wheel_sha256") != gateway_hash
            or metadata.get("runaway_guard_wheel_sha256") != guard_hash):
        raise ValueError("candidate release metadata artifact hash mismatch")
    if (guard_artifact.get("source_commit") != candidate_dependency.get("commit")
            or guard_artifact.get("source_archive_sha256") !=
            candidate_dependency.get("archive_sha256")
            or metadata.get("runaway_guard_source_commit") !=
            candidate_dependency.get("commit")):
        raise ValueError("runaway_guard artifact provenance mismatch")
    return {
        "candidate": candidate,
        "endurance": endurance,
        "source_identity": candidate_identity,
        "base_commit": commit,
        "dependency": candidate_dependency,
        "gateway_wheel_sha256": gateway_hash,
        "runaway_guard_wheel_sha256": guard_hash,
    }


def load_promoted_pair(pointer_path: Path) -> tuple[Path, Path, dict]:
    """Load the promoted report pair only after checking references and hashes."""
    pointer_path = Path(pointer_path)
    try:
        pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError("no authoritative candidate/endurance qualification pair") from exc
    if not isinstance(pointer, dict) or pointer.get("schema_version") != 1:
        raise ValueError("unsupported qualification pair pointer")
    base = pointer_path.parent
    paths = []
    for key in ("candidate", "endurance"):
        reference = pointer.get(key, {})
        if not isinstance(reference, dict):
            raise ValueError("qualification pair report reference is invalid")
        path = (base / str(reference.get("path", ""))).resolve()
        if path.parent != base.resolve() or not path.is_file():
            raise ValueError("qualification pair report reference is invalid")
        if sha256_file(path) != reference.get("sha256"):
            raise ValueError("qualification pair report hash mismatch")
        report = _read_report(path, key)
        if report.get("source_identity") != pointer.get("source_identity"):
            raise ValueError("qualification pair pointer source identity mismatch")
        paths.append(path)
    return paths[0], paths[1], pointer
