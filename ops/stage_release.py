#!/usr/bin/env python3
"""Stage an immutable Locus release directory from a qualified source tree.

Why this exists
---------------
The deployment contract requires that a running gateway reports a truthful
startup receipt: source commit, release ID, code identity, config
fingerprint, dependency revision and PID. The gateway resolves its commit
from Git metadata, so an immutable release snapshot (which by definition has
no ``.git``) would report ``deployed_commit="unknown"`` and
``release_id="unknown"``. That fails the deployment plan's own cutover gate,
which requires the receipt to carry the expected source identity and release
ID before traffic is resumed.

This tool produces the missing link. It stages a release directory that
contains:

  * the source tree, taken from a specific committed Git revision
  * ``release_manifest.json`` recording the commit, release ID, code
    identity and the artifact digests that were qualified
  * a ``venv`` with the gateway and its pinned ``runaway_guard`` dependency
    installed, so the release is self-contained

The manifest is the single source of truth the launcher reads back at
startup. Nothing here touches the running service, the operator's
credentials, or the live listener.

Usage
-----
  python3 ops/stage_release.py --commit <sha> --out <dir> \\
      --wheel <path> --guard-wheel <path> [--release-id ID]

The staged directory is inert until an operator points a systemd unit at
it. Staging is a local filesystem operation only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

REPO = pathlib.Path(__file__).resolve().parent.parent

# The manifest is what the launcher reads back at startup. Keep the name in
# one place so the writer and the reader cannot drift.
MANIFEST_NAME = "release_manifest.json"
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


def _run(args, cwd=None):
    return subprocess.run(
        args, cwd=str(cwd) if cwd else None, check=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def code_identity(root: pathlib.Path) -> str:
    """Same deterministic source digest the runtime reports.

    This mirrors ``gateway.runtime.deployment_identity.startup_build_identity``
    so the manifest's code identity can be compared directly against the
    running gateway's receipt.

    The digest is computed in a SUBPROCESS with the staged root first on
    ``sys.path``. Importing the module in-process would reuse an already
    cached ``gateway`` package if the caller happened to have imported it
    from a different tree, and the digest would then describe that other
    tree instead of the staged one.
    """
    script = (
        "import sys; sys.path.insert(0, %r);"
        "from gateway.runtime.deployment_identity import startup_build_identity;"
        "_commit, digest = startup_build_identity();"
        "print(digest)" % str(root))
    result = subprocess.run(
        [sys.executable, "-c", script], check=True, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, timeout=120,
        env={**os.environ, "PYTHONPATH": str(root)})
    return result.stdout.strip()


def _read_report(path: pathlib.Path, profile: str) -> dict:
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


def validate_qualification_pair(candidate_path: pathlib.Path,
                                endurance_path: pathlib.Path, commit: str,
                                source_identity: str, wheel: pathlib.Path,
                                guard_wheel: pathlib.Path) -> dict:
    """Check that the exact source and artifacts being staged passed both profiles."""
    candidate = _read_report(pathlib.Path(candidate_path), "candidate")
    endurance = _read_report(pathlib.Path(endurance_path), "endurance")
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

    def check_artifact(label: str, artifact: dict, path: pathlib.Path,
                       recorded_hash: str) -> str:
        if not recorded_hash or not path.is_file():
            raise ValueError("qualified %s artifact is missing" % label)
        actual = sha256_file(path)
        if actual != recorded_hash:
            raise ValueError("%s wheel artifact hash mismatch" % label)
        return actual

    gateway_artifact = candidate_artifacts.get("gateway_wheel", {})
    guard_artifact = candidate_artifacts.get("runaway_guard_wheel", {})
    gateway_hash = check_artifact(
        "gateway", gateway_artifact, pathlib.Path(wheel),
        gateway_artifact.get("sha256", ""))
    guard_hash = check_artifact(
        "runaway_guard", guard_artifact, pathlib.Path(guard_wheel),
        guard_artifact.get("sha256", ""))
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


def load_promoted_pair(pointer_path: pathlib.Path) -> tuple[pathlib.Path, pathlib.Path, dict]:
    """Load the atomically promoted pair and verify its immutable report references."""
    try:
        pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError("no authoritative candidate/endurance qualification pair") from exc
    if pointer.get("schema_version") != 1:
        raise ValueError("unsupported qualification pair pointer")
    base = pointer_path.parent
    paths = []
    for key in ("candidate", "endurance"):
        reference = pointer.get(key, {})
        path = (base / reference.get("path", "")).resolve()
        if path.parent != base.resolve() or not path.is_file():
            raise ValueError("qualification pair report reference is invalid")
        if sha256_file(path) != reference.get("sha256"):
            raise ValueError("qualification pair report hash mismatch")
        report = _read_report(path, key)
        if report.get("source_identity") != pointer.get("source_identity"):
            raise ValueError("qualification pair pointer source identity mismatch")
        paths.append(path)
    return paths[0], paths[1], pointer


def commit_source_identity(commit: str, repo: pathlib.Path = REPO) -> str:
    """Compute the qualification source digest from committed Git blobs."""
    result = subprocess.run(
        ["git", "-C", str(repo), "ls-tree", "-r", "-z", "--full-tree", commit],
        check=True, stdout=subprocess.PIPE)
    excluded = {".git", ".qualification", "ARCHIVE", "build", "dist",
                ".pytest_cache", "__pycache__", ".venv", ".venv-smoke", "venv"}
    entries = []
    for item in result.stdout.split(b"\0"):
        if not item:
            continue
        metadata, raw_path = item.split(b"\t", 1)
        mode, _kind, object_id = metadata.split()
        path = raw_path.decode("utf-8", errors="surrogateescape")
        if mode in {b"120000", b"160000"} or any(
                part in excluded for part in pathlib.PurePosixPath(path).parts):
            continue
        entries.append((path, object_id.decode("ascii")))
    digest = hashlib.sha256()
    for path, object_id in sorted(entries):
        data = subprocess.run(
            ["git", "-C", str(repo), "cat-file", "blob", object_id],
            check=True, stdout=subprocess.PIPE).stdout
        digest.update(path.encode("utf-8", errors="surrogateescape"))
        digest.update(b"\0")
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)
    return digest.hexdigest()


def stage_source(commit: str, destination: pathlib.Path) -> None:
    """Export the exact committed tree into the release directory."""
    repo = str(REPO)
    _run(["git", "-C", repo, "rev-parse", "--verify", commit + "^{commit}"])
    archive = subprocess.run(
        ["git", "-C", repo, "archive", "--format=tar", commit],
        check=True, stdout=subprocess.PIPE)
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        tar_path = pathlib.Path(tmp) / "source.tar"
        tar_path.write_bytes(archive.stdout)
        _run(["tar", "-xf", str(tar_path), "-C", str(destination)])


def install_wheels(destination: pathlib.Path, wheel: pathlib.Path,
                    guard_wheel: pathlib.Path) -> pathlib.Path:
    """Create the release venv and install the qualified wheels."""
    venv = destination / "venv"
    _run([sys.executable, "-m", "venv", str(venv)])
    python = venv / "bin" / "python"
    if not python.exists():
        python = venv / "Scripts" / "python.exe"
    _run([str(python), "-m", "pip", "install", "--quiet",
          "--no-index", "--disable-pip-version-check",
          str(guard_wheel), str(wheel)])
    return venv


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Stage an immutable, self-describing Locus release.")
    parser.add_argument("--commit", required=True,
                        help="Git commit to export into the release.")
    parser.add_argument("--out", required=True,
                        help="Release directory to create.")
    parser.add_argument("--wheel", required=True,
                        help="Qualified gateway wheel to install.")
    parser.add_argument("--guard-wheel", required=True,
                        help="Pinned runaway_guard wheel to install.")
    parser.add_argument("--release-id", default="",
                        help="Release identifier recorded in the receipt.")
    parser.add_argument("--source-identity", default="",
                        help="Qualification source identity to record.")
    parser.add_argument(
        "--qualification-pair",
        default=str(REPO / ".qualification" / "reports" / "latest-qualification.json"),
        help="Atomically promoted candidate/endurance pair (default: latest).")
    parser.add_argument("--skip-venv", action="store_true",
                        help="Stage the source tree and manifest only.")
    args = parser.parse_args()

    commit = _run(["git", "-C", str(REPO), "rev-parse",
                   args.commit + "^{commit}"]).stdout.strip()
    destination = pathlib.Path(args.out).expanduser().resolve()
    wheel = pathlib.Path(args.wheel).expanduser().resolve()
    guard_wheel = pathlib.Path(args.guard_wheel).expanduser().resolve()

    for label, path in (("wheel", wheel), ("guard wheel", guard_wheel)):
        if not path.is_file():
            print("ERROR: %s not found: %s" % (label, path))
            return 2

    try:
        pair_path = pathlib.Path(args.qualification_pair).expanduser().resolve()
        candidate_path, endurance_path, pointer = load_promoted_pair(pair_path)
        qualified_identity = pointer.get("source_identity", "")
        if args.source_identity and args.source_identity != qualified_identity:
            raise ValueError("requested source identity differs from promoted qualification")
        validated = validate_qualification_pair(
            candidate_path, endurance_path, commit, qualified_identity,
            wheel, guard_wheel)
        if commit_source_identity(commit) != validated["source_identity"]:
            raise ValueError("qualified source identity does not match committed release tree")
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        print("ERROR: release qualification rejected: %s" % exc)
        return 2

    if destination.exists() and any(destination.iterdir()):
        print("ERROR: release directory is not empty: %s" % destination)
        return 2

    stage_source(commit, destination)

    identity = code_identity(destination)
    release_id = args.release_id or ("locus-%s" % commit[:12])

    manifest = {
        "schema_version": 1,
        "source_commit": commit,
        "release_id": release_id,
        "code_identity": identity,
        "source_identity": validated["source_identity"],
        "gateway_wheel_sha256": validated["gateway_wheel_sha256"],
        "runaway_guard_wheel_sha256": validated["runaway_guard_wheel_sha256"],
    }

    if not args.skip_venv:
        install_wheels(destination, wheel, guard_wheel)

    manifest_path = destination / MANIFEST_NAME
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n",
                             encoding="utf-8")

    # The manifest must be readable by the service account.
    os.chmod(manifest_path, 0o644)

    print(json.dumps(manifest, indent=2))
    print("STAGED RELEASE: %s" % destination)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
