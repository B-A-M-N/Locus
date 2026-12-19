#!/usr/bin/env python3
"""Staged Locus qualification runner with frozen candidate evidence.

Examples::

    python3 ops/qualify.py --profile fast
    python3 ops/qualify.py --profile affected
    python3 ops/qualify.py --profile candidate
    python3 ops/qualify.py --profile endurance --endurance-check mixed-provider-soak

Candidate work runs from a read-only source snapshot assembled from tracked and
non-ignored untracked files. Evidence is content-addressed under
``.qualification/`` and never includes environment values or secrets.
"""
from __future__ import annotations

import argparse
import concurrent.futures
from collections import Counter
from contextlib import contextmanager
import hashlib
import io
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import zipfile
from typing import Iterable

ROOT = pathlib.Path(__file__).resolve().parents[1]
# Running ``python3 ops/qualify.py`` puts ``ops/`` rather than the repository
# root at sys.path[0]. Keep the documented direct CLI invocation working for
# namespace imports such as ``ops.test_impact`` from arbitrary working dirs.
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
REPORT_DIR_NAME = ".qualification"
SERIAL_TEST_FILES = {
    # Fixed /tmp request logs, fixed listener ports, high-load storm, or
    # protocol timing assertions that should not compete with worker tests.
    "test_locus_stub_integration.py",
    "test_locus_stub_runaway.py",
    "test_gateway_toml_main.py",
    "test_gateway_config_reload.py",
    "test_gateway_config_environment_providers.py",
    "test_gateway_runtime_reload.py",
    "test_precommit_watchdog_storm.py",
    "test_gateway_runtime_streaming.py",
    "test_gateway_slow_consumer.py",
    "test_gateway_completion_disconnect.py",
    "test_gateway_runtime_shutdown.py",
    "test_gateway_runtime_pump.py",
    "test_security_secret_redaction.py",
    "test_gateway_responses_incomplete.py",
    "test_precommit_failclosed.py",
    "test_gateway_integration_phase25.py",
}
SLOW_PROTOCOL_FILES = SERIAL_TEST_FILES
SNAPSHOT_EXCLUDES = {".git", ".qualification", "ARCHIVE", "build", "dist", ".pytest_cache",
                     "__pycache__", ".venv", ".venv-smoke", "venv"}

# These integrations are deliberately optional in a standalone Locus checkout.
# Keep the exception narrow: both the exact test and its explicit environment
# diagnostic must match. A different skip in the same module remains blocking.
OPTIONAL_SKIP_REQUIREMENTS = {
    "tests/contract/security/test_gateway_credentials_recipient.py::test_actual_seqpass_go_adapter_round_trips_through_gateway_recipient":
        ("seqpass_repo", "seqpass integration"),
    # An attestation is detached from the tree it names, so this loop
    # needs the repository of the tree the suite runs in. The frozen
    # source snapshot the candidate/endurance profiles run in has none,
    # and there the OUTER release flow performs exactly this loop
    # against the real repository.
    "tests/contract/operator/test_go_capacity_inspector_e2e.py::test_the_real_report_is_attested_and_verified_as_release_evidence":
        ("git repository", "frozen source snapshot"),
}
ENDURANCE_PENDING_GATE = (
    "five-minute admission/transport/streaming endurance soak has not run; "
    "required before production deployment"
)


def _classify_skips(skipped_test_ids: list[str], reasons: dict) -> dict:
    """Separate documented optional integrations from unexplained skips."""
    optional = {}
    required = {}
    for nodeid in sorted(set(skipped_test_ids)):
        reason = str(reasons.get(nodeid, "")).casefold()
        requirement = OPTIONAL_SKIP_REQUIREMENTS.get(nodeid)
        if requirement and all(token in reason for token in requirement):
            optional[nodeid] = str(reasons.get(nodeid, ""))
        else:
            required[nodeid] = str(reasons.get(nodeid, ""))
    return {"optional": optional, "required": required}


def _successful_gate_status(status: str) -> bool:
    return status in {"PASS", "PASS_WITH_OPTIONAL_SKIPS"}


def _run(command: list[str], *, cwd: pathlib.Path, env: dict,
         timeout: float = 300.0) -> dict:
    """Run a gate in its own process group and terminate descendants on timeout."""
    start = time.monotonic()
    proc = subprocess.Popen(command, cwd=str(cwd), env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            start_new_session=True)
    timed_out = False
    try:
        output, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            output, _ = proc.communicate(timeout=3)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            output, _ = proc.communicate()
    return {
        "exit_code": 124 if timed_out else proc.returncode,
        "timed_out": timed_out,
        "elapsed_seconds": time.monotonic() - start,
        "output": output.decode("utf-8", errors="replace"),
        "command": command,
    }


def _dump_worker_stacks(process: subprocess.Popen) -> None:
    if hasattr(signal, "SIGUSR1") and process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGUSR1)
            time.sleep(0.2)
        except ProcessLookupError:
            pass


def _trusted_temp_root() -> str:
    """A temp root whose whole ancestor chain is owned and not writable by
    anyone but the owner.

    The credential receiver socket refuses to bind under a parent whose
    ownership or mode is untrusted (a group- or world-writable ancestor
    lets another principal replace the socket path between the check and
    the bind). The default TMPDIR on some hosts sits under such a
    directory, which makes the socket tests fail for an environment
    reason rather than a product defect. Give the suite a private temp
    root so a trusted chain is always available.

    The root is created with mode 0711 under /tmp, which is sticky and
    root-owned, so every ancestor satisfies the receiver's trust rule
    (no group- or world-WRITABLE ancestor). Mode 0711 rather than 0700
    keeps the root unlistable and unwritable by others while still
    allowing probe subprocesses that run under DIFFERENT uids (the
    distinct-identity broker-identity tests) to traverse to the
    per-test directories those tests create for them. A 0700 root made
    every distinct-uid probe fail with Permission denied.
    """
    import tempfile
    base = tempfile.mkdtemp(prefix="locus-trusted-tmp-", dir="/tmp")
    os.chmod(base, 0o711)
    return base


def _clean_test_environment(base: dict | None = None) -> dict:
    env = dict(os.environ if base is None else base)
    for name in tuple(env):
        if name.startswith(("LOCUS_", "FI_GW_", "FI_GATEWAY_")):
            env.pop(name, None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["NO_PROXY"] = env["no_proxy"] = "127.0.0.1,localhost"
    for name in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy",
                 "ALL_PROXY", "all_proxy"):
        env.pop(name, None)
    # Use a temp root whose ancestor chain is trusted, so the credential
    # receiver socket's parent-trust rule is satisfied by construction
    # rather than by the accident of the host's TMPDIR.
    env["TMPDIR"] = _trusted_temp_root()
    return env


def _file_list(root: pathlib.Path) -> list[str]:
    result = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        cwd=str(root), stdout=subprocess.PIPE, check=True)
    files = []
    for raw in result.stdout.split(b"\0"):
        if not raw:
            continue
        rel = raw.decode("utf-8", errors="surrogateescape")
        path = pathlib.PurePosixPath(rel)
        if any(part in SNAPSHOT_EXCLUDES for part in path.parts):
            continue
        source = root / rel
        if source.is_file() and not source.is_symlink():
            files.append(rel)
    return sorted(set(files))


def _source_digest(root: pathlib.Path, files: Iterable[str]) -> str:
    digest = hashlib.sha256()
    for rel in sorted(files):
        path = root / rel
        digest.update(rel.encode("utf-8", errors="surrogateescape"))
        digest.update(b"\0")
        try:
            data = path.read_bytes()
        except OSError:
            digest.update(b"MISSING\0")
            continue
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)
    return digest.hexdigest()


def _freeze_snapshot(source: pathlib.Path, files: list[str], identity: str) -> pathlib.Path:
    parent = pathlib.Path(tempfile.mkdtemp(prefix="locus-candidate-"))
    # Distinct-uid probe subprocesses (broker-identity tests) must be able
    # to traverse to and read the frozen source; 0711 keeps the parent
    # unlistable and unwritable by others while allowing traversal. The
    # socket parent-trust rule only forbids group/world WRITABLE ancestors.
    os.chmod(parent, 0o711)
    snapshot = parent / "source"
    snapshot.mkdir()
    for rel in files:
        src = source / rel
        dst = snapshot / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        try:
            dst.chmod(dst.stat().st_mode & 0o555)
        except OSError:
            pass
    if _source_digest(snapshot, files) != identity:
        raise RuntimeError("frozen source snapshot does not match the source identity")
    _initialize_snapshot_git(snapshot)
    return snapshot


def _initialize_snapshot_git(snapshot: pathlib.Path) -> None:
    """Give the frozen tree isolated VCS metadata without copying user config.

    A synthetic empty commit lets packaging checks inspect HEAD. Intent-to-add
    entries make ``git diff --check`` inspect the complete candidate snapshot.
    The source identity remains the separate SHA-256 over the frozen files.
    """
    env = dict(os.environ)
    for name in tuple(env):
        if name.startswith("GIT_"):
            env.pop(name, None)
    subprocess.run(["git", "init", "--quiet", str(snapshot)],
                   check=True, env=env, stdout=subprocess.PIPE,
                   stderr=subprocess.PIPE)
    tree = subprocess.run(["git", "-C", str(snapshot), "mktree"], input=b"",
                          check=True, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE).stdout.decode().strip()
    commit_data = (
        f"tree {tree}\n"
        "author Locus Qualification <qualification@locus.invalid> 0 +0000\n"
        "committer Locus Qualification <qualification@locus.invalid> 0 +0000\n"
        "\nFrozen candidate baseline\n"
    ).encode()
    commit = subprocess.run(
        ["git", "-C", str(snapshot), "hash-object", "-t", "commit", "-w", "--stdin"],
        input=commit_data, check=True, env=env, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE).stdout.decode().strip()
    (snapshot / ".git" / "HEAD").write_text(commit + "\n", encoding="ascii")
    subprocess.run(["git", "-C", str(snapshot), "add", "-N", "--", "."],
                   check=True, env=env, stdout=subprocess.PIPE,
                   stderr=subprocess.PIPE)


def _copy_source_files(source: pathlib.Path, files: list[str],
                       destination: pathlib.Path, identity: str) -> None:
    if _source_digest(source, files) != identity:
        raise RuntimeError("frozen source inputs changed before artifact build")
    destination.mkdir(parents=True, exist_ok=True)
    for rel in files:
        src = source / rel
        dst = destination / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    if _source_digest(destination, files) != identity:
        raise RuntimeError("independent source copy does not match frozen identity")


def _build_independent_wheel(source: pathlib.Path, files: list[str], identity: str,
                             output_dir: pathlib.Path, env: dict) -> dict:
    with tempfile.TemporaryDirectory(prefix="locus-wheel-source-") as tmp:
        build_source = pathlib.Path(tmp) / "source"
        _copy_source_files(source, files, build_source, identity)
        return _wheel_build(build_source, output_dir, env)


def _build_pinned_runaway_guard(source: pathlib.Path, dependency: dict,
                                output_dir: pathlib.Path, env: dict) -> dict:
    """Build the pinned source dependency twice and require identical wheels."""
    commit = dependency["commit"]
    version = dependency["version"]
    builder = source / "ops" / "build_runaway_guard_wheel.py"

    def build(label: str) -> dict:
        return _run(
            [sys.executable, str(builder), "--source", dependency["path"],
             "--commit", commit, "--allow-unverifiable-commit",
             "--outdir", str(output_dir / label)],
            cwd=source, env=env, timeout=120)

    first = build("primary")
    second = build("reproducibility")
    first_lines = first.get("output", "").splitlines()
    second_lines = second.get("output", "").splitlines()
    first_digest = next((line[7:] for line in first_lines
                         if line.startswith("sha256:")), "")
    second_digest = next((line[7:] for line in second_lines
                          if line.startswith("sha256:")), "")
    wheel = output_dir / "primary" / ("runaway_guard-" + version + "-py3-none-any.whl")
    reproducible = (
        first.get("exit_code") == 0 and second.get("exit_code") == 0
        and bool(first_digest) and first_digest == second_digest
        and wheel.is_file())
    return {
        "status": "PASS" if reproducible else "FAIL",
        "exit_code": 0 if reproducible else 1,
        "elapsed_seconds": first.get("elapsed_seconds", 0)
        + second.get("elapsed_seconds", 0),
        "wheel_path": str(wheel) if wheel.is_file() else "",
        "wheel_sha256": first_digest,
        "independent_wheel_sha256": second_digest,
        "source_commit": commit,
        "source_archive_sha256": dependency["archive_sha256"],
        "output": (first.get("output", "") + "\n"
                   + second.get("output", "") + "\n"
                   + "independent digest matches: " + str(reproducible)),
    }


def _mixed_provider_soak_command(benchmark: str,
                                 duration_seconds: int = 300) -> list[str]:
    return [sys.executable, benchmark, "--duration-seconds",
            str(int(duration_seconds))]


def _suite_identity(root: pathlib.Path, files: list[str]) -> str:
    selected = [path for path in files
                if path.startswith(("test_", "tests/")) or path in {
                    "conftest.py", "tests/conftest.py", "pyproject.toml",
                    "requirements-lock.txt"}]
    return _source_digest(root, selected)


def _runtime_identity(root: pathlib.Path, suite_id: str, source_id: str,
                      dependency_identity: str = "") -> str:
    packages = subprocess.run(
        [sys.executable, "-m", "pip", "list", "--format=json"],
        cwd=str(root), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        text=True, timeout=30)
    try:
        package_data = json.loads(packages.stdout)
    except (ValueError, TypeError):
        package_data = []
    package_digest = hashlib.sha256(json.dumps(
        package_data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    payload = {
        "source": source_id,
        "suite": suite_id,
        "python": sys.version,
        "packages": package_digest,
        "source_dependencies": dependency_identity,
        "config": "clean LOCUS environment; loopback proxy exclusions pinned",
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def _runaway_guard_pin(root: pathlib.Path) -> tuple[str, str]:
    """Read the pinned source dependency version and commit from pyproject."""
    text = (root / "pyproject.toml").read_text(encoding="utf-8")
    section = text.split("[tool.locus]", 1)[-1]
    version = None
    commit = None
    for line in section.splitlines():
        stripped = line.strip()
        if stripped.startswith("runaway_guard-version"):
            version = stripped.split("=", 1)[1].strip().strip("\"'")
        elif stripped.startswith("runaway_guard-commit"):
            commit = stripped.split("=", 1)[1].strip().strip("\"'")
    if not version or not commit or len(commit) != 40:
        raise RuntimeError("pyproject.toml has no valid runaway_guard source pin")
    return version, commit


def _freeze_runaway_guard(root: pathlib.Path, destination: pathlib.Path) -> dict:
    """Archive the exact pinned sibling dependency beside a candidate snapshot.

    Only the Locus repository is written. The sibling repository is read by
    Git at the pinned commit, so dirty or newer sibling files cannot leak into
    the candidate test environment.
    """
    version, commit = _runaway_guard_pin(root)
    # LOC-R35-14: the sibling layout is the default; a hosted runner or a
    # mirrored checkout can point RUNAWAY_GUARD_SOURCE at an authorized
    # copy of the SAME reviewed source (the pinned commit is still enforced
    # by the archive below).
    import os as _os
    source = pathlib.Path(_os.environ.get(
        "RUNAWAY_GUARD_SOURCE", str(root.parent / "runaway_guard")))
    if not source.is_dir():
        raise RuntimeError("pinned runaway_guard checkout is unavailable")
    archived = subprocess.run(
        ["git", "-C", str(source), "archive", "--format=tar", commit],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
    if archived.returncode != 0 or not archived.stdout:
        raise RuntimeError("pinned runaway_guard commit cannot be archived")
    destination.mkdir(parents=True, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(archived.stdout), mode="r:") as bundle:
        members = bundle.getmembers()
        for member in members:
            relative = pathlib.PurePosixPath(member.name)
            if relative.is_absolute() or ".." in relative.parts:
                raise RuntimeError("runaway_guard archive contains an unsafe path")
            if member.issym() or member.islnk() or not (
                    member.isdir() or member.isfile()):
                raise RuntimeError("runaway_guard archive contains an unsupported entry")
        for member in members:
            bundle.extract(member, destination)
    init = destination / "runaway_guard" / "__init__.py"
    if not init.is_file():
        raise RuntimeError("pinned runaway_guard archive has no package")
    archive_digest = hashlib.sha256(archived.stdout).hexdigest()
    return {
        "version": version,
        "commit": commit,
        "archive_sha256": archive_digest,
        "source": "git archive at pinned commit",
        "path": str(destination),
    }


class Reporter:
    def __init__(self, profile: str, source_id: str, runtime_id: str,
                 report_dir: pathlib.Path, *, reuse: bool = True):
        self.profile = profile
        self.source_id = source_id
        self.runtime_id = runtime_id
        self.report_dir = report_dir
        self.allow_reuse = reuse
        self.gates = []
        self.started = time.monotonic()
        self.current = "initializing"
        self.current_detail = ""
        self.reused = []
        self.artifacts = {}
        self.timings = {}

    def gate(self, name: str, fn, *, key_suffix: str = "") -> bool:
        key_payload = f"{self.runtime_id}|{self.profile}|{name}|{key_suffix}"
        key = hashlib.sha256(key_payload.encode()).hexdigest()
        evidence_path = self.report_dir / "evidence" / (key + ".json")
        if self.allow_reuse and evidence_path.exists():
            try:
                old = json.loads(evidence_path.read_text())
            except (OSError, ValueError):
                old = {}
            if (old.get("status") in {"PASS", "PASS_WITH_OPTIONAL_SKIPS"}
                    and old.get("key") == key):
                detail = old.get("detail", {})
                if name == "installed-wheel-environment":
                    venv_path = pathlib.Path(detail.get("venv_path", ""))
                    python_path = venv_path / ("Scripts/python.exe" if os.name == "nt"
                                               else "bin/python")
                    if not venv_path.is_dir() or not python_path.is_file():
                        detail = None
                if detail is None:
                    old = {}
                else:
                    self.gates.append({"name": name, "status": old["status"], "reused": True,
                                       "elapsed_seconds": old.get("elapsed_seconds", 0),
                                       "reuse_reason": "same source, test suite, runtime, and gate inputs",
                                       "evidence_key": key, "detail": detail})
                    self.reused.append(name)
                    if isinstance(detail, dict):
                        if name == "pytest-full" or name in {
                                "pytest-targeted", "pytest-full-fallback"}:
                            self.artifacts["test_counts"] = detail.get("test_counts", {})
                            self.timings["pytest"] = {"test_counts": detail.get("test_counts", {})}
                            for field in ("collected_tests", "partition", "slowest_tests",
                                          "fixture_phase_summary", "failed_test_ids",
                                          "skipped_test_ids", "timed_out_test_ids",
                                          "not_run_test_ids", "not_run_tests",
                                          "environment_unavailable", "skipped_test_reasons",
                                          "optional_skipped_test_ids",
                                          "required_skipped_test_ids",
                                          "optional_skip_reasons",
                                          "required_skip_reasons"):
                                if field in detail:
                                    self.artifacts[field] = detail[field]
                        if name == "candidate-wheel":
                            wheel_path = pathlib.Path(detail.get("wheel_path", ""))
                            if wheel_path.is_file():
                                actual = hashlib.sha256(wheel_path.read_bytes()).hexdigest()
                                if actual != detail.get("wheel_sha256"):
                                    detail = None
                                else:
                                    self.artifacts["gateway_wheel"] = {
                                        "path": str(wheel_path),
                                        "sha256": actual}
                            else:
                                detail = None
                        if name == "runaway-guard-wheel":
                            wheel_path = pathlib.Path(detail.get("wheel_path", ""))
                            if wheel_path.is_file():
                                actual = hashlib.sha256(
                                    wheel_path.read_bytes()).hexdigest()
                                if actual != detail.get("wheel_sha256"):
                                    detail = None
                            else:
                                detail = None
                    if detail is not None:
                        print(f"REUSE {name}: evidence matches {key[:12]}", flush=True)
                        return True
                    self.gates.pop()
                    self.reused.pop()
        self.current = name
        self.current_detail = "starting"
        print(f"GATE {name}: START", flush=True)
        start = time.monotonic()
        try:
            result = fn()
            if isinstance(result, dict):
                status = result.get("status", "PASS" if result.get("exit_code") == 0
                                    and not result.get("timed_out") else "FAIL")
                counts = result.get("test_counts", {})
                if result.get("test_counts") is not None:
                    if result.get("exit_code") not in (None, 0):
                        status = "FAIL"
                    if counts.get("failed", 0):
                        status = "FAIL"
                    if result.get("timed_out"):
                        status = "INCOMPLETE"
                    skip_detail = _classify_skips(
                        result.get("skipped_test_ids", []),
                        result.get("skipped_test_reasons", {}))
                    result["optional_skipped_test_ids"] = sorted(
                        skip_detail["optional"])
                    result["required_skipped_test_ids"] = sorted(
                        skip_detail["required"])
                    result["optional_skip_reasons"] = skip_detail["optional"]
                    result["required_skip_reasons"] = skip_detail["required"]
                    if (status in {"PASS", "PASS_WITH_OPTIONAL_SKIPS"}
                            and skip_detail["required"]):
                        status = "INCOMPLETE"
                    elif status == "PASS" and skip_detail["optional"]:
                        status = "PASS_WITH_OPTIONAL_SKIPS"
                    if int(counts.get("skipped", 0)) != len(set(
                            result.get("skipped_test_ids", []))):
                        status = "INCOMPLETE"
                if status in {"PASS", "PASS_WITH_OPTIONAL_SKIPS"} and counts.get("timed_out", 0):
                    status = "INCOMPLETE"
                collected = result.get("collected_tests")
                if collected is not None:
                    accounted = sum(int(counts.get(field, 0)) for field in
                                    ("passed", "failed", "skipped", "timed_out"))
                    if accounted != int(collected):
                        status = "INCOMPLETE"
                if result.get("not_run_tests", 0):
                    status = "INCOMPLETE"
                elapsed = result.get("elapsed_seconds", time.monotonic() - start)
                detail = result
            else:
                status = "PASS" if result else "FAIL"
                elapsed = time.monotonic() - start
                detail = {}
        except Exception as exc:
            status = "FAIL"
            elapsed = time.monotonic() - start
            detail = {"error": f"{type(exc).__name__}: {exc}"}
        item = {"name": name, "status": status, "reused": False,
                "elapsed_seconds": elapsed, "evidence_key": key}
        if detail:
            item["detail"] = {k: v for k, v in detail.items()
                              if k not in {"output", "command"}}
            output = detail.get("output", "") if isinstance(detail, dict) else ""
            if output:
                item["output_tail"] = output[-6000:]
                print(output, end="" if output.endswith("\n") else "\n", flush=True)
        self.gates.append(item)
        self.timings[name] = elapsed
        print(f"GATE {name}: {status} ({elapsed:.2f}s)", flush=True)
        if _successful_gate_status(status):
            evidence_path.parent.mkdir(parents=True, exist_ok=True)
            evidence_path.write_text(json.dumps({
                "key": key, "status": status, "elapsed_seconds": elapsed,
                "source_identity": self.source_id,
                "runtime_identity": self.runtime_id,
                "detail": {k: v for k, v in detail.items()
                           if k not in {"output", "command"}},
            }, sort_keys=True, indent=2) + "\n")
        return _successful_gate_status(status)

    def report(self, *, missing_gates: list[str], endurance_required: bool) -> dict:
        failed = [g["name"] for g in self.gates
                  if not _successful_gate_status(g["status"])]
        skipped = 0
        tests = self.timings.get("pytest", {}).get("test_counts", {}) if isinstance(
            self.timings.get("pytest"), dict) else {}
        skipped = int(self.artifacts.get("test_counts", {}).get("skipped", 0))
        if failed:
            level = "not-qualified"
        elif self.profile in {"fast", "affected"}:
            level = ("development-qualified-with-skips" if skipped
                     else "development-qualified")
        elif missing_gates:
            level = "locally-qualified-with-open-gates"
        elif skipped:
            level = "locally release-qualified-with-skips"
        else:
            level = "locally release-qualified"
        return {
            "schema_version": 1,
            "profile": self.profile,
            "qualification_level": level,
            "deployment_qualified": False,
            "source_identity": self.source_id,
            "runtime_identity": self.runtime_id,
            "current_gate": self.current,
            "current_test": self.current_detail,
            "elapsed_seconds": time.monotonic() - self.started,
            "gates": self.gates,
            "passed": sum(_successful_gate_status(g["status"]) for g in self.gates),
            "failed": sum(not _successful_gate_status(g["status"])
                          for g in self.gates),
            "skipped_tests": skipped,
            "reused_evidence": self.reused,
            "artifacts": self.artifacts,
            "missing_or_unqualified_gates": missing_gates,
            "endurance_required_before_deployment": endurance_required,
            "slowest_tests": self.artifacts.get("slowest_tests", []),
            "test_counts": self.artifacts.get("test_counts", {}),
            "completed_tests": sum(self.artifacts.get("test_counts", {}).get(k, 0)
                                    for k in ("passed", "failed", "skipped", "timed_out")),
            "remaining_tests": max(0, self.artifacts.get("collected_tests", 0) -
                                    sum(self.artifacts.get("test_counts", {}).get(k, 0)
                                        for k in ("passed", "failed", "skipped", "timed_out"))),
            "fixture_phase_summary": self.artifacts.get("fixture_phase_summary", {}),
            "failed_test_ids": self.artifacts.get("failed_test_ids", []),
            "skipped_test_ids": self.artifacts.get("skipped_test_ids", []),
            "skipped_test_reasons": self.artifacts.get("skipped_test_reasons", {}),
            "timed_out_test_ids": self.artifacts.get("timed_out_test_ids", []),
            "not_run_test_ids": self.artifacts.get("not_run_test_ids", []),
            "not_run_tests": self.artifacts.get("not_run_tests", 0),
            "environment_unavailable": self.artifacts.get("environment_unavailable", []),
            "optional_skipped_test_ids": self.artifacts.get(
                "optional_skipped_test_ids", []),
            "required_skipped_test_ids": self.artifacts.get(
                "required_skipped_test_ids", []),
            "optional_skip_reasons": self.artifacts.get(
                "optional_skip_reasons", {}),
            "required_skip_reasons": self.artifacts.get(
                "required_skip_reasons", {}),
            "blocking_gate": next((g["name"] for g in self.gates
                                    if not _successful_gate_status(g["status"])), None),
        }


def _collect_tests(root: pathlib.Path, env: dict,
                   tests: list[str] | None = None) -> tuple[list[str], dict]:
    command = [sys.executable, "-m", "pytest", "--collect-only", "-q",
               "-p", "no:cacheprovider"]
    if tests:
        command.extend(tests)
    result = _run(command, cwd=root, env=env, timeout=180)
    if result["exit_code"] != 0:
        raise RuntimeError("pytest collection failed: " + result["output"][-3000:])
    nodeids = []
    for line in result["output"].splitlines():
        line = line.strip()
        if "::" in line and (line.startswith("test_") or line.startswith("tests/")):
            nodeids.append(line)
    if not nodeids:
        raise RuntimeError("pytest collection produced no test node IDs")
    return nodeids, result


def _module_for_node(nodeid: str) -> str:
    return nodeid.split("::", 1)[0].replace("\\", "/").rsplit("/", 1)[-1]


def _partition_test_files(nodeids: list[str], jobs: int) -> tuple[list[list[str]], list[str]]:
    """Balance whole modules across workers and isolate audited serial modules."""
    by_file: dict[str, list[str]] = {}
    for nodeid in nodeids:
        by_file.setdefault(nodeid.split("::", 1)[0], []).append(nodeid)
    files = sorted(by_file)
    serial_files = [f for f in files if os.path.basename(f) in SERIAL_TEST_FILES]
    parallel_files = [f for f in files if f not in set(serial_files)]
    workers: list[list[str]] = [[] for _ in range(max(1, jobs))]
    worker_counts = [0] * len(workers)
    for file in sorted(parallel_files, key=lambda f: (-len(by_file[f]), f)):
        index = min(range(len(workers)), key=lambda i: (worker_counts[i], i))
        workers[index].append(file)
        worker_counts[index] += len(by_file[file])
    assigned = [node for worker in workers for file in worker for node in by_file[file]]
    assigned.extend(node for file in serial_files for node in by_file[file])
    if Counter(assigned) != Counter(nodeids):
        raise ValueError("parallel/serial pytest partition does not exactly cover collection")
    return workers, serial_files


def _serial_test_partitions(serial_files: list[str]) -> list[tuple[str, list[str]]]:
    """Run each audited serial module in its own clean pytest process.

    Serial means both no worker overlap and no process-global state carried
    from a previous serial module. Gateway modules patch environment,
    handlers, registries, and process-wide singletons during setup.
    """
    return [
        ("pytest-serial-" + pathlib.Path(filename).stem, [filename])
        for filename in serial_files
    ]


def _pytest_gate(root: pathlib.Path, reporter: Reporter, env: dict,
                 report_dir: pathlib.Path, *, tests: list[str] | None = None,
                 jobs: int = 2, full_suite: bool = False) -> dict:
    nodeids, collection = _collect_tests(root, env, tests) if full_suite or tests else ([], {})
    if tests is None and not full_suite:
        return {"exit_code": 2, "elapsed_seconds": 0,
                "output": "pytest gate has no selected tests"}
    test_files = sorted({n.split("::", 1)[0] for n in nodeids}) if nodeids else tests
    if test_files is None:
        test_files = []
    if full_suite:
        try:
            workers, serial_files = _partition_test_files(nodeids, jobs)
        except ValueError as exc:
            return {"exit_code": 2, "elapsed_seconds": 0,
                    "output": str(exc)}
        by_file = {}
        for nodeid in nodeids:
            by_file.setdefault(nodeid.split("::", 1)[0], []).append(nodeid)
        parallel_files = [f for worker in workers for f in worker]
        parallel_partitions = [(f"pytest-worker-{i+1}", files)
                               for i, files in enumerate(workers) if files]
        serial_partitions = []
        if serial_files:
            serial_partitions = _serial_test_partitions(serial_files)
        reporter.artifacts["collected_tests"] = len(nodeids)
        reporter.artifacts["partition"] = {
            "parallel_files": sum(len(w) for w in workers),
            "serial_files": len(serial_files),
            "workers": len([w for w in workers if w]),
            "serial_module_names": sorted(os.path.basename(f) for f in serial_files),
            "union_exact_once": True,
        }
    else:
        partitions = [("pytest-focused", list(test_files or []))]
        reporter.artifacts["collected_tests"] = len(nodeids)
        reporter.artifacts["partition"] = {"files": len(test_files or []),
                                             "union_exact_once": True}
        parallel_partitions = partitions
        serial_partitions = []

    partitions = parallel_partitions

    temp = pathlib.Path(tempfile.mkdtemp(prefix="locus-pytest-evidence-"))
    processes = []
    start = time.monotonic()
    for index, (name, files) in enumerate(partitions):
        timing_file = temp / f"{name}.jsonl"
        output_file = temp / f"{name}.output"
        worker_env = dict(env)
        worker_env["LOCUS_QUALIFY_TIMING_FILE"] = str(timing_file)
        worker_env["PYTHONPATH"] = os.pathsep.join(
            [str(root / "ops"), str(root), worker_env.get("PYTHONPATH", "")]
        ).rstrip(os.pathsep)
        command = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
                   "-p", "ops.qualification_pytest_plugin", "--durations=50"]
        if full_suite:
            command.extend(files)
        else:
            command.extend(files)
        with open(output_file, "wb") as output_stream:
            process = subprocess.Popen(command, cwd=str(root), env=worker_env,
                                       stdout=output_stream, stderr=subprocess.STDOUT,
                                       start_new_session=True)
        processes.append({"name": name, "proc": process, "timing": timing_file,
                          "output": output_file, "command": command,
                          "started": time.monotonic(), "last_test": ""})

    deadline = time.monotonic() + 900
    while any(item["proc"].poll() is None for item in processes):
        for item in processes:
            if item["proc"].poll() is not None:
                continue
            if time.monotonic() - item["started"] > 900:
                _dump_worker_stacks(item["proc"])
                try:
                    os.killpg(item["proc"].pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    item["proc"].wait(timeout=3)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(item["proc"].pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    item["proc"].wait()
                item["timed_out"] = True
                continue
            try:
                lines = item["timing"].read_text().splitlines()
            except OSError:
                lines = []
            for line in reversed(lines[-40:]):
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if event.get("type") == "test_start":
                    nodeid = event.get("nodeid", "")
                    if nodeid != item["last_test"]:
                        item["last_test"] = nodeid
                        reporter.current = item["name"]
                        reporter.current_detail = nodeid
                        completed = 0
                        for progress_item in processes:
                            try:
                                progress_events = [json.loads(raw) for raw in
                                                   progress_item["timing"].read_text().splitlines()]
                            except (OSError, ValueError):
                                progress_events = []
                            completed += sum(ev.get("type") == "test_complete"
                                             for ev in progress_events)
                        print("PROGRESS %s: %s (%d/%d tests completed)" % (
                            item["name"], nodeid,
                            completed,
                            reporter.artifacts.get("collected_tests", len(nodeids))),
                              flush=True)
                    break
        if time.monotonic() >= deadline:
            break
        time.sleep(0.5)

    # Timing-sensitive and shared-resource modules run after parallel workers
    # have exited, so they cannot contend with the functional test shards.
    parallel_settled = all(item["proc"].poll() is not None and not item.get("timed_out")
                           for item in processes)
    if full_suite and serial_partitions and parallel_settled:
        for name, files in serial_partitions:
            timing_file = temp / f"{name}.jsonl"
            output_file = temp / f"{name}.output"
            worker_env = dict(env)
            worker_env["LOCUS_QUALIFY_TIMING_FILE"] = str(timing_file)
            worker_env["PYTHONPATH"] = os.pathsep.join(
                [str(root / "ops"), str(root), worker_env.get("PYTHONPATH", "")]
            ).rstrip(os.pathsep)
            command = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
                       "-p", "ops.qualification_pytest_plugin", "--durations=50", *files]
            with open(output_file, "wb") as output_stream:
                process = subprocess.Popen(command, cwd=str(root), env=worker_env,
                                           stdout=output_stream, stderr=subprocess.STDOUT,
                                           start_new_session=True)
            item = {"name": name, "proc": process, "timing": timing_file,
                    "output": output_file, "command": command,
                    "started": time.monotonic(), "last_test": ""}
            processes.append(item)
            while process.poll() is None:
                if time.monotonic() - item["started"] > 900:
                    _dump_worker_stacks(process)
                    try:
                        os.killpg(process.pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        try:
                            os.killpg(process.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        process.wait()
                    item["timed_out"] = True
                    break
                try:
                    events = [json.loads(line) for line in timing_file.read_text().splitlines()]
                except (OSError, ValueError):
                    events = []
                starts = [ev for ev in events if ev.get("type") == "test_start"]
                if starts and starts[-1].get("nodeid") != item["last_test"]:
                    item["last_test"] = starts[-1].get("nodeid", "")
                    completed = sum(ev.get("type") == "test_complete" for ev in events)
                    reporter.current = name
                    reporter.current_detail = item["last_test"]
                    print("PROGRESS %s: %s (%d/%d tests completed)" % (
                        name, item["last_test"],
                        completed + sum(
                            sum(json.loads(line).get("type") == "test_complete"
                                for line in proc_item["timing"].read_text().splitlines())
                            for proc_item in processes if proc_item is not item
                            and proc_item["timing"].exists()),
                        reporter.artifacts.get("collected_tests", len(nodeids))), flush=True)
                time.sleep(0.5)
    elif full_suite and serial_partitions:
        for name, _files in serial_partitions:
            processes.append({"name": name, "proc": None,
                              "timing": temp / f"{name}.jsonl",
                              "output": temp / f"{name}.output",
                              "command": [], "started": time.monotonic(),
                              "timed_out": False, "returncode": 125,
                              "not_run": True})

    outputs = []
    exit_code = 0
    total_phases = []
    test_counts = {"passed": 0, "failed": 0, "skipped": 0, "timed_out": 0}
    completed_nodeids = set()
    failed_test_ids = []
    skipped_test_ids = []
    skipped_test_reasons = {}
    timed_out_test_ids = []
    for item in processes:
        proc = item["proc"]
        if proc is None:
            code = item["returncode"]
        else:
            if proc.poll() is None:
                _dump_worker_stacks(proc)
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    proc.wait()
                item["timed_out"] = True
            code = proc.returncode
        if code != 0 or item.get("timed_out"):
            exit_code = code or 124
        output = item["output"].read_text(errors="replace") if item["output"].exists() else ""
        outputs.append(f"===== {item['name']} exit={code} =====\n{output}")
        if item.get("not_run"):
            outputs.append(f"NOT RUN: {item['name']} because parallel partition failed")
        try:
            events = [json.loads(line) for line in item["timing"].read_text().splitlines()]
        except (OSError, ValueError):
            events = []
        for event in events:
            if event.get("type") in {"phase", "fixture"}:
                total_phases.append(event)
            if event.get("type") == "test_complete":
                outcome = event.get("outcome")
                nodeid = event.get("nodeid", "")
                if nodeid:
                    completed_nodeids.add(nodeid)
                if outcome == "passed":
                    test_counts["passed"] += 1
                elif outcome == "skipped":
                    test_counts["skipped"] += 1
                    skipped_test_ids.append(nodeid)
                    skipped_test_reasons[nodeid] = event.get("skip_reason", "")
                elif outcome == "timed_out":
                    test_counts["timed_out"] += 1
                    timed_out_test_ids.append(nodeid)
                else:
                    test_counts["failed"] += 1
                    failed_test_ids.append(nodeid)
            elif event.get("type") == "timeout":
                if event.get("nodeid"):
                    timed_out_test_ids.append(event["nodeid"])
        if item.get("timed_out"):
            test_counts["timed_out"] += 1
            if item.get("last_test"):
                timed_out_test_ids.append(item["last_test"])
                completed_nodeids.add(item["last_test"])
            outputs.append("WORKER TIMEOUT: %s current_test=%s process_status=%s\n" % (
                item["name"], item.get("last_test", "unknown"), code))

    slow_tests = []
    for line in "\n".join(outputs).splitlines():
        if " seconds " in line and "::" in line:
            slow_tests.append(line.strip())
    reporter.artifacts["slowest_tests"] = slow_tests[:50]
    fixture = {}
    for phase in total_phases:
        if phase.get("type") == "fixture":
            name = "fixture:" + phase.get("fixture", "unknown")
            row = fixture.setdefault(name, {"seconds": 0.0, "count": 0})
            row["seconds"] += float(phase.get("duration_seconds", 0))
            row["count"] += 1
        elif phase.get("phase") in {"setup", "teardown"}:
            name = "pytest_" + phase["phase"]
            row = fixture.setdefault(name, {"seconds": 0.0, "count": 0})
            row["seconds"] += float(phase.get("duration_seconds", 0))
            row["count"] += 1
    reporter.artifacts["fixture_phase_summary"] = fixture
    reporter.artifacts["test_counts"] = test_counts
    reporter.artifacts["failed_test_ids"] = sorted(set(failed_test_ids))
    reporter.artifacts["skipped_test_ids"] = sorted(set(skipped_test_ids))
    reporter.artifacts["skipped_test_reasons"] = skipped_test_reasons
    skip_detail = _classify_skips(skipped_test_ids, skipped_test_reasons)
    reporter.artifacts["optional_skipped_test_ids"] = sorted(skip_detail["optional"])
    reporter.artifacts["required_skipped_test_ids"] = sorted(skip_detail["required"])
    reporter.artifacts["optional_skip_reasons"] = skip_detail["optional"]
    reporter.artifacts["required_skip_reasons"] = skip_detail["required"]
    reporter.artifacts["timed_out_test_ids"] = sorted(set(timed_out_test_ids))
    reporter.artifacts["not_run_test_ids"] = sorted(set(nodeids) - completed_nodeids)
    reporter.timings["pytest"] = {"test_counts": test_counts}
    if full_suite:
        reporter.artifacts["collection_seconds"] = collection.get("elapsed_seconds", 0)
    expected_count = len(nodeids)
    completed_count = sum(test_counts[k] for k in ("passed", "failed", "skipped", "timed_out"))
    if expected_count != completed_count:
        exit_code = exit_code or 1
        outputs.append(f"COLLECTION MISMATCH: collected {expected_count}, "
                       f"accounted for {completed_count}; missing tests are not PASS")
    combined_output = "\n".join(outputs)
    missing_dependencies = []
    if "ModuleNotFoundError: No module named 'runaway_guard'" in combined_output:
        missing_dependencies.append("runaway_guard checkout/distribution is unavailable")
    status = None
    if failed_test_ids and len(set(failed_test_ids)) == len(missing_dependencies) \
            and missing_dependencies:
        status = "ENVIRONMENT_UNAVAILABLE"
    reporter.artifacts["environment_unavailable"] = missing_dependencies
    reporter.artifacts["not_run_tests"] = len(reporter.artifacts["not_run_test_ids"])
    reporter.artifacts["completed_tests"] = completed_count
    output = "\n".join(outputs)
    if status is None:
        status = "PASS" if exit_code == 0 else "FAIL"
    return {"exit_code": exit_code, "status": status,
            "elapsed_seconds": time.monotonic() - start,
            "timed_out": bool(test_counts["timed_out"]), "output": output,
            "test_counts": test_counts, "collected_tests": expected_count,
            "partition": reporter.artifacts.get("partition"),
            "slowest_tests": reporter.artifacts.get("slowest_tests"),
            "fixture_phase_summary": reporter.artifacts.get("fixture_phase_summary"),
            "failed_test_ids": reporter.artifacts["failed_test_ids"],
            "skipped_test_ids": reporter.artifacts["skipped_test_ids"],
            "skipped_test_reasons": skipped_test_reasons,
            "optional_skipped_test_ids": reporter.artifacts["optional_skipped_test_ids"],
            "required_skipped_test_ids": reporter.artifacts["required_skipped_test_ids"],
            "timed_out_test_ids": reporter.artifacts["timed_out_test_ids"],
            "not_run_test_ids": reporter.artifacts["not_run_test_ids"],
            "environment_unavailable": missing_dependencies}


def _changed_paths(root: pathlib.Path) -> list[str]:
    names = subprocess.run(["git", "diff", "--name-only", "HEAD"], cwd=str(root),
                           check=True, text=True, stdout=subprocess.PIPE).stdout.splitlines()
    untracked = subprocess.run(
        ["git", "ls-files", "--others", "--exclude-standard"], cwd=str(root),
        check=True, text=True, stdout=subprocess.PIPE).stdout.splitlines()
    return sorted(set(names + untracked))


def _affected_selection(paths: list[str]) -> tuple[list[str], bool, list[str]]:
    from ops.test_impact import select_affected
    return select_affected(paths)


def _pip_freeze(root: pathlib.Path, env: dict) -> str:
    result = subprocess.run([sys.executable, "-m", "pip", "list", "--format=json"],
                            cwd=str(root), env=env, capture_output=True, text=True,
                            timeout=30)
    if result.returncode:
        return ""
    try:
        packages = json.loads(result.stdout)
    except ValueError:
        packages = []
    return hashlib.sha256(json.dumps(packages, sort_keys=True).encode()).hexdigest()


def _wheel_build(root: pathlib.Path, output_dir: pathlib.Path, env: dict) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    result = _run([sys.executable, "-m", "pip", "wheel", ".", "--no-deps",
                   "--no-build-isolation", "-w", str(output_dir)],
                  cwd=root, env=env, timeout=300)
    wheels = sorted(output_dir.glob("locus_gateway-*.whl"))
    if result["exit_code"] == 0 and len(wheels) == 1:
        wheel = wheels[0]
        _normalize_wheel_timestamps(wheel)
        result["wheel_path"] = str(wheel)
        result["wheel_sha256"] = hashlib.sha256(wheel.read_bytes()).hexdigest()
        result["artifact"] = wheel.name
    elif result["exit_code"] == 0:
        result["exit_code"] = 1
        result["output"] += f"\nexpected one gateway wheel, found {len(wheels)}\n"
    result["elapsed_seconds"] = time.monotonic() - start
    return result


def _normalize_wheel_timestamps(wheel: pathlib.Path) -> None:
    """Remove build-clock ZIP metadata so independent wheels compare bytewise."""
    normalized = wheel.with_name(wheel.name + ".normalized")
    with zipfile.ZipFile(wheel, "r") as source:
        with zipfile.ZipFile(normalized, "w", compression=zipfile.ZIP_DEFLATED,
                             compresslevel=9) as output:
            output.comment = source.comment
            for name in sorted(source.namelist()):
                old = source.getinfo(name)
                item = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
                item.compress_type = old.compress_type
                item.create_system = old.create_system
                item.external_attr = old.external_attr
                item.internal_attr = old.internal_attr
                item.flag_bits = old.flag_bits
                item.comment = old.comment
                item.extra = b""
                output.writestr(item, source.read(name),
                                compress_type=item.compress_type, compresslevel=9)
    os.replace(normalized, wheel)


def _write_reports(report: dict, report_dir: pathlib.Path, source_id: str) -> tuple[pathlib.Path, pathlib.Path]:
    report_dir.mkdir(parents=True, exist_ok=True)
    json_path = report_dir / "reports" / f"{source_id[:16]}-{report['profile']}.json"
    md_path = report_dir / "reports" / f"{source_id[:16]}-{report['profile']}.md"
    json_path.parent.mkdir(parents=True, exist_ok=True)
    _atomic_write_text(json_path, json.dumps(report, sort_keys=True, indent=2) + "\n")
    lines = [f"# Locus qualification: {report['profile']}", "",
             f"- Level: **{report['qualification_level']}**",
             f"- Source: `{report['source_identity']}`",
             f"- Elapsed: {report['elapsed_seconds']:.1f}s",
             f"- Tests: {report.get('test_counts', {}).get('passed', 0)} passed, "
             f"{report.get('test_counts', {}).get('failed', 0)} failed, "
             f"{report.get('test_counts', {}).get('skipped', 0)} skipped, "
             f"{report.get('test_counts', {}).get('timed_out', 0)} timed out, "
             f"{report.get('not_run_tests', 0)} not run",
             f"- Deployment qualified: **{report['deployment_qualified']}**", "",
             "## Gates", ""]
    if report.get("skipped_test_ids"):
        lines.extend(["## Skipped tests", ""])
        for nodeid in report["skipped_test_ids"]:
            classification = ("optional" if nodeid in
                              report.get("optional_skipped_test_ids", [])
                              else "required/unexpected")
            reason = report.get("skipped_test_reasons", {}).get(nodeid, "")
            lines.append(f"- {classification}: `{nodeid}` — {reason}")
        lines.append("")
    for gate in report["gates"]:
        suffix = " (reused)" if gate.get("reused") else ""
        lines.append(f"- {gate['status']}: `{gate['name']}` "
                     f"({gate.get('elapsed_seconds', 0):.1f}s){suffix}")
    wheel = report.get("artifacts", {}).get("gateway_wheel", {})
    if wheel.get("sha256"):
        lines.extend(["", f"- Gateway wheel SHA-256: `{wheel['sha256']}`"])
    lines.extend(["", "## Missing or unqualified gates", ""])
    if report["missing_or_unqualified_gates"]:
        lines.extend(f"- {item}" for item in report["missing_or_unqualified_gates"])
    else:
        lines.append("- None")
    _atomic_write_text(md_path, "\n".join(lines) + "\n")
    # A candidate is immutable evidence, not yet an authoritative release
    # qualification. Only an endurance run can promote a matching pair.
    if report["profile"] == "endurance":
        candidate_path = json_path.with_name(f"{source_id[:16]}-candidate.json")
        if candidate_path.is_file():
            try:
                _promote_latest_pair(json_path.parent, candidate_path, json_path)
            except ValueError as exc:
                print("QUALIFICATION_PAIR_NOT_PROMOTED: %s" % exc, flush=True)
    return json_path, md_path


@contextmanager
def _qualification_promotion_lock(report_dir: pathlib.Path):
    """Serialize the single owner that updates authoritative qualification pointers."""
    import fcntl

    report_dir.mkdir(parents=True, exist_ok=True)
    lock_path = report_dir / ".promotion.lock"
    descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def _atomic_write_text(path: pathlib.Path, contents: str) -> None:
    """Replace one report atomically from a temporary file in its directory."""
    import tempfile

    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.",
                                             dir=str(path.parent))
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(contents)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _promote_latest_pair(report_dir: pathlib.Path, candidate_path: pathlib.Path,
                         endurance_path: pathlib.Path) -> bool:
    """Publish one matching candidate/endurance pair as the latest evidence."""
    candidate_path = pathlib.Path(candidate_path).resolve()
    endurance_path = pathlib.Path(endurance_path).resolve()
    candidate = json.loads(candidate_path.read_text(encoding="utf-8"))
    endurance = json.loads(endurance_path.read_text(encoding="utf-8"))
    if candidate.get("profile") != "candidate" or endurance.get("profile") != "endurance":
        raise ValueError("qualification pair has incorrect profiles")
    if candidate.get("source_identity") != endurance.get("source_identity"):
        raise ValueError("qualification pair source identity mismatch")
    if candidate.get("runtime_identity") != endurance.get("runtime_identity"):
        raise ValueError("qualification pair runtime identity mismatch")
    candidate_artifacts = candidate.get("artifacts", {})
    endurance_artifacts = endurance.get("artifacts", {})
    if candidate_artifacts.get("base_commit") != endurance_artifacts.get("base_commit"):
        raise ValueError("qualification pair base commit mismatch")
    candidate_dependency = candidate_artifacts.get("source_dependencies", {}).get(
        "runaway_guard")
    endurance_dependency = endurance_artifacts.get("source_dependencies", {}).get(
        "runaway_guard")
    if not candidate_dependency or candidate_dependency != endurance_dependency:
        raise ValueError("qualification pair dependency provenance mismatch")
    if candidate.get("failed") or endurance.get("failed"):
        raise ValueError("qualification pair contains failed gates")
    candidate_missing = candidate.get("missing_or_unqualified_gates") or []
    pending_endurance_only = (
        candidate_missing == [ENDURANCE_PENDING_GATE]
        and candidate.get("endurance_required_before_deployment") is True
    )
    if ((candidate_missing and not pending_endurance_only)
            or endurance.get("missing_or_unqualified_gates")):
        raise ValueError("qualification pair has missing or unqualified gates")
    if candidate.get("required_skipped_test_ids") or endurance.get(
            "required_skipped_test_ids"):
        raise ValueError("qualification pair has required skipped tests")
    required_gates = {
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
    for report in (candidate, endurance):
        gates = {gate.get("name"): gate.get("status")
                 for gate in report.get("gates", [])}
        missing = required_gates[report["profile"]] - gates.keys()
        unqualified = {name for name in required_gates[report["profile"]]
                       if gates.get(name) not in {"PASS", "PASS_WITH_OPTIONAL_SKIPS"}}
        if missing or unqualified:
            raise ValueError("qualification pair has missing or unqualified gates")
        if report.get("not_run_tests") or report.get("environment_unavailable"):
            raise ValueError("qualification pair has incomplete test evidence")

    def reference(path: pathlib.Path, report: dict) -> dict:
        raw = path.read_bytes()
        return {
            "path": path.name,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "source_identity": report["source_identity"],
        }

    report_dir = pathlib.Path(report_dir).resolve()
    if candidate_path.parent != report_dir or endurance_path.parent != report_dir:
        raise ValueError("qualification reports must share the promotion directory")
    candidate_run_reference = reference(candidate_path, candidate)
    endurance_reference = reference(endurance_path, endurance)
    qualified_candidate = dict(candidate)
    if pending_endurance_only:
        qualified_candidate["missing_or_unqualified_gates"] = []
        qualified_candidate["qualification_level"] = (
            "locally release-qualified-with-skips"
            if candidate.get("skipped_tests") else "locally release-qualified"
        )
        qualified_candidate["paired_endurance"] = {
            "source_identity": endurance["source_identity"],
            "report": endurance_reference,
        }
        qualified_candidate["candidate_run"] = candidate_run_reference
    qualified_candidate_path = report_dir / (
        candidate["source_identity"][:16] + "-candidate-qualified.json")
    qualified_candidate_encoded = json.dumps(
        qualified_candidate, sort_keys=True, indent=2) + "\n"
    _atomic_write_text(qualified_candidate_path, qualified_candidate_encoded)
    qualified_candidate_reference = reference(
        qualified_candidate_path, qualified_candidate)
    with _qualification_promotion_lock(report_dir):
        pointer = {
            "schema_version": 1,
            "source_identity": candidate["source_identity"],
            "base_commit": candidate_artifacts["base_commit"],
            "candidate": qualified_candidate_reference,
            "candidate_run": candidate_run_reference,
            "endurance": endurance_reference,
        }
        encoded = json.dumps(pointer, sort_keys=True, indent=2) + "\n"
        _atomic_write_text(report_dir / "latest-candidate.json",
                           qualified_candidate_encoded)
        _atomic_write_text(report_dir / "latest-endurance.json",
                           json.dumps(endurance, sort_keys=True, indent=2) + "\n")
        _atomic_write_text(report_dir / "latest-qualification.json", encoded)
    return True


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True,
                        choices=("fast", "affected", "candidate", "endurance"))
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--report-dir", default=str(ROOT / REPORT_DIR_NAME))
    parser.add_argument("--no-reuse", action="store_true")
    parser.add_argument(
        "--changed-files", nargs="+",
        help=("explicit development slice for --profile affected; candidate "
              "still freezes and qualifies the entire source snapshot"))
    parser.add_argument("--endurance-check", action="append", default=[],
                        choices=("mixed-provider-soak", "cancellation", "resource-leak"))
    args = parser.parse_args(argv)
    if args.changed_files and args.profile != "affected":
        parser.error("--changed-files is supported only with --profile affected")
    if args.changed_files:
        for path in args.changed_files:
            candidate_path = pathlib.PurePosixPath(path.replace("\\", "/"))
            if candidate_path.is_absolute() or ".." in candidate_path.parts:
                parser.error("--changed-files paths must be safe repository-relative paths")
    if not 1 <= args.jobs <= 2:
        parser.error("--jobs is currently limited to 1 or 2 pending benchmark evidence")
    if args.profile == "endurance" and not args.endurance_check:
        parser.error("--profile endurance requires at least one --endurance-check")
    report_dir = pathlib.Path(args.report_dir).resolve()
    files = _file_list(ROOT)
    source_id = _source_digest(ROOT, files)
    changed_paths = (sorted(set(args.changed_files)) if args.changed_files
                     else _changed_paths(ROOT))
    change_set_basis = ("explicit --changed-files development slice"
                        if args.changed_files else
                        "all tracked modifications and nonignored untracked files vs HEAD")
    try:
        from ops.test_impact import endurance_required as requires_endurance
        endurance_required = requires_endurance(changed_paths)
    except Exception:
        # Unknown risk must remain visible and fail safe at release time.
        endurance_required = True
    env = _clean_test_environment()
    suite_id = _suite_identity(ROOT, files)
    snapshot = None
    run_root = ROOT
    guard_dependency = None
    guard_dependency_error = None
    if args.profile in {"candidate", "endurance"}:
        snapshot = _freeze_snapshot(ROOT, files, source_id)
        run_root = snapshot
        if _source_digest(run_root, files) != source_id:
            raise RuntimeError("candidate source changed while freezing")
        try:
            guard_dependency = _freeze_runaway_guard(
                ROOT, snapshot.parent / "runaway_guard")
        except Exception as exc:
            guard_dependency_error = "%s: %s" % (type(exc).__name__, exc)
    dependency_identity = (
        guard_dependency.get("archive_sha256", "")
        if guard_dependency else "unavailable:" + str(guard_dependency_error or "not-frozen"))
    runtime_id = _runtime_identity(
        ROOT, suite_id, source_id, dependency_identity=dependency_identity)
    reporter = Reporter(args.profile, source_id, runtime_id, report_dir,
                        reuse=not args.no_reuse)
    reporter.artifacts["base_commit"] = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=str(ROOT), check=True,
        stdout=subprocess.PIPE, text=True).stdout.strip()
    reporter.artifacts["changed_paths_count"] = len(changed_paths)
    reporter.artifacts["changed_paths"] = changed_paths
    reporter.artifacts["change_set_basis"] = change_set_basis
    reporter.artifacts["source_file_count"] = len(files)
    reporter.artifacts["snapshot_path"] = (
        "frozen and verified; ephemeral copy removed after gates" if snapshot else None)
    if guard_dependency:
        reporter.artifacts["source_dependencies"] = {
            "runaway_guard": {
                "version": guard_dependency["version"],
                "commit": guard_dependency["commit"],
                "archive_sha256": guard_dependency["archive_sha256"],
            }}
    elif guard_dependency_error:
        reporter.artifacts["source_dependencies"] = {
            "runaway_guard": {"status": "UNAVAILABLE",
                              "reason": guard_dependency_error}}

    failed = False

    def run_python_script(script: str, timeout=120) -> dict:
        return _run([sys.executable, script], cwd=run_root, env=env, timeout=timeout)

    def run_pytest(tests=None, full=False):
        return _pytest_gate(run_root, reporter, env, report_dir,
                            tests=tests, jobs=args.jobs, full_suite=full)

    if args.profile in {"fast", "affected"}:
        if args.profile == "fast":
            selected = ["tests/unit/config/test_gateway_environment.py", "tests/contract/security/test_security_config.py",
                        "tests/contract/security/test_security_principal.py", "tests/integration/gateway/test_locus_stub_runaway.py",
                        "tests/integration/gateway/test_locus_stub_integration.py",
                        "tests/acceptance/packaging/test_qualification_workflow.py"]
            groups = ["fast"]
            need_full = False
        else:
            groups, need_full, selected = _affected_selection(changed_paths)
            if need_full:
                selected = []
        syntax = reporter.gate("syntax-imports", lambda: _run(
            [sys.executable, "-m", "compileall", "-q", "gateway", "ops", "verify",
             "locus_gateway.py", "fi_gateway.py"],
            cwd=run_root, env=env, timeout=120))
        if not syntax:
            failed = True
        if args.profile == "affected" and need_full:
            pytest_ok = reporter.gate("pytest-full-fallback", lambda: run_pytest(full=True))
        else:
            pytest_ok = reporter.gate("pytest-targeted", lambda: run_pytest(tests=selected))
        failed |= not pytest_ok
        checks = ["verify/check_no_duplicate_authority.py",
                  "verify/check_no_privilege_escalation.py",
                  "verify/check_secret_redaction.py"]

        def run_security_checks():
            results = [_run([sys.executable, check], cwd=run_root, env=env, timeout=120)
                       for check in checks]
            return {"exit_code": 0 if all(r["exit_code"] == 0 for r in results) else 1,
                    "elapsed_seconds": sum(r["elapsed_seconds"] for r in results),
                    "checks": [{"path": path, "exit_code": result["exit_code"],
                                "elapsed_seconds": result["elapsed_seconds"]}
                               for path, result in zip(checks, results)],
                    "output": "\n".join(result["output"] for result in results)}

        check_ok = reporter.gate("security-invariants", run_security_checks)
        failed |= not check_ok
        if args.profile == "affected" and "acceptance" in groups:
            accept_ok = reporter.gate("standalone-acceptance", lambda: _run(
                [sys.executable, "verify/run_all.py", "--jobs", "2",
                 "--json-report", str(report_dir / "acceptance" /
                                        f"{source_id[:16]}-affected.json")],
                cwd=run_root, env=env, timeout=600))
            failed |= not accept_ok
        reporter.artifacts["selected_groups"] = groups
    elif args.profile == "candidate":
        manifest_ok = reporter.gate("packaging-manifest", lambda: _run(
            [sys.executable, "ops/check_packaging_manifest.py"], cwd=run_root,
            env=env, timeout=30))
        failed |= not manifest_ok
        def source_dependency_check():
            if guard_dependency is None:
                return {"status": "FAIL", "exit_code": 1,
                        "output": guard_dependency_error or
                        "pinned runaway_guard dependency was not frozen"}
            return {"status": "PASS", "exit_code": 0,
                    "output": "frozen runaway_guard %s at %s; archive sha256=%s"
                    % (guard_dependency["version"], guard_dependency["commit"],
                       guard_dependency["archive_sha256"]),
                    "dependency": {key: guard_dependency[key]
                                   for key in ("version", "commit",
                                               "archive_sha256")}}

        guard_source_ok = reporter.gate(
            "runaway-guard-source", source_dependency_check,
            key_suffix=dependency_identity)
        failed |= not guard_source_ok
        guard_out = report_dir / "artifacts" / source_id[:16] / "runaway_guard"
        guard_wheel_ok = False
        guard_wheel_record = {}
        if guard_source_ok and guard_dependency is not None:
            guard_wheel_ok = reporter.gate(
                "runaway-guard-wheel", lambda: _build_pinned_runaway_guard(
                    run_root, guard_dependency, guard_out, env),
                key_suffix=dependency_identity)
            guard_wheel_record = next(
                (gate.get("detail", {}) for gate in reporter.gates
                 if gate.get("name") == "runaway-guard-wheel"), {})
            failed |= not guard_wheel_ok
            if guard_wheel_ok:
                reporter.artifacts["runaway_guard_wheel"] = {
                    "path": guard_wheel_record.get("wheel_path"),
                    "sha256": guard_wheel_record.get("wheel_sha256"),
                    "source_commit": guard_wheel_record.get("source_commit"),
                    "source_archive_sha256": guard_wheel_record.get(
                        "source_archive_sha256"),
                }
        else:
            reporter.gates.append({"name": "runaway-guard-wheel",
                                   "status": "NOT RUN",
                                   "reason": "pinned dependency source unavailable"})
        pytest_ok = reporter.gate("pytest-full", lambda: run_pytest(full=True))
        failed |= not pytest_ok
        accept_ok = reporter.gate("standalone-acceptance", lambda: _run(
            [sys.executable, "verify/run_all.py", "--jobs", "2",
             "--json-report", str(report_dir / "acceptance" /
                                    f"{source_id[:16]}.json")],
            cwd=run_root, env=env, timeout=600))
        failed |= not accept_ok
        primary_out = report_dir / "artifacts" / source_id[:16] / "primary"
        primary = reporter.gate("candidate-wheel", lambda: _build_independent_wheel(
            run_root, files, source_id, primary_out, env), key_suffix="candidate-wheel")
        failed |= not primary
        primary_record = reporter.gates[-1].get("detail", {}) if reporter.gates else {}
        wheel_path = primary_record.get("wheel_path")
        wheel_hash = primary_record.get("wheel_sha256")
        if primary and wheel_path:
            reporter.artifacts["gateway_wheel"] = {
                "path": wheel_path, "sha256": wheel_hash}
            # A second independent build exists only to verify reproducibility.
            repro_out = report_dir / "artifacts" / source_id[:16] / "reproducibility"
            def build_reproducibility():
                second = _build_independent_wheel(
                    run_root, files, source_id, repro_out, env)
                second_hash = second.get("wheel_sha256")
                second["status"] = "PASS" if second.get("exit_code") == 0 \
                    and second_hash == wheel_hash else "FAIL"
                second["output"] += ("\nindependent wheel digest: "
                                     + str(second_hash) + "\n")
                return second
            repro_ok = reporter.gate(
                "wheel-reproducibility", build_reproducibility,
                key_suffix=str(wheel_hash))
            failed |= not repro_ok
        else:
            failed = True
            reporter.gates.append({"name": "wheel-reproducibility", "status": "NOT RUN",
                                   "reason": "candidate wheel build failed"})
        if wheel_path:
            wheel_source = pathlib.Path(wheel_path)
            venv = report_dir / "artifacts" / source_id[:16] / "installed-venv"
            venv_ok = reporter.gate("installed-wheel-environment", lambda: _run(
                [sys.executable, "-m", "venv", "--clear", str(venv)], cwd=run_root,
                env=env, timeout=180) | {"venv_path": str(venv)})
            failed |= not venv_ok
            if venv_ok:
                python = venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
                guard_wheel_path = pathlib.Path(
                    guard_wheel_record.get("wheel_path", ""))
                if guard_wheel_ok and guard_wheel_path.is_file():
                    install_command = [
                        str(python), "-m", "pip", "install", "--no-deps",
                        str(wheel_source), str(guard_wheel_path)]
                    install_key = "%s:%s" % (
                        wheel_hash or "missing-digest",
                        guard_wheel_record.get("wheel_sha256", "missing-guard-digest"))
                    install_ok = reporter.gate(
                        "installed-wheel-install",
                        lambda: _run(install_command, cwd=run_root,
                                     env=env, timeout=240),
                        key_suffix=install_key)
                else:
                    install_ok = False
                    reporter.gates.append({
                        "name": "installed-wheel-install",
                        "status": "NOT RUN",
                        "reason": "pinned runaway_guard wheel is unavailable"})
                failed |= not install_ok
                if install_ok:
                    smoke = reporter.gate("installed-wheel-smoke", lambda: _run(
                        [str(python), "ops/smoke_installed.py", "--wheel",
                         str(wheel_source), "--guard-commit",
                         guard_wheel_record.get("source_commit", "")],
                        cwd=run_root, env=env, timeout=300),
                        key_suffix=install_key)
                    failed |= not smoke
            browser = reporter.gate("browser-smoke", lambda: _run(
                [sys.executable, "ops/smoke_dashboard_browser.py"], cwd=run_root,
                env={**env, "PYTHONPATH": str(run_root)}, timeout=180))
            failed |= not browser
        else:
            for gate_name in ("installed-wheel-smoke", "browser-smoke"):
                reporter.gates.append({"name": gate_name, "status": "NOT RUN",
                                       "reason": "candidate wheel build failed"})
        if snapshot and _source_digest(run_root, files) != source_id:
            failed = True
            reporter.gates.append({"name": "snapshot-integrity", "status": "FAIL",
                                   "reason": "source inputs changed during candidate gates"})
        else:
            reporter.gates.append({"name": "snapshot-integrity", "status": "PASS",
                                   "reason": "source inputs match frozen identity"})
        reporter.artifacts["release_metadata"] = {
            "release_id": "locus-rc-" + source_id[:12],
            "base_commit": reporter.artifacts["base_commit"],
            "source_identity": source_id,
            "wheel_sha256": wheel_hash,
            "runaway_guard_wheel_sha256": guard_wheel_record.get("wheel_sha256"),
            "runaway_guard_source_commit": guard_wheel_record.get("source_commit"),
            "endurance_required": endurance_required,
        }
    else:  # endurance
        if "mixed-provider-soak" in args.endurance_check:
            benchmark = "benchmarks/benchmark_mixed_providers.py"
            result = reporter.gate("mixed-provider-soak", lambda: _run(
                _mixed_provider_soak_command(benchmark),
                cwd=run_root, env=env, timeout=420))
            failed |= not result
        if "cancellation" in args.endurance_check:
            result = reporter.gate("cancellation-regressions", lambda: _pytest_gate(
                run_root, reporter, env, report_dir,
                tests=["tests/integration/gateway/test_gateway_completion_disconnect.py",
                       "tests/integration/gateway/test_gateway_runtime_shutdown.py"], jobs=1))
            failed |= not result
        if "resource-leak" in args.endurance_check:
            result = reporter.gate("resource-leak-regressions", lambda: _pytest_gate(
                run_root, reporter, env, report_dir,
                tests=["tests/integration/gateway/test_gateway_runtime_shutdown.py",
                       "tests/integration/gateway/test_gateway_runtime_serve.py"], jobs=1))
            failed |= not result

    missing_gates = []
    if args.profile == "candidate" and endurance_required:
        missing_gates.append(ENDURANCE_PENDING_GATE)
    if args.profile == "candidate" and any(g.get("status") == "NOT RUN" for g in reporter.gates):
        missing_gates.extend(g["name"] + ": " + g.get("reason", "not run")
                             for g in reporter.gates if g.get("status") == "NOT RUN")
    missing_gates.extend(
        g["name"] + ": gate status " + str(g["status"])
        for g in reporter.gates if g.get("status") not in {
            "PASS", "PASS_WITH_OPTIONAL_SKIPS", "NOT RUN"})
    if args.profile == "candidate":
        pytest_details = next((g.get("detail", {}) for g in reporter.gates
                               if g.get("name") == "pytest-full"), {})
        for dependency in pytest_details.get("environment_unavailable", []):
            missing_gates.append("test environment unavailable: " + dependency)
    report = reporter.report(missing_gates=missing_gates,
                             endurance_required=endurance_required)
    report["failed"] = report["failed"] or int(failed)
    report["changed_paths_count"] = len(changed_paths)
    report["changed_paths"] = changed_paths
    report["change_set_basis"] = change_set_basis
    json_path, md_path = _write_reports(report, report_dir, source_id)
    if snapshot:
        shutil.rmtree(snapshot.parent, ignore_errors=True)
    print(f"REPORT_JSON: {json_path}")
    print(f"REPORT_MARKDOWN: {md_path}")
    print("QUALIFICATION_LEVEL: " + report["qualification_level"])
    print("MISSING_GATES: " + ("; ".join(missing_gates) if missing_gates else "none"))
    return 0 if not failed and not any(g.get("status") in {
        "FAIL", "INCOMPLETE", "NOT RUN"}
                                       for g in reporter.gates) else 1


if __name__ == "__main__":
    raise SystemExit(main())
