"""Immutable gateway release staging primitives shared by deployment flows."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Callable

from gateway.control.active_release import (
    CLI_PROTOCOL_VERSION,
    SUPPORTED_CLI_PROTOCOL_VERSIONS,
)


RELEASE_MANIFEST_NAME = "release_manifest.json"
_APPLICATION_RELEASE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_REQUIRED_APPLICATION_FILES = (
    "locus_gateway.py",
    "ops/launch_locus.py",
    "ops/systemd/locus-gateway@.service",
    "ops/systemd/locus-dashboard@.service",
    "ops/migrate_client_api_keys.py",
    "ops/migrate_locus_state.py",
    "gateway/dashboard.html",
    "gateway/dashboard.css",
    "gateway/dashboard.js",
)


class ReleaseStagingError(ValueError):
    """A bounded staging failure safe for an operator-facing CLI."""

    def __init__(self, phase: str, message: str):
        super().__init__(message)
        self.phase = phase


def _validate_application_release_id(release_id: str) -> str:
    """Require a release ID that is one safe systemd/path component."""
    if (not isinstance(release_id, str)
            or not _APPLICATION_RELEASE_ID.fullmatch(release_id)
            or release_id in {".", ".."}):
        raise ReleaseStagingError(
            "release qualification rejected",
            "release ID must be a safe application path component")
    return release_id


def verify_application_release_layout(root: Path) -> None:
    """Require the actual gateway, dashboard and migration entry assets.

    A staged application is used by the system-scope gateway and dashboard
    units. Source identity alone is insufficient if the exported tree is
    incomplete, so fail before building its venv or writing a manifest.
    """
    root = Path(root)
    missing = []
    for relative in _REQUIRED_APPLICATION_FILES:
        path = root / relative
        try:
            info = path.lstat()
        except OSError:
            missing.append(relative)
            continue
        if path.is_symlink() or not path.is_file():
            missing.append(relative)
    if missing:
        raise ReleaseStagingError(
            "application layout rejected",
            "required application artifacts are missing or unsafe: "
            + ", ".join(missing))


def _run_default(args, cwd=None, env=None):
    return subprocess.run(
        args, cwd=str(cwd) if cwd else None, check=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)


def _safe_staging_environment() -> dict[str, str]:
    allowed = {
        "PATH", "LANG", "LC_ALL", "LC_CTYPE", "TMPDIR", "TEMP", "TMP",
        "SYSTEMROOT", "WINDIR", "PATHEXT",
    }
    env = {key: value for key, value in os.environ.items()
           if key.upper() in allowed}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def _under(path: Path, parent: Path) -> bool:
    try:
        Path(path).resolve().relative_to(Path(parent).resolve())
        return True
    except ValueError:
        return False


def _protected_home_roots() -> tuple[Path, ...]:
    roots = {Path.home(), Path("/home"), Path("/root"), Path("/run/user")}
    return tuple(root.resolve() for root in roots)


def service_python_executable(requested: str | os.PathLike[str] | None = None,
                              *, run: Callable = _run_default) -> str:
    """Select Python whose executable and base runtime survive ProtectHome."""
    roots = _protected_home_roots()
    if requested:
        raw = os.fspath(requested)
        located = raw if os.path.isabs(raw) else shutil.which(raw)
        candidates = [Path(located)] if located else []
    else:
        candidates = [
            Path(getattr(sys, "_base_executable", "") or sys.executable),
            Path("/usr/bin/python3"),
            Path("/usr/local/bin/python3"),
        ]

    probe = (
        "import json,sys; print(json.dumps({"
        "'version': list(sys.version_info[:3]),"
        "'base_executable': getattr(sys,'_base_executable',sys.executable),"
        "'base_prefix': sys.base_prefix}))"
    )
    for candidate in candidates:
        try:
            resolved = candidate.expanduser().resolve(strict=True)
        except (OSError, RuntimeError):
            continue
        if (not resolved.is_file() or not os.access(resolved, os.X_OK)
                or any(_under(resolved, root) for root in roots)):
            continue
        try:
            result = run([str(resolved), "-c", probe],
                         env=_safe_staging_environment())
            info = json.loads(result.stdout.strip())
            base_executable = Path(info["base_executable"]).resolve()
            base_prefix = Path(info["base_prefix"]).resolve()
            version = tuple(int(part) for part in info["version"][:2])
        except (OSError, ValueError, KeyError, TypeError,
                subprocess.CalledProcessError):
            continue
        if (version < (3, 9)
                or any(_under(base_executable, root) for root in roots)
                or any(_under(base_prefix, root) for root in roots)):
            continue
        return str(resolved)

    if requested:
        raise ReleaseStagingError(
            "runtime interpreter rejected",
            "requested Python must be executable, Python 3.9+, and outside protected home paths")
    raise ReleaseStagingError(
        "runtime interpreter unavailable",
        "no Python 3.9+ runtime is accessible outside protected home paths; pass --python")


def code_identity(root: Path) -> str:
    """Compute the same deterministic code digest the runtime reports."""
    return _candidate_python(
        root,
        "from gateway.runtime.deployment_identity import startup_build_identity; "
        "_commit, digest = startup_build_identity(); print(digest)")


def _candidate_python(root: Path, source: str) -> str:
    """Run candidate code with its tree first and operator env removed."""
    root = Path(root).resolve()
    script = (
        "import sys; sys.path.insert(0, %r);\n" % str(root)
    ) + source
    env = _safe_staging_environment()
    env["PYTHONPATH"] = str(root)
    result = subprocess.run(
        [sys.executable, "-c", script], check=True, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, timeout=120, env=env)
    return result.stdout.strip()


def deployed_artifact_inventory(root: Path, source_commit: str = "",
                                *, repo: Path | None = None) -> dict:
    """Inventory deployed assets with the algorithm shipped in the candidate.

    ``repo`` remains accepted for compatibility, but importing its module
    in-process can reuse a cached ``gateway`` from the active release. The
    staged candidate is authoritative, so its own implementation runs in an
    isolated interpreter rooted at ``root``.
    """
    del repo
    root = Path(root).resolve()
    source = (
        "import json; from gateway.runtime.deployment_identity import "
        "artifact_digest, deployed_artifacts; "
        "root=%r; commit=%r; inventory=deployed_artifacts(root); "
        "files=[{'path': path, 'sha256': digest} for path,digest "
        "in sorted(inventory.items())]; "
        "print(json.dumps({'files':files, 'artifact_identity': "
        "artifact_digest(inventory, source_commit=commit)}))"
    ) % (str(root), source_commit)
    try:
        result = json.loads(_candidate_python(root, source))
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        raise ValueError("candidate artifact identity could not be computed") from exc
    if (not isinstance(result, dict) or not isinstance(result.get("files"), list)
            or not isinstance(result.get("artifact_identity"), str)
            or not result["artifact_identity"]):
        raise ValueError("candidate artifact identity output is malformed")
    return result


def verify_staged_release_identity(root: Path) -> dict:
    """Verify the written manifest using the candidate's own runtime code."""
    root = Path(root).resolve()
    source = (
        "import json; from gateway.runtime.deployment_identity import "
        "verified_release_identity; "
        "print(json.dumps(verified_release_identity(%r)))" % str(root)
    )
    try:
        result = json.loads(_candidate_python(root, source))
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        raise ValueError("candidate release identity could not be verified") from exc
    if not isinstance(result, dict) or not result:
        raise ValueError("candidate release manifest did not verify")
    return result


def commit_source_identity(commit: str, repo: Path) -> str:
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
                part in excluded for part in PurePosixPath(path).parts):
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


def stage_source(commit: str, destination: Path, *, repo: Path,
                 run: Callable = _run_default) -> None:
    """Export the exact committed tree into an empty release directory."""
    run(["git", "-C", str(repo), "rev-parse", "--verify", commit + "^{commit}"])
    archive = subprocess.run(
        ["git", "-C", str(repo), "archive", "--format=tar", commit],
        check=True, stdout=subprocess.PIPE)
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        tar_path = Path(tmp) / "source.tar"
        tar_path.write_bytes(archive.stdout)
        run(["tar", "-xf", str(tar_path), "-C", str(destination)])


def install_wheels(destination: Path, wheel: Path, guard_wheel: Path,
                   *, python_executable: str | os.PathLike[str] | None = None,
                   run: Callable = _run_default) -> Path:
    """Create the release venv and install the already-qualified wheels."""
    venv = destination / "venv"
    service_python = service_python_executable(python_executable, run=run)
    run([service_python, "-m", "venv", str(venv)])
    python = venv / "bin" / "python"
    if not python.exists():
        python = venv / "Scripts" / "python.exe"
    run([str(python), "-m", "pip", "install", "--quiet",
         "--no-index", "--disable-pip-version-check",
         str(guard_wheel), str(wheel)])
    return venv


def verify_release_console_scripts(destination: Path,
                                  *, run: Callable = _run_default) -> tuple[str, ...]:
    """Verify staged entry points and import isolation in the candidate venv."""
    scripts = destination / "venv" / "bin"
    python = scripts / "python"
    entry_points = (scripts / "locus", scripts / "locus-dashboard")
    if not python.is_file() or not all(path.is_file() and os.access(path, os.X_OK)
                                       for path in entry_points):
        raise ValueError("staged release is missing executable venv console scripts")
    env = _safe_staging_environment()
    env["PATH"] = str(scripts) + os.pathsep + env.get("PATH", "")
    with tempfile.TemporaryDirectory(prefix="locus-release-entrypoints-") as cwd:
        for entry in entry_points:
            run([str(entry), "--help"], cwd=cwd, env=env)
        code = (
            "import pathlib,sys,gateway; "
            "origin=pathlib.Path(gateway.__file__).resolve(); "
            "venv=pathlib.Path(sys.prefix).resolve(); "
            "assert venv in origin.parents, (origin,venv); print(origin)"
        )
        run([str(python), "-c", code], cwd=cwd, env=env)
    return tuple(path.name for path in entry_points)


def stage_qualified_release(
    commit: str,
    destination: Path,
    wheel: Path,
    guard_wheel: Path,
    qualification_pair: Path,
    *,
    repo: Path,
    release_id: str = "",
    source_identity: str = "",
    skip_venv: bool = False,
    python_executable: str | os.PathLike[str] | None = None,
    run: Callable | None = None,
    load_pair: Callable | None = None,
    validate_pair: Callable | None = None,
    source_identity_for_commit: Callable | None = None,
    stage_source_fn: Callable | None = None,
    code_identity_fn: Callable | None = None,
    install_wheels_fn: Callable | None = None,
    verify_console_scripts_fn: Callable | None = None,
    artifact_inventory_fn: Callable | None = None,
    verify_release_identity_fn: Callable | None = None,
) -> dict:
    """Build an inert release from one promoted, verified qualification pair.

    This package-owned workflow is shared by compatibility scripts and the
    installed operator CLI. It performs local staging only; service activation
    belongs to the deployment transaction adapter.
    """
    from gateway.deployment.preflight import (
        load_promoted_pair as default_load_pair,
        validate_qualification_pair as default_validate_pair,
    )

    repo = Path(repo).resolve()
    destination = Path(destination).expanduser().resolve()
    wheel = Path(wheel).expanduser().resolve()
    guard_wheel = Path(guard_wheel).expanduser().resolve()
    pair_path = Path(qualification_pair).expanduser().resolve()
    runner = run or _run_default
    load_pair = load_pair or default_load_pair
    validate_pair = validate_pair or default_validate_pair
    source_identity_for_commit = source_identity_for_commit or (
        lambda value: commit_source_identity(value, repo))
    stage_source_fn = stage_source_fn or (
        lambda value, target: stage_source(value, target, repo=repo, run=runner))
    code_identity_fn = code_identity_fn or code_identity
    install_wheels_fn = install_wheels_fn or (
        lambda target, gateway_wheel, runaway_wheel: install_wheels(
            target, gateway_wheel, runaway_wheel,
            python_executable=python_executable, run=runner))
    verify_console_scripts_fn = verify_console_scripts_fn or (
        lambda target: verify_release_console_scripts(target, run=runner))
    artifact_inventory_fn = artifact_inventory_fn or (
        lambda target, source_commit: deployed_artifact_inventory(
            target, source_commit, repo=repo))
    verify_release_identity_fn = verify_release_identity_fn or verify_staged_release_identity

    canonical_commit = runner([
        "git", "-C", str(repo), "rev-parse", str(commit) + "^{commit}",
    ]).stdout.strip()
    for label, path in (("wheel", wheel), ("guard wheel", guard_wheel)):
        if not path.is_file():
            raise ReleaseStagingError("staging", f"{label} is not available")

    try:
        candidate_path, endurance_path, pointer = load_pair(pair_path)
        qualified_identity = pointer.get("source_identity", "")
        if source_identity and source_identity != qualified_identity:
            raise ValueError("requested source identity differs from promoted qualification")
        validated = validate_pair(
            candidate_path, endurance_path, canonical_commit, qualified_identity,
            wheel, guard_wheel)
        if source_identity_for_commit(canonical_commit) != validated["source_identity"]:
            raise ValueError("qualified source identity differs from committed release tree")
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        raise ReleaseStagingError("release qualification rejected", str(exc)) from exc

    effective_release_id = _validate_application_release_id(
        release_id or f"locus-{canonical_commit[:12]}")

    if destination.exists() and any(destination.iterdir()):
        raise ReleaseStagingError("staging", "release directory is not empty")

    try:
        stage_source_fn(canonical_commit, destination)
        verify_application_release_layout(destination)
        # Preserve the hash-verified wheel artifacts inside the staged bundle
        # so final-path installation (LOC-R01 / LOC-R11) can construct a fresh
        # non-relocated venv at /usr/local/share/locus/applications/<id>/venv.
        wheels_dir = destination / "wheels"
        wheels_dir.mkdir(mode=0o755, exist_ok=True)
        shutil.copyfile(wheel, wheels_dir / wheel.name)
        shutil.copyfile(guard_wheel, wheels_dir / guard_wheel.name)
        code = code_identity_fn(destination)
        console_scripts = ()
        if not skip_venv:
            install_wheels_fn(destination, wheel, guard_wheel)
            console_scripts = verify_console_scripts_fn(destination)

        manifest = {
            "schema_version": 1,
            "source_commit": canonical_commit,
            "release_id": effective_release_id,
            "code_identity": code,
            "source_identity": validated["source_identity"],
            "gateway_wheel_sha256": validated["gateway_wheel_sha256"],
            "runaway_guard_wheel_sha256": validated["runaway_guard_wheel_sha256"],
            "console_scripts_verified": bool(console_scripts),
            "console_scripts": list(console_scripts),
            "cli_protocol_version": CLI_PROTOCOL_VERSION,
            "supported_cli_protocol_versions": list(SUPPORTED_CLI_PROTOCOL_VERSIONS),
        }
        artifacts = artifact_inventory_fn(destination, canonical_commit)
        manifest["files"] = artifacts["files"]
        manifest["artifact_identity"] = artifacts["artifact_identity"]
        manifest_path = destination / RELEASE_MANIFEST_NAME
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n",
                                 encoding="utf-8")
        os.chmod(manifest_path, 0o644)
        if not skip_venv:
            verified = verify_release_identity_fn(destination)
            if any(verified.get(field) != expected for field, expected in (
                    ("release_id", effective_release_id),
                    ("source_commit", canonical_commit),
                    ("artifact_identity", manifest["artifact_identity"]))):
                raise ValueError("candidate release manifest identity changed during verification")
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        raise ReleaseStagingError("staging", str(exc)) from exc
    return manifest
