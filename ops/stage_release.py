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
        "source_identity": args.source_identity or "",
        "gateway_wheel_sha256": sha256_file(wheel),
        "runaway_guard_wheel_sha256": sha256_file(guard_wheel),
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
