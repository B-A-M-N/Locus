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
import json
import os
import pathlib
import subprocess
import sys

# This is a documented standalone entry point (`python3 ops/stage_release.py`),
# so make the checkout importable even when Python starts with `ops/` as
# `sys.path[0]` and the caller has no `PYTHONPATH` set.
REPO = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from gateway.deployment.preflight import (
    QUALIFICATION_GATESETS,
    load_promoted_pair,
    sha256_file,
    validate_qualification_pair,
)
from gateway.deployment import staging as _staging

MANIFEST_NAME = _staging.RELEASE_MANIFEST_NAME


def _run(args, cwd=None, env=None):
    return subprocess.run(
        args, cwd=str(cwd) if cwd else None, check=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)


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
    return _staging.code_identity(root)


def deployed_artifact_inventory(root: pathlib.Path,
                                source_commit: str = "") -> dict:
    """Inventory and identify the staged bundle with the candidate's code.

    The isolated subprocess avoids reusing an active-release module cached
    by this compatibility script. The commit is an input to the versioned
    identity, so edits to the release subject change the digest.
    """
    return _staging.deployed_artifact_inventory(
        root, source_commit, repo=REPO)


def commit_source_identity(commit: str, repo: pathlib.Path = REPO) -> str:
    """Compute the qualification source digest from committed Git blobs."""
    return _staging.commit_source_identity(commit, repo)


def stage_source(commit: str, destination: pathlib.Path) -> None:
    """Export the exact committed tree into the release directory."""
    _staging.stage_source(commit, destination, repo=REPO, run=_run)


def install_wheels(destination: pathlib.Path, wheel: pathlib.Path,
                    guard_wheel: pathlib.Path,
                    python_executable: str = "") -> pathlib.Path:
    """Create the release venv and install the qualified wheels."""
    return _staging.install_wheels(
        destination, wheel, guard_wheel,
        python_executable=python_executable or None, run=_run)


def verify_release_console_scripts(destination: pathlib.Path) -> tuple[str, ...]:
    """Verify staged entry points run from the candidate's isolated venv."""
    return _staging.verify_release_console_scripts(destination, run=_run)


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
    parser.add_argument(
        "--python", default="",
        help=("Python used to build the release venv. By default, select a "
              "Python 3.9+ whose executable and base prefix are accessible "
              "outside protected home paths."))
    parser.add_argument("--source-identity", default="",
                        help="Qualification source identity to record.")
    parser.add_argument(
        "--qualification-pair",
        default=str(REPO / ".qualification" / "reports" / "latest-qualification.json"),
        help="Atomically promoted candidate/endurance pair (default: latest).")
    parser.add_argument("--skip-venv", action="store_true",
                        help="Stage the source tree and manifest only.")
    args = parser.parse_args()

    try:
        manifest = _staging.stage_qualified_release(
            args.commit, args.out, args.wheel, args.guard_wheel,
            args.qualification_pair, repo=REPO,
            release_id=args.release_id, source_identity=args.source_identity,
            skip_venv=args.skip_venv,
            python_executable=args.python or None, run=_run,
            load_pair=load_promoted_pair,
            validate_pair=validate_qualification_pair,
            source_identity_for_commit=commit_source_identity,
            stage_source_fn=stage_source,
            code_identity_fn=code_identity,
            verify_console_scripts_fn=verify_release_console_scripts,
            artifact_inventory_fn=deployed_artifact_inventory,
            install_wheels_fn=lambda target, gateway_wheel, guard_wheel: install_wheels(
                target, gateway_wheel, guard_wheel, args.python),
        )
    except _staging.ReleaseStagingError as exc:
        print("ERROR: %s: %s" % (exc.phase, exc))
        return 2
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        print("ERROR: release staging failed: %s" % exc)
        return 2

    print(json.dumps(manifest, indent=2))
    print("STAGED RELEASE: %s" % pathlib.Path(args.out).expanduser().resolve())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
