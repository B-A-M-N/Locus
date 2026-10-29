#!/usr/bin/env python3
"""Build a reproducible wheel for the runaway_guard source dependency.

runaway_guard is a shared local project.  It has no published distribution
and no build manifest of its own, so the ordinary tooling cannot produce a
pip-installable copy from a checkout.  That is why the gateway used to find
it only through a sibling-directory heuristic, which is a fragile deployment
contract.

This script builds a pure-python wheel directly from a checkout that is
pinned to a known commit.  The deployment contract becomes "install this
wheel" and gateway/guard.py then discovers the installed distribution.

The wheel is a deterministic function of the source tree: entries are sorted,
timestamps are fixed, and the RECORD carries the content hashes.  Building
the same checkout twice produces byte-identical wheels.

Usage
    python3 ops/build_runaway_guard_wheel.py --source <checkout> \
        --commit <sha> --outdir dist

The --commit pin is optional but strongly recommended.  When it is given the
checkout HEAD must match it, so the wheel cannot be built from a tree that
drifted away from the recorded dependency state.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile

#: Fixed timestamp for every zip entry: 1980-01-01T00:00:00Z, the earliest
#: value the zip format can represent.  A fixed timestamp is what makes two
#: builds of the same tree byte-identical.
ZIP_EPOCH = (1980, 1, 1, 0, 0, 0)

#: Package name and import name of the source dependency.
PACKAGE = "runaway_guard"
DISTRIBUTION = "runaway_guard"

#: Bytecode and VCS metadata never belong in a wheel.
EXCLUDED_DIR_NAMES = frozenset({"__pycache__", ".git", ".hg", ".svn", ".mypy_cache",
                                ".pytest_cache", ".ruff_cache"})
EXCLUDED_SUFFIXES = (".pyc", ".pyo", ".pyd")

#: Version of the zip container format written into the WHEEL metadata.
WHEEL_VERSION = "1.0"


def _fail(message):
    raise SystemExit("build_runaway_guard_wheel: " + message)


def discover_version(package_dir):
    """Read __version__ out of the package __init__ module.

    Falls back to 0.0.0 only when the module does not declare one; a wheel
    without a version is not installable in a reproducible way.
    """
    init = os.path.join(package_dir, "__init__.py")
    if not os.path.isfile(init):
        _fail("no __init__.py found in " + package_dir)
    text = io.open(init, encoding="utf-8", errors="replace").read()
    match = re.search(r"^__version__\s*=\s*[\"\']([^\"\']+)[\"\']", text, re.M)
    if match is None:
        _fail("no __version__ assignment found in " + init)
    return match.group(1)


def head_commit(source):
    """Return the HEAD commit of the checkout, or None when it is not a git tree."""
    try:
        result = subprocess.run(
            ["git", "-C", source, "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=60,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    return result.stdout.strip() or None


def collect_files(package_dir):
    """Return the sorted relative paths of the files that belong in the wheel."""
    collected = []
    for current, dirnames, filenames in os.walk(package_dir):
        dirnames[:] = sorted(d for d in dirnames if d not in EXCLUDED_DIR_NAMES)
        for filename in sorted(filenames):
            if filename.endswith(EXCLUDED_SUFFIXES):
                continue
            absolute = os.path.join(current, filename)
            relative = os.path.relpath(absolute, package_dir)
            collected.append((relative.replace(os.sep, "/"), absolute))
    collected.sort(key=lambda item: item[0])
    return collected


def _record_hash(data):
    digest = hashlib.sha256(data).digest()
    encoded = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return "sha256=" + encoded


def build_wheel(source, outdir, version=None, commit=None, require_commit=False,
                allow_unverifiable_commit=False):
    """Build the wheel and return (path, sha256_hex)."""
    source = os.path.abspath(source)
    if not os.path.isdir(source):
        _fail("source directory not found: " + source)
    package_dir = os.path.join(source, PACKAGE)
    if not os.path.isdir(package_dir):
        _fail("source checkout has no " + PACKAGE + " package directory: " + source)

    if commit:
        actual = head_commit(source)
        if actual is None:
            # A pin that cannot be verified is not a pin.  Producing an
            # unverified wheel while the operator believes it is pinned is
            # worse than refusing, so this fails closed unless the escape
            # hatch is used explicitly.
            if not allow_unverifiable_commit:
                _fail("cannot read the HEAD commit of " + source +
                      "; the pinned commit " + commit +
                      " cannot be verified.  Pass --allow-unverifiable-commit"
                      " to build from a tree that is not a git checkout.")
        elif actual != commit:
            _fail("checkout HEAD " + actual + " does not match the pinned commit " +
                  commit + "; refusing to build an unpinned wheel")
    elif require_commit:
        _fail("a --commit pin is required")

    if version is None:
        version = discover_version(package_dir)

    dist_info = DISTRIBUTION + "-" + version + ".dist-info"
    wheel_name = DISTRIBUTION + "-" + version + "-py3-none-any.whl"
    os.makedirs(outdir, exist_ok=True)
    wheel_path = os.path.join(outdir, wheel_name)

    metadata = (
        "Metadata-Version: 2.1\n"
        "Name: " + DISTRIBUTION + "\n"
        "Version: " + version + "\n"
        "Summary: Reusable runaway-generation guard shared by inference gateways.\n"
        "Requires-Python: >=3.9\n"
    )
    if commit:
        metadata += "Description-Content-Type: text/plain\n"
        metadata += "Source-Commit: " + commit + "\n"
    wheel_metadata = (
        "Wheel-Version: " + WHEEL_VERSION + "\n"
        "Generator: fi-gateway-release build_runaway_guard_wheel\n"
        "Root-Is-Purelib: true\n"
        "Tag: py3-none-any\n"
    )

    entries = []
    for relative, absolute in collect_files(package_dir):
        with open(absolute, "rb") as handle:
            entries.append((PACKAGE + "/" + relative, handle.read()))
    entries.append((dist_info + "/METADATA", metadata.encode("utf-8")))
    entries.append((dist_info + "/WHEEL", wheel_metadata.encode("utf-8")))

    record_lines = []
    for arcname, data in entries:
        record_lines.append(arcname + "," + _record_hash(data) + "," + str(len(data)))
    record_lines.append(dist_info + "/RECORD,,")
    entries.append((dist_info + "/RECORD", ("\n".join(record_lines) + "\n").encode("utf-8")))
    entries.sort(key=lambda item: item[0])

    temporary = wheel_path + ".tmp"
    with zipfile.ZipFile(temporary, "w", zipfile.ZIP_DEFLATED) as archive:
        for arcname, data in entries:
            info = zipfile.ZipInfo(arcname, date_time=ZIP_EPOCH)
            info.external_attr = (0o644 & 0xFFFF) << 16
            info.create_system = 3
            archive.writestr(info, data)
    os.replace(temporary, wheel_path)

    with open(wheel_path, "rb") as handle:
        digest = hashlib.sha256(handle.read()).hexdigest()
    return wheel_path, digest


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Build a reproducible wheel for the runaway_guard source dependency.")
    parser.add_argument("--source", required=True,
                        help="path to the runaway_guard checkout")
    parser.add_argument("--outdir", default="dist",
                        help="directory that receives the wheel")
    parser.add_argument("--commit", default="",
                        help="commit the checkout must be pinned to")
    parser.add_argument("--version", default="",
                        help="override the version read from the package")
    parser.add_argument("--require-commit", action="store_true",
                        help="fail when no commit pin is supplied")
    parser.add_argument("--allow-unverifiable-commit", action="store_true",
                        help="build even when the checkout HEAD cannot be read")
    args = parser.parse_args(argv)

    path, digest = build_wheel(
        args.source,
        args.outdir,
        version=args.version or None,
        commit=args.commit or None,
        require_commit=args.require_commit,
        allow_unverifiable_commit=args.allow_unverifiable_commit,
    )
    print(path)
    print("sha256:" + digest)
    return 0


if __name__ == "__main__":
    sys.exit(main())
