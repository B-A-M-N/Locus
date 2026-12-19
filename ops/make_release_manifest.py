#!/usr/bin/env python3
"""Generate the DETACHED release attestation for a frozen candidate.

A release attestation names a candidate that is ALREADY COMMITTED: the
commit id, the commit's tree digest, and one record per path the commit
contains with the digest, mode, and object id the commit actually
stores.

WHY IT IS DETACHED
------------------
A manifest that lives INSIDE the tree it describes cannot name its own
commit: committing the manifest changes the commit, which changes the
manifest. So the attestation is written OUTSIDE the Git tree and names
a commit that already exists.

That is why the candidate commit must be given EXPLICITLY. The
generator does not guess: it attests the commit it is told to attest,
and it refuses to attest a tree that still has uncommitted work, because
a candidate with uncommitted changes is not frozen and has no single
identity.

Build artifacts are EXCLUDED (Go build caches, Python bytecode): they
are not candidate source. They are excluded from the RECORD SET, so the
attestation's records are exactly the commit's tree -- which is what
makes the completeness check meaningful.

EVIDENCE
--------
An attestation may also carry EVIDENCE: measurements taken while the
candidate was being qualified. The capacity inspector's report is
collected with ``ops/capacity_qualification.py``, which qualifies the
inspector against the REAL Go sidecar on private paths and writes the
report as a detached evidence file.

The evidence is NOT part of the attestation's identity: it is a
measurement with its own timestamps, so two attestations of one commit
legitimately carry different evidence. Each evidence item carries its
OWN digest, which the verifier recomputes, so excluding the evidence
from the identity does not leave it unchecked.

Usage:

    python3 ops/make_release_manifest.py --commit <sha> \\
        --output /path/outside/the/tree/attestation.json
    python3 ops/make_release_manifest.py --commit <sha> \\
        --capacity-evidence /path/evidence.json
    python3 ops/verify_release_manifest.py /path/attestation.json \\
        --expect-commit <sha>
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import release_manifest_lib as rmlib  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

#: The DEFAULT attestation location. It is OUTSIDE the Git tree on
#: purpose, and it is git-ignored, so a regenerated attestation never
#: dirties the candidate it describes.
DEFAULT_OUTPUT = os.path.join(ROOT, ".qualification", "release-attestation.json")


#: Directories that hold BUILD ARTIFACTS, not candidate source.
#:
#: These are matched by BASENAME anywhere in the tree, and by PATH
#: PREFIX as well: a Go build cache directory can appear at the
#: repository root OR inside a module (the Go tool creates
#: ``.gocache-unit-test/`` wherever the test binary runs), and a
#: name-only check at the top level would let the nested one through.
SKIP_DIRS = {"__pycache__", ".gocache-unit-test", ".gocache-work",
             ".pytest_cache", ".mypy_cache", ".ruff_cache"}


def _is_build_artifact(rel_path: str) -> bool:
    """True when a path is a build artifact rather than candidate source.

    Matched by basename anywhere in the tree AND by path prefix, so a Go
    build cache created inside a module is excluded too.
    """
    parts = rel_path.replace("\\", "/").split("/")
    return any(part in SKIP_DIRS for part in parts[:-1])


def _dirty_paths(repo: str) -> list:
    """The paths that differ from the commit, EXCLUDING build artifacts.

    A candidate with uncommitted work is not frozen, so the generator
    refuses it rather than attesting a tree that does not exist.

    Build artifacts are excluded because they are not candidate source:
    the Go tool creates a cache directory wherever a test binary runs,
    and Python writes bytecode beside the sources. Both are regenerated
    by any command, so treating them as uncommitted WORK would make a
    frozen candidate impossible to attest.
    """
    out = subprocess.run(
        ["git", "-C", repo, "status", "--porcelain=v1", "-z"],
        capture_output=True, check=True).stdout
    parts = out.split(b"\0")
    dirty = []
    index = 0
    while index < len(parts):
        raw = parts[index]
        index += 1
        if not raw:
            continue
        text = raw.decode("utf-8", "replace")
        status = text[:2].strip() or "?"
        path = text[3:].strip().strip('"')
        if status[0] in ("R", "C"):
            # A rename or copy names the ORIGINAL path in the next
            # NUL-separated field.
            index += 1
        if _is_build_artifact(path):
            continue
        dirty.append((status, path))
    return dirty


def _load_evidence(path: str) -> list:
    """Read a detached evidence file and return its evidence items.

    The file is the document ``ops/capacity_qualification.py`` writes:
    a schema marker and a list of evidence items. Every item is checked
    here, so an attestation never carries evidence that does not hold
    together.
    """
    with open(path, "r", encoding="utf-8") as handle:
        document = json.load(handle)
    if not isinstance(document, dict):
        raise ValueError("the evidence file is not an object")
    schema = str(document.get("schema") or "")
    if schema != rmlib.EVIDENCE_SCHEMA:
        raise ValueError(
            "unusable evidence schema: %r (expected %r)"
            % (schema, rmlib.EVIDENCE_SCHEMA))
    items = document.get("evidence")
    if not isinstance(items, list) or not items:
        raise ValueError("the evidence file names no evidence")
    return items


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate a detached release attestation for a commit.")
    parser.add_argument(
        "--commit", required=True,
        help="the candidate commit to attest (the full SHA, or a ref "
             "that resolves to one)")
    parser.add_argument(
        "--output", default=DEFAULT_OUTPUT,
        help="where to write the attestation (default: %s)"
             % os.path.relpath(DEFAULT_OUTPUT, ROOT))
    parser.add_argument(
        "--repo", default=ROOT,
        help="the repository to attest (default: this checkout)")
    parser.add_argument(
        "--allow-dirty", action="store_true",
        help="attest the commit even when the working tree has "
             "uncommitted changes (the attestation still describes the "
             "COMMIT, not the working tree)")
    parser.add_argument(
        "--capacity-evidence", default=None,
        help="a detached evidence file to record with the attestation "
             "(the capacity inspector's report, collected by "
             "ops/capacity_qualification.py)")
    args = parser.parse_args(argv)

    repo = os.path.abspath(args.repo)
    try:
        commit = rmlib.resolve_commit(repo, args.commit)
    except rmlib.GitError as exc:
        print("cannot attest: %s" % exc)
        return 2

    dirty = _dirty_paths(repo)
    if dirty and not args.allow_dirty:
        print("cannot attest: the working tree has uncommitted changes:")
        for status, path in dirty[:20]:
            print("  %s %s" % (status, path))
        if len(dirty) > 20:
            print("  ... and %d more" % (len(dirty) - 20))
        print("A candidate with uncommitted work is not frozen. Commit it, "
              "or pass --allow-dirty to attest the commit anyway.")
        return 2

    try:
        attestation = rmlib.build_attestation(repo, commit)
    except rmlib.GitError as exc:
        print("cannot attest: %s" % exc)
        return 2

    if args.capacity_evidence:
        try:
            items = _load_evidence(args.capacity_evidence)
            for item in items:
                problems = rmlib.evidence_problems(item, repo, commit)
                if problems:
                    raise ValueError("; ".join(problems))
        except (OSError, ValueError) as exc:
            print("cannot attest: %s" % exc)
            return 2
        attestation["evidence"] = items

    attestation["created_unix"] = int(time.time())
    # The identity is computed over the SUBSTANTIVE data only, so
    # neither the timestamp nor the measurement changes it.
    attestation["attestation_id"] = rmlib.attestation_identity(attestation)

    output = os.path.abspath(args.output)
    rmlib.write_attestation(output, attestation)

    print("attestation: %s" % output)
    print("subject: %s" % attestation["subject"])
    print("git tree: %s" % attestation["git_tree"])
    print("records: %d" % attestation["record_count"])
    if attestation.get("evidence"):
        print("evidence: %d item(s)" % len(attestation["evidence"]))
        for item in attestation["evidence"]:
            print("  %s  digest: %s" % (item.get("kind", "?"),
                                        item.get("digest", "?")))
    print("attestation id: %s" % attestation["attestation_id"])
    if dirty:
        print("NOTE: %d uncommitted path(s) were present; the attestation "
              "describes the COMMIT, not the working tree." % len(dirty))
    return 0


if __name__ == "__main__":
    sys.exit(main())
