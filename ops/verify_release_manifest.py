#!/usr/bin/env python3
"""Verify a Locus release attestation against the candidate it names.

An attestation is the IMMUTABLE CANDIDATE: a commit id, the commit's
tree digest, and one record per path the commit contains, with the
digest, mode, and object id the commit actually stores.

WHAT MAKES THIS A VERIFICATION
-------------------------------
A verifier that only walks the RECORD LIST proves nothing about the
paths it omits. A manifest naming one valid file and an invented tree
hash passes such a check. So the verifier does not trust the records
alone:

* the EXPECTED COMMIT is required, and the attestation's subject must
  be exactly that commit;
* the subject's tree digest is RECOMPUTED from Git and must match the
  attestation;
* the recorded paths are compared against the COMPLETE
  ``git ls-tree -r`` inventory of the subject's tree -- a path the
  commit contains that the attestation omits is an OMISSION, and a path
  the attestation names that the commit does not contain is an
  UNEXPECTED path;
* duplicate paths, an incorrect record count, wrong file modes, and
  mismatched digests are each rejected on their own.

Every failure is named. The exit status is 0 only when the attestation
qualifies the expected commit.

Usage:

    python3 ops/verify_release_manifest.py /path/attestation.json \\
        --expect-commit <sha>
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import release_manifest_lib as rmlib  # noqa: E402


class Report:
    """The verification's findings."""

    def __init__(self):
        self.problems = []

    def fail(self, message: str) -> None:
        self.problems.append(message)

    @property
    def ok(self) -> bool:
        return not self.problems


def _check_subject(attestation: dict, expected_commit: str, repo: str,
                   report: Report) -> str:
    """Confirm the attestation names the EXPECTED commit, and resolve it."""
    subject = str(attestation.get("subject") or "")
    if not subject:
        report.fail("the attestation names no subject commit")
        return ""
    if not expected_commit:
        report.fail("no expected commit was given")
        return ""
    try:
        resolved_expected = rmlib.resolve_commit(repo, expected_commit)
        resolved_subject = rmlib.resolve_commit(repo, subject)
    except rmlib.GitError as exc:
        report.fail("commit identity could not be resolved: %s" % exc)
        return ""
    if resolved_subject != resolved_expected:
        report.fail(
            "the attestation names commit %s, but %s was expected"
            % (resolved_subject, resolved_expected))
        return ""
    return resolved_subject


def _check_tree(attestation: dict, subject: str, repo: str,
                report: Report) -> str:
    """Recompute the subject's tree digest and compare it."""
    recorded = str(attestation.get("git_tree") or "")
    if not recorded:
        report.fail("the attestation records no tree digest")
        return ""
    try:
        actual = rmlib.commit_tree(repo, subject)
    except rmlib.GitError as exc:
        report.fail("the tree digest could not be recomputed: %s" % exc)
        return ""
    if actual != recorded:
        report.fail(
            "the recorded tree digest %s is not the subject's tree %s"
            % (recorded, actual))
    return actual


def _check_records(attestation: dict, subject: str, repo: str,
                   report: Report) -> None:
    """Compare the recorded paths with the subject's COMPLETE inventory."""
    records = attestation.get("records")
    if not isinstance(records, list) or not records:
        report.fail("the attestation names no records")
        return

    recorded_count = attestation.get("record_count")
    if not isinstance(recorded_count, int):
        report.fail("the attestation records no record_count")
    elif recorded_count != len(records):
        report.fail(
            "the record_count %r does not match the %d records listed"
            % (recorded_count, len(records)))

    # DUPLICATE paths: a path named twice would let one real file be
    # counted twice and another omitted.
    seen = {}
    duplicates = []
    for record in records:
        if not isinstance(record, dict):
            report.fail("a record is not an object")
            continue
        path = str(record.get("path") or "")
        if not path:
            report.fail("a record names no path")
            continue
        if path in seen:
            duplicates.append(path)
        else:
            seen[path] = record
    for path in sorted(set(duplicates)):
        report.fail("the path %r is recorded more than once" % path)

    try:
        inventory = rmlib.tree_inventory(repo, subject)
    except rmlib.GitError as exc:
        report.fail("the subject's tree inventory could not be read: %s" % exc)
        return

    committed = {entry["path"]: entry for entry in inventory}
    recorded_paths = set(seen)

    # COMPLETENESS: every path the commit contains must be named.
    for path in sorted(set(committed) - recorded_paths):
        report.fail("the path %r is in the commit but not in the attestation"
                    % path)
    # NO EXTRANEOUS PATHS: every named path must be in the commit.
    for path in sorted(recorded_paths - set(committed)):
        report.fail("the path %r is in the attestation but not in the commit"
                    % path)

    matched = 0
    for path in sorted(recorded_paths & set(committed)):
        record = seen[path]
        entry = committed[path]
        mode = str(record.get("mode") or "")
        if mode not in rmlib.KNOWN_MODES:
            report.fail("the path %r has an unknown mode %r" % (path, mode))
            continue
        if mode != entry["mode"]:
            report.fail(
                "the path %r has mode %s, but the commit stores it as %s"
                % (path, mode, entry["mode"]))
            continue
        if str(record.get("type") or "") != entry["type"]:
            report.fail(
                "the path %r has type %r, but the commit stores it as %r"
                % (path, record.get("type"), entry["type"]))
            continue
        if record.get("object_id") != entry["object_id"]:
            report.fail(
                "the path %r names object %s, but the commit stores %s"
                % (path, record.get("object_id"), entry["object_id"]))
            continue
        try:
            if entry["mode"] == rmlib.MODE_SUBMODULE:
                digest, size = rmlib.gitlink_sha256(repo, entry["object_id"])
            else:
                digest, size = rmlib.blob_sha256(repo, entry["object_id"])
        except rmlib.GitError as exc:
            report.fail("the content of %r could not be read: %s" % (path, exc))
            continue
        recorded_digest = str(record.get("sha256") or "")
        if recorded_digest != digest:
            report.fail(
                "the path %r records digest %s, but the commit stores %s"
                % (path, recorded_digest, digest))
            continue
        recorded_size = record.get("bytes")
        if type(recorded_size) is not int or recorded_size != size:
            report.fail(
                "the path %r records %r bytes, but the commit stores %d"
                % (path, recorded_size, size))
            continue
        matched += 1
    report.matched = matched


def _check_identity(attestation: dict, report: Report) -> None:
    """Confirm the attestation's own identity digest is self-consistent."""
    recorded = str(attestation.get("attestation_id") or "")
    if not recorded:
        report.fail("the attestation records no attestation_id")
        return
    actual = rmlib.attestation_identity(attestation)
    if actual != recorded:
        report.fail(
            "the recorded attestation_id %s is not the identity of the "
            "recorded data (%s)" % (recorded, actual))


def _check_evidence(attestation: dict, subject: str, repo: str,
                    report: Report, required: bool) -> int:
    """Check the attestation's EVIDENCE, and count what it carries.

    An evidence item is a MEASUREMENT taken while the candidate was
    being qualified, so the verifier does not try to recompute it. It
    checks what it CAN, using the SAME rules the generator refuses to
    record against: the item holds together, it is the kind of evidence
    it claims to be, it was observed at the candidate the attestation
    names, it is the inspector's report, and it carries no secret.
    """
    items = attestation.get("evidence")
    if items is None:
        if required:
            report.fail(
                "the attestation carries no capacity report evidence")
        return 0
    if not isinstance(items, list) or not items:
        report.fail("the attestation's evidence is not a list of items")
        return 0

    capacity_reports = 0
    for item in items:
        problems = rmlib.evidence_problems(item, repo, subject)
        if problems:
            for problem in problems:
                report.fail(problem)
            continue
        if str(item.get("kind") or "") == rmlib.EVIDENCE_KIND_CAPACITY_REPORT:
            capacity_reports += 1
    if required and not capacity_reports:
        report.fail("the attestation carries no capacity report evidence")
    return capacity_reports


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify a release attestation against a candidate commit.")
    parser.add_argument("attestation", help="the attestation file to verify")
    parser.add_argument(
        "--expect-commit", required=True,
        help="the commit the attestation is expected to name")
    parser.add_argument(
        "--repo", default=None,
        help="the repository to verify against (default: the attestation's "
             "own repository)")
    parser.add_argument(
        "--require-capacity-evidence", action="store_true",
        help="reject an attestation that carries no capacity report "
             "evidence")
    args = parser.parse_args(argv)

    try:
        attestation = rmlib.load_attestation(args.attestation)
    except (OSError, ValueError) as exc:
        print("unreadable attestation: %s" % exc)
        return 1
    if not isinstance(attestation, dict):
        print("unreadable attestation: the file is not an object")
        return 1

    repo = args.repo
    if repo is None:
        # A DETACHED attestation lives outside the tree it describes, so
        # its own directory names no repository. The nearest ancestor
        # holding a .git entry is the repository it qualifies.
        repo = rmlib.find_repository(
            os.path.dirname(os.path.abspath(args.attestation)))
        if not repo:
            print("no repository could be resolved for the attestation; "
                  "pass --repo")
            return 1

    schema = str(attestation.get("schema") or "")
    if schema != rmlib.SCHEMA:
        print("unusable attestation schema: %r (expected %r)"
              % (schema, rmlib.SCHEMA))
        return 1

    report = Report()
    report.matched = 0
    subject = _check_subject(attestation, args.expect_commit, repo, report)
    if subject:
        _check_tree(attestation, subject, repo, report)
        _check_records(attestation, subject, repo, report)
    _check_identity(attestation, report)
    capacity_reports = 0
    if subject:
        capacity_reports = _check_evidence(
            attestation, subject, repo, report,
            required=args.require_capacity_evidence)

    print("attestation: %s" % args.attestation)
    print("subject: %s" % attestation.get("subject", "?"))
    print("expected commit: %s" % args.expect_commit)
    print("git tree: %s" % attestation.get("git_tree", "?"))
    print("records: %s  matched: %d  problems: %d"
          % (attestation.get("record_count", "?"), report.matched,
             len(report.problems)))
    if attestation.get("evidence"):
        print("evidence: %d item(s), capacity reports: %d"
              % (len(attestation["evidence"]), capacity_reports))
    else:
        print("evidence: none")
    for problem in report.problems:
        print("FAIL: %s" % problem)
    if report.ok:
        print("OK: the attestation qualifies %s" % subject)
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
