"""The release ATTESTATION must qualify exactly one frozen candidate.

A release attestation names a candidate that is already committed: the
commit id, the commit's tree digest, and one record per path the commit
contains.

THE DEFECT THIS FILE PINS
--------------------------
The attestation used to be a manifest that lived INSIDE the tree it
described, so it could not name its own commit -- committing it changed
the commit, which changed the manifest, so every refresh produced a new
candidate that the previous manifest did not describe.

And the verifier only walked the RECORD LIST. It never compared those
records with the commit's actual contents, so a manifest naming ONE
valid file and an INVENTED tree hash passed verification with exit
status 0. Every path the manifest omitted was unverified, and the
candidate's identity was an unchecked string.

These tests are the negative controls for that defect: each one tampers
with exactly ONE thing and requires a nonzero result.

They use throwaway repositories and detached output files. They never
mutate the frozen candidate.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
OPS = os.path.join(ROOT, "ops")
GENERATOR = os.path.join(OPS, "make_release_manifest.py")
VERIFIER = os.path.join(OPS, "verify_release_manifest.py")
LIBRARY = os.path.join(OPS, "release_manifest_lib.py")


def _git(repo: str, *args: str) -> str:
    return subprocess.run(["git", "-C", repo] + list(args),
                          capture_output=True, text=True,
                          check=True).stdout.strip()


def _candidate_repo(tmp_path, name: str = "repo") -> str:
    """A throwaway repository with a real commit and a mixed file set.

    The file set deliberately includes a REGULAR file, an EXECUTABLE, a
    SYMLINK, and a nested path, so the attestation has to preserve every
    mode the candidate uses.
    """
    work = tmp_path / name
    work.mkdir(parents=True)
    subprocess.run(["git", "-C", str(work), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(work), "config", "user.email",
                    "benevolentjoker@gmail.com"], check=True)
    subprocess.run(["git", "-C", str(work), "config", "user.name",
                    "B-A-M-N"], check=True)
    (work / "ops").mkdir()
    for script in ("make_release_manifest.py", "verify_release_manifest.py",
                   "release_manifest_lib.py"):
        shutil.copy2(os.path.join(OPS, script), str(work / "ops" / script))
    (work / "plain.txt").write_text("plain\n", encoding="utf-8")
    (work / "run.sh").write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
    os.chmod(str(work / "run.sh"), 0o755)
    (work / "target.txt").write_text("target\n", encoding="utf-8")
    os.symlink("target.txt", str(work / "link"))
    (work / "nested").mkdir()
    (work / "nested" / "deep.txt").write_text("deep\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(work), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(work), "commit", "-q", "-m", "c"],
                   check=True)
    return str(work)


def _attest(repo: str, output: str, commit: str = "HEAD") -> dict:
    """Generate an attestation for ``commit`` and return its content."""
    proc = subprocess.run(
        [sys.executable, os.path.join(repo, "ops", "make_release_manifest.py"),
         "--commit", commit, "--output", output, "--repo", repo],
        capture_output=True, text=True, cwd=repo, check=False)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    with open(output, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _verify(repo: str, path: str, expect_commit: str):
    return subprocess.run(
        [sys.executable, os.path.join(repo, "ops", "verify_release_manifest.py"),
         path, "--expect-commit", expect_commit, "--repo", repo],
        capture_output=True, text=True, cwd=repo, check=False)


def _write(path: str, attestation: dict) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(attestation, handle)


# ---- the generator -------------------------------------------------------

def test_the_attestation_names_the_commit_it_was_given(tmp_path):
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    attestation = _attest(repo, out)
    head = _git(repo, "rev-parse", "HEAD")
    assert attestation["subject"] == head, (
        "the attestation must name the commit it attests")
    tree = _git(repo, "rev-parse", "HEAD^{tree}")
    assert attestation["git_tree"] == tree, (
        "the attestation must record the subject's tree digest")


def test_the_attestation_is_detached_from_the_git_tree(tmp_path):
    """The attestation must NOT live inside the tree it describes.

    A manifest inside the tree it describes cannot name its own commit:
    committing it changes the commit, which changes the manifest. So the
    generator writes it outside, and the default location is ignored.
    """
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "detached" / "attestation.json")
    _attest(repo, out)
    assert os.path.exists(out)
    tracked = _git(repo, "ls-tree", "-r", "--name-only", "HEAD")
    assert "detached/attestation.json" not in tracked.splitlines()
    # The generator must not have written into the repository's tree.
    assert not os.path.exists(os.path.join(repo, ".qualification",
                                           "release-attestation.json"))


def test_the_generator_refuses_a_dirty_candidate(tmp_path):
    """A candidate with uncommitted work is not frozen, so it is refused."""
    repo = _candidate_repo(tmp_path)
    (repo := repo) and None
    with open(os.path.join(repo, "plain.txt"), "a", encoding="utf-8") as fh:
        fh.write("uncommitted\n")
    proc = subprocess.run(
        [sys.executable, os.path.join(repo, "ops", "make_release_manifest.py"),
         "--commit", "HEAD", "--output", str(tmp_path / "a.json"),
         "--repo", repo],
        capture_output=True, text=True, cwd=repo, check=False)
    assert proc.returncode != 0, (
        "the generator must refuse to attest a dirty tree:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "not frozen" in proc.stdout


def test_the_generator_is_deterministic_apart_from_the_timestamp(tmp_path):
    """Two attestations of one commit differ ONLY in the timestamp."""
    repo = _candidate_repo(tmp_path)
    first = str(tmp_path / "one.json")
    second = str(tmp_path / "two.json")
    a = _attest(repo, first)
    b = _attest(repo, second)
    a.pop("created_unix", None)
    b.pop("created_unix", None)
    assert a == b, (
        "two attestations of the same commit must carry identical "
        "substantive data")
    assert a["attestation_id"] == b["attestation_id"], (
        "the identity excludes the timestamp, so it must not change")


# ---- the happy path ------------------------------------------------------

def test_the_verifier_accepts_a_faithful_attestation(tmp_path):
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    _attest(repo, out)
    proc = _verify(repo, out, _git(repo, "rev-parse", "HEAD"))
    assert proc.returncode == 0, (
        "the verifier must accept a faithful attestation:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "OK" in proc.stdout
    assert "problems: 0" in proc.stdout


def test_the_attestation_covers_every_path_in_the_commit(tmp_path):
    """Every committed path must be accounted for exactly once."""
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    attestation = _attest(repo, out)
    committed = _git(repo, "ls-tree", "-r", "--name-only", "HEAD").splitlines()
    recorded = [r["path"] for r in attestation["records"]]
    assert sorted(recorded) == sorted(committed), (
        "the attestation must name exactly the commit's paths")
    assert len(recorded) == len(set(recorded)), (
        "no path may be recorded twice")
    assert attestation["record_count"] == len(recorded)


def test_the_attestation_preserves_the_file_modes(tmp_path):
    """A regular file, an executable and a symlink stay distinguishable."""
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    attestation = _attest(repo, out)
    modes = {r["path"]: r["mode"] for r in attestation["records"]}
    assert modes["plain.txt"] == "100644"
    assert modes["run.sh"] == "100755"
    assert modes["link"] == "120000"


def test_a_submodule_is_recorded_as_its_gitlink_commit(tmp_path):
    """A submodule names a commit in ANOTHER repository.

    Its content cannot be read here, so the gitlink commit id IS the
    identity, and the attestation records it verbatim.
    """
    inner = tmp_path / "inner"
    inner.mkdir()
    subprocess.run(["git", "-C", str(inner), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(inner), "config", "user.email",
                    "benevolentjoker@gmail.com"], check=True)
    subprocess.run(["git", "-C", str(inner), "config", "user.name",
                    "B-A-M-N"], check=True)
    (inner / "i.txt").write_text("inner\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(inner), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(inner), "commit", "-q", "-m", "i"],
                   check=True)
    inner_commit = _git(str(inner), "rev-parse", "HEAD")

    repo = _candidate_repo(tmp_path)
    subprocess.run(
        ["git", "-C", repo, "-c", "protocol.file.allow=always",
         "submodule", "add", "-q", str(inner), "sub"],
        capture_output=True, text=True, check=True)
    subprocess.run(["git", "-C", repo, "commit", "-q", "-m", "addsub"],
                   check=True)

    out = str(tmp_path / "attestation.json")
    attestation = _attest(repo, out)
    record = next(r for r in attestation["records"] if r["path"] == "sub")
    assert record["mode"] == "160000", (
        "a submodule must be recorded as a gitlink, not a file")
    assert record["object_id"] == inner_commit, (
        "a submodule must name the commit it points at")
    assert record["sha256"] == inner_commit, (
        "a submodule's identity IS its commit id")

    proc = _verify(repo, out, _git(repo, "rev-parse", "HEAD"))
    assert proc.returncode == 0, (
        "the attestation must qualify a candidate with a submodule:\n%s%s"
        % (proc.stdout, proc.stderr))


def test_a_symlink_is_hashed_the_way_git_stores_it(tmp_path):
    """A symlink is stored as its TARGET PATH, not its resolved content."""
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    attestation = _attest(repo, out)
    stored = subprocess.run(
        ["git", "-C", repo, "cat-file", "blob", "HEAD:link"],
        capture_output=True, check=True).stdout
    resolved = open(os.path.join(repo, "target.txt"), "rb").read()
    assert stored != resolved, (
        "the fixture must distinguish the two, or it proves nothing")
    record = next(r for r in attestation["records"] if r["path"] == "link")
    assert record["sha256"] == hashlib.sha256(stored).hexdigest()


# ---- the negative controls ----------------------------------------------
#
# Each test below tampers with exactly ONE thing and requires a nonzero
# verification result. These are the controls that make the verifier a
# verification rather than a reader.

def _recompute_identity(attestation):
    """Recompute the identity over the CURRENT substantive data.

    A negative control that tampers with a record must recompute the
    attestation_id afterwards. Without this, the verifier can reject the
    mutated file solely because its id no longer matches the payload,
    without proving that the tampered field is itself validated.
    """
    sys.path.insert(0, OPS)
    try:
        import release_manifest_lib as rmlib
    finally:
        sys.path.remove(OPS)
    attestation["attestation_id"] = rmlib.attestation_identity(attestation)


def _tampered(tmp_path, repo, mutate, recompute_identity=True):
    """An attestation with one thing changed, and its verification.

    The identity is RECOMPUTED after the mutation, so a record that
    fails verification fails because the tampered FIELD is checked, not
    because the attestation_id went stale. The attestation-id corruption
    test is the deliberate exception: it leaves a STALE identity to
    prove the self-consistency check.
    """
    out = str(tmp_path / "attestation.json")
    attestation = _attest(repo, out)
    mutate(attestation)
    if recompute_identity:
        _recompute_identity(attestation)
    bad = str(tmp_path / "tampered.json")
    _write(bad, attestation)
    return _verify(repo, bad, _git(repo, "rev-parse", "HEAD"))


def test_tampering_with_the_commit_id_is_detected(tmp_path):
    """A forged subject must not qualify the expected commit."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        attestation["subject"] = "0" * 40

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a forged commit id must be detected:\n%s%s" % (proc.stdout, proc.stderr))
    assert "FAIL" in proc.stdout


def test_the_expected_commit_must_be_supplied(tmp_path):
    """Without an expected commit there is nothing to qualify."""
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    _attest(repo, out)
    proc = subprocess.run(
        [sys.executable, os.path.join(repo, "ops", "verify_release_manifest.py"),
         out, "--repo", repo],
        capture_output=True, text=True, cwd=repo, check=False)
    assert proc.returncode != 0, (
        "the verifier must require an expected commit:\n%s%s"
        % (proc.stdout, proc.stderr))


def test_tampering_with_the_tree_id_is_detected(tmp_path):
    """The tree digest must be the subject's OWN tree digest."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        attestation["git_tree"] = "0" * 40

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a forged tree digest must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "tree digest" in proc.stdout


def test_omitting_a_path_is_detected(tmp_path):
    """A record set missing a committed path is INCOMPLETE."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        attestation["records"] = [
            r for r in attestation["records"] if r["path"] != "plain.txt"]
        attestation["record_count"] = len(attestation["records"])

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "an omitted path must be detected:\n%s%s" % (proc.stdout, proc.stderr))
    assert "not in the attestation" in proc.stdout


def test_an_unexpected_path_is_detected(tmp_path):
    """A path the commit does not contain must not be accepted."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        attestation["records"].append({
            "path": "not-in-the-commit.txt", "mode": "100644",
            "type": "blob", "object_id": "0" * 40,
            "sha256": "0" * 64, "bytes": 0})
        attestation["record_count"] = len(attestation["records"])

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "an unexpected path must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "not in the commit" in proc.stdout


def test_a_duplicate_path_is_detected(tmp_path):
    """The same path twice would let one file be counted and another lost."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        original = next(r for r in attestation["records"]
                        if r["path"] == "plain.txt")
        attestation["records"].append(dict(original))

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a duplicate path must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "more than once" in proc.stdout


def test_an_incorrect_record_count_is_detected(tmp_path):
    """The record count must match the records listed."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        attestation["record_count"] = attestation["record_count"] + 7

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a wrong record count must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "record_count" in proc.stdout


def test_tampering_with_a_digest_is_detected(tmp_path):
    """A wrong content digest must be detected."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        record = next(r for r in attestation["records"]
                      if r["path"] == "plain.txt")
        record["sha256"] = "0" * 64

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a wrong digest must be detected:\n%s%s" % (proc.stdout, proc.stderr))
    assert "digest" in proc.stdout


def test_a_wrong_file_mode_is_detected(tmp_path):
    """A regular file may not claim to be an executable."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        record = next(r for r in attestation["records"]
                      if r["path"] == "plain.txt")
        record["mode"] = "100755"

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a wrong mode must be detected:\n%s%s" % (proc.stdout, proc.stderr))
    assert "mode" in proc.stdout


def test_a_wrong_object_id_is_detected(tmp_path):
    """The recorded object id must be the one the commit stores."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        record = next(r for r in attestation["records"]
                      if r["path"] == "plain.txt")
        record["object_id"] = "0" * 40

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a wrong object id must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))


def test_a_wrong_byte_count_is_detected(tmp_path):
    """The recorded size must be the size the commit stores."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        record = next(r for r in attestation["records"]
                      if r["path"] == "plain.txt")
        record["bytes"] = record["bytes"] + 1

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a wrong byte count must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "bytes" in proc.stdout


def test_a_wrong_record_type_is_detected(tmp_path):
    """A regular file may not claim to be a gitlink (commit) entry."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        record = next(r for r in attestation["records"]
                      if r["path"] == "plain.txt")
        record["type"] = "commit"

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a wrong record type must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "type" in proc.stdout


def test_a_missing_object_id_is_detected(tmp_path):
    """An omitted object id must not pass as an unchecked field."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        record = next(r for r in attestation["records"]
                      if r["path"] == "plain.txt")
        del record["object_id"]

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a missing object id must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "object" in proc.stdout


def test_a_missing_byte_count_is_detected(tmp_path):
    """An omitted byte count must not pass as an unchecked field."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        record = next(r for r in attestation["records"]
                      if r["path"] == "plain.txt")
        del record["bytes"]

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a missing byte count must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "bytes" in proc.stdout


def test_a_non_integer_byte_count_is_detected(tmp_path):
    """A byte count must be an exact integer, not a string or float."""
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        record = next(r for r in attestation["records"]
                      if r["path"] == "plain.txt")
        record["bytes"] = "6"

    proc = _tampered(tmp_path, repo, mutate)
    assert proc.returncode != 0, (
        "a non-integer byte count must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "bytes" in proc.stdout


def test_an_incomplete_manifest_with_an_invented_tree_is_detected(tmp_path):
    """THE ORIGINAL NEGATIVE CONTROL, kept as a permanent regression.

    A manifest naming ONE valid file, with an invented tree hash and a
    wrong record count, passed the old verifier with exit status 0. The
    omitted paths were unverified and the identity was unchecked.
    """
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    real = _attest(repo, out)
    one = next(r for r in real["records"] if r["path"] == "plain.txt")
    incomplete = {
        "schema": real["schema"],
        "subject": real["subject"],
        "git_tree": "0" * 40,
        "record_count": 99,
        "records": [one],
    }
    bad = str(tmp_path / "incomplete.json")
    _write(bad, incomplete)
    proc = _verify(repo, bad, _git(repo, "rev-parse", "HEAD"))
    assert proc.returncode != 0, (
        "an incomplete manifest must NOT pass verification:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "FAIL" in proc.stdout


def test_an_unreadable_attestation_is_reported(tmp_path):
    bad = str(tmp_path / "not-json.json")
    with open(bad, "w", encoding="utf-8") as handle:
        handle.write("{not json")
    proc = subprocess.run(
        [sys.executable, VERIFIER, bad, "--expect-commit", "HEAD",
         "--repo", ROOT],
        capture_output=True, text=True, cwd=ROOT, check=False)
    assert proc.returncode == 1


def test_an_attestation_with_no_records_is_rejected(tmp_path):
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    real = _attest(repo, out)
    empty = dict(real)
    empty["records"] = []
    empty["record_count"] = 0
    bad = str(tmp_path / "empty.json")
    _write(bad, empty)
    proc = _verify(repo, bad, _git(repo, "rev-parse", "HEAD"))
    assert proc.returncode != 0, (
        "an attestation that names nothing names no candidate")


def test_a_tampered_attestation_id_is_detected(tmp_path):
    """The attestation's own identity must cover its substantive data.

    The identity is deliberately left STALE here (no recomputation):
    this is the one corruption that must be caught by the
    self-consistency check itself.
    """
    repo = _candidate_repo(tmp_path)

    def mutate(attestation):
        attestation["attestation_id"] = "0" * 64

    proc = _tampered(tmp_path, repo, mutate, recompute_identity=False)
    assert proc.returncode != 0, (
        "a tampered attestation_id must be detected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "attestation_id" in proc.stdout


def test_the_library_and_the_tools_agree_on_the_schema():
    """The generator and the verifier share ONE schema owner."""
    sys.path.insert(0, OPS)
    try:
        import release_manifest_lib as rmlib
    finally:
        sys.path.remove(OPS)
    assert rmlib.SCHEMA == "locus-release-attestation/v2"


# ---- the release EVIDENCE ------------------------------------------------
#
# An attestation may carry EVIDENCE: measurements taken while the
# candidate was being qualified. The capacity inspector's report is one
# such measurement, collected against the REAL Go sidecar.
#
# The evidence is NOT part of the attestation's identity -- it is a
# measurement with its own timestamps -- so the tests below pin both
# halves of that decision: the identity stays the same when the
# measurement changes, and the measurement is still checked, by its own
# digest.

def _library():
    sys.path.insert(0, OPS)
    try:
        import release_manifest_lib as rmlib
    finally:
        sys.path.remove(OPS)
    return rmlib


def _capacity_report(**overrides) -> dict:
    """A report in the inspector's OWN shape."""
    report = {
        "authority_mode": "go",
        "generated_at": 1700000000.0,
        "limit_classes": ["configured", "qualified", "learned", "effective"],
        "authority": {"gateway_capacity": 8, "installed_target_caps": 1},
        "targets": [{
            "target_key": "freeinference:staging:staging:model:/v1",
            "configured_limit": 5,
            "qualified_limit": 2,
            "effective_limit": 2,
            "effective_source": "target_cap",
        }],
        "summary": {"targets": 1},
        "errors": [],
    }
    report.update(overrides)
    return report


def _write_evidence(tmp_path, items) -> str:
    """A detached evidence file holding the given items."""
    rmlib = _library()
    path = str(tmp_path / "evidence.json")
    with open(path, "w", encoding="utf-8") as handle:
        json.dump({"schema": rmlib.EVIDENCE_SCHEMA, "evidence": items},
                  handle)
    return path


def _evidence_file(tmp_path, repo, report=None, observed_commit=None) -> str:
    """A detached evidence file, sealed the way the collector seals it.

    The observed commit defaults to the candidate's own HEAD: evidence
    must name the candidate it observed, so a file that names no commit
    is not valid evidence of anything.
    """
    rmlib = _library()
    if observed_commit is None:
        observed_commit = _git(repo, "rev-parse", "HEAD")
    item = rmlib.capacity_report_evidence(
        report if report is not None else _capacity_report(),
        observed_commit=observed_commit)
    item = rmlib.seal_evidence(item)
    return _write_evidence(tmp_path, [item])


def _attest_with_evidence(repo: str, output: str, evidence: str,
                          commit: str = "HEAD"):
    """Generate an attestation carrying the evidence file."""
    return subprocess.run(
        [sys.executable, os.path.join(repo, "ops", "make_release_manifest.py"),
         "--commit", commit, "--output", output, "--repo", repo,
         "--capacity-evidence", evidence],
        capture_output=True, text=True, cwd=repo, check=False)


def _attestation_carrying(repo: str, item: dict, path: str) -> str:
    """An attestation carrying one evidence item, written BY HAND.

    The generator refuses to RECORD evidence that fails the rules, so
    a hand-built attestation is the only way to offer the verifier an
    item the generator would have rejected. The evidence is excluded
    from the attestation's identity, so attaching it leaves the
    attestation otherwise intact.
    """
    rmlib = _library()
    commit = _git(repo, "rev-parse", "HEAD")
    attestation = rmlib.build_attestation(repo, commit)
    attestation["evidence"] = [item]
    _write(path, attestation)
    return path


def test_the_attestation_carries_the_capacity_report_as_evidence(tmp_path):
    """The report the inspector produced is recorded WITH the attestation."""
    repo = _candidate_repo(tmp_path)
    evidence = _evidence_file(tmp_path, repo)
    out = str(tmp_path / "attestation.json")
    proc = _attest_with_evidence(repo, out, evidence)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    with open(out, "r", encoding="utf-8") as handle:
        attestation = json.load(handle)

    assert len(attestation["evidence"]) == 1, attestation["evidence"]
    item = attestation["evidence"][0]
    assert item["kind"] == "capacity_report", item
    assert item["report"]["limit_classes"] == [
        "configured", "qualified", "learned", "effective"], item
    assert item["report"]["targets"][0]["effective_limit"] == 2, item
    assert item["digest"], item

    verified = _verify(repo, out, _git(repo, "rev-parse", "HEAD"))
    assert verified.returncode == 0, (
        "the attestation must verify:\n%s%s"
        % (verified.stdout, verified.stderr))
    assert "capacity reports: 1" in verified.stdout, verified.stdout


def test_the_evidence_is_not_part_of_the_attestation_identity(tmp_path):
    """A MEASUREMENT must not change the candidate's identity.

    Two attestations of one commit legitimately carry different
    evidence: the report is taken while the candidate is qualified, and
    it carries its own timestamps. If the evidence were part of the
    identity, the same commit would have two identities.
    """
    repo = _candidate_repo(tmp_path)
    rmlib = _library()
    commit = _git(repo, "rev-parse", "HEAD")

    first = rmlib.build_attestation(repo, commit)
    first["evidence"] = [rmlib.seal_evidence(
        rmlib.capacity_report_evidence(_capacity_report(),
                                       observed_commit=commit))]
    second = rmlib.build_attestation(repo, commit)
    second["evidence"] = [rmlib.seal_evidence(
        rmlib.capacity_report_evidence(
            _capacity_report(generated_at=1800000000.0),
            observed_commit=commit))]

    assert first["evidence"] != second["evidence"], "the evidence must differ"
    assert rmlib.attestation_identity(first) == rmlib.attestation_identity(
        second), "the identity must describe the CANDIDATE, not the measurement"


def test_tampering_with_the_evidence_is_detected(tmp_path):
    """A changed report must not pass verification."""
    repo = _candidate_repo(tmp_path)
    commit = _git(repo, "rev-parse", "HEAD")
    evidence = _evidence_file(tmp_path, repo)
    out = str(tmp_path / "attestation.json")
    proc = _attest_with_evidence(repo, out, evidence)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    with open(out, "r", encoding="utf-8") as handle:
        attestation = json.load(handle)

    attestation["evidence"][0]["report"]["targets"][0]["effective_limit"] = 64
    bad = str(tmp_path / "tampered.json")
    _write(bad, attestation)

    verified = _verify(repo, bad, commit)
    assert verified.returncode != 0, (
        "a tampered evidence item must be detected:\n%s%s"
        % (verified.stdout, verified.stderr))
    assert "digest" in verified.stdout, verified.stdout


def test_evidence_observed_at_another_commit_is_rejected(tmp_path):
    """Evidence about a DIFFERENT candidate must not qualify this one."""
    repo = _candidate_repo(tmp_path)
    # A second commit, so the evidence names a commit that RESOLVES but
    # is not the candidate: the case a stale evidence file would
    # otherwise pass.
    with open(os.path.join(repo, "plain.txt"), "a", encoding="utf-8") as handle:
        handle.write("more\n")
    subprocess.run(["git", "-C", repo, "add", "-A"], check=True)
    subprocess.run(["git", "-C", repo, "commit", "-q", "-m", "c2"], check=True)
    other = _git(repo, "rev-parse", "HEAD")
    candidate = _git(repo, "rev-parse", "HEAD~1")
    evidence = _evidence_file(tmp_path, repo, observed_commit=other)
    out = str(tmp_path / "attestation.json")
    proc = _attest_with_evidence(repo, out, evidence, commit=candidate)
    assert proc.returncode != 0, (
        "evidence observed at another commit must be refused:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "observed at" in proc.stdout, proc.stdout


def test_evidence_that_names_no_commit_is_refused(tmp_path):
    """An UNATTACHED measurement says nothing about the candidate.

    Evidence that names no commit at all is not evidence of anything:
    it cannot be tied to the candidate it is filed under, so the
    generator refuses to RECORD it.
    """
    repo = _candidate_repo(tmp_path)
    rmlib = _library()
    item = rmlib.seal_evidence(rmlib.capacity_report_evidence(
        _capacity_report(), observed_commit=""))
    evidence = _write_evidence(tmp_path, [item])
    out = str(tmp_path / "attestation.json")
    proc = _attest_with_evidence(repo, out, evidence)
    assert proc.returncode != 0, (
        "evidence naming no commit must be refused:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "names no commit" in proc.stdout, proc.stdout


def test_the_verifier_refuses_evidence_that_names_no_commit(tmp_path):
    """The VERIFIER refuses an unattached measurement too.

    The evidence is not part of the attestation's identity, so an
    unattached item can be swapped into an otherwise valid attestation
    without disturbing its digest. That is exactly why the evidence is
    checked on its own: the verifier must refuse the item the
    generator would never have recorded.
    """
    repo = _candidate_repo(tmp_path)
    rmlib = _library()
    commit = _git(repo, "rev-parse", "HEAD")
    out = str(tmp_path / "attestation.json")
    proc = _attest_with_evidence(repo, out, _evidence_file(tmp_path, repo))
    assert proc.returncode == 0, proc.stdout + proc.stderr
    with open(out, "r", encoding="utf-8") as handle:
        attestation = json.load(handle)

    attestation["evidence"] = [rmlib.seal_evidence(
        rmlib.capacity_report_evidence(_capacity_report(), observed_commit=""))]
    bad = str(tmp_path / "unattached.json")
    _write(bad, attestation)

    verified = _verify(repo, bad, commit)
    assert verified.returncode != 0, (
        "an unattached evidence item must be detected:\n%s%s"
        % (verified.stdout, verified.stderr))
    assert "names no commit" in verified.stdout, verified.stdout


def test_the_generator_and_the_verifier_reach_the_same_verdict(tmp_path):
    """ONE rule set: the two tools cannot drift apart.

    A SECOND copy of the evidence rules is how the no-candidate hole
    came back in the first place. One tool's copy skipped the check
    that an item must name the commit it was observed at, while the
    other tool's copy kept it -- and the drift stayed invisible until
    a release carried evidence nobody checked.

    So the tools are pinned to EACH OTHER: for every evidence item,
    the generator that RECORDS it and the verifier that ACCEPTS it
    must reach the SAME verdict. A second copy that reintroduces the
    hole makes them disagree, and the disagreement fails here.
    """
    repo = _candidate_repo(tmp_path)
    rmlib = _library()
    # A second commit, so "observed at another commit" is expressible.
    with open(os.path.join(repo, "plain.txt"), "a", encoding="utf-8") as handle:
        handle.write("more\n")
    subprocess.run(["git", "-C", repo, "add", "-A"], check=True)
    subprocess.run(["git", "-C", repo, "commit", "-q", "-m", "c2"], check=True)
    candidate = _git(repo, "rev-parse", "HEAD")
    other = _git(repo, "rev-parse", "HEAD~1")

    def sealed(report, observed_commit):
        return rmlib.seal_evidence(rmlib.capacity_report_evidence(
            report, observed_commit=observed_commit))

    secret_report = _capacity_report()
    secret_report["authority"]["api_key"] = "sk-not-a-real-key"
    tampered = sealed(_capacity_report(), candidate)
    tampered["report"]["targets"][0]["effective_limit"] = 64

    cases = [
        ("good", sealed(_capacity_report(), candidate), True),
        ("unattached", sealed(_capacity_report(), ""), False),
        ("another commit", sealed(_capacity_report(), other), False),
        ("secret", sealed(secret_report, candidate), False),
        ("tampered", tampered, False),
    ]
    for name, item, accepted in cases:
        # The generator: does it RECORD this item?
        evidence = _write_evidence(tmp_path, [item])
        recorded = _attest_with_evidence(
            repo, str(tmp_path / "recorded.json"), evidence)
        # The verifier: does it ACCEPT this item?
        carried = _attestation_carrying(
            repo, item, str(tmp_path / "carried.json"))
        verified = _verify(repo, carried, candidate)

        assert (recorded.returncode == 0) == accepted, (
            "the generator's verdict on %s is wrong:\n%s%s"
            % (name, recorded.stdout, recorded.stderr))
        assert (verified.returncode == 0) == accepted, (
            "the verifier's verdict on %s is wrong:\n%s%s"
            % (name, verified.stdout, verified.stderr))
        assert (recorded.returncode == 0) == (verified.returncode == 0), (
            "the generator and the verifier disagree about %s -- there is "
            "a second copy of the rules:\n%s%s%s%s"
            % (name, recorded.stdout, recorded.stderr,
               verified.stdout, verified.stderr))


def test_a_report_without_the_limit_classes_is_refused(tmp_path):
    """A report that is not the inspector's report is not evidence."""
    repo = _candidate_repo(tmp_path)
    rmlib = _library()
    report = _capacity_report()
    report["limit_classes"] = ["configured"]
    # The item is built BY HAND: the sanctioned builder refuses a report
    # that is not the inspector's, which is exactly the point here.
    item = rmlib.seal_evidence({
        "kind": rmlib.EVIDENCE_KIND_CAPACITY_REPORT,
        "schema": rmlib.EVIDENCE_SCHEMA,
        "observed_commit": _git(repo, "rev-parse", "HEAD"),
        "observed_tree": "",
        "report": report,
    })
    evidence = _write_evidence(tmp_path, [item])
    out = str(tmp_path / "attestation.json")
    proc = _attest_with_evidence(repo, out, evidence)
    assert proc.returncode != 0, (
        "a report without the limit classes must be refused:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "limit classes" in proc.stdout


def test_evidence_that_names_a_secret_is_refused(tmp_path):
    """An attestation is a release artifact: it does not carry secrets."""
    repo = _candidate_repo(tmp_path)
    report = _capacity_report()
    report["authority"]["api_key"] = "sk-not-a-real-key"
    evidence = _evidence_file(tmp_path, repo, report=report)
    out = str(tmp_path / "attestation.json")
    proc = _attest_with_evidence(repo, out, evidence)
    assert proc.returncode != 0, (
        "evidence naming a secret must be refused:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "secret" in proc.stdout


def test_evidence_naming_a_bare_token_is_refused(tmp_path):
    """A literal "token" or "credential" field is a SECRET.

    The guard matches WHOLE key names, so the report's own compound
    names are untouched by it. But a bare "token" in an evidence item
    is exactly what the guard exists to catch, and it must not pass.
    """
    repo = _candidate_repo(tmp_path)
    for field in ("token", "credential", "credentials"):
        report = _capacity_report()
        report["authority"][field] = "sk-not-a-real-key"
        evidence = _evidence_file(tmp_path, repo, report=report)
        out = str(tmp_path / "attestation.json")
        proc = _attest_with_evidence(repo, out, evidence)
        assert proc.returncode != 0, (
            "evidence naming %s must be refused:\n%s%s"
            % (field, proc.stdout, proc.stderr))
        assert "secret" in proc.stdout, proc.stdout


def test_the_report_own_credential_names_are_not_secrets(tmp_path):
    """The report names credentials in COMPOUND keys, and those pass.

    The inspector's report carries "default_credential_cap" and
    "installed_credential_caps". A guard that matched on a SUBSTRING
    would refuse the report the operator actually sees, so the guard
    matches whole names -- and this pins that it still does.
    """
    repo = _candidate_repo(tmp_path)
    report = _capacity_report()
    report["authority"]["default_credential_cap"] = 4
    report["authority"]["installed_credential_caps"] = {"scope": 2}
    evidence = _evidence_file(tmp_path, repo, report=report)
    out = str(tmp_path / "attestation.json")
    proc = _attest_with_evidence(repo, out, evidence)
    assert proc.returncode == 0, (
        "the report's own compound names must not be refused:\n%s%s"
        % (proc.stdout, proc.stderr))


def test_an_attestation_without_the_capacity_report_can_be_rejected(tmp_path):
    """The release gate can demand the capacity report."""
    repo = _candidate_repo(tmp_path)
    out = str(tmp_path / "attestation.json")
    _attest(repo, out)
    proc = subprocess.run(
        [sys.executable, os.path.join(repo, "ops", "verify_release_manifest.py"),
         out, "--expect-commit", _git(repo, "rev-parse", "HEAD"),
         "--repo", repo, "--require-capacity-evidence"],
        capture_output=True, text=True, cwd=repo, check=False)
    assert proc.returncode != 0, (
        "an attestation without the capacity report must be rejected:\n%s%s"
        % (proc.stdout, proc.stderr))
    assert "capacity report evidence" in proc.stdout, proc.stdout


def test_the_evidence_contract_names_the_inspector_limit_classes():
    """The report's limit classes have ONE owner.

    The release contract states the classes a capacity report must name,
    and the INSPECTOR owns them. This pins the two together, so a new
    limit class cannot appear in the report without the release
    evidence contract noticing.
    """
    from gateway.capacity_inspector import LIMIT_CLASSES
    assert set(_library().CAPACITY_LIMIT_CLASSES) == set(LIMIT_CLASSES)
