#!/usr/bin/env python3
"""Shared conventions for the Locus release attestation.

A release ATTESTATION names a FROZEN CANDIDATE: a Git commit, the
commit's tree digest, and every path the commit contains with the
digest, mode, and object id of the blob the commit actually stores.

THE SELF-REFERENCE PROBLEM
---------------------------
A manifest that lives INSIDE the tree it describes cannot name its own
commit: committing the manifest changes the commit, which changes the
manifest. So the attestation is DETACHED -- it names a commit that is
already committed, and it is written OUTSIDE the Git tree.

THE COMPLETENESS PROBLEM
-------------------------
A manifest that only lists some paths proves nothing about the paths it
omits. A verifier that walks the RECORDS alone therefore accepts a
manifest that names one file and invents a tree hash. So the verifier
recomputes the subject's tree inventory from Git and requires the
recorded paths to be EXACTLY that inventory -- no more, no fewer, once
each.

This module is the single owner of that contract, so the generator and
the verifier cannot drift apart.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess

#: The attestation schema. Bumped only for an incompatible change.
SCHEMA = "locus-release-attestation/v2"

#: The evidence schema. One evidence item carries one kind of evidence.
EVIDENCE_SCHEMA = "locus-release-evidence/v1"

#: The evidence kind the capacity inspector's report is recorded under.
EVIDENCE_KIND_CAPACITY_REPORT = "capacity_report"

#: The limit classes the capacity report must name. The INSPECTOR owns
#: this list (``gateway.capacity_inspector.LIMIT_CLASSES``); this is the
#: contract copy, and a test pins the two together so they cannot
#: drift. The copy is deliberate: the release tools are stdlib-only and
#: are copied to hosts and throwaway repositories where the gateway
#: package is not importable.
CAPACITY_LIMIT_CLASSES = ("configured", "qualified", "learned", "effective")

#: Evidence keys that would carry a secret. The report is an operator
#: projection, not a credential store, so an evidence item carrying one
#: of these is refused rather than published.
#:
#: The guard matches WHOLE key names, so the compound names the report
#: legitimately uses -- "default_credential_cap", "installed_credential_caps"
#: -- are not caught by it. That is why the bare names are worth keeping:
#: an evidence item carrying a key named "token" or "credential" carries
#: a secret, and a guard that misses it protects nothing.
SECRET_EVIDENCE_KEYS = frozenset(
    ("access_token", "api_key", "apikey", "authorization", "bearer_token",
     "client_secret", "credential", "credentials", "password",
     "private_key", "refresh_token", "secret", "token"))


#: Git file modes the attestation distinguishes.
MODE_REGULAR = "100644"
MODE_EXECUTABLE = "100755"
MODE_SYMLINK = "120000"
MODE_SUBMODULE = "160000"

#: Every mode the attestation can record.
KNOWN_MODES = frozenset(
    (MODE_REGULAR, MODE_EXECUTABLE, MODE_SYMLINK, MODE_SUBMODULE))


class GitError(RuntimeError):
    """A Git query failed, or named something that is not there."""


def _git(repo: str, *args: str) -> bytes:
    """Run a Git command in ``repo`` and return its raw stdout."""
    try:
        proc = subprocess.run(
            ["git", "-C", repo] + list(args),
            capture_output=True, check=True)
    except (OSError, subprocess.CalledProcessError) as exc:
        detail = ""
        if isinstance(exc, subprocess.CalledProcessError):
            detail = (exc.stderr or b"").decode("utf-8", "replace").strip()
        raise GitError(
            "git %s failed: %s%s" % (
                " ".join(args), exc, (" (%s)" % detail) if detail else ""))
    return proc.stdout


def _git_text(repo: str, *args: str) -> str:
    return _git(repo, *args).decode("utf-8", "replace").strip()


def resolve_commit(repo: str, commit: str) -> str:
    """Resolve ``commit`` to its full object id, and confirm it is a commit.

    A name that resolves to a tree, a blob, or nothing at all is not a
    candidate identity, so it is rejected here rather than producing an
    attestation of the wrong thing.
    """
    resolved = _git_text(repo, "rev-parse", "--verify", "%s^{commit}" % commit)
    if not resolved:
        raise GitError("commit %r does not resolve to a commit" % commit)
    kind = _git_text(repo, "cat-file", "-t", resolved)
    if kind != "commit":
        raise GitError("%r is a %s, not a commit" % (commit, kind))
    return resolved


def commit_tree(repo: str, commit: str) -> str:
    """The tree digest of ``commit``.

    This is the candidate's CONTENT identity: it names exactly the tree
    the commit contains, independently of any list of paths.
    """
    return _git_text(repo, "rev-parse", "--verify", "%s^{tree}" % commit)


def tree_inventory(repo: str, commit: str) -> list:
    """Every path the commit's tree contains, with its mode and object id.

    The inventory comes from ``git ls-tree -r`` over the WHOLE tree, so
    it is complete by construction. A path that is missing from it is a
    path the commit does not contain, and a path in it that the
    attestation omits is an omission the verifier must reject.

    Submodules are recorded as ``160000`` GITLINK entries naming the
    commit they point at. They are NOT descended into: the superproject
    records the submodule's commit, not its contents.
    """
    raw = _git(repo, "ls-tree", "-r", "-z", "--full-tree", commit)
    entries = []
    for item in raw.split(b"\0"):
        if not item:
            continue
        metadata, _, path = item.partition(b"\t")
        fields = metadata.split()
        if len(fields) != 3:
            raise GitError("unparsable tree entry: %r" % item)
        mode, kind, object_id = (f.decode("ascii") for f in fields)
        entries.append({
            "path": path.decode("utf-8", "surrogateescape"),
            "mode": mode,
            "type": kind,
            "object_id": object_id,
        })
    entries.sort(key=lambda entry: entry["path"])
    return entries


def blob_sha256(repo: str, object_id: str) -> tuple:
    """The SHA-256 and size of a blob's content, as the commit stores it.

    A SYMLINK is stored as the blob holding its TARGET PATH, not as the
    content the link points at. Hashing the resolved content would
    describe a different object than the commit contains.
    """
    data = _git(repo, "cat-file", "blob", object_id)
    return hashlib.sha256(data).hexdigest(), len(data)


def gitlink_sha256(repo: str, object_id: str) -> tuple:
    """The identity a submodule entry contributes to the attestation.

    A gitlink names a commit in ANOTHER repository, so its content
    cannot be read here. The commit id IS the identity, and it is
    recorded verbatim in the attestation.
    """
    return object_id, len(object_id)


def record_for(repo: str, entry: dict) -> dict:
    """The attestation record for one tree entry."""
    path = entry["path"]
    mode = entry["mode"]
    if mode == MODE_SUBMODULE:
        digest, size = gitlink_sha256(repo, entry["object_id"])
    else:
        digest, size = blob_sha256(repo, entry["object_id"])
    return {
        "path": path,
        "mode": mode,
        "type": entry["type"],
        "object_id": entry["object_id"],
        "sha256": digest,
        "bytes": size,
    }


def build_attestation(repo: str, commit: str) -> dict:
    """Build the attestation for ``commit``.

    The attestation names the commit, the commit's tree digest, and one
    record per path the commit contains. The tree digest is the
    candidate's identity; the records are the evidence that the
    attestation covers the WHOLE tree.
    """
    resolved = resolve_commit(repo, commit)
    tree = commit_tree(repo, resolved)
    entries = tree_inventory(repo, resolved)
    records = [record_for(repo, entry) for entry in entries]
    attestation = {
        "schema": SCHEMA,
        "subject": resolved,
        "git_tree": tree,
        "record_count": len(records),
        "records": records,
    }
    attestation["attestation_id"] = attestation_identity(attestation)
    return attestation


def attestation_identity(attestation: dict) -> str:
    """The attestation's content digest, EXCLUDING the timestamp.

    The identity is what the candidate IS. The timestamp is when the
    attestation was made, and it must not change that identity, so two
    attestations of the same commit are byte-identical apart from the
    timestamp.

    The EVIDENCE is excluded for the same reason and for one more: an
    evidence section is a MEASUREMENT taken while the candidate was
    being qualified (it carries its own timestamps), so two attestations
    of one commit legitimately carry different evidence. The evidence
    has its OWN digest, which the verifier recomputes, so excluding it
    here does not leave it unchecked.
    """
    payload = {key: value for key, value in attestation.items()
               if key not in ("created_unix", "attestation_id", "evidence")}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def evidence_problems(item, repo: str, candidate_commit: str) -> list:
    """What is wrong with one evidence item.

    ONE rule set for both tools: the generator refuses to RECORD
    evidence that fails it, and the verifier refuses to ACCEPT it. Two
    copies of these rules would drift, and the drift would stay
    invisible until a release carried evidence nobody checked.

    Evidence must NAME the candidate it observed. An unattached
    measurement says nothing about the commit it is filed under, so an
    item that names no commit is refused rather than recorded.

    ``candidate_commit`` is REQUIRED: it is the candidate the evidence
    must name. It was optional once, and an omitted candidate silently
    skipped the "observed at another commit" check -- the very failure
    these rules exist to catch.
    """
    if not candidate_commit:
        raise ValueError(
            "a candidate commit is required to check evidence against")
    if not isinstance(item, dict):
        return ["an evidence item is not an object"]
    kind = str(item.get("kind") or "")
    if not kind:
        return ["an evidence item names no kind"]
    problems = []
    if str(item.get("schema") or "") != EVIDENCE_SCHEMA:
        return ["the %s evidence item has an unusable schema %r"
                % (kind, item.get("schema"))]
    recorded = str(item.get("digest") or "")
    if not recorded:
        problems.append("the %s evidence item records no digest" % kind)
    else:
        actual = evidence_digest(item)
        if actual != recorded:
            problems.append(
                "the %s evidence item records digest %s, which is not the "
                "digest of its own content (%s)"
                % (kind, recorded, actual))
    secrets = evidence_secret_paths(item)
    if secrets:
        problems.append(
            "the %s evidence item names secret-bearing fields: %s"
            % (kind, ", ".join(secrets)))
    observed = str(item.get("observed_commit") or "")
    if not observed:
        problems.append(
            "the %s evidence item names no commit, so it says nothing about "
            "the candidate it is attached to" % kind)
    else:
        try:
            resolved = resolve_commit(repo, observed)
        except GitError as exc:
            problems.append(
                "the %s evidence item names a commit that cannot be "
                "resolved: %s" % (kind, exc))
        else:
            if resolved != candidate_commit:
                problems.append(
                    "the %s evidence item was observed at %s, but the "
                    "candidate is %s" % (kind, resolved, candidate_commit))
    if kind == EVIDENCE_KIND_CAPACITY_REPORT:
        problems.extend(capacity_report_problems(item.get("report")))
    return problems


def capacity_report_problems(report) -> list:
    """What is wrong with a report that is not the inspector's report.

    ONE copy of the shape rule, so the generator and the verifier
    cannot disagree about what the inspector's report is. The report
    must name the four limit classes, name the authority it read, and
    carry at least one target row with the limits and the source of the
    limit in force.

    The INSPECTOR owns the report and its limit classes; the classes
    named here are a contract copy, pinned to the inspector's own
    constant by a test so the two cannot drift.
    """
    if not isinstance(report, dict):
        return ["the capacity report carries no report"]
    problems = []
    classes = [str(name) for name in (report.get("limit_classes") or [])]
    missing = [name for name in CAPACITY_LIMIT_CLASSES if name not in classes]
    if missing:
        problems.append(
            "the capacity report does not name the limit classes %s"
            % (", ".join(missing),))
    if not isinstance(report.get("authority"), dict):
        problems.append("the capacity report names no authority")
    targets = report.get("targets")
    if not isinstance(targets, list) or not targets:
        problems.append("the capacity report names no targets")
        return problems
    for row in targets:
        if not isinstance(row, dict):
            problems.append("a capacity report target is not an object")
            continue
        for field in ("target_key", "configured_limit", "qualified_limit",
                      "effective_limit", "effective_source"):
            if field not in row:
                problems.append("a capacity report target names no %s" % field)
    return problems


def capacity_report_evidence(report: dict, *, observed_commit: str = "",
                              observed_tree: str = "") -> dict:
    """The release evidence for one capacity inspector report.

    The report is the inspector's own projection: the limit in force per
    provider target and the owner that declared it. It is recorded
    verbatim, because an evidence section that paraphrases the report
    proves nothing about the report.

    The report must be the inspector's report. One that does not name
    the limit classes is not, and recording it would qualify something
    else.
    """
    problems = capacity_report_problems(report)
    if problems:
        raise ValueError("; ".join(problems))
    return {
        "kind": EVIDENCE_KIND_CAPACITY_REPORT,
        "schema": EVIDENCE_SCHEMA,
        "observed_commit": str(observed_commit or ""),
        "observed_tree": str(observed_tree or ""),
        "report": report,
    }


def evidence_digest(evidence: dict) -> str:
    """The digest of one evidence item, EXCLUDING its own digest field.

    Self-consistent in the same way as the attestation's identity: the
    digest is computed over the item's substantive content, so it can be
    recomputed from the item alone, and a tampered item is rejected.
    """
    payload = {key: value for key, value in evidence.items()
               if key != "digest"}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def seal_evidence(evidence: dict) -> dict:
    """Return the evidence item with its digest computed over the rest."""
    sealed = dict(evidence)
    sealed.pop("digest", None)
    sealed["digest"] = evidence_digest(sealed)
    return sealed


def evidence_secret_paths(value, path: str = "") -> list:
    """The paths inside an evidence item that name a secret.

    The report is an operator projection of limits and identities, so it
    carries no credential. An evidence item that names one is refused
    rather than published: an attestation is a release artifact, and a
    release artifact does not carry secrets.
    """
    found = []
    if isinstance(value, dict):
        for key, item in value.items():
            here = "%s.%s" % (path, key) if path else str(key)
            if str(key).strip().lower() in SECRET_EVIDENCE_KEYS:
                found.append(here)
                continue
            found.extend(evidence_secret_paths(item, here))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            found.extend(evidence_secret_paths(item, "%s[%d]" % (path, index)))
    return found


def find_repository(start: str) -> str:
    """The repository that contains ``start``, or the nearest one above it.

    A DETACHED attestation lives outside the tree it describes, so its
    own directory says nothing about which repository it qualifies. The
    nearest ancestor holding a ``.git`` entry is used; if there is none,
    the caller gets an empty string and says so rather than guessing.
    """
    current = os.path.abspath(start)
    while True:
        if os.path.exists(os.path.join(current, ".git")):
            return current
        parent = os.path.dirname(current)
        if parent == current:
            return ""
        current = parent


def load_attestation(path: str) -> dict:
    """Read an attestation from disk."""
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def write_attestation(path: str, attestation: dict) -> None:
    """Write an attestation to disk, creating its directory if needed."""
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(json.dumps(attestation, sort_keys=True, indent=1) + "\n")
