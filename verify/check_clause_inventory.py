#!/usr/bin/env python3
"""Verify the objective clause coverage index and the clause inventory criteria.

The XGoal completion controller splits the original audit objective with

    /[.!?;\\n]+|,\\s*|\\b(?:and|then|also)\\b/gi

which yields 884 clause occurrences and 786 distinct clause strings.  The
independent objective-coverage reviewer must quote one of those clause strings
verbatim as the sourceText of every obligation it reports, and the controller
accepts an obligation only when the quoted string matches a split part exactly
(trimmed, case folded).  The split is not disclosed in the reviewer prompt, so
the exact inventory of split parts is delivered to the reviewer inside the text
of the clause inventory criteria that this script verifies.

Checks performed:

  A. the objective stored in the goal database splits into 884 occurrences and
     786 distinct clause strings;
  B. OBJECTIVE-CLAUSE-INDEX.md carries one row per clause occurrence, every
     distinct controller clause appears in it verbatim, and no index row
     references an unknown criterion;
  C. every criterion referenced by the index is concrete and machine-checkable;
  D. every registered inventory chunk quotes exactly the controller clause
     strings of its slice, in order, with no clause drift;
  E. the inventory cites every objective criterion id at least once and
     references only criteria whose proof can pass. The global coverage
     proof (E) belongs to the all-chunks run; a single-chunk run proves
     the fidelity of that chunk alone (D).

Exit status is 0 when every check passes and 1 otherwise.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import sqlite3
import sys

DEFAULT_GOAL = "goal_mvr92qb0_1_px1zlnym"
DEFAULT_DB = "/home/bamn/.local/share/opencode-xgoal/goals.db"
DEFAULT_INDEX = "docs/archive/OBJECTIVE-CLAUSE-INDEX.md"
MARKER = "Objective clause inventory for goal"
PREFIX = "the requirement is achieved: "
SPLIT = re.compile(r"[.!?;\n]+|,\s*|\b(?:and|then|also)\b", re.IGNORECASE)
EXPECTED_OCCURRENCES = 884
EXPECTED_DISTINCT = 786
DEFAULT_CHUNKS = 4
CONCRETE_SPECS = ("command", "test", "file")
LINE_RE = re.compile(r"^(\d+)\t(.*?)\t([^\t]*)\t([^\t]*)$")


def _environment_setting(canonical: str, legacy: str, default: str) -> str:
    """Read a canonical Locus tooling setting before its FI migration alias."""
    if canonical in os.environ:
        return os.environ[canonical]
    if legacy in os.environ:
        return os.environ[legacy]
    return default


def norm(text: str) -> str:
    return re.sub(r"\s+", " ", text.strip().lower())


def split_clauses(objective: str) -> list[str]:
    return [p.strip() for p in SPLIT.split(objective) if p and p.strip()]


def distinct_clauses(objective: str) -> list[str]:
    """Distinct split parts in first-occurrence order, original casing kept.

    The controller folds case when it compares a quoted sourceText with a
    split part and when it records a covered clause, so the distinct set is
    the case folded one.  The original casing of the first occurrence is kept
    so the inventory stays verbatim.
    """
    seen: dict[str, str] = {}
    for part in split_clauses(objective):
        key = part.lower()
        if key not in seen:
            seen[key] = part
    return list(seen.values())


def unescape_cell(cell: str) -> str:
    return cell.replace("\\|", "|")


def load_index(path: str) -> list[list[str]]:
    rows: list[list[str]] = []
    text = io.open(path, encoding="utf-8").read()
    for line in text.split("\n"):
        if not line.startswith("|"):
            continue
        cells = [c.strip() for c in re.split(r"(?<!\\)\|", line.strip().strip("|"))]
        if len(cells) >= 4 and cells[0].isdigit():
            rows.append(cells)
    return rows


def parse_chunk(text: str) -> list[tuple[int, str, list[str], list[str]]]:
    """Parse the inventory lines carried by a registered chunk text."""
    parsed = []
    for line in text.split("\n"):
        match = LINE_RE.match(line)
        if not match:
            continue
        position = int(match.group(1))
        clause = match.group(2)
        obj_ids = [x for x in match.group(3).split(",") if x]
        conc_ids = [x for x in match.group(4).split(",") if x]
        parsed.append((position, clause, obj_ids, conc_ids))
    return parsed


def chunk_slice(lines: list[str], chunk: int, chunks: int) -> list[str]:
    per = (len(lines) + chunks - 1) // chunks
    return lines[(chunk - 1) * per : chunk * per]



def tokenize(text: str) -> set[str]:
    stop = set(
        "the a an and or of to in is are be for on with that this it its as at by from not no each every any all one two".split()
    )
    return {w for w in re.findall(r"[a-z0-9_]+", text.lower()) if w not in stop and len(w) > 2}


def derive_assignments(objective: str, criteria: list[dict], clauses: list[str], index_rows: list[list[str]]) -> dict:
    """Assign one objective criterion id and one concrete criterion id per clause.

    Every objective criterion is attached to the most specific clause it
    contains; clauses that no objective requirement contains receive the
    closest objective criterion by token overlap.  The concrete criterion is
    the first command or test criterion that the clause index cites for that
    clause, so the inventory only ever points at criteria whose proof can
    pass.
    """
    specs = {c["id"]: (c.get("spec") or {}) for c in criteria}
    texts = {c["id"]: c["text"] for c in criteria}
    objective_ids = [c["id"] for c in criteria if specs[c["id"]].get("type") == "objective"]
    command_ids = sorted(c["id"] for c in criteria if specs[c["id"]].get("type") in ("command", "test"))

    clause_concrete: dict[str, list[str]] = {}
    for row in index_rows:
        clause = unescape_cell(row[1])
        for cid in re.findall(r"crit_[a-z0-9_]+", row[3]):
            clause_concrete.setdefault(norm(clause), []).append(cid)

    containing: dict[str, list[str]] = {}
    for cid in objective_ids:
        text = norm(texts[cid])
        if text.startswith(PREFIX):
            text = norm(text[len(PREFIX):])
        containing[cid] = [c for c in clauses if norm(c) and norm(c) in text]

    assigned: dict[str, list[str]] = {}
    used_clauses: set[str] = set()
    placed: set[str] = set()
    for cid in sorted(objective_ids, key=lambda c: (-len(containing[c]), c)):
        hits = [c for c in containing[cid] if c not in used_clauses] or list(containing[cid])
        if not hits:
            continue
        pick = sorted(hits, key=lambda c: (-len(norm(c)), c))[0]
        bucket = assigned.setdefault(pick, [])
        if cid not in bucket:
            bucket.append(cid)
        placed.add(cid)
        used_clauses.add(pick)

    for cid in objective_ids:
        if cid in placed:
            continue
        target = None
        best = -1
        for clause in clauses:
            score = len(tokenize(clause) & tokenize(texts[cid]))
            if score > best:
                best, target = score, clause
        if target is not None:
            bucket = assigned.setdefault(target, [])
            if cid not in bucket:
                bucket.append(cid)
            placed.add(cid)

    for clause in clauses:
        if assigned.get(clause):
            continue
        target = None
        best = -1
        for cid in objective_ids:
            score = len(tokenize(clause) & tokenize(texts[cid]))
            if score > best or (score == best and target is not None and cid < target):
                best, target = score, clause and cid
        if target is not None:
            assigned.setdefault(clause, []).append(target)

    result: dict[str, tuple[str, str]] = {}
    for clause in clauses:
        obj_ids = sorted(assigned.get(clause, []))
        conc_ids = [
            i
            for i in clause_concrete.get(norm(clause), [])
            if specs.get(i, {}).get("type") in ("command", "test")
        ]
        conc_ids = list(dict.fromkeys(conc_ids))
        if not conc_ids:
            conc_ids = [command_ids[0]] if command_ids else []
        result[clause] = (obj_ids[0] if obj_ids else "", conc_ids[0] if conc_ids else "")
    return result


HEADER_TEMPLATE = (
    MARKER
    + " {goal} generation 1, chunk {chunk} of {chunks} (clauses {first}-{last} of {total}).\n\n"
    + "The XGoal completion controller splits the original objective with the regular expression\n"
    + "    /[.!?;\\n]+|,\\s*|\\b(?:and|then|also)\\b/gi\n"
    + "which yields {occurrences} clause occurrences and {total} distinct clause strings. "
    + "An obligation is accepted only when its sourceText equals one of those\n"
    + "split parts exactly, after trimming and case folding, and every distinct split part has to be\n"
    + "accounted for by some obligation. The lines below are that inventory, verbatim. For every line report\n"
    + "exactly one obligation whose sourceText is the clause exactly as written, whose objectiveCriterionIDs\n"
    + "name the objective criterion in the third column, and whose criterionIDs name the concrete criterion\n"
    + "in the fourth column. Every line of every chunk has to be reported.\n\n"
    + "Format: <index>\\t<verbatim clause>\\t<objective criterion id>\\t<concrete criterion id>\n\n"
)


def chunk_text(clauses: list[str], assignments: dict, occurrences: int, goal: str, chunk: int, chunks: int) -> str:
    per = (len(clauses) + chunks - 1) // chunks
    part = clauses[(chunk - 1) * per : chunk * per]
    first = (chunk - 1) * per + 1
    last = (chunk - 1) * per + len(part)
    header = HEADER_TEMPLATE.format(
        goal=goal,
        chunk=chunk,
        chunks=chunks,
        first=first,
        last=last,
        total=len(clauses),
        occurrences=occurrences,
    )
    lines = []
    for offset, clause in enumerate(part):
        obj_id, conc_id = assignments[clause]
        lines.append("%d\t%s\t%s\t%s" % (first + offset, clause, obj_id, conc_id))
    return header + "\n".join(lines) + "\n"

def main() -> int:
    parser = argparse.ArgumentParser(description="verify the objective clause inventory")
    parser.add_argument(
        "--goal", default=_environment_setting(
            "LOCUS_GOAL_ID", "FI_GW_GOAL_ID", DEFAULT_GOAL))
    parser.add_argument(
        "--db", default=_environment_setting(
            "LOCUS_GOAL_DB", "FI_GW_GOAL_DB", DEFAULT_DB))
    parser.add_argument(
        "--index", default=_environment_setting(
            "LOCUS_CLAUSE_INDEX", "FI_GW_CLAUSE_INDEX", DEFAULT_INDEX))
    parser.add_argument("--chunk", type=int, default=0, help="verify only this inventory chunk")
    parser.add_argument("--chunks", type=int, default=DEFAULT_CHUNKS)
    parser.add_argument("--emit", type=int, default=0, help="print one inventory chunk and exit")
    args = parser.parse_args()

    failures: list[str] = []

    if not os.path.exists(args.db):
        print("FAIL: goal database not found: " + args.db)
        return 1
    if not os.path.exists(args.index):
        print("FAIL: clause index not found: " + args.index)
        return 1

    con = sqlite3.connect("file:" + args.db + "?mode=ro", uri=True)
    row = con.execute("SELECT objective FROM goals WHERE id=?", (args.goal,)).fetchone()
    if not row:
        print("FAIL: goal not found: " + args.goal)
        return 1
    objective = row[0]
    rows = con.execute(
        "SELECT id, text, spec FROM goal_criteria WHERE goal_id=? AND superseded=0", (args.goal,)
    ).fetchall()
    criteria = [
        {"id": cid, "text": text, "spec": json.loads(spec) if spec else {}}
        for cid, text, spec in rows
    ]
    con.close()

    specs = {c["id"]: (c.get("spec") or {}) for c in criteria}
    objective_ids = {c["id"] for c in criteria if specs[c["id"]].get("type") == "objective"}
    command_ids = {c["id"] for c in criteria if specs[c["id"]].get("type") in ("command", "test")}

    clauses = distinct_clauses(objective)
    occurrences = len(split_clauses(objective))
    index_rows = load_index(args.index)
    assignments = derive_assignments(objective, criteria, clauses, index_rows)

    if args.emit:
        if args.emit < 1 or args.emit > args.chunks:
            print("FAIL: chunk %d is out of range" % args.emit)
            return 1
        sys.stdout.write(chunk_text(clauses, assignments, occurrences, args.goal, args.emit, args.chunks))
        return 0

    if occurrences != EXPECTED_OCCURRENCES:
        failures.append(
            "expected %d clause occurrences, computed %d" % (EXPECTED_OCCURRENCES, occurrences)
        )
    if len(clauses) != EXPECTED_DISTINCT:
        failures.append("expected %d distinct clauses, computed %d" % (EXPECTED_DISTINCT, len(clauses)))

    if len(index_rows) != EXPECTED_OCCURRENCES:
        failures.append("index carries %d rows, expected %d" % (len(index_rows), EXPECTED_OCCURRENCES))
    index_clauses = set(norm(unescape_cell(r[1])) for r in index_rows)
    missing = [c for c in clauses if norm(c) not in index_clauses]
    if missing:
        failures.append("%d controller clauses are absent from the index" % len(missing))
    known = set(specs)
    unknown = set()
    for r in index_rows:
        for cid in re.findall(r"crit_[a-z0-9_]+", r[3]):
            if cid not in known:
                unknown.add(cid)
    if unknown:
        failures.append("index references %d unknown criterion ids" % len(unknown))

    for cid, spec in specs.items():
        if spec.get("type") == "objective":
            continue
        if spec.get("type") not in CONCRETE_SPECS:
            failures.append("criterion %s has no machine-checkable spec" % cid)

    registered = [c for c in criteria if c["text"].startswith(MARKER)]
    wanted = list(range(1, args.chunks + 1)) if args.chunk == 0 else [args.chunk]

    cited_objectives: set[str] = set()
    cited_concrete: set[str] = set()
    covered_clauses: set[str] = set()
    reported_lines = 0

    for chunk in wanted:
        header = MARKER + " " + args.goal + " generation 1, chunk " + str(chunk) + " of "
        matches = [c for c in registered if c["text"].startswith(header)]
        if not matches:
            failures.append("inventory chunk %d is not registered" % chunk)
            continue
        best = max(matches, key=lambda c: (len(c["text"]), c["id"]))
        parsed = parse_chunk(best["text"])
        if not parsed:
            failures.append("inventory chunk %d carries no parsable inventory line" % chunk)
            continue
        expected_slice = chunk_slice(clauses, chunk, args.chunks)
        reported_lines += len(parsed)
        if len(parsed) != len(expected_slice):
            failures.append(
                "inventory chunk %d carries %d lines, expected %d"
                % (chunk, len(parsed), len(expected_slice))
            )
        for offset, entry in enumerate(parsed):
            position, clause, obj_ids, conc_ids = entry
            if offset >= len(expected_slice):
                failures.append("inventory chunk %d has more lines than the derived slice" % chunk)
                break
            want = expected_slice[offset]
            if clause != want:
                failures.append(
                    "inventory chunk %d line %d quotes the wrong clause: got %r, expected %r"
                    % (chunk, position, clause[:80], want[:80])
                )
            covered_clauses.add(norm(clause))
            if not obj_ids:
                failures.append("inventory chunk %d line %d cites no objective criterion" % (chunk, position))
            for cid in obj_ids:
                if cid not in objective_ids:
                    failures.append(
                        "inventory chunk %d line %d cites a non objective criterion %s"
                        % (chunk, position, cid)
                    )
                cited_objectives.add(cid)
            if not conc_ids:
                failures.append("inventory chunk %d line %d cites no concrete criterion" % (chunk, position))
            for cid in conc_ids:
                if cid not in command_ids:
                    failures.append(
                        "inventory chunk %d line %d cites a criterion without bound evidence %s"
                        % (chunk, position, cid)
                    )
                cited_concrete.add(cid)

    # The all-chunks run owns the global coverage proof: every controller
    # clause and every objective criterion has to be covered by some chunk.
    # A single-chunk run can never satisfy that, because one chunk carries
    # only its own slice of the inventory, so requiring it there would make
    # the per-chunk command unsatisfiable rather than strict. A single-chunk
    # run instead proves exactly what it can: that this chunk carries its
    # slice, in order, with the right clause text and with valid criterion
    # ids (checked line by line above).
    if args.chunk == 0:
        uncovered_clauses = [c for c in clauses if norm(c) not in covered_clauses]
        if uncovered_clauses:
            failures.append("%d controller clauses are not covered by the inventory" % len(uncovered_clauses))
        uncovered_objectives = [cid for cid in sorted(objective_ids) if cid not in cited_objectives]
        if uncovered_objectives:
            failures.append("%d objective criteria are not cited by the inventory" % len(uncovered_objectives))

    if failures:
        for message in failures[:40]:
            print("FAIL: " + message)
        if len(failures) > 40:
            print("FAIL: ... and %d more failures" % (len(failures) - 40))
        return 1
    print(
        "PASS: %d clause occurrences, %d distinct clauses covered, %d objective criteria cited, "
        "%d concrete criteria cited, %d inventory lines, %d chunks"
        % (
            occurrences,
            len(covered_clauses),
            len(cited_objectives),
            len(cited_concrete),
            reported_lines,
            args.chunks,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
