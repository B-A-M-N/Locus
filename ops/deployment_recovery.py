#!/usr/bin/env python3
"""Durable cutover checkpoints and fail-closed interrupted-deploy recovery.

This module does not own runtime admission state. It records deployment intent
and evaluates observations from systemd and the authenticated control plane.
Only a separately verified previous process may be resumed.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def write_transaction(path: str | os.PathLike[str], transaction: dict) -> None:
    """Atomically persist a credential-free deployment transaction record."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=target.name + ".", dir=target.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(transaction, handle, sort_keys=True, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        directory_fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def candidate_dropin(
    release_root: str, *, credential_directives: tuple[str, ...] = (),
) -> str:
    """Render a candidate override while retaining systemd credential sources."""
    root = str(Path(release_root))
    credentials = "".join(line.rstrip() + "\n" for line in credential_directives)
    return (
        "[Service]\n"
        f"{credentials}"
        "ExecStart=\n"
        f"ExecStart={root}/venv/bin/python {root}/ops/launch_locus.py --port 18769\n"
        "Environment=LOCUS_START_PAUSED=1\n"
    )


def write_candidate_dropin(path: str | os.PathLike[str], release_root: str) -> None:
    """Atomically replace ExecStart while preserving credential source references."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    credential_directives = []
    try:
        existing_lines = target.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        existing_lines = []
    for line in existing_lines:
        directive = line.strip().partition("=")[0]
        if directive in {"LoadCredential", "LoadCredentialEncrypted", "ImportCredential"}:
            credential_directives.append(line.strip())
    fd, temporary = tempfile.mkstemp(prefix=target.name + ".", dir=target.parent)
    try:
        os.fchmod(fd, 0o644)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(candidate_dropin(
                release_root, credential_directives=tuple(credential_directives)))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        directory_fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def recovery_decision(transaction: dict, observed: dict) -> dict[str, Any]:
    """Return resume_previous only when every cutover recovery gate matches."""
    reasons = []
    previous = transaction.get("previous") or {}
    expected_routes = transaction.get("expected_routes")
    observed_routes = observed.get("controllers")

    if transaction.get("stage") not in {"drained", "candidate_override_written"}:
        reasons.append("transaction stage is not a recoverable pre-activation stage")
    if not transaction.get("candidate_override_written"):
        reasons.append("candidate override write is not recorded")
    if transaction.get("candidate_started"):
        reasons.append("candidate may have started; previous-runtime recovery is unsafe")
    if not previous.get("pid") or not previous.get("executable") or not previous.get("release_id"):
        reasons.append("previous runtime identity is incomplete")
    if previous.get("release_id") == "unknown":
        reasons.append("recorded previous release identity is unknown")
    if observed.get("main_pid") != previous.get("pid"):
        reasons.append("systemd PID does not match the recorded previous process")
    if observed.get("executable") != previous.get("executable"):
        reasons.append("running executable does not match the recorded previous release")
    receipt = observed.get("deployment_receipt") or {}
    if not previous.get("release_id") or receipt.get("release_id") != previous.get("release_id"):
        reasons.append("startup receipt identity is missing or changed")
    if receipt.get("pid") != previous.get("pid"):
        reasons.append("startup receipt PID does not match the recorded process")
    if not isinstance(expected_routes, list) or not expected_routes:
        reasons.append("expected route set is missing")
    if not isinstance(observed_routes, dict):
        reasons.append("live controller set is unavailable")
        observed_routes = {}
    if set(observed_routes) != set(expected_routes or []):
        reasons.append("live controller set does not match the recorded route set")
    for name in expected_routes or []:
        route = observed_routes.get(name)
        if not isinstance(route, dict):
            reasons.append(f"route {name} status is unavailable")
            continue
        if route.get("draining") is not True:
            reasons.append(f"route {name} is not confirmed drained")
        if route.get("shutting_down") is not False:
            reasons.append(f"route {name} shutdown state is uncertain")
        if route.get("active_upstream") != 0 or route.get("queued") != 0:
            reasons.append(f"route {name} has unsettled work")
    if observed.get("shutdown_complete") is not False:
        reasons.append("process shutdown state is uncertain")
    return {
        "action": "blocked" if reasons else "resume_previous",
        "reasons": reasons,
    }


def reconcile_live(transaction: dict, read_unit, read_argv, control_request,
                   *, apply: bool = False) -> dict[str, Any]:
    """Read fresh unit/process/control state and optionally resume the old PID.

    Dependencies are injected so the decision and apply gate are deterministic
    in tests. ``control_request`` must be the authenticated local control CLI.
    """
    raw_unit = read_unit()
    try:
        unit = dict(line.split("=", 1) for line in raw_unit.splitlines()
                    if "=" in line)
        pid = int(unit.get("MainPID", "0"))
    except (TypeError, ValueError):
        unit, pid = {}, 0
    active = unit.get("ActiveState") == "active"
    try:
        argv = read_argv(pid) if pid > 0 else []
    except (OSError, ValueError):
        argv = []
    try:
        status = control_request("status", expected_pid=pid) if active else {}
    except Exception:
        status = {}
    observed = {
        "main_pid": pid,
        "executable": argv[0] if argv else "",
        "deployment_receipt": status.get("deployment_receipt"),
        "controllers": status.get("controllers"),
        "shutdown_complete": False if active else True,
    }
    decision = recovery_decision(transaction, observed)
    decision["observed"] = {
        "active_state": unit.get("ActiveState", "unknown"),
        "main_pid": pid,
        "executable_matches": bool(argv and argv[0] ==
                                     (transaction.get("previous") or {}).get("executable")),
        "receipt_release_id": ((status.get("deployment_receipt") or {}).get(
            "release_id")),
        "routes": sorted((status.get("controllers") or {}).keys()),
    }
    if decision["action"] != "resume_previous" or not apply:
        decision["applied"] = False
        return decision

    try:
        control_request("resume", expected_pid=pid)
        after = control_request("status", expected_pid=pid)
    except Exception as exc:
        decision.update(action="blocked", applied=False,
                        reasons=[f"authenticated resume/status failed: {type(exc).__name__}"])
        return decision
    routes = after.get("controllers")
    expected = transaction.get("expected_routes") or []
    failures = []
    if not isinstance(routes, dict) or set(routes) != set(expected):
        failures.append("post-resume controller set changed")
    else:
        for name in expected:
            route = routes.get(name) or {}
            if route.get("draining") is not False or route.get("shutting_down") is not False:
                failures.append(f"route {name} did not confirm resumed state")
    receipt_after = after.get("deployment_receipt") or {}
    if receipt_after.get("pid") != pid or receipt_after.get("release_id") != (
            transaction.get("previous") or {}).get("release_id"):
        failures.append("post-resume process identity changed")
    decision["applied"] = not failures
    if failures:
        # Best-effort close admission again if the postcondition was not
        # observed. Report the failed verification even if the drain call works.
        try:
            control_request("pause", expected_pid=pid)
        except Exception:
            pass
        decision.update(action="blocked", reasons=failures)
    else:
        decision["action"] = "previous_resumed"
        decision["reasons"] = []
    return decision


def _systemd_and_proc_observation():
    result = subprocess.run(
        ["systemctl", "--user", "show", "fi-gateway.service", "--no-pager",
         "-p", "MainPID", "-p", "ActiveState"],
        check=True, capture_output=True, text=True, timeout=5)

    def read_argv(pid: int) -> list[str]:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        return [item.decode("utf-8", "replace") for item in raw.split(b"\0")
                if item]

    return result.stdout, read_argv


def _live_control_request(command: str, *, expected_pid: int) -> dict:
    from gateway.runtime.operator_cli import _control_request
    return _control_request(command, expected_peer_pid=expected_pid)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    checkpoint = commands.add_parser("checkpoint")
    checkpoint.add_argument("--path", required=True)
    checkpoint.add_argument("--stage", required=True,
                            choices=("prepared", "drained",
                                     "candidate_override_written",
                                     "candidate_started", "complete"))
    checkpoint.add_argument("--previous-pid", required=True, type=int)
    checkpoint.add_argument("--previous-executable", required=True)
    checkpoint.add_argument("--previous-release-id", required=True)
    checkpoint.add_argument("--candidate-release-id", required=True)
    checkpoint.add_argument("--expected-route", action="append", required=True)
    dropin = commands.add_parser("write-candidate-dropin")
    dropin.add_argument("--path", required=True)
    dropin.add_argument("--release-root", required=True)
    decide = commands.add_parser("decide")
    decide.add_argument("--transaction", required=True)
    decide.add_argument("--observation", required=True)
    recover = commands.add_parser("recover-previous")
    recover.add_argument("--transaction", required=True)
    recover.add_argument("--apply", action="store_true",
                         help="resume only after fresh live evidence passes every gate")
    args = parser.parse_args(argv)
    if args.command == "checkpoint":
        # The route inventory is derived once from authenticated live
        # status at the prepared stage and must remain identical through
        # every later checkpoint in the transaction. A mismatch fails
        # closed and leaves the previous checkpoint untouched.
        target = Path(args.path)
        if target.exists():
            try:
                previous = json.loads(target.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                print("checkpoint route validation failed: existing "
                      "transaction is unreadable", file=sys.stderr)
                return 1
            previous_routes = previous.get("expected_routes")
            if (not isinstance(previous_routes, list)
                    or set(previous_routes) != set(args.expected_route)
                    or len(previous_routes) != len(args.expected_route)):
                print("checkpoint route validation failed: expected routes "
                      "must match the prepared route inventory exactly",
                      file=sys.stderr)
                return 1
            if (previous.get("previous") != {
                    "pid": args.previous_pid,
                    "executable": args.previous_executable,
                    "release_id": args.previous_release_id}
                    or previous.get("candidate") != {
                        "release_id": args.candidate_release_id}):
                print("checkpoint identity validation failed: previous and "
                      "candidate identity must not change mid-transaction",
                      file=sys.stderr)
                return 1
        write_transaction(args.path, {
            "stage": args.stage,
            "candidate_override_written": args.stage in {
                "candidate_override_written", "candidate_started", "complete"},
            "candidate_started": args.stage in {"candidate_started", "complete"},
            "previous": {
                "pid": args.previous_pid,
                "executable": args.previous_executable,
                "release_id": args.previous_release_id,
            },
            "candidate": {"release_id": args.candidate_release_id},
            "expected_routes": args.expected_route,
        })
        return 0
    if args.command == "write-candidate-dropin":
        write_candidate_dropin(args.path, args.release_root)
        return 0
    with open(args.transaction, encoding="utf-8") as handle:
        transaction = json.load(handle)
    if args.command == "recover-previous":
        raw_unit, read_argv = _systemd_and_proc_observation()
        decision = reconcile_live(
            transaction, lambda: raw_unit, read_argv, _live_control_request,
            apply=args.apply)
        print(json.dumps(decision, indent=2, sort_keys=True))
        return 0 if decision["action"] in {"resume_previous", "previous_resumed"} else 1
    with open(args.observation, encoding="utf-8") as handle:
        observed = json.load(handle)
    decision = recovery_decision(transaction, observed)
    print(json.dumps(decision, indent=2, sort_keys=True))
    return 0 if decision["action"] == "resume_previous" else 1


if __name__ == "__main__":
    raise SystemExit(main())
