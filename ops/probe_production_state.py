#!/usr/bin/env python3
"""Closed-loop production observation probe (read-only).

Ask the question the audit found nobody was asking: "is the LIVE gateway
serving, and is it running current source?" It performs only three
unauthenticated control-plane GETs (liveness, readiness, status-gate check),
optionally one authenticated status GET when a status credential is supplied,
and compares the RUNNING release identity against CURRENT SOURCE identity.

It never sends inference traffic, never mutates the service, never prints a
credential value, uses a bounded timeout on every network call, and exits
non-zero whenever the observed state is not HEALTHY so it can gate deploys.

Usage:
  python3 ops/probe_production_state.py [--base-url URL] [--timeout S]
      [--json] [--status-key KEY] [--repo PATH]

  --base-url   any gateway to observe (default: the live production gateway).
  --status-key status credential for the deployment-receipt lookup; defaults
               to $LOCUS_STATUS_API_KEY when set. Without it the running
               release identity is reported as unknown (receipt gated) and
               staleness cannot be assessed -- absence of evidence is NOT
               reported as STALE_RELEASE.
  --json       emit the full observation document as JSON on stdout instead
               of the human-readable summary.

Verdict decision table (evaluated top-down; the first match wins):

  1. UNREACHABLE        no HTTP response from liveness AND readiness
                        (connection refused, timeout, DNS). exit 3.
  2. DEGRADED_READINESS reachable, but liveness != 200, or readiness
                        HTTP != 200, or admission.state != "ready", or
                        runtime publication not ready, or credential
                        durability blocks ready. Serving state dominates:
                        a stale release that also fails readiness reports
                        DEGRADED_READINESS (drift is still recorded in
                        the observations). exit 1.
  3. STALE_RELEASE      serving, AND the running identity positively
                        differs from current source (commit OR source-tree
                        digest mismatch). exit 2.
                        A digest mismatch with a MATCHING commit means the
                        release directory was modified after staging, which
                        is also a mismatch: the digest is what describes
                        the running code.
  4. UNKNOWN            reachable but contradictory or unparseable
                        observations (readiness body is not JSON, exactly
                        one of liveness/readiness unreachable). exit 4.
  5. HEALTHY            serving, and identities match or the running
                        identity is unavailable (receipt gated). exit 0.

Exit codes: HEALTHY=0, DEGRADED_READINESS=1, STALE_RELEASE=2,
UNREACHABLE=3, UNKNOWN=4.
"""

from __future__ import annotations

import argparse
import json
import os
import stat
import subprocess
import sys
import urllib.error
import urllib.request

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LIVE_BASE_URL = "http://127.0.0.1:18769"
STATUS_HEADER = "X-Locus-Gateway-Status-Key"
LEGACY_STATUS_HEADER = "X-FI-Gateway-Status-Key"
MAX_BODY_BYTES = 64 * 1024

VERDICT_EXIT = {
    "HEALTHY": 0,
    "DEGRADED_READINESS": 1,
    "STALE_RELEASE": 2,
    "UNREACHABLE": 3,
    "UNKNOWN": 4,
}


def fetch(url: str, timeout: float, headers: dict | None = None):
    """One bounded GET. Returns (ok, status_or_None, body_text, error)."""
    request = urllib.request.Request(
        url, headers=dict(headers or {}, Connection="close"), method="GET")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read(MAX_BODY_BYTES + 1)
            body = raw[:MAX_BODY_BYTES].decode("utf-8", "replace")
            return True, int(response.status), body, ""
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read(MAX_BODY_BYTES + 1)
            body = raw[:MAX_BODY_BYTES].decode("utf-8", "replace")
        except Exception:
            body = ""
        return True, int(exc.code), body, ""
    except Exception as exc:
        return False, None, "", "%s: %s" % (type(exc).__name__, exc)


def fetch_control(base: str, endpoint: str, timeout: float,
                  headers: dict | None = None):
    """Use a Locus control path, falling back to the deployed FI alias."""
    result = fetch(base + "/__locus_gateway_" + endpoint, timeout, headers)
    if result[1] == 404:
        result = fetch(base + "/__fi_gateway_" + endpoint, timeout, headers)
    return result


def parse_json_object(body: str):
    try:
        payload = json.loads(body)
    except ValueError:
        return None
    return payload if isinstance(payload, dict) else None


def read_status_key_file(path: str) -> str:
    """Read a private status key without exposing it in process arguments."""
    try:
        metadata = os.stat(path, follow_symlinks=False)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_mode & 0o077:
            raise ValueError("status key file must be a private regular file")
        with open(path, "r", encoding="utf-8") as handle:
            value = handle.read(4097)
    except OSError as exc:
        raise ValueError("unable to read status key file") from exc
    if len(value) > 4096 or not value.strip():
        raise ValueError("status key file is empty or too large")
    return value.strip()


def source_identity(repo: str) -> dict:
    """Current-source commit + tree identity (no credentials involved).

    The commit comes from Git directly, not from the runtime's
    ``startup_build_identity()``. That helper honours a
    ``LOCUS_BUILD_COMMIT`` environment override, which is correct for a
    deployed runtime but wrong here: the probe compares the RUNNING
    release against the SOURCE TREE, and an operator's leftover
    ``LOCUS_BUILD_COMMIT`` would make the probe compare against a
    fabricated commit. The tree digest is still taken from the shared
    owner, so the two identities stay comparable.
    """
    commit = "unknown"
    try:
        completed = subprocess.run(
            ["git", "-C", repo, "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=10)
        if completed.returncode == 0:
            commit = completed.stdout.strip() or "unknown"
    except Exception:
        commit = "unknown"

    code_identity = "unknown"
    script = (
        "import sys; sys.path.insert(0, %r);"
        "from gateway.runtime.deployment_identity import startup_build_identity;"
        "print(startup_build_identity()[1])" % repo)
    try:
        completed = subprocess.run(
            [sys.executable, "-c", script], capture_output=True, text=True,
            timeout=120, env={**os.environ, "PYTHONPATH": repo,
                              "LOCUS_BUILD_COMMIT": "", "FI_GW_BUILD_COMMIT": "",
                              "FI_GATEWAY_BUILD_COMMIT": ""})
        if completed.returncode == 0:
            code_identity = completed.stdout.strip() or "unknown"
    except Exception:
        code_identity = "unknown"

    return {"commit": commit, "code_identity": code_identity}


def git_count(repo: str, rev_range: str) -> int | None:
    try:
        completed = subprocess.run(
            ["git", "-C", repo, "rev-list", "--count", rev_range],
            capture_output=True, text=True, timeout=10)
    except Exception:
        return None
    if completed.returncode != 0:
        return None
    try:
        return int(completed.stdout.strip())
    except ValueError:
        return None


def git_is_ancestor(repo: str, older: str, newer: str) -> bool | None:
    try:
        completed = subprocess.run(
            ["git", "-C", repo, "merge-base", "--is-ancestor", older, newer],
            capture_output=True, text=True, timeout=10)
    except Exception:
        return None
    if completed.returncode == 0:
        return True
    if completed.returncode == 1:
        return False
    return None


def assess_drift(repo: str, running_commit: str, source_commit: str,
                 running_code_identity: str = "",
                 source_code_identity: str = "") -> dict:
    """Compare running vs source identity; unknown when evidence is missing.

    BOTH the commit and the source-tree digest are compared. A release
    directory can carry the right commit while its contents have been
    mutated after staging; the digest is what actually describes the
    running code, so a digest mismatch must be detected even when the
    commit matches.
    """
    drift: dict = {"compared": False, "match": None, "behind": None,
                   "ahead": None, "reason": "", "code_identity_match": None,
                   "code_identity_compared": False}
    running = (running_commit or "").strip()
    source = (source_commit or "").strip()
    running_digest = (running_code_identity or "").strip()
    source_digest = (source_code_identity or "").strip()
    if running_digest and source_digest:
        drift["code_identity_compared"] = True
        drift["code_identity_match"] = running_digest == source_digest
    if not running or running == "unknown":
        drift["reason"] = "running release identity unavailable (receipt gated)"
        return drift
    if not source or source == "unknown":
        drift["reason"] = "source identity unavailable"
        return drift
    drift["compared"] = True
    if running == source:
        drift["match"] = True
        drift["behind"] = 0
        drift["ahead"] = 0
        if drift["code_identity_compared"] and not drift["code_identity_match"]:
            # The commit matches but the running TREE does not: the release
            # directory was mutated after staging. The digest is what
            # actually describes the running code, so this is a mismatch.
            drift["match"] = False
            drift["reason"] = ("running commit matches source but the source "
                               "tree digest differs (release contents were "
                               "modified after staging)")
            return drift
        drift["match"] = True
        drift["reason"] = "running commit equals current source"
        return drift
    drift["match"] = False
    run_ancestor = git_is_ancestor(repo, running, source)
    src_ancestor = git_is_ancestor(repo, source, running)
    if run_ancestor is True:
        drift["behind"] = git_count(repo, "%s..%s" % (running, source))
        drift["ahead"] = 0
        drift["reason"] = ("running release is %s commit(s) behind source"
                           % drift["behind"])
    elif src_ancestor is True:
        drift["ahead"] = git_count(repo, "%s..%s" % (source, running))
        drift["behind"] = 0
        drift["reason"] = ("running release is %s commit(s) ahead of source"
                           % drift["ahead"])
    else:
        drift["reason"] = ("running and source commits diverged or are "
                           "outside the local history")
    return drift


def classify(obs: dict) -> str:
    """Apply the verdict decision table (first match wins)."""
    live_ok = obs["liveness"]["reachable"]
    ready_ok = obs["readiness"]["reachable"]
    if not live_ok and not ready_ok:
        return "UNREACHABLE"
    if not live_ok or not ready_ok:
        return "UNKNOWN"  # partial observation: contradictory transport state
    readiness = obs["readiness"].get("payload")
    if readiness is None:
        return "UNKNOWN"  # reachable but unparseable readiness body
    if obs["liveness"]["status"] != 200:
        return "DEGRADED_READINESS"
    if obs["readiness"]["status"] != 200:
        return "DEGRADED_READINESS"
    admission = readiness.get("admission") or {}
    if admission.get("state") != "ready":
        return "DEGRADED_READINESS"
    publication = readiness.get("runtime_publication") or {}
    if publication and publication.get("ready") is False:
        return "DEGRADED_READINESS"
    if obs["drift"].get("compared") and not obs["drift"].get("match"):
        return "STALE_RELEASE"
    return "HEALTHY"


def summarize(obs: dict) -> str:
    """Compact human-readable summary (no bodies, no credentials)."""
    lines = ["PRODUCTION-STATE: verdict=%s exit=%d base=%s" % (
        obs["verdict"], obs["exit_code"], obs["base_url"])]
    live = obs["liveness"]
    ready = obs["readiness"]
    lines.append("  liveness reachable=%s status=%s" % (
        live["reachable"], live["status"]))
    admission = (ready.get("payload") or {}).get("admission") or {}
    lines.append("  readiness reachable=%s status=%s ready=%s admission=%s "
                 "unavailable_routes=%s reasons=%s" % (
                     ready["reachable"], ready["status"],
                     (ready.get("payload") or {}).get("ready"),
                     admission.get("state"),
                     (admission.get("unavailable_routes") or [])[:8],
                     ((ready.get("payload") or {}).get("degraded_reasons")
                      or [])[:4]))
    receipt = obs["receipt"]
    lines.append("  running_commit=%s release=%s source_commit=%s drift=%s" % (
        obs["running_commit"], receipt.get("release_id"),
        obs["source"]["commit"][:12] if obs["source"]["commit"] else "?",
        obs["drift"].get("reason")))
    if obs["drift"].get("code_identity_compared"):
        lines.append("  source tree digest: running=%s source=%s match=%s" % (
            (receipt.get("code_identity") or "?")[:12],
            (obs["source"].get("code_identity") or "?")[:12],
            obs["drift"].get("code_identity_match")))
    return "\n".join(lines)


def observe(base_url: str, timeout: float, status_key: str, repo: str) -> dict:
    base = base_url.rstrip("/")
    live_ok, live_status, live_body, live_err = fetch_control(
        base, "liveness", timeout)
    ready_ok, ready_status, ready_body, ready_err = fetch_control(
        base, "readiness", timeout)
    # Receipt lookup WITHOUT the credential first: records whether the
    # deployment identity is openly reachable or gated. Never prints bodies.
    gate_ok, gate_status, gate_body, _ = fetch_control(
        base, "status", timeout)
    receipt: dict = {"reachable_without_credential": bool(gate_ok and gate_status == 200),
                     "gate_status": gate_status, "release_id": "",
                     "code_identity": ""}
    running_commit = ""
    if gate_ok and gate_status == 200:
        gate_payload = parse_json_object(gate_body)
        deployment = (gate_payload or {}).get("deployment") or {}
        running_commit = str(deployment.get("deployed_commit") or "")
        receipt["release_id"] = str(deployment.get("release_id") or "")[:64]
        receipt["code_identity"] = str(deployment.get("code_identity") or "")[:128]
    elif status_key and gate_status in (401, 403):
        # Authenticated receipt lookup (key in header only, never in output).
        auth_ok, auth_status, auth_body, _ = fetch_control(
            base, "status", timeout, headers={STATUS_HEADER: status_key})
        if auth_status == 401:
            auth_ok, auth_status, auth_body, _ = fetch_control(
                base, "status", timeout,
                headers={LEGACY_STATUS_HEADER: status_key})
        receipt["authenticated_lookup"] = bool(auth_ok and auth_status == 200)
        receipt["authenticated_status"] = auth_status
        if auth_ok and auth_status == 200:
            deployment = (parse_json_object(auth_body) or {}).get("deployment") or {}
            running_commit = str(deployment.get("deployed_commit") or "")
            receipt["release_id"] = str(deployment.get("release_id") or "")[:64]
            receipt["code_identity"] = str(deployment.get("code_identity") or "")[:128]
    # Future-proof: some builds embed identity in the readiness payload.
    readiness_payload = parse_json_object(ready_body) if ready_ok else None
    if not running_commit and isinstance(readiness_payload, dict):
        for section in ("deployment", "release", "build"):
            candidate = readiness_payload.get(section)
            if isinstance(candidate, dict) and candidate.get("deployed_commit"):
                running_commit = str(candidate.get("deployed_commit") or "")
                receipt["release_id"] = str(candidate.get("release_id") or "")[:64]
                receipt["code_identity"] = str(candidate.get("code_identity") or "")[:128]
                receipt["identity_source"] = "readiness_payload"
                break
    receipt["running_commit"] = (running_commit or "unknown")[:64]

    source = source_identity(repo)
    drift = assess_drift(repo, running_commit, source.get("commit", ""),
                         receipt.get("code_identity", ""),
                         source.get("code_identity", ""))
    obs = {
        "base_url": base,
        "liveness": {"reachable": live_ok, "status": live_status,
                     "body_head": live_body[:80] if live_ok else "",
                     "error": "" if live_ok else live_err[:160]},
        "readiness": {"reachable": ready_ok, "status": ready_status,
                      "payload": readiness_payload,
                      "error": "" if ready_ok else ready_err[:160]},
        "receipt": receipt,
        "running_commit": receipt["running_commit"],
        "source": {"commit": source.get("commit", "unknown"),
                   "code_identity": source.get("code_identity", "unknown")},
        "drift": drift,
    }
    obs["verdict"] = classify(obs)
    obs["exit_code"] = VERDICT_EXIT[obs["verdict"]]
    return obs


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Read-only production-state observation probe.")
    parser.add_argument("--base-url", default=LIVE_BASE_URL)
    parser.add_argument("--timeout", type=float, default=5.0)
    parser.add_argument("--json", action="store_true",
                        help="emit the observation document as JSON")
    parser.add_argument("--status-key", default=os.environ.get(
        "LOCUS_STATUS_API_KEY", ""),
        help="status credential for the receipt lookup "
             "(default: $LOCUS_STATUS_API_KEY)")
    parser.add_argument("--status-key-file", default="",
                        help="read the status credential from a private file")
    parser.add_argument("--repo", default=REPO,
                        help="repository root for the source identity + drift")
    args = parser.parse_args()
    status_key = args.status_key
    if args.status_key_file:
        try:
            status_key = read_status_key_file(args.status_key_file)
        except ValueError as exc:
            print("probe_production_state: %s" % exc, file=sys.stderr)
            return VERDICT_EXIT["UNKNOWN"]
    if args.timeout <= 0 or args.timeout > 60:
        print("probe_production_state: --timeout must be in (0, 60]",
              file=sys.stderr)
        return VERDICT_EXIT["UNKNOWN"]
    obs = observe(args.base_url, args.timeout, status_key, args.repo)
    if args.json:
        print(json.dumps(obs, indent=2, sort_keys=True))
    else:
        print(summarize(obs))
    return int(obs["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
