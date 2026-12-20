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

Deployment-activation attribution: when readiness is degraded BECAUSE
admission is draining, the probe consults the deployment transaction
(default ``~/.local/state/locus/deployment-transaction.json``). A
candidate that has started but not completed its activation stages is
reported as ``deployment_activation_pending`` -- separately from provider
failure and from source drift -- with the recorded stage, age, and whether
the planned drain has exceeded its activation window
(``--activation-window``, default from ``LOCUS_ACTIVATION_WINDOW_SECONDS``
or 1800 seconds). A prolonged pending activation is additionally appended
as a content-free JSONL alert next to the transaction
(``readiness-alerts.jsonl``), bounded by two-generation rotation. The
verdict and exit code are unchanged: an intentional drain is still an
unready gateway, never a pass.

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
                        HTTP != 200, or a GENUINE serving gate fails:
                        admission not accepting work (drain, shutdown,
                        unavailable), runtime publication incomplete,
                        credential-health durability degraded AND blocking
                        ready, or the Go authority blocking in Go mode.
                        Serving state dominates: a stale release that also
                        fails readiness reports DEGRADED_READINESS (drift
                        is still recorded in the observations). exit 1.
                        The aggregate ready=false flag alone is NOT a
                        serving failure: when the gateway answers 200 with
                        ready=false ONLY because the optional provider
                        health views are unconfigured (marker
                        provider_readiness_not_configured, genuine gates
                        clean), the verdict is not degraded. An unexplained
                        ready=false still fails closed.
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

Strict qualification mode (--strict --expected-manifest FILE, with a status
credential via --status-key or --status-key-file) additionally requires an
authenticated status receipt whose release_id, deployed_commit, and
code_identity all match the approved staged manifest. The observation
document then carries receipt.identity_verification:

  matched-approved-manifest  authenticated receipt matches the manifest
  failed                     authenticated identity missing or mismatched
  authenticated              non-strict mode, receipt read with a credential
  unverified                 receipt gated or identity taken from elsewhere

In strict mode a serving gateway whose identity does not match the approved
manifest reports UNKNOWN (exit 4), never HEALTHY; a non-serving gateway
still reports DEGRADED_READINESS with identity_verification recording
whether the manifest matched. Compatibility mode without --strict is
observation only: it cannot qualify a deployment identity.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import stat
import subprocess
import sys
import time
import urllib.error
import urllib.request

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LIVE_BASE_URL = "http://127.0.0.1:18769"
STATUS_HEADER = "X-Locus-Gateway-Status-Key"
LEGACY_STATUS_HEADER = "X-FI-Gateway-Status-Key"
MAX_BODY_BYTES = 256 * 1024
DEFAULT_TRANSACTION_PATH = os.path.join(
    os.path.expanduser("~"), ".local", "state", "locus",
    "deployment-transaction.json")
DEFAULT_ACTIVATION_WINDOW_SECONDS = 1800
ALERT_FILE_NAME = "readiness-alerts.jsonl"
MAX_ALERT_FILE_BYTES = 512 * 1024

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


# Stages a deployment transaction passes between starting the candidate
# and completing the activation. While a transaction sits in any of
# these stages, the deployment's protected start drain is PLANNED, not
# an outage or an operator choice to stop serving.
ACTIVATION_PENDING_STAGES = (
    "candidate_started", "paused_verified", "activation_authorized",
    "serving_verified",
)


def read_activation_state(path: str, now: float,
                          window_seconds: float) -> dict:
    """Bounded, content-free deployment-activation attribution.

    Missing or unreadable transaction files mean NO pending activation is
    claimed: absence of evidence is not attribution. Never raises.
    """
    state: dict = {
        "pending": False, "stage": None, "since": None, "age_seconds": None,
        "prolonged": None, "candidate_release_id": "", "transaction_path": str(path or ""),
    }
    try:
        with open(path, "r", encoding="utf-8") as handle:
            raw = handle.read(65537)
        if len(raw) > 65536:
            return state
        transaction = json.loads(raw)
    except (OSError, ValueError):
        return state
    if not isinstance(transaction, dict):
        return state
    stage = str(transaction.get("stage") or "")
    candidate_started = transaction.get("candidate_started") is True or (
        stage in ACTIVATION_PENDING_STAGES)
    completed = stage == "complete"
    if not candidate_started or completed:
        return state
    state["pending"] = True
    state["stage"] = stage or "unknown"
    state["candidate_release_id"] = str(
        (transaction.get("candidate") or {}).get("release_id") or "")[:64]
    since = transaction.get("activation_since")
    if isinstance(since, (int, float)) and since > 0:
        state["since"] = float(since)
        state["age_seconds"] = round(max(0.0, float(now) - float(since)), 1)
        try:
            window = float(window_seconds)
        except (TypeError, ValueError):
            window = float(DEFAULT_ACTIVATION_WINDOW_SECONDS)
        state["window_seconds"] = round(max(1.0, window), 1)
        state["prolonged"] = state["age_seconds"] > state["window_seconds"]
    recovery = transaction.get("recovery_action")
    if isinstance(recovery, dict):
        state["recovery_action"] = str(recovery.get("action") or "")[:64]
    return state


def emit_activation_alert(path: str, record: dict) -> bool:
    """Append a bounded content-free alert; two-generation rotation.

    Best-effort and never raising: an alert-writing failure must never
    change the verdict or disable admission protection. The sandboxed
    probe needs ``ReadWritePaths`` for the alert directory (the packaged
    ``locus-readiness-probe.service`` grants ``~/.local/state/locus``).
    """
    try:
        target = os.path.abspath(os.fspath(path))
        parent = os.path.dirname(target)
        os.makedirs(parent, exist_ok=True)
        try:
            if os.path.getsize(target) > MAX_ALERT_FILE_BYTES:
                os.replace(target, target + ".old")
        except FileNotFoundError:
            pass
        line = json.dumps(record, sort_keys=True,
                          separators=(",", ":"))[:2048] + "\n"
        with open(target, "a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
        return True
    except Exception:
        return False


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


PROVIDER_READINESS_NOT_CONFIGURED = "provider_readiness_not_configured"


def serving_gate_problems(readiness: dict) -> list:
    """What is wrong with the GENUINE serving gates, each on its own.

    Provider health is an OPT-IN view (LOCUS_OPERATIONAL_VIEWS): not
    scoring it is an operator choice, so the aggregate ``ready`` flag is
    NOT the serving verdict. The verdict comes from the gates that the
    gateway itself treats as genuine serving conditions, checked
    independently so that one unavailable gate is visible even when the
    others are clean:

    - admission is not accepting work (drain, shutdown, unavailable);
    - the runtime publication is incomplete (a generation half-published);
    - credential-health durability is degraded AND blocks ready (required
      exclusions may be unknown);
    - the Go authority is blocking in Go capacity mode.

    A section that is ABSENT is unknown, not failed: absence of evidence
    is not evidence of failure. The readiness the gateway emits always
    carries these sections, so an absent one is an older gateway or a
    simplified fixture, never a withdrawn gate.
    """
    problems = []
    admission = readiness.get("admission") or {}
    if admission.get("state") != "ready":
        problems.append(
            "admission_%s" % (admission.get("state") or "unknown"))
    publication = readiness.get("runtime_publication") or {}
    if publication and publication.get("ready") is False:
        problems.append("runtime_publication_incomplete")
    durability = readiness.get("credential_health_persistence") or {}
    if durability.get("blocks_ready"):
        problems.append("credential_health_persistence_degraded")
    authority = readiness.get("go_authority") or {}
    if authority.get("blocking"):
        problems.append("go_authority_unavailable")
    return problems


def classify(obs: dict, *, strict: bool = False) -> str:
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
    gates = serving_gate_problems(readiness)
    if strict:
        # Qualification keeps the stricter requirement: readiness must be
        # the boolean True, not merely free of known serving-gate problems.
        if readiness.get("ready") is not True or gates:
            return "DEGRADED_READINESS"
    else:
        if gates:
            return "DEGRADED_READINESS"
        if readiness.get("ready") is False:
            # The gateway answers HTTP 200 with ready=false when the
            # OPTIONAL provider-health views are merely unconfigured
            # (handler_control.py appends the marker for exactly that
            # state). That is an operator choice, not a serving failure.
            # An UNEXPLAINED not-ready still fails closed: a ready flag
            # we cannot attribute is treated as withdrawn readiness.
            if PROVIDER_READINESS_NOT_CONFIGURED not in (
                    readiness.get("degraded_reasons") or []):
                return "DEGRADED_READINESS"
    if not strict and obs["drift"].get("compared") and not obs["drift"].get("match"):
        return "STALE_RELEASE"
    # LOC-R35-04: in STRICT mode the approved-manifest comparison below is
    # the authority; checkout drift is a separate informational signal, not
    # a verdict input. An approved installation next to a newer checkout is
    # not stale.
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
    accounting = obs.get("accounting") or {}
    if accounting:
        lines.append(
            "  accounting mode=%s budget=%s unresolved_liabilities=%s" % (
                accounting.get("accounting_mode") or "?",
                accounting.get("budget_mode") or "?",
                accounting.get("unresolved_liability_count", "?")))
    activation = obs.get("deployment_activation")
    if isinstance(activation, dict) and activation.get("pending"):
        lines.append(
            "  deployment activation: PENDING stage=%s age=%ss prolonged=%s "
            "candidate_release=%s recovery=%s" % (
                activation.get("stage"), activation.get("age_seconds"),
                activation.get("prolonged"),
                activation.get("candidate_release_id") or "unknown",
                activation.get("recovery_action") or "none"))
    if obs["drift"].get("code_identity_compared"):
        lines.append("  source tree digest: running=%s source=%s match=%s" % (
            (receipt.get("code_identity") or "?")[:12],
            (obs["source"].get("code_identity") or "?")[:12],
            obs["drift"].get("code_identity_match")))
    lines.append("  release identity: verification=%s release=%s" % (
        receipt.get("identity_verification", "unverified"),
        receipt.get("release_id") or "unknown"))
    return "\n".join(lines)


def observe(base_url: str, timeout: float, status_key: str, repo: str,
            *, strict: bool = False, expected_manifest: dict | None = None,
            transaction_path: str = "", activation_window_seconds: float =
            DEFAULT_ACTIVATION_WINDOW_SECONDS, now: float | None = None) -> dict:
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
                     "code_identity": "", "artifact_identity": "",
                     "artifact_state": "unavailable",
                     "identity_verification": "unverified"}
    running_commit = ""
    accounting = {}
    if gate_ok and gate_status == 200:
        gate_payload = parse_json_object(gate_body)
        deployment = (gate_payload or {}).get("deployment") or {}
        running_commit = str(deployment.get("deployed_commit") or "")
        receipt["release_id"] = str(deployment.get("release_id") or "")[:64]
        receipt["code_identity"] = str(deployment.get("code_identity") or "")[:128]
        receipt["artifact_identity"] = str(
            deployment.get("artifact_identity") or "")[:128]
        receipt["artifact_state"] = str(
            deployment.get("artifact_state") or "unavailable")[:32]
        posture = (gate_payload or {}).get("accounting") or {}
        if isinstance(posture, dict):
            accounting = {
                "available": bool(posture.get("available")),
                "accounting_mode": str(posture.get("accounting_mode") or "")[:32],
                "budget_mode": str(posture.get("budget_mode") or "")[:32],
                "unresolved_liability_count": int(
                    ((posture.get("unresolved_liabilities") or {})
                     .get("count") or 0)),
            }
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
            receipt["artifact_identity"] = str(
                deployment.get("artifact_identity") or "")[:128]
            receipt["artifact_state"] = str(
                deployment.get("artifact_state") or "unavailable")[:32]
            receipt["identity_verification"] = "authenticated"
            receipt["identity_source"] = "authenticated_status"
    # Future-proof: some builds embed identity in the readiness payload.
    readiness_payload = parse_json_object(ready_body) if ready_ok else None
    if not running_commit and isinstance(readiness_payload, dict):
        for section in ("deployment", "release", "build"):
            candidate = readiness_payload.get(section)
            if isinstance(candidate, dict) and candidate.get("deployed_commit"):
                running_commit = str(candidate.get("deployed_commit") or "")
                receipt["release_id"] = str(candidate.get("release_id") or "")[:64]
                receipt["code_identity"] = str(candidate.get("code_identity") or "")[:128]
                receipt["artifact_identity"] = str(
                    candidate.get("artifact_identity") or "")[:128]
                receipt["artifact_state"] = str(
                    candidate.get("artifact_state") or "unavailable")[:32]
                receipt["identity_source"] = "readiness_payload"
                break
    receipt["running_commit"] = (running_commit or "unknown")[:64]

    source = source_identity(repo)
    drift = assess_drift(repo, running_commit, source.get("commit", ""),
                         receipt.get("code_identity", ""),
                         source.get("code_identity", ""))
    # Attribute a drain-caused degraded readiness: a pending deployment
    # activation is reported separately from provider failure and drift.
    deployment_activation = None
    admission_payload = (readiness_payload or {}).get("admission") or {}
    if (readiness_payload is not None
            and admission_payload.get("state") == "draining"
            and transaction_path):
        deployment_activation = read_activation_state(
            transaction_path, now if now is not None else time.time(),
            activation_window_seconds)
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
        "accounting": accounting,
        "source": {"commit": source.get("commit", "unknown"),
                   "code_identity": source.get("code_identity", "unknown")},
        "drift": drift,
        "deployment_activation": deployment_activation,
    }
    verdict = classify(obs, strict=strict)
    if strict:
        expected = expected_manifest or {}
        required = {
            "release_id": expected.get("release_id"),
            "deployed_commit": expected.get("source_commit"),
            "code_identity": expected.get("code_identity"),
            # LOC-R35-04: the artifact identity is part of the approved
            # evidence. A manifest that omits it cannot be verified against
            # the running receipt, so strict mode reports UNKNOWN.
            "artifact_identity": expected.get("artifact_identity"),
        }
        actual = {
            "release_id": receipt.get("release_id"),
            "deployed_commit": running_commit,
            "code_identity": receipt.get("code_identity"),
            "artifact_identity": receipt.get("artifact_identity"),
        }
        receipt["identity_verification"] = "failed"
        if (receipt.get("authenticated_lookup") is True
                and receipt.get("identity_source") == "authenticated_status"
                and receipt.get("artifact_state") == "verified"
                and all(isinstance(value, str) and value for value in required.values())
                and all(actual[key] == value for key, value in required.items())):
            receipt["identity_verification"] = "matched-approved-manifest"
        elif verdict == "HEALTHY":
            verdict = "UNKNOWN"
    obs["verdict"] = verdict
    obs["exit_code"] = VERDICT_EXIT[obs["verdict"]]
    return obs


# --- Installed-monitor support -------------------------------------------------
# The systemd monitor (ops/systemd/locus-readiness-monitor.service) must run
# the INSTALLED probe for the active release, never the mutable checkout.
# These constants mirror ops/locus_deploy_executor.py's trusted locations.
MONITOR_APPLICATIONS_ROOT = "/usr/local/share/locus/applications"
MONITOR_DESCRIPTOR_PATH = "/usr/local/share/locus/active-release.json"
MONITOR_PYTHON = "/usr/bin/python3"
MONITOR_NO_RELEASE_EXIT = 3
_RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def resolve_monitor_command(
    descriptor_path: str = MONITOR_DESCRIPTOR_PATH,
    applications_root: str = MONITOR_APPLICATIONS_ROOT,
    python: str = MONITOR_PYTHON,
) -> tuple[list[str] | None, str]:
    """Resolve the probe argv for the ACTIVE installed release.

    Returns ``(argv, "")`` or ``(None, reason)``. Fails closed (caller
    exits 3, "monitor-no-release") when the descriptor is missing or
    unreadable, and never resolves to a release outside the applications
    root (a symlinked application_root escaping it is rejected).
    """
    try:
        with open(descriptor_path, "rb") as handle:
            data = json.loads(handle.read().decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None, "monitor-no-release"
    if not isinstance(data, dict) or data.get("schema_version") != 1:
        return None, "monitor-no-release"
    release_id = str(data.get("release_id") or "").strip()
    if not _RELEASE_ID_RE.fullmatch(release_id) or release_id in {".", ".."}:
        return None, "monitor-no-release"
    app_root = str(data.get("application_root") or "").strip()
    if not app_root:
        return None, "monitor-no-release"
    if not os.path.isabs(app_root):
        return None, "monitor-no-release"
    resolved = os.path.realpath(app_root)
    real_root = os.path.realpath(applications_root)
    if (resolved == real_root
            or os.path.commonpath([resolved, real_root]) != real_root):
        return None, "monitor-no-release"
    probe_path = os.path.join(resolved, "ops", "probe_production_state.py")
    manifest_path = os.path.join(resolved, "release_manifest.json")
    if not (os.path.isfile(probe_path) and os.path.isfile(manifest_path)):
        return None, "monitor-no-release"
    return [python, probe_path, "--strict", "--expected-manifest",
            manifest_path, "--repo", resolved], ""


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
    parser.add_argument("--transaction", default=DEFAULT_TRANSACTION_PATH,
                        help="deployment transaction used to attribute a "
                             "planned drain (pass an empty string to skip)")
    parser.add_argument("--activation-window", type=float, default=None,
                        help="seconds after which a pending deployment "
                             "activation is prolonged (default: "
                             "$LOCUS_ACTIVATION_WINDOW_SECONDS or 1800)")
    parser.add_argument("--alert-file", default="",
                        help="durable JSONL alert file for prolonged pending "
                             "activations (default: readiness-alerts.jsonl "
                             "next to the transaction)")
    parser.add_argument("--strict", action="store_true",
                        help="require authenticated receipt identity matching --expected-manifest")
    parser.add_argument("--expected-manifest", default="",
                        help="staged release_manifest.json required by --strict")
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
    expected_manifest = None
    if args.strict:
        if not status_key or not args.expected_manifest:
            print("probe_production_state: --strict requires a status key and --expected-manifest",
                  file=sys.stderr)
            return VERDICT_EXIT["UNKNOWN"]
        try:
            with open(args.expected_manifest, encoding="utf-8") as handle:
                expected_manifest = json.load(handle)
        except (OSError, ValueError):
            print("probe_production_state: unable to read expected release manifest",
                  file=sys.stderr)
            return VERDICT_EXIT["UNKNOWN"]
        if not isinstance(expected_manifest, dict):
            print("probe_production_state: expected release manifest must be an object",
                  file=sys.stderr)
            return VERDICT_EXIT["UNKNOWN"]
    window = args.activation_window
    if window is None:
        try:
            window = float(os.environ.get(
                "LOCUS_ACTIVATION_WINDOW_SECONDS",
                str(DEFAULT_ACTIVATION_WINDOW_SECONDS)))
        except (TypeError, ValueError):
            window = DEFAULT_ACTIVATION_WINDOW_SECONDS
    obs = observe(args.base_url, args.timeout, status_key, args.repo,
                  strict=args.strict, expected_manifest=expected_manifest,
                  transaction_path=args.transaction,
                  activation_window_seconds=window)
    activation = obs.get("deployment_activation")
    if (isinstance(activation, dict) and activation.get("pending")
            and activation.get("prolonged") is True):
        readiness_payload = (obs.get("readiness") or {}).get("payload") or {}
        if ((readiness_payload.get("admission") or {}).get("state")
                == "draining"):
            alert_path = args.alert_file or os.path.join(
                os.path.dirname(os.path.abspath(
                    args.transaction or DEFAULT_TRANSACTION_PATH)),
                ALERT_FILE_NAME)
            # Durable, content-free escalation. Never affects the verdict.
            emit_activation_alert(alert_path, {
                "event": "deployment_activation_pending",
                "verdict": obs["verdict"],
                "stage": activation.get("stage"),
                "age_seconds": activation.get("age_seconds"),
                "window_seconds": activation.get("window_seconds"),
                "since": activation.get("since"),
                "candidate_release_id": activation.get(
                    "candidate_release_id"),
                "recovery_action": activation.get("recovery_action"),
                "base_url": obs.get("base_url"),
                "observed_at": time.time(),
            })
    if args.json:
        print(json.dumps(obs, indent=2, sort_keys=True))
    else:
        print(summarize(obs))
    return int(obs["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
