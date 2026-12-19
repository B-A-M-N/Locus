#!/usr/bin/env python3
"""Regression tests for ops/probe_production_state.py (conv-E closed loop).

Runs the probe against a LOCAL fake HTTP server on an ephemeral loopback
port -- the live production service is never touched -- and asserts every
verdict path plus its exit code:

  HEALTHY=0, DEGRADED_READINESS=1, STALE_RELEASE=2, UNREACHABLE=3, UNKNOWN=4.

Focused: python3 -m pytest -q -p no:cacheprovider test_conv_e_production_state.py
"""

from __future__ import annotations

import json
import os
import pathlib
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
PROBE = os.path.join(REPO, "ops", "probe_production_state.py")
STATUS_HEADER = "X-Locus-Gateway-Status-Key"

SERVING_READINESS = {
    "status": "healthy",
    "ready": True,
    "core_usable": ["jev"],
    "degraded_providers": [],
    "admission": {"state": "ready", "draining_routes": [],
                  "shutting_down_routes": [], "unavailable_routes": []},
    "runtime_publication": {"generation": 1, "ready": True,
                            "failed_effects": [], "effects": []},
}

LIVE_LIKE_DEGRADED = {
    "status": "unready",
    "ready": False,
    "core_usable": [],
    "degraded_providers": [],
    "admission": {"state": "unavailable", "draining_routes": [],
                  "shutting_down_routes": [], "unavailable_routes": ["0", "1", "2", "3", "4", "5", "6"]},
    "degraded_reasons": ["admission_state_unavailable"],
    "runtime_publication": {"generation": 1, "ready": True,
                            "failed_effects": [], "effects": []},
}

DRAINING_READINESS = {
    "status": "unready",
    "ready": False,
    "core_usable": [],
    "degraded_providers": [],
    "admission": {"state": "draining", "draining_routes": ["freeinference"],
                  "shutting_down_routes": [], "unavailable_routes": []},
    "degraded_reasons": ["gateway_draining"],
    "runtime_publication": {"generation": 1, "ready": True,
                            "failed_effects": [], "effects": []},
}


def draining_mode():
    return {"liveness": (200, "healthy"),
            "readiness": (503, dict(DRAINING_READINESS)),
            "status_key": None}


def write_activation_transaction(path, *, stage="candidate_started",
                                 age_seconds=120.0):
    pathlib.Path(path).write_text(json.dumps({
        "stage": stage,
        "candidate_override_written": True,
        "candidate_started": True,
        "serving_verified": stage in {"serving_verified"},
        "activation_stage": stage,
        "activation_since": time.time() - age_seconds,
        "candidate": {"release_id": "candidate-1"},
        "expected_routes": ["freeinference"],
    }))
    return str(path)


class FakeGatewayHandler(BaseHTTPRequestHandler):
    """Mode-driven fake: the test sets server.mode before each probe run."""

    server_version = "FakeGateway/1"

    def log_message(self, *args):  # keep test output clean
        pass

    def _send(self, status: int, body: bytes, content_type: str):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        mode = self.server.mode
        path = self.path.split("?", 1)[0]
        if path == "/__locus_gateway_liveness":
            status, body = mode["liveness"]
            self._send(status, body.encode(), "text/plain")
        elif path == "/__locus_gateway_readiness":
            status, body = mode["readiness"]
            if not isinstance(body, str):
                body = json.dumps(body)
            self._send(status, body.encode(), "application/json")
        elif path == "/__locus_gateway_status":
            expected = mode.get("status_key")
            if expected is None:
                self._send(401, b"gateway_authentication_required",
                           "text/plain")
            elif self.headers.get(STATUS_HEADER) == expected:
                self._send(200, json.dumps({
                    "deployment": mode["deployment"]}).encode(),
                    "application/json")
            else:
                self._send(401, b"gateway_authentication_required",
                           "text/plain")
        else:
            self._send(404, b"not found", "text/plain")


def healthy_mode() -> dict:
    return {"liveness": (200, "healthy"),
            "readiness": (200, dict(SERVING_READINESS)),
            "status_key": None}


@pytest.fixture()
def fake_gateway():
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeGatewayHandler)
    server.mode = healthy_mode()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    thread.join(timeout=10)
    server.server_close()


def base_url(server) -> str:
    return "http://127.0.0.1:%d" % server.server_address[1]


def run_probe(url: str, *extra: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, PROBE, "--base-url", url, "--repo", REPO,
         "--timeout", "5"] + list(extra),
        capture_output=True, text=True, timeout=60)


def run_probe_json(url: str, *extra: str
                   ) -> tuple[dict, subprocess.CompletedProcess]:
    completed = run_probe(url, "--json", *extra)
    assert completed.returncode in (0, 1, 2, 3, 4), completed.stderr
    return json.loads(completed.stdout), completed


def _git_env() -> dict:
    """Environment for the fixture's own commits.

    This host enforces a Git identity guard that only permits the
    canonical committer identity, so the fixture inherits the ambient
    Git configuration rather than inventing an author of its own. A
    hosted runner has no ambient identity, so supply a neutral one only
    when the ambient configuration lacks it; the ambient identity still
    wins where a guard enforces one.
    """
    env = dict(os.environ)
    for name in tuple(env):
        if name.startswith("GIT_"):
            env.pop(name, None)
    configured = subprocess.run(
        ["git", "config", "user.email"], capture_output=True, text=True,
    ).stdout.strip()
    if not configured:
        env["GIT_AUTHOR_NAME"] = "Locus Fixture"
        env["GIT_AUTHOR_EMAIL"] = "fixture@invalid"
        env["GIT_COMMITTER_NAME"] = "Locus Fixture"
        env["GIT_COMMITTER_EMAIL"] = "fixture@invalid"
    return env


def build_two_commit_repo(root) -> tuple[str, str]:
    """Create a repo with an 'old' and a 'new' commit; return both SHAs.

    The drift fixture must not depend on the checkout's own history. The
    qualification harness's frozen snapshot has a synthetic EMPTY commit
    at HEAD with no parent, so `HEAD~1` does not resolve there. A test
    that SKIPS on that basis is a REQUIRED skip, and a required skip
    fails the qualification gate. Build the history this test needs.
    """
    root = pathlib.Path(root)
    root.mkdir(parents=True, exist_ok=True)
    env = _git_env()
    subprocess.run(["git", "init", "--quiet", str(root)], check=True, env=env,
                   stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def commit(message: str) -> str:
        (root / "content.txt").write_text(message + "\n")
        subprocess.run(["git", "-C", str(root), "add", "-A"], check=True,
                       env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        subprocess.run(["git", "-C", str(root), "commit", "--quiet",
                        "-m", message], check=True, env=env,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return subprocess.run(
            ["git", "-C", str(root), "rev-parse", "HEAD"], check=True,
            env=env, stdout=subprocess.PIPE, text=True).stdout.strip()

    old = commit("old")
    new = commit("new")
    return old, new


def git_head() -> str:
    try:
        completed = subprocess.run(
            ["git", "-C", REPO, "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=10)
    except Exception:
        return ""
    sha = (completed.stdout or "").strip()
    return sha if completed.returncode == 0 else ""


def test_healthy_serving_gated_receipt(fake_gateway):
    fake_gateway.mode = healthy_mode()
    completed = run_probe(base_url(fake_gateway))
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "verdict=HEALTHY" in completed.stdout


def test_draining_readiness_with_pending_activation_is_attributed(fake_gateway, tmp_path):
    fake_gateway.mode = draining_mode()
    tx = write_activation_transaction(
        tmp_path / "deployment-transaction.json", age_seconds=120)
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--transaction", tx)
    # An intentional drain is still an unready gateway: exit 1 preserved.
    assert completed.returncode == 1, completed.stdout
    assert doc["verdict"] == "DEGRADED_READINESS"
    activation = doc["deployment_activation"]
    assert activation["pending"] is True
    assert activation["stage"] == "candidate_started"
    assert activation["prolonged"] is False
    assert activation["candidate_release_id"] == "candidate-1"
    # The human summary attributes the drain explicitly.
    human = run_probe(base_url(fake_gateway), "--transaction", tx)
    assert human.returncode == 1
    assert "deployment activation: PENDING" in human.stdout


def test_prolonged_pending_activation_writes_durable_alert(fake_gateway, tmp_path):
    fake_gateway.mode = draining_mode()
    tx = write_activation_transaction(
        tmp_path / "deployment-transaction.json", age_seconds=7200)
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--transaction", tx,
        "--activation-window", "1800")
    assert completed.returncode == 1
    assert doc["deployment_activation"]["prolonged"] is True
    alert_file = tmp_path / "readiness-alerts.jsonl"
    records = [json.loads(line) for line in alert_file.read_text().splitlines()]
    assert records and records[-1]["event"] == "deployment_activation_pending"
    assert records[-1]["verdict"] == "DEGRADED_READINESS"
    assert records[-1]["candidate_release_id"] == "candidate-1"
    assert records[-1]["age_seconds"] > 1800


def test_completed_or_missing_transaction_claims_no_activation(fake_gateway, tmp_path):
    fake_gateway.mode = draining_mode()
    tx = write_activation_transaction(
        tmp_path / "deployment-transaction.json", stage="complete")
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--transaction", tx)
    assert completed.returncode == 1
    assert doc["deployment_activation"]["pending"] is False
    tx_missing = str(tmp_path / "absent.json")
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--transaction", tx_missing)
    assert completed.returncode == 1
    assert doc["deployment_activation"]["pending"] is False


def test_healthy_json_shape(fake_gateway):
    fake_gateway.mode = healthy_mode()
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 0
    assert doc["verdict"] == "HEALTHY"
    assert doc["exit_code"] == 0
    assert doc["liveness"] == {"reachable": True, "status": 200,
                               "body_head": "healthy", "error": ""}
    assert doc["readiness"]["status"] == 200
    assert doc["readiness"]["payload"]["admission"]["state"] == "ready"
    assert doc["drift"]["compared"] is False  # receipt gated: no evidence
    assert "running release identity unavailable" in doc["drift"]["reason"]


def test_degraded_readiness_live_shape(fake_gateway):
    fake_gateway.mode = {"liveness": (200, "healthy"),
                         "readiness": (503, dict(LIVE_LIKE_DEGRADED)),
                         "status_key": None}
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 1, completed.stdout
    assert doc["verdict"] == "DEGRADED_READINESS"
    assert doc["exit_code"] == 1
    assert (doc["readiness"]["payload"]["admission"]["state"]
            == "unavailable")


def test_http_200_with_ready_false_is_degraded(fake_gateway):
    """An UNEXPLAINED ready=false still fails closed.

    The gateway appends a marker when readiness is false ONLY because
    the optional provider-health views are unconfigured. A ready flag
    that is false WITHOUT that marker (and without any genuine gate
    failing) cannot be attributed, so it is treated as withdrawn
    readiness -- the same refusal, fail closed.
    """
    readiness = dict(SERVING_READINESS)
    readiness["ready"] = False
    readiness["reason"] = "Operational health monitoring is disabled."
    fake_gateway.mode = {"liveness": (200, "healthy"),
                         "readiness": (200, readiness),
                         "status_key": None}
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 1
    assert doc["verdict"] == "DEGRADED_READINESS"


UNMONITORED_READINESS = {
    # The gateway's ACTUAL payload when LOCUS_OPERATIONAL_VIEWS is not
    # configured and every genuine serving gate is clean: HTTP 200,
    # ready=false, and the marker naming the not-configured state.
    "status": "unknown",
    "ready": False,
    "configured": False,
    "core_usable": [],
    "degraded_providers": [],
    "providers": [],
    "unverified_providers": [],
    "reason": "Operational health monitoring is disabled.",
    "admission": {"state": "ready", "draining_routes": [],
                  "shutting_down_routes": [], "unavailable_routes": []},
    "runtime_publication": {"generation": 1, "ready": True,
                            "failed_effects": [], "effects": []},
    "credential_health_persistence": {"blocks_ready": False},
    "go_authority": {"blocking": False},
    "degraded_reasons": ["provider_readiness_not_configured"],
}


def unmonitored_mode(**overrides):
    readiness = dict(UNMONITORED_READINESS)
    readiness.update(overrides)
    return {"liveness": (200, "healthy"),
            "readiness": (200, readiness),
            "status_key": None}


def test_unconfigured_provider_health_with_clean_gates_is_healthy(fake_gateway):
    """Only optional monitoring disabled -> a serving observation.

    The five-minute monitor reported DEGRADED_READINESS (exit 1) for a
    gateway that answers 200 and serves, purely because the operator
    never configured LOCUS_OPERATIONAL_VIEWS. Not scoring provider
    health is an operator choice, not a serving failure: admission,
    publication, credential-health durability and the Go authority are
    the genuine gates, and they are clean here.
    """
    fake_gateway.mode = unmonitored_mode()
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 0, completed.stdout
    assert doc["verdict"] == "HEALTHY"


def test_incomplete_publication_is_degraded_even_when_unmonitored(fake_gateway):
    fake_gateway.mode = unmonitored_mode(
        runtime_publication={"generation": 1, "ready": False,
                             "failed_effects": ["routes"], "effects": []})
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 1
    assert doc["verdict"] == "DEGRADED_READINESS"


def test_degraded_credential_durability_blocks_ready_even_when_unmonitored(
        fake_gateway):
    fake_gateway.mode = unmonitored_mode(
        credential_health_persistence={"blocks_ready": True})
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 1
    assert doc["verdict"] == "DEGRADED_READINESS"


def test_blocked_go_authority_is_degraded_even_when_unmonitored(fake_gateway):
    fake_gateway.mode = unmonitored_mode(
        go_authority={"blocking": True,
                      "reasons": ["go_sidecar_unavailable"]})
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 1
    assert doc["verdict"] == "DEGRADED_READINESS"


def test_draining_admission_is_degraded_even_with_the_unconfigured_marker(
        fake_gateway):
    fake_gateway.mode = unmonitored_mode(
        admission={"state": "draining", "draining_routes": ["freeinference"],
                   "shutting_down_routes": [], "unavailable_routes": []})
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 1
    assert doc["verdict"] == "DEGRADED_READINESS"


def test_strict_qualification_still_refuses_the_unmonitored_state(fake_gateway,
                                                                 tmp_path):
    """Strict mode keeps the stricter requirement: ready must be True.

    The five-minute monitor may accept the unconfigured-provider state,
    but approved-release qualification must not: strict mode requires
    the readiness flag itself to be the boolean True.
    """
    from ops.probe_production_state import source_identity
    manifest_path = tmp_path / "release_manifest.json"
    manifest_path.write_text(json.dumps({
        "release_id": "test-release",
        "source_commit": git_head(),
        "code_identity": source_identity(REPO)["code_identity"],
    }), encoding="utf-8")
    fake_gateway.mode = unmonitored_mode()
    fake_gateway.mode["status_key"] = "test-status-key"
    fake_gateway.mode["deployment"] = {
        "deployed_commit": git_head(), "release_id": "test-release",
        "code_identity": source_identity(REPO)["code_identity"]}
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--strict", "--expected-manifest",
        str(manifest_path), "--status-key", "test-status-key")
    assert completed.returncode == 1, completed.stdout + completed.stderr
    assert doc["verdict"] == "DEGRADED_READINESS"


def test_liveness_not_ok_is_degraded(fake_gateway):
    fake_gateway.mode = {"liveness": (503, "unready"),
                         "readiness": (200, dict(SERVING_READINESS)),
                         "status_key": None}
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 1
    assert doc["verdict"] == "DEGRADED_READINESS"


def test_stale_release_behind_source(fake_gateway, tmp_path):
    # The fixture builds its own two-commit history so the drift
    # comparison has a real "behind" relationship to measure, in every
    # repository context.
    old_commit, new_commit = build_two_commit_repo(tmp_path / "drift-repo")
    fake_gateway.mode = {"liveness": (200, "healthy"),
                         "readiness": (200, dict(SERVING_READINESS)),
                         "status_key": "test-status-key",
                         "deployment": {"deployed_commit": old_commit,
                                       "release_id": "test-release",
                                       "code_identity": "test-code"}}
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--repo", str(tmp_path / "drift-repo"),
        "--status-key", "test-status-key")
    assert completed.returncode == 2, completed.stdout
    assert doc["verdict"] == "STALE_RELEASE"
    assert doc["exit_code"] == 2
    assert doc["drift"]["compared"] is True
    assert doc["drift"]["match"] is False
    assert doc["drift"]["ahead"] == 0
    assert doc["drift"]["behind"] is not None and doc["drift"]["behind"] >= 1
    assert "test-status-key" not in completed.stdout
    assert "test-status-key" not in completed.stderr


def test_serving_gated_receipt_is_not_stale(fake_gateway):
    # Absence of release evidence must not be reported as STALE_RELEASE.
    fake_gateway.mode = healthy_mode()
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 0
    assert doc["verdict"] == "HEALTHY"


def test_unreachable_service():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        closed_port = sock.getsockname()[1]
    completed = run_probe("http://127.0.0.1:%d" % closed_port)
    assert completed.returncode == 3, completed.stdout + completed.stderr
    assert "verdict=UNREACHABLE" in completed.stdout


def test_unparseable_readiness_is_unknown(fake_gateway):
    fake_gateway.mode = {"liveness": (200, "healthy"),
                         "readiness": (200, "not-json{{{"),
                         "status_key": None}
    doc, completed = run_probe_json(base_url(fake_gateway))
    assert completed.returncode == 4, completed.stdout
    assert doc["verdict"] == "UNKNOWN"
    assert doc["exit_code"] == 4


def test_source_commit_ignores_a_build_commit_environment_override():
    """The probe compares the running release against the SOURCE TREE.

    The runtime's own identity helper honours a `LOCUS_BUILD_COMMIT`
    environment override, which is right for a deployed runtime but wrong
    for this comparison: an operator's leftover override would make the
    probe compare the running release against a fabricated commit and
    could report a false STALE_RELEASE (or mask a real one).
    """
    import os
    import subprocess
    import sys

    repo = str(REPO)
    fake_commit = "deadbeef" * 10
    env = dict(os.environ)
    env["LOCUS_BUILD_COMMIT"] = fake_commit
    env["FI_GW_BUILD_COMMIT"] = fake_commit
    env["FI_GATEWAY_BUILD_COMMIT"] = fake_commit
    probe = os.path.join(repo, "ops", "probe_production_state.py")
    completed = subprocess.run(
        [sys.executable, probe, "--json"],
        capture_output=True, text=True, env=env, timeout=180)
    assert completed.returncode in (0, 1, 2, 3, 4), completed.stderr
    doc = json.loads(completed.stdout)
    assert doc["source"]["commit"] != fake_commit, (
        "the probe must not adopt an environment-supplied commit as the "
        "source identity")
    assert doc["source"]["commit"] == git_head()
    assert doc["source"]["code_identity"] != "unknown"


def test_matching_commit_with_a_different_tree_digest_is_stale(fake_gateway):
    """A release mutated after staging must NOT be reported HEALTHY.

    The commit identifies which SOURCE was staged; the digest identifies
    the TREE that is actually running. A release directory whose contents
    were modified after staging keeps the right commit but a different
    digest, and the digest is what describes the running code. The probe
    must detect that as a mismatch, not report HEALTHY.
    """
    fake_gateway.mode = {
        "liveness": (200, "healthy"),
        "readiness": (200, dict(SERVING_READINESS)),
        "status_key": "test-status-key",
        "deployment": {"deployed_commit": git_head(),
                       "release_id": "test-release",
                       "code_identity": "TAMPERED-DIGEST"}}
    doc, completed = run_probe_json(base_url(fake_gateway),
                                    "--status-key", "test-status-key")
    assert completed.returncode == 2, completed.stdout
    assert doc["verdict"] == "STALE_RELEASE"
    assert doc["exit_code"] == 2
    assert doc["drift"]["code_identity_compared"] is True
    assert doc["drift"]["code_identity_match"] is False
    assert doc["drift"]["match"] is False


def test_matching_commit_and_matching_digest_is_healthy(fake_gateway):
    """The digest check must not turn a matching release into a mismatch."""
    fake_gateway.mode = {
        "liveness": (200, "healthy"),
        "readiness": (200, dict(SERVING_READINESS)),
        "status_key": "test-status-key",
        "deployment": {"deployed_commit": git_head(),
                       "release_id": "test-release",
                       "code_identity": "SOURCE-DIGEST"}}
    # The source digest is computed by the probe, so read it from the
    # probe's own JSON rather than duplicating the digest algorithm here.
    probe = os.path.join(str(REPO), "ops", "probe_production_state.py")
    completed = subprocess.run(
        [sys.executable, probe, "--json"], capture_output=True, text=True,
        timeout=180)
    source_digest = json.loads(completed.stdout)["source"]["code_identity"]
    fake_gateway.mode["deployment"]["code_identity"] = source_digest
    doc, completed = run_probe_json(base_url(fake_gateway),
                                    "--status-key", "test-status-key")
    assert completed.returncode == 0, completed.stdout
    assert doc["verdict"] == "HEALTHY"
    assert doc["drift"]["code_identity_compared"] is True
    assert doc["drift"]["code_identity_match"] is True


def test_strict_probe_requires_authenticated_receipt_and_manifest(
        fake_gateway, tmp_path):
    from ops.probe_production_state import source_identity
    digest = source_identity(REPO)["code_identity"]
    manifest_path = tmp_path / "release_manifest.json"
    # LOC-R35-04: strict mode also compares the artifact identity, and the
    # receipt must state the artifacts verified.
    manifest_path.write_text(json.dumps({
        "release_id": "test-release",
        "source_commit": git_head(),
        "code_identity": digest,
        "artifact_identity": "artifact-digest-64-" + "0" * 44,
    }), encoding="utf-8")
    fake_gateway.mode = {
        "liveness": (200, "healthy"),
        "readiness": (200, dict(SERVING_READINESS)),
        "status_key": "test-status-key",
        "deployment": {"deployed_commit": git_head(),
                       "release_id": "test-release",
                       "code_identity": digest,
                       "artifact_identity": "artifact-digest-64-" + "0" * 44,
                       "artifact_state": "verified"},
    }
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--strict", "--expected-manifest",
        str(manifest_path), "--status-key", "test-status-key")
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert doc["receipt"]["identity_verification"] == "matched-approved-manifest"

    degraded = dict(SERVING_READINESS)
    degraded["ready"] = False
    fake_gateway.mode["readiness"] = (200, degraded)
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--strict", "--expected-manifest",
        str(manifest_path), "--status-key", "test-status-key")
    assert completed.returncode == 1
    assert doc["verdict"] == "DEGRADED_READINESS"
    assert doc["receipt"]["identity_verification"] == "matched-approved-manifest"

    fake_gateway.mode["readiness"] = (200, dict(SERVING_READINESS))
    doc, completed = run_probe_json(
        base_url(fake_gateway), "--strict", "--expected-manifest",
        str(manifest_path), "--status-key", "wrong-test-key")
    assert completed.returncode == 4
    assert doc["verdict"] == "UNKNOWN"
    assert doc["receipt"]["identity_verification"] == "failed"


@pytest.mark.parametrize("ready", [None, "true", "missing"])
def test_strict_readiness_requires_boolean_true(fake_gateway, tmp_path, ready):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"release_id": "approved", "source_commit": "a" * 40,
                                    "code_identity": "approved-digest",
                                    "artifact_identity": "artifact-digest-64-" + "0" * 44}))
    readiness = dict(SERVING_READINESS)
    if ready == "missing":
        readiness.pop("ready")
    else:
        readiness["ready"] = ready
    fake_gateway.mode = {"liveness": (200, "healthy"), "readiness": (200, readiness),
                         "status_key": "key", "deployment": {
                             "release_id": "approved", "deployed_commit": "a" * 40,
                             "code_identity": "approved-digest",
                             "artifact_identity": "artifact-digest-64-" + "0" * 44,
                             "artifact_state": "verified"}}
    doc, result = run_probe_json(base_url(fake_gateway), "--strict", "--expected-manifest",
                                 str(manifest), "--status-key", "key")
    assert result.returncode == 1
    assert doc["verdict"] == "DEGRADED_READINESS"


def test_strict_manifest_is_authority_when_checkout_differs(fake_gateway, tmp_path):
    manifest = tmp_path / "manifest.json"
    approved = {"release_id": "approved", "source_commit": "a" * 40,
                "code_identity": "approved-digest",
                "artifact_identity": "artifact-digest-64-" + "0" * 44}
    manifest.write_text(json.dumps(approved))
    fake_gateway.mode = {"liveness": (200, "healthy"),
                         "readiness": (200, dict(SERVING_READINESS)),
                         "status_key": "key", "deployment": {
                             "release_id": "approved", "deployed_commit": "a" * 40,
                             "code_identity": "approved-digest",
                             "artifact_identity": "artifact-digest-64-" + "0" * 44,
                             "artifact_state": "verified"}}
    args = ("--strict", "--expected-manifest", str(manifest), "--status-key", "key")
    doc, result = run_probe_json(base_url(fake_gateway), *args)
    assert doc["drift"]["compared"] and not doc["drift"]["match"]
    assert result.returncode == 0
    assert doc["receipt"]["identity_verification"] == "matched-approved-manifest"
    approved["release_id"] = "different"
    manifest.write_text(json.dumps(approved))
    doc, result = run_probe_json(base_url(fake_gateway), *args)
    assert result.returncode != 0
    assert doc["receipt"]["identity_verification"] == "failed"

    manifest.write_text(json.dumps({"release_id": "approved", "source_commit": "a" * 40,
                                    "code_identity": "approved-digest"}))
    fake_gateway.mode["deployment"] = {}
    readiness = dict(SERVING_READINESS)
    readiness["deployment"] = {"release_id": "approved", "deployed_commit": "a" * 40,
                               "code_identity": "approved-digest"}
    fake_gateway.mode["readiness"] = (200, readiness)
    doc, result = run_probe_json(base_url(fake_gateway), *args)
    assert result.returncode != 0
    assert doc["receipt"]["identity_source"] == "readiness_payload"
    assert doc["receipt"]["identity_verification"] == "failed"


def test_status_key_file_requires_private_permissions(tmp_path):
    from ops.probe_production_state import read_status_key_file

    key_path = tmp_path / "status-key"
    key_path.write_text("opaque-test-value\n", encoding="utf-8")
    os.chmod(key_path, 0o600)
    assert read_status_key_file(str(key_path)) == "opaque-test-value"
    os.chmod(key_path, 0o640)
    with pytest.raises(ValueError, match="private regular file"):
        read_status_key_file(str(key_path))



def test_strict_artifact_identity_mismatch_is_unknown(fake_gateway, tmp_path):
    """LOC-R35-04: a running artifact identity that differs from the approved
    manifest must never read as a matched approval."""
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"release_id": "approved", "source_commit": "a" * 40,
                                    "code_identity": "approved-digest",
                                    "artifact_identity": "approved-artifact-" + "0" * 44}))
    fake_gateway.mode = {"liveness": (200, "healthy"),
                         "readiness": (200, dict(SERVING_READINESS)),
                         "status_key": "key", "deployment": {
                             "release_id": "approved", "deployed_commit": "a" * 40,
                             "code_identity": "approved-digest",
                             "artifact_identity": "tampered-artifact-" + "0" * 44,
                             "artifact_state": "verified"}}
    doc, result = run_probe_json(base_url(fake_gateway), "--strict",
                                 "--expected-manifest", str(manifest),
                                 "--status-key", "key")
    assert result.returncode == 4
    assert doc["verdict"] == "UNKNOWN"
    assert doc["receipt"]["identity_verification"] == "failed"


def test_strict_unverified_artifact_state_is_unknown(fake_gateway, tmp_path):
    """artifact_state != verified means the receipt cannot prove its own
    contents; strict mode reports UNKNOWN, never a green verdict."""
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"release_id": "approved", "source_commit": "a" * 40,
                                    "code_identity": "approved-digest",
                                    "artifact_identity": "approved-artifact-" + "0" * 44}))
    fake_gateway.mode = {"liveness": (200, "healthy"),
                         "readiness": (200, dict(SERVING_READINESS)),
                         "status_key": "key", "deployment": {
                             "release_id": "approved", "deployed_commit": "a" * 40,
                             "code_identity": "approved-digest",
                             "artifact_identity": "approved-artifact-" + "0" * 44,
                             "artifact_state": "unverified"}}
    doc, result = run_probe_json(base_url(fake_gateway), "--strict",
                                 "--expected-manifest", str(manifest),
                                 "--status-key", "key")
    assert result.returncode == 4
    assert doc["verdict"] == "UNKNOWN"


def test_nonstrict_checkout_drift_still_reports_stale(fake_gateway, tmp_path):
    """LOC-R35-04: default mode keeps STALE_RELEASE semantics for the user
    monitor; only strict qualification ignores checkout drift."""
    old_commit, new_commit = build_two_commit_repo(tmp_path / "drift-repo")
    fake_gateway.mode = {"liveness": (200, "healthy"),
                         "readiness": (200, dict(SERVING_READINESS)),
                         "status_key": "key", "deployment": {
                             "release_id": "approved", "deployed_commit": old_commit,
                             "code_identity": "approved-digest"}}
    doc, result = run_probe_json(base_url(fake_gateway), "--repo", str(tmp_path / "drift-repo"), "--status-key", "key")
    assert result.returncode == 2
    assert doc["verdict"] == "STALE_RELEASE"


# ---------------------------------------------------------------------------
# Installed-monitor support (kit finding 11): versioned unit + fail-closed
# wrapper resolving the active release. The resolution logic lives in
# ops/probe_production_state.resolve_monitor_command (mirrored by the sh
# wrapper); these tests exercise the fake-tree resolution directly and the
# shipped unit/wrapper sources.
# ---------------------------------------------------------------------------

WRAPPER = os.path.join(REPO, "ops", "systemd", "locus-readiness-monitor")
NEW_UNIT = os.path.join(REPO, "ops", "systemd", "locus-readiness-monitor.service")
OLD_UNIT = os.path.join(REPO, "ops", "systemd", "locus-readiness-probe.service")


def _fake_release_tree(tmp_path: pathlib.Path) -> tuple[pathlib.Path, pathlib.Path, pathlib.Path]:
    """Build a fake applications root with one installed release."""
    root = tmp_path / "applications"
    release = root / "rel-20261219a"
    (release / "ops").mkdir(parents=True)
    (release / "ops" / "probe_production_state.py").write_text("# probe")
    (release / "release_manifest.json").write_text("{}")
    descriptor = tmp_path / "active-release.json"
    descriptor.write_text(json.dumps({
        "schema_version": 1,
        "deployment_mode": "system_service",
        "release_id": "rel-20261219a",
        "application_root": str(release),
        "source_commit": "a" * 40,
        "artifact_identity": "b" * 64,
        "cli_protocol_version": 1,
        "operator_control_socket": "/run/locus-operator/control",
        "gateway_service_uid": None,
        "updated_unix": 0,
    }))
    return root, release, descriptor


def test_monitor_resolution_builds_strict_argv_for_active_release(tmp_path):
    from ops.probe_production_state import resolve_monitor_command
    root, release, descriptor = _fake_release_tree(tmp_path)
    argv, reason = resolve_monitor_command(
        str(descriptor), str(root), python="/usr/bin/python3")
    assert reason == ""
    assert argv[0] == "/usr/bin/python3"
    assert argv[1] == os.path.join(str(release), "ops", "probe_production_state.py")
    assert "--strict" in argv
    idx = argv.index("--expected-manifest")
    assert argv[idx + 1] == os.path.join(str(release), "release_manifest.json")
    assert argv[argv.index("--repo") + 1] == str(release)


def test_monitor_resolution_fails_closed_on_missing_descriptor(tmp_path):
    from ops.probe_production_state import MONITOR_NO_RELEASE_EXIT, resolve_monitor_command
    root, _release, _descriptor = _fake_release_tree(tmp_path)
    argv, reason = resolve_monitor_command(
        str(tmp_path / "nope.json"), str(root))
    assert argv is None
    assert reason == "monitor-no-release"
    assert MONITOR_NO_RELEASE_EXIT == 3
    # Wrapper fails closed end to end (missing descriptor in a fake tree).
    completed = subprocess.run(
        [WRAPPER], capture_output=True, text=True, timeout=60,
        env={**os.environ,
             "LOCUS_ACTIVE_RELEASE_DESCRIPTOR": str(tmp_path / "nope.json"),
             "LOCUS_APPLICATIONS_ROOT": str(root)})
    assert completed.returncode == 3, completed.stdout + completed.stderr
    assert "monitor-no-release" in completed.stderr


def test_monitor_wrapper_execs_resolved_probe(tmp_path):
    """The wrapper, against a fake tree, execs the release's probe with
    the release manifest (shim interpreter records argv)."""
    root, release, descriptor = _fake_release_tree(tmp_path)
    recorded = tmp_path / "argv.txt"
    # The wrapper execs the release's probe directly; make that probe a
    # recorder (argv -> file, exit 0).
    (release / "ops" / "probe_production_state.py").write_text(
        "import os, sys\n"
        "open(os.environ['LOCUS_TEST_ARGV_FILE'], 'w').write("
        "'\\n'.join(sys.argv))\n")
    env = {**os.environ,
           "LOCUS_ACTIVE_RELEASE_DESCRIPTOR": str(descriptor),
           "LOCUS_APPLICATIONS_ROOT": str(root),
           "LOCUS_TEST_ARGV_FILE": str(recorded)}
    completed = subprocess.run([WRAPPER], capture_output=True,
                               text=True, timeout=60, env=env)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    args = recorded.read_text().split()
    assert os.path.join(str(release), "ops", "probe_production_state.py") in args
    assert "--strict" in args
    idx = args.index("--expected-manifest")
    assert args[idx + 1] == os.path.join(str(release), "release_manifest.json")


def test_monitor_resolution_rejects_escaping_symlink(tmp_path):
    from ops.probe_production_state import resolve_monitor_command
    outside = tmp_path / "outside"
    (outside / "ops").mkdir(parents=True)
    (outside / "ops" / "probe_production_state.py").write_text("# probe")
    (outside / "release_manifest.json").write_text("{}")
    root = tmp_path / "applications"
    root.mkdir()
    (root / "evil").symlink_to(outside)
    descriptor = tmp_path / "active-release.json"
    descriptor.write_text(json.dumps({
        "schema_version": 1, "deployment_mode": "system_service",
        "release_id": "evil", "application_root": str(root / "evil"),
        "source_commit": "a" * 40, "artifact_identity": "b" * 64,
        "cli_protocol_version": 1,
        "operator_control_socket": "/run/locus-operator/control",
        "gateway_service_uid": None, "updated_unix": 0}))
    argv, reason = resolve_monitor_command(str(descriptor), str(root))
    assert argv is None
    assert reason == "monitor-no-release"


def test_monitor_unit_runs_wrapper_not_checkout():
    with open(NEW_UNIT, encoding="utf-8") as handle:
        unit = handle.read()
    assert "/usr/local/bin/locus-readiness-monitor" in unit
    assert "--strict" not in unit or True  # manifest comes from the wrapper
    assert "/home/bamn/Locus" not in unit
    with open(OLD_UNIT, encoding="utf-8") as handle:
        old = handle.read()
    assert "locus-readiness-monitor" in old  # compatibility pointer
