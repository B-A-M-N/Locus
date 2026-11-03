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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

REPO = os.path.dirname(os.path.abspath(__file__))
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
                            "failed_effects": []},
}

LIVE_LIKE_DEGRADED = {
    "status": "unready",
    "ready": False,
    "core_usable": [],
    "degraded_providers": [],
    "admission": {"state": "unavailable", "draining_routes": [],
                  "shutting_down_routes": [],
                  "unavailable_routes": ["0", "1", "2", "3", "4", "5", "6"]},
    "degraded_reasons": ["admission_state_unavailable"],
    "runtime_publication": {"generation": 1, "ready": True,
                            "failed_effects": []},
}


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
    Git configuration rather than inventing an author of its own.
    """
    env = dict(os.environ)
    for name in tuple(env):
        if name.startswith("GIT_"):
            env.pop(name, None)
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


def test_status_key_file_requires_private_permissions(tmp_path):
    from ops.probe_production_state import read_status_key_file

    key_path = tmp_path / "status-key"
    key_path.write_text("opaque-test-value\n", encoding="utf-8")
    os.chmod(key_path, 0o600)
    assert read_status_key_file(str(key_path)) == "opaque-test-value"
    os.chmod(key_path, 0o640)
    with pytest.raises(ValueError, match="private regular file"):
        read_status_key_file(str(key_path))

