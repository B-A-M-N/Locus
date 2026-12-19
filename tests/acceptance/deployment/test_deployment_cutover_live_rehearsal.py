"""Real live-process integration rehearsal for Phase 2 cutover & recovery (LOC-R18-13, LOC-R18-14).

Spawns REAL processes on isolated loopback ports and private temp Unix sockets:
- Real Go `concurrencyd` binary (installed `/usr/local/share/locus/current/bin/concurrencyd`)
- Real `ops/run_operator_broker.py`
- Real synthetic loopback upstream HTTP server
- Real `locus` gateway (`gateway.runtime.entrypoint:main`) starting PAUSED (`LOCUS_START_PAUSED=1`)
  in Go capacity mode (`LOCUS_CAPACITY_MODE=go`), publishing its runtime policy and advancing
  the Go authority policy revision live!
- Real `locus-dashboard` (`gateway.dashboard:main`)
- Real `locus resume` CLI with `HOME=/nonexistent`, `PYTHONNOUSERSITE=1`, `LOCUS_CONTROL_SOCKET`,
  and `LOCUS_STATE_DIR` (exact `ControlExecutionProfile` contract)

Exercises `ops/locus_deploy_executor.py` verification, reconciliation, and transaction
machinery against LIVE responses — no mocks for HTTP, status keys, Go authority RPCs,
broker RPCs, policy revision advance, or control-socket resume.
"""
from __future__ import annotations

import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import pytest

from gateway.runtime.go_capacity_authority import GoCapacityAuthority
from gateway.runtime.operator_broker import OperatorBrokerClient
from ops import locus_deploy_executor as executor
from ops import qualify_system_go as qsg

ROOT = Path(__file__).resolve().parents[3]


def _rehearsal_preflight_run(argv, **kwargs):
    """In-process stand-in for the runuser service-identity execution.

    Evaluates the REAL accounting preflight module (from the repo, which is
    the rehearsal's installed application) with the LOCUS_* environment the
    argv carries, and returns the same CompletedProcess shape the executor
    expects (LOC-R35-001).
    """
    env = {}
    for arg in argv:
        if arg.startswith("LOCUS_") and "=" in arg:
            name, _, value = arg.partition("=")
            env[name] = value
    code = (
        "import json, os, sys\n"
        "for k, v in json.loads(sys.argv[1]).items(): os.environ[k] = v\n"
        "sys.argv = [sys.argv[0], '--json']\n"
        f"sys.path.insert(0, {str(ROOT)!r})\n"
        "sys.path.insert(0, os.environ.get('PYTHONPATH', '').split(':')[0])\n"
        "from ops.accounting_policy_preflight import main\n"
        "raise SystemExit(main())\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code, json.dumps(env)],
        capture_output=True, text=True, timeout=120,
        cwd=str(ROOT), env={**os.environ, **env},
        check=False,
    )
    return subprocess.CompletedProcess(argv, proc.returncode,
                                       stdout=proc.stdout, stderr=proc.stderr)


BUILD_CONCURRENCYD = ROOT / "build" / "bin" / "concurrencyd"
INSTALLED_CONCURRENCYD = Path("/usr/local/share/locus/current/bin/concurrencyd")


def _find_concurrencyd(tmp_path: Path | None = None) -> Path | None:
    for candidate in (BUILD_CONCURRENCYD, INSTALLED_CONCURRENCYD):
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
    if tmp_path is not None and shutil.which("go"):
        out = tmp_path / "concurrencyd"
        proc = subprocess.run(
            ["go", "build", "-trimpath", "-o", str(out), "./cmd/concurrencyd"],
            cwd=str(ROOT / "concurrency"),
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if proc.returncode == 0 and out.is_file() and os.access(out, os.X_OK):
            return out
    return None


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_unix_socket(path: Path, timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.exists():
            try:
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(0.5)
                sock.connect(str(path))
                sock.close()
                return
            except OSError:
                pass
        time.sleep(0.05)
    raise AssertionError(f"unix socket did not become ready: {path}")


def _wait_http_200(port: int, path: str, timeout_s: float = 15.0) -> int:
    deadline = time.monotonic() + timeout_s
    last_err = "no response"
    while time.monotonic() < deadline:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1.0)
        try:
            conn.request("GET", path)
            resp = conn.getresponse()
            resp.read()
            if resp.status in (200, 302):
                return resp.status
            last_err = f"HTTP {resp.status}"
        except OSError as exc:
            last_err = str(exc)
        finally:
            conn.close()
        time.sleep(0.1)
    raise AssertionError(f"http://127.0.0.1:{port}{path} did not become ready: {last_err}")


class _SyntheticUpstreamHandler(BaseHTTPRequestHandler):
    hits: int = 0

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        _SyntheticUpstreamHandler.hits += 1
        body = json.dumps({
            "id": "chatcmpl-live-rehearsal",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "live-rehearsal-ok"},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4},
        }).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def _terminate_proc(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=3.0)


@pytest.mark.skipif(
    _find_concurrencyd() is None and shutil.which("go") is None,
    reason="concurrencyd binary and go toolchain not available",
)
def test_live_process_cutover_recovery_and_policy_revision_advance_rehearsal(tmp_path):
    """LOC-R18-13, LOC-R18-14: real Go authority + broker + paused gateway + dashboard + locus resume."""
    concurrencyd = _find_concurrencyd(tmp_path)
    assert concurrencyd is not None

    uid = os.getuid()
    gid = os.getgid()
    upstream_port = _free_port()
    gw_port = _free_port()
    dash_port = _free_port()

    state_dir = tmp_path / "gw-state"
    state_dir.mkdir(mode=0o700)
    config_dir = tmp_path / "gw-config"
    config_dir.mkdir(mode=0o700)
    dash_state_dir = tmp_path / "dash-state"
    dash_state_dir.mkdir(mode=0o700)
    auth_state_dir = tmp_path / "auth-state"
    auth_state_dir.mkdir(mode=0o700)
    # Use a short /tmp dir for Unix sockets to stay well below Linux's 108-byte sun_path limit.
    sock_dir = Path(tempfile.mkdtemp(prefix="locus-reh-"))
    os.chmod(sock_dir, 0o750)
    ctrl_dir = Path(tempfile.mkdtemp(prefix="locus-ctl-"))
    os.chmod(ctrl_dir, 0o700)

    worker_sock = sock_dir / "c.sock"
    operator_sock = sock_dir / "o.sock"
    broker_sock = sock_dir / "b.sock"
    control_sock = ctrl_dir / "ctl.sock"

    # Provision real status secret & client secret in state_dir
    status_secret = secrets.token_hex(32)
    status_secret_path = state_dir / "status_secret"
    status_secret_path.write_text(status_secret + "\n", encoding="utf-8")
    status_secret_path.chmod(0o600)

    _SyntheticUpstreamHandler.hits = 0
    upstream = ThreadingHTTPServer(("127.0.0.1", upstream_port), _SyntheticUpstreamHandler)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()

    sidecar_proc: subprocess.Popen | None = None
    broker_proc: subprocess.Popen | None = None
    gw_proc: subprocess.Popen | None = None
    dash_proc: subprocess.Popen | None = None

    try:
        # 1. Start REAL Go concurrencyd (durable)
        sidecar_proc = subprocess.Popen(
            [
                str(concurrencyd),
                "-socket", str(worker_sock),
                "-operator-socket", str(operator_sock),
                "-socket-group", str(gid),
                "-worker-uids", str(uid),
                "-operator-uids", str(uid),
                "-durable",
                "-state-dir", str(auth_state_dir),
                "-ledger-path", str(auth_state_dir / "ledger.wal"),
                "-gateway-capacity", "4",
                "-foreground-reserve", "1",
                "-provider-cap", "4",
                "-max-queue-depth", "8",
                "-per-client-queue", "4",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        _wait_unix_socket(worker_sock)
        _wait_unix_socket(operator_sock)

        # 2. Start REAL operator broker
        broker_env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": "/nonexistent",
            "PYTHONNOUSERSITE": "1",
            "PYTHONPATH": str(ROOT),
            "LOCUS_CAPACITY_SOCKET": str(worker_sock),
            "LOCUS_CAPACITY_OPERATOR_SOCKET": str(operator_sock),
            "LOCUS_OPERATOR_BROKER_SOCKET": str(broker_sock),
            "LOCUS_OPERATOR_BROKER_ALLOWED_UIDS": str(uid),
            "LOCUS_OPERATOR_BROKER_GROUP": str(gid),
        }
        broker_proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "ops" / "run_operator_broker.py"),
                "--socket", str(broker_sock),
                "--capacity-socket", str(worker_sock),
            ],
            env=broker_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        _wait_unix_socket(broker_sock)

        # Observe pre-startup Go authority policy revision (analogous to rev 10 before gateway start)
        pre_health = GoCapacityAuthority(socket_path=str(worker_sock), timeout_s=3.0)._rpc("GetHealth", {})
        pre_broker = OperatorBrokerClient(socket_path=str(broker_sock), timeout_s=5.0).authority_snapshot()
        pre_verified = qsg.verify_authority_and_broker_state(
            authority_health=pre_health, broker_snapshot=pre_broker
        )
        rev_before = pre_verified["policy_revision"]
        assert rev_before >= 1

        # Build a realistic cutover plan + pre-existing FAILED journal at ACTIVATION_AUTHORIZED
        plan = {
            "schema": executor.PLAN_SCHEMA,
            "phase": "cutover",
            "created_unix": int(time.time()),
            "operator_user": "bamn",
            "release_id": "locus-live-rehearsal",
            "source_commit": "a" * 40,
            "artifact_identity": "b" * 64,
            "staged_source": str(tmp_path / "staged"),
            "configured_routes": ["default"],
            "production_env": {"LOCUS_CAPACITY_MODE": "go"},
            "policy_diff": {"preserved_keys": [], "translated_path_keys": [], "changes": {}, "unintended_policy_drift": False},
            "state_inventory": [{"domain": "accounting", "kind": "sqlite", "source": str(state_dir / "ledger.sqlite3"), "relative_path": "ledger.sqlite3"}],
            "domain_classification": {"accounting": "present"},
            "rollback_release": {
                "verified": True,
                "recoverable": True,
                "release_id": "locus-rollback0001",
                "commit": "c" * 40,
                "artifact_digest": "d" * 64,
                "recovery_reference": str(tmp_path / "rollback"),
            },
            "rollback_qualification_receipt": {"passed": True, "state_preserving_verified": True},
            "legacy_journal_sha256": "e" * 64,
            "host_baseline": {"boot_id": "rehearsal-boot"},
            "rollback_policy": "state_preserving_forward_capture",
        }
        plan["_plan_sha256"] = hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()

        journal_path = tmp_path / "cutover-transaction.json"
        lock_path = tmp_path / "cutover.lock"
        # Simulate the exact production interrupted state: STATE_MIGRATED & ACTIVATION_AUTHORIZED
        # completed earlier, candidate stopped after stale-revision failure in ACTIVATED.
        journal_path.write_text(json.dumps({
            "schema": 1,
            "plan_sha256": plan["_plan_sha256"],
            "release_id": plan["release_id"],
            "boot_id": "rehearsal-boot",
            "state": "FAILED",
            "stage": "ACTIVATED",
            "revision": 12,
            "completed_stages": [
                "PLAN_VERIFIED",
                "CANDIDATE_QUALIFIED",
                "ROLLBACK_VERIFIED",
                "INGRESS_FENCED",
                "WRITERS_QUIESCED",
                "STATE_SNAPSHOT_VERIFIED",
                "STATE_MIGRATED",
                "AUTHORITY_VERIFIED",
                "CANDIDATE_STARTED_PAUSED",
                "CANDIDATE_VERIFIED",
                "ACTIVATION_AUTHORIZED",
            ],
            "pending_stage": "ACTIVATED",
            "receipts": {
                "PLAN_VERIFIED": {"destination": str(ROOT)},
                "WRITERS_QUIESCED": {"quiesced": True},
                "STATE_SNAPSHOT_VERIFIED": {"snapshot_dir": str(tmp_path / "snap")},
                "STATE_MIGRATED": {"migrated": True},
                "AUTHORITY_VERIFIED": pre_verified,
                "CANDIDATE_VERIFIED": {"main_pid": 999999},
            },
            "rollback_reference": plan["rollback_release"],
            "updated_unix": int(time.time()),
        }), encoding="utf-8")

        def _observe_live_authority(_app: Path) -> dict:
            h = GoCapacityAuthority(socket_path=str(worker_sock), timeout_s=3.0)._rpc("GetHealth", {})
            b = OperatorBrokerClient(socket_path=str(broker_sock), timeout_s=5.0).authority_snapshot()
            verified = qsg.verify_authority_and_broker_state(authority_health=h, broker_snapshot=b)
            verified["broker_raw"] = b
            return verified

        def _start_candidate_paused(_plan: dict) -> dict:
            nonlocal gw_proc, dash_proc
            gw_env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": "/nonexistent",
                "PYTHONNOUSERSITE": "1",
                "PYTHONPATH": str(ROOT),
                "LOCUS_STATE_DIR": str(state_dir),
                "LOCUS_STATUS_API_KEY": status_secret,
                "LOCUS_CONFIG_DIR": str(config_dir),
                "LOCUS_LEDGER_PATH": str(state_dir / "ledger.sqlite3"),
                "LOCUS_LOG_FILE": str(state_dir / "requests.jsonl"),
                "LOCUS_CONTROL_SOCKET": str(control_sock),
                "LOCUS_START_PAUSED": "1",
                "LOCUS_CAPACITY_MODE": "go",
                "LOCUS_CAPACITY_SOCKET": str(worker_sock),
                "LOCUS_CAPACITY_OPERATOR_SOCKET": str(operator_sock),
                "LOCUS_OPERATOR_IDENTITY_MODE": "split_identity",
                "LOCUS_OPERATOR_BROKER_SOCKET": str(broker_sock),
                # The cutover rehearsal exercises deployment topology, not
                # the wasted-work fuse; the fuse requires the runaway_guard
                # dependency a bare checkout does not carry (LOC-R35-14
                # follow-up: the fuse gate aborted startup before the
                # rehearsal could observe anything).
                "LOCUS_FUSE": "0",
                "LOCUS_PROVIDER_ID": "freeinference",
                "LOCUS_UPSTREAM": f"http://127.0.0.1:{upstream_port}",
                "LOCUS_UPSTREAMS": "",
                "LOCUS_ENVIRONMENT_PROVIDERS": "",
                "LOCUS_ALLOW_LOOPBACK_HTTP": "1",
                "LOCUS_ALLOW_INSECURE_UPSTREAM_AUTH": "1",
                "LOCUS_FREEINFERENCE_API_KEY": "rehearsal-synthetic-key",
            }
            gw_proc = subprocess.Popen(
                [
                    sys.executable, "-c",
                    f"from gateway.runtime.entrypoint import main; raise SystemExit(main(['start', '--bind', '127.0.0.1', '--port', '{gw_port}']))",
                ],
                env=gw_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                _wait_http_200(gw_port, "/__locus_gateway_health")
            except AssertionError:
                err_out = ""
                if gw_proc.poll() is not None and gw_proc.stderr:
                    err_out = gw_proc.stderr.read().decode("utf-8", errors="replace")
                # One line: argparse/parse errors span several lines and the
                # pytest -q summary keeps only the first, which is the usage
                # line, not the cause.
                cause = " | ".join(
                    ln.strip() for ln in err_out.splitlines() if ln.strip()
                )[-600:]
                raise AssertionError(
                    f"gateway failed to start (rc={gw_proc.poll()}): {cause}")
            _wait_unix_socket(control_sock)

            dash_env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": "/nonexistent",
                "PYTHONNOUSERSITE": "1",
                "PYTHONPATH": str(ROOT),
                "LOCUS_STATE_DIR": str(dash_state_dir),
                "LOCUS_GATEWAY_URL": f"http://127.0.0.1:{gw_port}",
            }
            dash_proc = subprocess.Popen(
                [
                    sys.executable, "-c",
                    f"from gateway.dashboard import main; raise SystemExit(main(['--bind', '127.0.0.1', '--port', '{dash_port}', '--gateway', 'http://127.0.0.1:{gw_port}']))",
                ],
                env=dash_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            return {"gateway_pid": gw_proc.pid, "dashboard_pid": dash_proc.pid}

        def _verify_candidate_paused(p: dict, _auth: dict) -> dict:
            # Real authenticated status fetch using X-Locus-Gateway-Status-Key!
            deadline = time.monotonic() + 15.0
            last_err = "no response"
            while time.monotonic() < deadline:
                try:
                    st, status_body = executor._authenticated_gateway_get(
                        gw_port, "/__locus_gateway_status", status_secret_path
                    )
                    assert st == 200
                    conn = http.client.HTTPConnection("127.0.0.1", gw_port, timeout=2.0)
                    try:
                        conn.request("GET", "/__locus_gateway_readiness")
                        r_resp = conn.getresponse()
                        r_payload = json.loads(r_resp.read().decode("utf-8"))
                    finally:
                        conn.close()
                    fresh_auth = _observe_live_authority(ROOT)
                    approved_with_fp = {
                        **p,
                        "expected_policy_fingerprint": fresh_auth["policy_fingerprint"],
                    }
                    paused_check = executor.check_paused_candidate_readiness(
                        status_body,
                        r_payload,
                        approved_plan=approved_with_fp,
                        authority_observation=fresh_auth,
                        broker_observation=fresh_auth["broker_raw"],
                    )
                    return {
                        "main_pid": gw_proc.pid if gw_proc else 0,
                        "paused_readiness": paused_check,
                        "live_policy_revision": fresh_auth["policy_revision"],
                    }
                except Exception as exc:
                    last_err = str(exc)
                time.sleep(0.2)
            raise AssertionError(f"live paused verification failed: {last_err}")

        def _verify_dashboard(_p: dict) -> dict:
            http_st = _wait_http_200(dash_port, "/", timeout_s=15.0)
            return {"verified": True, "http_status": http_st, "main_pid": dash_proc.pid if dash_proc else 0}

        def _resume_and_verify_candidate(_p: dict, _auth: dict) -> dict:
            # Exercise REAL `locus resume` with HOME=/nonexistent + LOCUS_CONTROL_SOCKET + LOCUS_STATE_DIR!
            resume_env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": "/nonexistent",
                "PYTHONNOUSERSITE": "1",
                "PYTHONPATH": str(ROOT),
                "LOCUS_CONTROL_SOCKET": str(control_sock),
                "LOCUS_STATE_DIR": str(state_dir),
            }
            proc = subprocess.run(
                [sys.executable, "-c", "from gateway.runtime.entrypoint import main; raise SystemExit(main(['resume']))"],
                env=resume_env,
                capture_output=True,
                text=True,
                timeout=15.0,
                check=False,
            )
            assert proc.returncode == 0, f"locus resume failed: stdout={proc.stdout!r} stderr={proc.stderr!r}"

            deadline = time.monotonic() + 15.0
            last_err = "no response"
            while time.monotonic() < deadline:
                conn = http.client.HTTPConnection("127.0.0.1", gw_port, timeout=2.0)
                try:
                    conn.request("GET", "/__locus_gateway_readiness")
                    resp = conn.getresponse()
                    payload = json.loads(resp.read().decode("utf-8"))
                    fresh_auth = _observe_live_authority(ROOT)
                    return executor.check_canonical_readiness_predicate(
                        resp.status, payload, expected_authority=fresh_auth
                    )
                except Exception as exc:
                    last_err = f"{exc} | payload={payload}"
                finally:
                    conn.close()
                time.sleep(0.2)
            raise AssertionError(f"live serving readiness predicate failed: {last_err}")

        ran_migration = {"called": False}

        def _must_not_remigrate(*_args, **_kwargs):
            ran_migration["called"] = True
            raise AssertionError("STATE_MIGRATED must NOT be re-executed on resume!")

        ops = executor.CutoverHostOps(
            boot_id=lambda: "rehearsal-boot",
            install_app=lambda p: {"destination": str(ROOT)},
            verify_qualification=lambda p, a: {"passed": True},
            verify_rollback_release=lambda p: {"verified": True},
            install_units_and_creds=lambda p, app: {"ok": True},
            fence_legacy_ingress=lambda p: {"fenced": True},
            quiesce_legacy_writers=lambda p: {"quiesced": True},
            # The rehearsal runs unprivileged: the service-identity preflight
            # cannot execute runuser, so the rehearsal injects a runner that
            # evaluates the REAL preflight module in-process against the
            # rehearsal's effective environment (LOC-R35-001).
            accounting_preflight_runner=_rehearsal_preflight_run,
            snapshot_state=_must_not_remigrate,
            migrate_state=_must_not_remigrate,
            start_and_verify_authority=lambda app: _observe_live_authority(app),
            start_candidate_paused=_start_candidate_paused,
            verify_candidate_paused=_verify_candidate_paused,
            resume_and_verify_candidate=_resume_and_verify_candidate,
            enable_candidate_units=lambda p: {"enabled": True},
            reconcile_legacy_tx=lambda p, app, obs: {"state": "SUPERSEDED"},
            rollback_on_failure=lambda p, j, r: {"restored": False, "fenced": True, "reason": r},
            observe_host_for_resume=lambda p: {
                "boot_id": "rehearsal-boot",
                "candidate_gateway_active": False,
                "candidate_gateway_pid": 0,
                "authority_active": True,
                "migrated_state_present": True,
                "legacy_tx_superseded": False,
            },
            observe_live_authority=_observe_live_authority,
            verify_dashboard=_verify_dashboard,
        )

        # Execute the REAL cutover resume transaction!
        receipt = executor.run_cutover_transaction(
            plan, journal_path=journal_path, ops=ops, lock_path=lock_path
        )
        assert receipt["state"] == "COMPLETE"
        assert ran_migration["called"] is False
        # Prove the gateway actually published its runtime policy and advanced revision past pre-startup!
        cand_rev = receipt["receipts"]["CANDIDATE_VERIFIED"]["live_policy_revision"]
        assert cand_rev > rev_before, f"expected live policy revision advance: before={rev_before}, after={cand_rev}"
        assert receipt["receipts"]["CANDIDATE_VERIFIED"]["dashboard"]["verified"] is True
        assert receipt["receipts"]["ACTIVATED"]["readiness"]["ready"] is True
        assert receipt["receipts"]["ACTIVATED"]["readiness"]["policy_revision"] == cand_rev

        # Finally send a REAL synthetic inference request through the resumed Go-authoritative gateway!
        conn = http.client.HTTPConnection("127.0.0.1", gw_port, timeout=10.0)
        try:
            req_body = json.dumps({
                "model": "rehearsal-model",
                "messages": [{"role": "user", "content": "ping"}],
                "stream": False,
            })
            conn.request(
                "POST",
                "/v1/chat/completions",
                body=req_body,
                headers={
                    "Content-Type": "application/json",
                    "X-Locus-Local-Client": "cutover-live-rehearsal",
                },
            )
            resp = conn.getresponse()
            resp_data = json.loads(resp.read().decode("utf-8"))
            assert resp.status == 200, f"synthetic inference failed: HTTP {resp.status} {resp_data}"
            assert resp_data["choices"][0]["message"]["content"] == "live-rehearsal-ok"
            assert _SyntheticUpstreamHandler.hits == 1
        finally:
            conn.close()

        # Verify Go authority liabilities cleanly settle to 0!
        settle_deadline = time.monotonic() + 10.0
        post_obs = None
        while time.monotonic() < settle_deadline:
            try:
                post_obs = _observe_live_authority(ROOT)
                break
            except qsg.QualificationError:
                time.sleep(0.05)
        assert post_obs is not None, "Go authority liabilities did not settle to 0"
        assert post_obs["liabilities"] == {"active": 0, "queued": 0, "retained": 0, "uncertain": 0}
    finally:
        _terminate_proc(dash_proc)
        _terminate_proc(gw_proc)
        _terminate_proc(broker_proc)
        _terminate_proc(sidecar_proc)
        upstream.shutdown()
        upstream.server_close()
        shutil.rmtree(sock_dir, ignore_errors=True)
        shutil.rmtree(ctrl_dir, ignore_errors=True)
