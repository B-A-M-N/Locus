#!/usr/bin/env python3
"""Maintained, parameterized system-service Go qualification and authority readiness.

Addresses LOC-D05, LOC-D07, LOC-R08, LOC-R09, and LOC-R14:
- Private system-service Go qualification uses EXCLUSIVELY private worker,
  operator, and broker sockets resolved strictly inside the private root.
- Explicitly rejects any effective socket configuration pointing at or
  resolving to the installed authority or operator broker before starting.
- Emits a schema-v2 qualification receipt bound to the complete executable
  identity (source commit, artifact digest, execution environment digest,
  authority binary digest, service template digest, config digest, service UID).
- Canonical installed-authority verifier requires explicit types and values
  for every field (no missing-as-zero defaults) and broker/authority agreement.
- Cleanup is independently guarded per resource and verified before issuing
  the final receipt.
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Mapping

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

#: Installed authority/broker socket prefixes that private qualification MUST refuse.
INSTALLED_SOCKET_PREFIXES = (
    "/run/locus-concurrency/",
    "/run/locus-operator-broker/",
)

PRIVATE_SOCKET_KEYS = (
    "LOCUS_CAPACITY_SOCKET",
    "LOCUS_CAPACITY_OPERATOR_SOCKET",
    "LOCUS_OPERATOR_BROKER_SOCKET",
)

RECEIPT_SCHEMA = 2
_HEX64 = re.compile(r"^[a-f0-9]{64}$")


class QualificationError(RuntimeError):
    """A fail-closed qualification or readiness precondition error."""


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _strict_nonneg_int(mapping: Mapping[str, Any], key: str) -> int:
    """Require an explicit nonnegative integer; never default missing/None to zero (LOC-R09)."""
    if key not in mapping:
        raise QualificationError(f"missing required integer field: {key}")
    val = mapping[key]
    if type(val) is not int or val < 0:
        raise QualificationError(f"invalid nonnegative integer field {key}: {val!r}")
    return val


def _strict_bool(mapping: Mapping[str, Any], key: str) -> bool:
    if key not in mapping:
        raise QualificationError(f"missing required boolean field: {key}")
    val = mapping[key]
    if type(val) is not bool:
        raise QualificationError(f"invalid boolean field {key}: {val!r}")
    return val


def validate_private_socket_binding(
    effective_env: Mapping[str, str],
    *,
    private_root: str | os.PathLike[str] | None = None,
) -> dict[str, str]:
    """Refuse any private qualification binding resolving outside the private root (LOC-D05, LOC-R14)."""
    resolved_root = os.path.realpath(os.fspath(private_root)) if private_root is not None else None
    resolved: dict[str, str] = {}
    for key in PRIVATE_SOCKET_KEYS:
        raw = str(effective_env.get(key, "") or "").strip()
        if not raw or not os.path.isabs(raw):
            raise QualificationError(
                f"private qualification requires an explicit absolute {key}"
            )
        real_path = os.path.realpath(raw)
        for forbidden in INSTALLED_SOCKET_PREFIXES:
            prefix = os.path.realpath(forbidden.rstrip("/"))
            if real_path == prefix or real_path.startswith(prefix + os.sep):
                raise QualificationError(
                    f"private qualification refused installed socket binding for {key}: {real_path}"
                )
        if resolved_root is not None:
            if not (real_path == resolved_root or real_path.startswith(resolved_root + os.sep)):
                raise QualificationError(
                    f"private qualification socket {key} resolves outside private root: {real_path}"
                )
        resolved[key] = real_path
    if len(set(resolved.values())) != len(PRIVATE_SOCKET_KEYS):
        raise QualificationError("private qualification sockets must be distinct paths")
    return resolved


def load_approved_policy_receipt(path: str | os.PathLike[str]) -> dict[str, Any]:
    """Load an approved policy receipt file (never a hardcoded historical constant)."""
    receipt_path = Path(path)
    if receipt_path.is_symlink() or not receipt_path.is_file():
        raise QualificationError("approved policy receipt must be an existing regular file")
    try:
        data = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise QualificationError("approved policy receipt is unreadable") from exc
    if not isinstance(data, dict):
        raise QualificationError("approved policy receipt must be a JSON object")
    fp = data.get("policy_fingerprint")
    if not isinstance(fp, str) or not _HEX64.fullmatch(fp.lower()):
        raise QualificationError("approved policy receipt is missing a valid policy_fingerprint")
    return {
        "policy_fingerprint": fp.lower(),
        "approved_at": data.get("approved_at"),
        "source_path": str(receipt_path),
    }


def verify_authority_and_broker_state(
    *,
    authority_health: Mapping[str, Any],
    broker_snapshot: Mapping[str, Any],
    expected_policy_receipt: Mapping[str, Any] | None = None,
    allow_draining: bool = False,
) -> dict[str, Any]:
    """Canonical strict verifier for authority + broker state (LOC-R09).

    Never defaults missing liability counts, booleans, or identity fields.
    """
    if not isinstance(authority_health, Mapping):
        raise QualificationError("authority health payload must be an object")
    if authority_health.get("ok") is not True:
        raise QualificationError("installed authority health check is not ok")
    if _strict_bool(authority_health, "recovery_pending") is True:
        raise QualificationError("installed authority recovery gate is still pending")
    if not allow_draining and _strict_bool(authority_health, "draining") is True:
        raise QualificationError("installed authority is draining")

    epoch_key = "epoch" if "epoch" in authority_health else "authority_epoch"
    epoch = _strict_nonneg_int(authority_health, epoch_key)
    policy_rev = _strict_nonneg_int(authority_health, "policy_revision")
    policy_fp = str(authority_health.get("policy_fingerprint") or "").lower()
    if epoch <= 0 or policy_rev <= 0 or not _HEX64.fullmatch(policy_fp):
        raise QualificationError("installed authority epoch or policy metadata is invalid")

    instance_id = str(
        authority_health.get("authority_instance_id")
        or authority_health.get("instance_id")
        or ""
    ).strip()
    if not instance_id:
        raise QualificationError("installed authority identity (authority_instance_id) is missing")

    liabilities = {
        key: _strict_nonneg_int(authority_health, key)
        for key in ("active", "queued", "retained", "uncertain")
    }
    if any(value != 0 for value in liabilities.values()):
        raise QualificationError(f"installed authority has non-zero liabilities: {liabilities}")

    if not isinstance(broker_snapshot, Mapping):
        raise QualificationError("broker snapshot payload must be an object")
    broker_detail = (
        broker_snapshot.get("detail")
        if isinstance(broker_snapshot.get("detail"), Mapping)
        else broker_snapshot
    )
    broker_fp = str(broker_detail.get("policy_fingerprint") or "").lower()
    broker_rev = _strict_nonneg_int(broker_detail, "policy_revision")
    if broker_fp != policy_fp or broker_rev != policy_rev:
        raise QualificationError(
            "operator broker disagrees with installed authority policy fingerprint or revision"
        )
    broker_inst = str(
        broker_detail.get("authority_instance_id")
        or broker_detail.get("instance_id")
        or ""
    ).strip()
    if broker_inst and broker_inst != instance_id:
        raise QualificationError(
            f"operator broker instance {broker_inst!r} disagrees with authority {instance_id!r}"
        )
    broker_epoch_key = "epoch" if "epoch" in broker_detail else (
        "authority_epoch" if "authority_epoch" in broker_detail else None
    )
    if broker_epoch_key is not None:
        broker_epoch = _strict_nonneg_int(broker_detail, broker_epoch_key)
        if broker_epoch != epoch:
            raise QualificationError(
                f"operator broker epoch {broker_epoch} disagrees with authority epoch {epoch}"
            )

    expected_fp_matched = None
    if expected_policy_receipt is not None:
        expected_fp = str(expected_policy_receipt.get("policy_fingerprint") or "").lower()
        if expected_fp != policy_fp:
            raise QualificationError(
                f"installed authority policy fingerprint {policy_fp} does not match "
                f"approved policy receipt {expected_fp}"
            )
        expected_fp_matched = True

    return {
        "ready": True,
        "authority_instance_id": instance_id,
        "epoch": epoch,
        "policy_revision": policy_rev,
        "policy_fingerprint": policy_fp,
        "broker_agreed": True,
        "liabilities": liabilities,
        "approved_policy_matched": expected_fp_matched,
    }


def verify_installed_authority_readiness(
    *,
    release_dir: str | os.PathLike[str],
    state_dir: str | os.PathLike[str],
    authority_health: Mapping[str, Any],
    broker_snapshot: Mapping[str, Any],
    expected_policy_receipt: Mapping[str, Any] | None = None,
    allow_draining: bool = False,
) -> dict[str, Any]:
    """Verify installed authority & broker recovery readiness without mutating state (LOC-D07, LOC-R09)."""
    release_path = Path(release_dir)
    state_path = Path(state_dir)
    if release_path.is_symlink():
        release_path = release_path.resolve()
    if not release_path.is_dir():
        raise QualificationError("installed authority release directory is missing")
    binary = release_path / "bin" / "concurrencyd"
    if binary.is_symlink() or not binary.is_file():
        raise QualificationError("installed authority binary is missing")
    manifest_path = release_path / "release_manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise QualificationError("installed authority release_manifest.json is missing")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise QualificationError("installed authority release_manifest.json is invalid") from exc

    if not state_path.is_dir() or state_path.is_symlink():
        raise QualificationError("authority durable state directory is missing or unsafe")
    init_marker = state_path / "initialized"
    wal_files = [
        p.name for p in sorted(state_path.iterdir())
        if p.is_file() and (p.name.endswith(".wal") or p.name.startswith("wal"))
    ]
    if not init_marker.exists() and not wal_files:
        raise QualificationError(
            "authority durable initialization marker / WAL state is missing; "
            "refusing to reinitialize durable state"
        )

    state_result = verify_authority_and_broker_state(
        authority_health=authority_health,
        broker_snapshot=broker_snapshot,
        expected_policy_receipt=expected_policy_receipt,
        allow_draining=allow_draining,
    )
    return {
        **state_result,
        "release_id": str(manifest.get("release_id") or release_path.name),
        "binary_sha256": _sha256_file(binary),
        "durable_state_dir": str(state_path),
        "init_marker_present": init_marker.exists(),
        "wal_files": wal_files,
    }


def validate_qualification_receipt(
    receipt: Mapping[str, Any],
    *,
    expected_release_id: str,
    expected_commit: str,
    expected_artifact_digest: str,
    expected_env_digest: str,
    expected_service_uid: int,
) -> dict[str, Any]:
    """Validate a schema-v2 qualification receipt bound to executable identity (LOC-R08)."""
    required_keys = {
        "schema",
        "qualification_class",
        "release_id",
        "source_commit",
        "application_artifact_digest",
        "execution_environment_digest",
        "authority_binary_sha256",
        "service_template_digest",
        "effective_configuration_digest",
        "qualification_run_id",
        "service_uid",
        "authority_instance_id",
        "authority_epoch",
        "policy_revision",
        "policy_fingerprint",
        "verified_private_socket_identity",
        "synthetic_request_results",
        "liability_settlement_results",
        "cleanup_verified",
        "passed",
        "completed_unix",
    }
    if not isinstance(receipt, Mapping) or not required_keys.issubset(set(receipt)):
        missing = sorted(required_keys - set(receipt)) if isinstance(receipt, Mapping) else ["all"]
        raise QualificationError(f"qualification receipt missing required fields: {missing}")
    if receipt.get("schema") != RECEIPT_SCHEMA:
        raise QualificationError(f"unsupported qualification receipt schema: {receipt.get('schema')!r}")
    if receipt.get("passed") is not True:
        raise QualificationError("qualification receipt did not pass")
    if receipt.get("cleanup_verified") is not True:
        raise QualificationError("qualification receipt did not verify cleanup")
    if receipt.get("release_id") != expected_release_id:
        raise QualificationError("qualification receipt release_id mismatch")
    if receipt.get("source_commit") != expected_commit:
        raise QualificationError("qualification receipt source_commit mismatch")
    if receipt.get("application_artifact_digest") != expected_artifact_digest:
        raise QualificationError("qualification receipt application_artifact_digest mismatch")
    if receipt.get("execution_environment_digest") != expected_env_digest:
        raise QualificationError("qualification receipt execution_environment_digest mismatch")
    if receipt.get("service_uid") != expected_service_uid:
        raise QualificationError("qualification receipt service_uid mismatch")
    for hex_field in (
        "application_artifact_digest",
        "execution_environment_digest",
        "authority_binary_sha256",
        "service_template_digest",
        "effective_configuration_digest",
        "policy_fingerprint",
    ):
        val = str(receipt.get(hex_field) or "")
        if not _HEX64.fullmatch(val):
            raise QualificationError(f"qualification receipt has invalid digest for {hex_field}")
    req_res = receipt.get("synthetic_request_results") or {}
    if (req_res.get("sync_http_status") != 200
            or req_res.get("sync_semantic_ok") is not True
            or req_res.get("stream_http_status") != 200
            or req_res.get("stream_semantic_ok") is not True
            or int(req_res.get("synthetic_provider_hits") or 0) < 2):
        raise QualificationError("qualification receipt synthetic request results are incomplete")
    liab = receipt.get("liability_settlement_results") or {}
    for k in ("active", "queued", "retained", "uncertain"):
        if _strict_nonneg_int(liab, k) != 0:
            raise QualificationError(f"qualification receipt has unresolved liability {k}")
    return dict(receipt)


class _SyntheticProviderHandler(BaseHTTPRequestHandler):
    """Minimal loopback synthetic provider for non-streaming and SSE streaming tests."""

    hits: list[dict[str, Any]] = []
    delay_s: float = 0.0
    lock = threading.Lock()

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(raw.decode("utf-8"))
        except Exception:
            payload = {}
        stream = bool(payload.get("stream", False))
        with self.lock:
            self.hits.append({"path": self.path, "stream": stream})
        if self.delay_s > 0:
            time.sleep(self.delay_s)

        if stream:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            chunk = {
                "id": "chatcmpl-qual-stream",
                "object": "chat.completion.chunk",
                "model": payload.get("model", "qual-model"),
                "choices": [{"index": 0, "delta": {"content": "synthetic-stream-ok"}, "finish_reason": "stop"}],
            }
            self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode("utf-8"))
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
            return

        body = json.dumps({
            "id": "chatcmpl-qual-sync",
            "object": "chat.completion",
            "model": payload.get("model", "qual-model"),
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "synthetic-sync-ok"},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6},
        }).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def _run_cmd(argv: list[str], *, timeout: float = 15.0) -> str:
    proc = subprocess.run(
        argv, check=True, capture_output=True, text=True, timeout=timeout,
    )
    return proc.stdout.strip()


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
    raise QualificationError(f"private socket did not become ready: {path}")


def _wait_http_health(port: int, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1.0)
        try:
            conn.request("GET", "/__locus_gateway_health")
            resp = conn.getresponse()
            resp.read()
            if resp.status == 200:
                return
        except OSError:
            pass
        finally:
            conn.close()
        time.sleep(0.1)
    raise QualificationError(f"qualification gateway on 127.0.0.1:{port} did not become healthy")


def _send_chat_request(port: int, *, stream: bool, bearer_token: str = "") -> tuple[int, str]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15.0)
    try:
        body = json.dumps({
            "model": "qual-model",
            "messages": [{"role": "user", "content": "ping"}],
            "stream": stream,
        })
        headers = {
            "Content-Type": "application/json",
            "X-Locus-Local-Client": "private-go-qualification",
        }
        if bearer_token:
            headers["Authorization"] = f"Bearer {bearer_token}"
        conn.request("POST", "/v1/chat/completions", body=body, headers=headers)
        resp = conn.getresponse()
        data = resp.read().decode("utf-8", errors="replace")
        return resp.status, data
    finally:
        conn.close()


def _inspect_systemd_unit_env(unit: str) -> dict[str, str]:
    raw = _run_cmd(["systemctl", "show", unit, "-p", "Environment", "--value"])
    result: dict[str, str] = {}
    for token in shlex.split(raw):
        if "=" in token:
            k, v = token.split("=", 1)
            result[k] = v
    return result


def _read_private_authority_health(app_root: Path, worker_socket: Path, gateway_user: str) -> dict[str, Any]:
    """Query GetHealth on the private worker socket as the non-root gateway service user."""
    code = (
        "import json; "
        "from gateway.runtime.go_capacity_authority import GoCapacityAuthority; "
        f"h = GoCapacityAuthority(socket_path={str(worker_socket)!r}, timeout_s=3.0)._rpc('GetHealth', {{}}); "
        "print(json.dumps(h, sort_keys=True))"
    )
    out = _run_cmd([
        "runuser", "-u", gateway_user, "--",
        "/usr/bin/env",
        "HOME=/nonexistent",
        "PYTHONNOUSERSITE=1",
        f"PYTHONPATH={app_root}",
        str(app_root / "venv" / "bin" / "python"),
        "-c", code,
    ], timeout=10.0)
    return json.loads(out)


def _validate_sync_response(status: int, body: str) -> bool:
    if status != 200:
        return False
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return False
    choices = parsed.get("choices") or []
    return (
        isinstance(choices, list)
        and len(choices) >= 1
        and (choices[0].get("message") or {}).get("content") == "synthetic-sync-ok"
    )


def _validate_stream_response(status: int, body: str) -> bool:
    if status != 200:
        return False
    data_lines = [line[6:].strip() for line in body.splitlines() if line.startswith("data: ")]
    if not data_lines or data_lines[-1] != "[DONE]":
        return False
    found_content = False
    for line in data_lines[:-1]:
        try:
            chunk = json.loads(line)
        except json.JSONDecodeError:
            return False
        choices = chunk.get("choices") or []
        if choices and (choices[0].get("delta") or {}).get("content") == "synthetic-stream-ok":
            found_content = True
    return found_content


def run_private_system_go_qualification(
    *,
    release_id: str,
    app_root: Path,
    authority_binary: Path,
    gateway_port: int = 18770,
    upstream_port: int = 18771,
    report_path: Path | None = None,
) -> dict[str, Any]:
    """Execute isolated system-service Go qualification with full receipt binding (LOC-D05, R08, R14)."""
    import pwd

    if os.geteuid() != 0:
        raise QualificationError(
            "private system-service Go qualification requires root (via locus-deploy)"
        )
    if not app_root.is_dir() or not (app_root / "venv" / "bin" / "python").is_file():
        raise QualificationError(f"installed qualification app is missing: {app_root}")
    if not authority_binary.is_file():
        raise QualificationError(f"concurrencyd binary is missing: {authority_binary}")

    gw_pw = pwd.getpwnam("locus-gateway")
    op_pw = pwd.getpwnam("locus-operator")
    cd_pw = pwd.getpwnam("locus-concurrencyd")

    manifest = json.loads((app_root / "release_manifest.json").read_text(encoding="utf-8"))
    env_meta_path = app_root / "execution_environment.json"
    env_digest = (
        json.loads(env_meta_path.read_text(encoding="utf-8")).get("execution_environment_digest", "")
        if env_meta_path.is_file() else ""
    )
    unit_template_path = Path("/run/systemd/system/locus-gateway-qualification@.service")
    template_digest = _sha256_file(unit_template_path) if unit_template_path.is_file() else ""
    runtime_env_path = Path(f"/etc/locus-gateway-qualification/{release_id}/runtime.env")
    config_digest = _sha256_file(runtime_env_path) if runtime_env_path.is_file() else ""

    run_id = f"{release_id}-{int(time.time())}-{secrets.token_hex(4)}"
    unit = f"locus-gateway-qualification@{release_id}.service"
    private_root = Path(tempfile.mkdtemp(prefix=f"locus-qual-go-{release_id}-", dir="/run"))
    os.chmod(private_root, 0o755)

    state_dir = private_root / "authority-state"
    state_dir.mkdir(mode=0o700)
    os.chown(state_dir, cd_pw.pw_uid, cd_pw.pw_gid)

    cd_sock_dir = private_root / "concurrency"
    cd_sock_dir.mkdir(mode=0o750)
    os.chown(cd_sock_dir, cd_pw.pw_uid, gw_pw.pw_gid)

    broker_sock_dir = private_root / "broker"
    broker_sock_dir.mkdir(mode=0o750)
    os.chown(broker_sock_dir, op_pw.pw_uid, gw_pw.pw_gid)

    worker_sock = cd_sock_dir / "concurrency.sock"
    operator_sock = cd_sock_dir / "operator.sock"
    broker_sock = broker_sock_dir / "broker.sock"

    dropin_dir = Path("/run/systemd/system") / f"{unit}.d"
    dropin_file = dropin_dir / "90-private-go-qualification.conf"
    created_dropin_dir = False

    sidecar_proc: subprocess.Popen | None = None
    broker_proc: subprocess.Popen | None = None
    upstream_server: ThreadingHTTPServer | None = None
    cleanup_errors: list[str] = []

    receipt: dict[str, Any] | None = None
    try:
        _SyntheticProviderHandler.hits = []
        _SyntheticProviderHandler.delay_s = 0.0
        upstream_server = ThreadingHTTPServer(("127.0.0.1", upstream_port), _SyntheticProviderHandler)
        threading.Thread(target=upstream_server.serve_forever, daemon=True).start()

        sidecar_proc = subprocess.Popen(
            [
                "runuser", "-u", "locus-concurrencyd", "--",
                str(authority_binary),
                "-socket", str(worker_sock),
                "-operator-socket", str(operator_sock),
                "-socket-group", str(gw_pw.pw_gid),
                "-worker-uids", str(gw_pw.pw_uid),
                "-operator-uids", str(op_pw.pw_uid),
                "-durable",
                "-state-dir", str(state_dir),
                "-ledger-path", str(state_dir / "ledger.wal"),
                "-gateway-capacity", "4",
                "-foreground-reserve", "1",
                "-provider-cap", "4",
                "-max-queue-depth", "8",
                "-per-client-queue", "4",
            ],
            start_new_session=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        _wait_unix_socket(worker_sock, timeout_s=10.0)
        _wait_unix_socket(operator_sock, timeout_s=10.0)

        broker_script = app_root / "ops" / "run_operator_broker.py"
        if broker_script.is_file():
            broker_proc = subprocess.Popen(
                [
                    "runuser", "-u", "locus-operator", "--",
                    "/usr/bin/env",
                    "HOME=/nonexistent",
                    "PYTHONNOUSERSITE=1",
                    f"PYTHONPATH={app_root}",
                    f"LOCUS_CAPACITY_SOCKET={worker_sock}",
                    f"LOCUS_CAPACITY_OPERATOR_SOCKET={operator_sock}",
                    f"LOCUS_OPERATOR_BROKER_SOCKET={broker_sock}",
                    f"LOCUS_OPERATOR_BROKER_ALLOWED_UIDS={gw_pw.pw_uid}",
                    f"LOCUS_OPERATOR_BROKER_GROUP={gw_pw.pw_gid}",
                    str(app_root / "venv" / "bin" / "python"),
                    str(broker_script),
                    "--socket", str(broker_sock),
                    "--capacity-socket", str(worker_sock),
                ],
                start_new_session=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            _wait_unix_socket(broker_sock, timeout_s=10.0)

        if not dropin_dir.exists():
            dropin_dir.mkdir(mode=0o755, parents=True)
            created_dropin_dir = True
        dropin_content = (
            "[Service]\n"
            "Environment=LOCUS_CAPACITY_MODE=go\n"
            f"Environment=LOCUS_CAPACITY_SOCKET={worker_sock}\n"
            f"Environment=LOCUS_CAPACITY_OPERATOR_SOCKET={operator_sock}\n"
            f"Environment=LOCUS_OPERATOR_BROKER_SOCKET={broker_sock}\n"
            f"Environment=LOCUS_UPSTREAM=http://127.0.0.1:{upstream_port}\n"
            "Environment=LOCUS_ALLOW_LOOPBACK_HTTP=1\n"
            "Environment=LOCUS_ALLOW_INSECURE_UPSTREAM_AUTH=1\n"
        )
        dropin_file.write_text(dropin_content, encoding="ascii")
        os.chmod(dropin_file, 0o644)
        _run_cmd(["systemctl", "daemon-reload"])

        effective_env = _inspect_systemd_unit_env(unit)
        validated_sockets = validate_private_socket_binding(
            effective_env, private_root=private_root
        )

        _run_cmd(["systemctl", "start", unit])
        _wait_http_health(gateway_port, timeout_s=15.0)
        main_pid = int(_run_cmd(["systemctl", "show", unit, "-p", "MainPID", "--value"]))
        status_text = Path(f"/proc/{main_pid}/status").read_text(encoding="utf-8")
        uid_line = next(line for line in status_text.splitlines() if line.startswith("Uid:"))
        real_uid = int(uid_line.split()[1])
        if real_uid != gw_pw.pw_uid:
            raise QualificationError(
                f"qualification gateway running as UID {real_uid}, expected {gw_pw.pw_uid}"
            )

        client_secret_path = Path(f"/var/lib/locus-gateway-qualification/{release_id}/client_secret")
        bearer_token = (
            client_secret_path.read_text(encoding="utf-8").strip()
            if client_secret_path.is_file() else ""
        )

        sync_status, sync_body = _send_chat_request(
            gateway_port, stream=False, bearer_token=bearer_token)
        sync_semantic_ok = _validate_sync_response(sync_status, sync_body)
        if not sync_semantic_ok:
            raise QualificationError(
                f"non-streaming request failed semantic check (HTTP {sync_status}): {sync_body[:200]}"
            )
        stream_status, stream_body = _send_chat_request(
            gateway_port, stream=True, bearer_token=bearer_token)
        stream_semantic_ok = _validate_stream_response(stream_status, stream_body)
        if not stream_semantic_ok:
            raise QualificationError(
                f"streaming request failed semantic check (HTTP {stream_status}): {stream_body[:200]}"
            )

        settlement_deadline = time.monotonic() + 5.0
        health = _read_private_authority_health(app_root, worker_sock, "locus-gateway")
        liabilities = {
            k: _strict_nonneg_int(health, k)
            for k in ("active", "queued", "retained", "uncertain")
        }
        while any(v != 0 for v in liabilities.values()) and time.monotonic() < settlement_deadline:
            time.sleep(0.1)
            health = _read_private_authority_health(app_root, worker_sock, "locus-gateway")
            liabilities = {
                k: _strict_nonneg_int(health, k)
                for k in ("active", "queued", "retained", "uncertain")
            }
        if any(v != 0 for v in liabilities.values()):
            raise QualificationError(f"private authority has unresolved liabilities: {liabilities}")

        receipt = {
            "schema": RECEIPT_SCHEMA,
            "qualification_class": "installed-system-service-private-go",
            "qualification_run_id": run_id,
            "release_id": release_id,
            "source_commit": str(manifest.get("source_commit") or ""),
            "application_artifact_digest": str(manifest.get("artifact_identity") or ""),
            "execution_environment_digest": env_digest,
            "authority_binary_sha256": _sha256_file(authority_binary),
            "service_template_digest": template_digest,
            "effective_configuration_digest": config_digest,
            "service_uid": real_uid,
            "gateway_pid": main_pid,
            "authority_instance_id": str(
                health.get("authority_instance_id") or health.get("instance_id") or ""
            ),
            "authority_epoch": _strict_nonneg_int(
                health, "epoch" if "epoch" in health else "authority_epoch"
            ),
            "policy_revision": _strict_nonneg_int(health, "policy_revision"),
            "policy_fingerprint": str(health.get("policy_fingerprint") or "").lower(),
            "verified_private_socket_identity": validated_sockets,
            "synthetic_request_results": {
                "sync_http_status": sync_status,
                "sync_semantic_ok": sync_semantic_ok,
                "stream_http_status": stream_status,
                "stream_semantic_ok": stream_semantic_ok,
                "synthetic_provider_hits": len(_SyntheticProviderHandler.hits),
            },
            "liability_settlement_results": liabilities,
            "cleanup_verified": False,
            "passed": True,
            "completed_unix": int(time.time()),
        }
    finally:
        # Independently guarded cleanup for every resource (LOC-R14).
        try:
            subprocess.run(["systemctl", "stop", unit], check=False, capture_output=True, timeout=20)
        except Exception as exc:
            cleanup_errors.append(f"stop_unit:{type(exc).__name__}")
        try:
            if dropin_file.exists():
                dropin_file.unlink()
            if created_dropin_dir and dropin_dir.is_dir():
                dropin_dir.rmdir()
        except Exception as exc:
            cleanup_errors.append(f"dropin_cleanup:{type(exc).__name__}")
        try:
            subprocess.run(["systemctl", "daemon-reload"], check=False, capture_output=True, timeout=15)
        except Exception as exc:
            cleanup_errors.append(f"daemon_reload:{type(exc).__name__}")
        for label, proc in (("broker", broker_proc), ("sidecar", sidecar_proc)):
            if proc is not None and proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                    proc.wait(timeout=5)
                except Exception:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                        proc.wait(timeout=3)
                    except Exception as exc:
                        cleanup_errors.append(f"kill_{label}:{type(exc).__name__}")
        if upstream_server is not None:
            try:
                upstream_server.shutdown()
                upstream_server.server_close()
            except Exception as exc:
                cleanup_errors.append(f"upstream_close:{type(exc).__name__}")
        try:
            shutil.rmtree(private_root)
        except Exception as exc:
            cleanup_errors.append(f"rmtree_private:{type(exc).__name__}")

    if receipt is not None:
        receipt["cleanup_verified"] = (
            len(cleanup_errors) == 0 and not private_root.exists() and not dropin_file.exists()
        )
        if not receipt["cleanup_verified"]:
            receipt["cleanup_errors"] = cleanup_errors
            raise QualificationError(f"qualification cleanup incomplete: {cleanup_errors}")
        if report_path is not None:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(
                json.dumps(receipt, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
        return receipt
    raise QualificationError("qualification aborted without receipt")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run-private-go", help="run system-service private Go qualification")
    run_p.add_argument("--release-id", required=True)
    run_p.add_argument("--app-root", required=True)
    run_p.add_argument("--authority-binary", required=True)
    run_p.add_argument("--gateway-port", type=int, default=18770)
    run_p.add_argument("--upstream-port", type=int, default=18771)
    run_p.add_argument("--report", default=None)

    args = parser.parse_args(argv)
    try:
        if args.command == "run-private-go":
            receipt = run_private_system_go_qualification(
                release_id=args.release_id,
                app_root=Path(args.app_root),
                authority_binary=Path(args.authority_binary),
                gateway_port=args.gateway_port,
                upstream_port=args.upstream_port,
                report_path=Path(args.report) if args.report else None,
            )
            print(json.dumps(receipt, sort_keys=True))
            return 0
    except (QualificationError, OSError, ValueError) as exc:
        print(f"qualification refused: {exc}", file=sys.stderr)
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
