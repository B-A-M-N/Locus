#!/usr/bin/env python3
"""WP-D: prove the operator control plane works against a REAL isolated gateway.

Starts a real gateway process on a separate port with its own state
directory and synthetic credentials, then exercises the operator CLI
(status, pause, resume) over the authenticated local control socket. No
live service is touched and no provider traffic is generated.
"""

from __future__ import annotations

import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import time

REPO = pathlib.Path(__file__).resolve().parent.parent
SYNTHETIC_ENV = {
    "LOCUS_API_KEY": "synthetic-local-key",
    "LOCUS_META_API_KEY": "synthetic-meta-key",
    "LOCUS_JEV_API_KEY": "synthetic-jev-key",
    "LOCUS_OPENROUTER_API_KEY": "synthetic-openrouter-key",
    "LOCUS_NVIDIA_NIM_API_KEY": "synthetic-nim-key",
    "LOCUS_FREETHEAI_API_KEY": "synthetic-freetheai-key",
    "LOCUS_STAGING_API_KEY": "synthetic-staging-key",
}


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def run_cli(state: pathlib.Path, args):
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO)
    env["LOCUS_STATUS_API_KEY"] = "synthetic-status-key"
    env["LOCUS_CONTROL_SOCKET"] = str(state / "c.sock")
    probe = (
        "import sys; sys.path.insert(0, %r);"
        "from gateway.runtime.operator_cli import run_operator_cli;"
        "raise SystemExit(run_operator_cli(sys.argv[1:],"
        " start_gateway=lambda *a, **k: None,"
        " start_dashboard=lambda *a, **k: None))" % str(REPO))
    return subprocess.run([sys.executable, "-c", probe] + args,
                          env=env, capture_output=True, text=True, timeout=60)


def main() -> int:
    port = free_port()
    state = pathlib.Path(tempfile.mkdtemp(prefix="locus-cli-probe-"))
    os.chmod(state, 0o700)
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(state),
        "PYTHONDONTWRITEBYTECODE": "1",
        "LOCUS_BIND": "127.0.0.1",
        "LOCUS_PORT": str(port),
        "LOCUS_LOG_FILE": str(state / "requests.jsonl"),
        "LOCUS_STATUS_API_KEY": "synthetic-status-key",
        "LOCUS_CONTROL_SOCKET": str(state / "c.sock"),
    }
    env.update(SYNTHETIC_ENV)

    process = subprocess.Popen(
        [sys.executable, str(REPO / "locus_gateway.py"), "--port", str(port)],
        cwd=str(REPO), env=env, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True)
    failures = []
    try:
        deadline = time.time() + 45
        ready = False
        while time.time() < deadline:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(0.5)
                if sock.connect_ex(("127.0.0.1", port)) == 0:
                    ready = True
                    break
            time.sleep(0.25)
        if not ready:
            print("FAIL: gateway did not bind")
            return 1

        for label, args, expect_zero in (
            ("status", ["status"], True),
            ("pause", ["pause"], True),
            ("resume", ["resume"], True),
        ):
            result = run_cli(state, args)
            output = (result.stdout or "") + (result.stderr or "")
            print("=== locus %s (exit %d) ===" % (label, result.returncode))
            print(output.strip()[:900])
            if result.returncode != 0:
                failures.append("locus %s exited %d" % (label, result.returncode))
            elif expect_zero:
                print("PASS locus %s" % label)
    finally:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)

    if failures:
        print("CONTROL-PLANE: FAIL")
        for failure in failures:
            print("  FAIL: %s" % failure)
        return 1
    print("CONTROL-PLANE: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
