#!/usr/bin/env python3
"""WP-D: prove serving readiness on an ISOLATED candidate instance.

This starts a REAL gateway process (not a mocked status object) on a
separate port, with a separate state directory and NO production
credentials, then asserts the readiness contract:

  * liveness is 200 and independent of provider health
  * readiness is 200 (serving) when every genuine gate is clean
  * readiness names the ACTUAL dispatchable routes (environment names,
    never integer indices)
  * readiness never leaks a credential value

The live production service is NOT touched: this binds an ephemeral
loopback port, uses its own state directory, and passes only synthetic
credentials.

Usage:
  python3 ops/probe_isolated_readiness.py [--port N] [--keep]

Exit 0 when every assertion holds; non-zero otherwise.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATUS_HEADER = "X-Locus-Gateway-Status-Key"

# Synthetic, non-secret placeholders. This process never talks to a real
# provider, so these exist only to satisfy "a route has a credential".
SYNTHETIC_ENV = {
    "LOCUS_API_KEY": "synthetic-local-key",
    "LOCUS_FREETHEAI_API_KEY": "synthetic-freetheai-key",
    "LOCUS_JEV_API_KEY": "synthetic-jev-key",
    "LOCUS_META_API_KEY": "synthetic-meta-key",
    "LOCUS_NVIDIA_NIM_API_KEY": "synthetic-nim-key",
    "LOCUS_OPENROUTER_API_KEY": "synthetic-openrouter-key",
    "LOCUS_STAGING_API_KEY": "synthetic-staging-key",
}


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def http_json(url: str, headers: dict | None = None, timeout: float = 5.0):
    """Fetch a URL, tolerating a transient connection reset.

    The gateway closes the connection after each control response, and the
    reset can surface on the client side after the response was already
    produced. A single retry distinguishes a transport race from a real
    readiness failure.
    """
    last_error = None
    for _ in range(3):
        request = urllib.request.Request(
            url, headers=dict(headers or {}, Connection="close"))
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                body = response.read().decode("utf-8", "replace")
                return response.status, body
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read().decode("utf-8", "replace")
        except Exception as exc:  # connection reset / refused / timeout
            last_error = exc
            time.sleep(0.5)
    raise AssertionError("GET %s failed after retries: %r" % (url, last_error))


def wait_for_port(port: int, deadline: float) -> bool:
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.5)
            if sock.connect_ex(("127.0.0.1", port)) == 0:
                return True
        time.sleep(0.2)
    return False


def release_identity_failures(manifest: dict, status_payload: dict) -> list[str]:
    """Compare the authenticated startup receipt with a staged manifest."""
    deployment = status_payload.get("deployment") or {}
    expected = {
        "deployed_commit": manifest.get("source_commit"),
        "release_id": manifest.get("release_id"),
        "code_identity": manifest.get("code_identity"),
    }
    return ["status receipt %s does not match staged manifest" % key
            for key, value in expected.items()
            if not value or deployment.get(key) != value]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--operational-views", action="store_true",
                        help="qualify seeded operational health without provider probes")
    parser.add_argument("--python", default="",
                        help="gateway Python (defaults to the staged venv when set)")
    parser.add_argument("--release-root", default="",
                        help="verify and launch an immutable staged release")
    args = parser.parse_args()

    release_root = os.path.realpath(args.release_root or REPO)
    launch_script = os.path.join(release_root, "ops", "launch_locus.py")
    manifest = {}
    if args.release_root:
        manifest_path = os.path.join(release_root, "release_manifest.json")
        try:
            with open(manifest_path, encoding="utf-8") as handle:
                manifest = json.load(handle)
        except (OSError, ValueError) as exc:
            print("FAIL: staged release manifest is unavailable (%s)" %
                  type(exc).__name__)
            return 1
        if not isinstance(manifest, dict):
            print("FAIL: staged release manifest is not an object")
            return 1
    if not os.path.isfile(launch_script):
        print("FAIL: release launcher is unavailable")
        return 1
    python = args.python
    if not python and args.release_root:
        python = os.path.join(release_root, "venv", "bin", "python")
    python = python or sys.executable
    if not os.path.isfile(python):
        print("FAIL: selected gateway Python is unavailable")
        return 1

    port = args.port or free_port()
    state = tempfile.mkdtemp(prefix="locus-isolated-readiness-")
    os.chmod(state, 0o700)
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": state,
        "PYTHONDONTWRITEBYTECODE": "1",
        "LOCUS_BIND": "127.0.0.1",
        "LOCUS_PORT": str(port),
        "LOCUS_LOG_FILE": os.path.join(state, "requests.jsonl"),
        "LOCUS_STATUS_API_KEY": "synthetic-status-key",
        # Keep the operator's production environment OUT of this process.
        "LOCUS_OPERATIONAL_VIEWS": "1" if args.operational_views else "",
        "LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS": "0",
    }
    env.update(SYNTHETIC_ENV)
    if args.release_root:
        env["PYTHONPATH"] = release_root
    for leaked in ("LOCUS_CLIENT_CREDENTIALS", "LOCUS_CLIENT_PERMISSIONS"):
        env.pop(leaked, None)
    # A unix control socket path must fit the 108-byte sun_path limit.
    # The scratch directory path is long, so bind the control socket to an
    # explicitly short path inside the isolated state directory. This keeps
    # the control plane of the isolated instance out of the operator's
    # production socket path.
    env["LOCUS_CONTROL_SOCKET"] = os.path.join(state, "c.sock")

    print("ISOLATED-READINESS: port=%d state=%s" % (port, state), flush=True)
    process = subprocess.Popen(
        [python, launch_script, "--port", str(port)],
        cwd=release_root, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    failures = []
    try:
        if not wait_for_port(port, time.time() + 45):
            output = ""
            if process.stdout is not None:
                process.terminate()
                try:
                    output = process.stdout.read() or ""
                except Exception:
                    output = ""
            print("FAIL: gateway did not bind port %d" % port)
            print(output[-4000:])
            return 1

        base = "http://127.0.0.1:%d" % port

        # 1. Liveness is independent of provider health.
        live_status, live_body = http_json(base + "/__locus_gateway_liveness")
        if live_status != 200:
            failures.append("liveness returned %d (expected 200): %s"
                            % (live_status, live_body[:200]))
        else:
            print("PASS liveness: 200 %s" % live_body.strip()[:80], flush=True)

        # 2. Readiness status and body.
        ready_status, ready_body = http_json(base + "/__locus_gateway_readiness")
        try:
            ready = json.loads(ready_body)
        except ValueError:
            ready = {}
            failures.append("readiness body is not JSON: %s" % ready_body[:200])

        if ready_status != 200:
            failures.append("readiness returned %d (expected 200 serving): %s"
                            % (ready_status, json.dumps(ready)[:400]))
        else:
            print("PASS readiness status: 200", flush=True)

        if args.operational_views:
            if (ready.get("configured") is False or ready.get("ready") is not True
                    or ready.get("status") != "healthy"):
                failures.append("operational health is not configured and ready")
            elif not ready.get("unverified_providers"):
                failures.append("seeded providers must remain explicitly unverified")
            else:
                print("PASS operational health: ready; seeded providers unverified",
                      flush=True)

        admission = ready.get("admission") or {}
        state_name = admission.get("state")
        unavailable = admission.get("unavailable_routes") or []
        if state_name != "ready":
            failures.append("admission state is %r (expected 'ready')" % state_name)
        else:
            print("PASS admission state: ready", flush=True)

        # Route names must be environment identities, never integer indices.
        numeric = [r for r in unavailable if str(r).isdigit()]
        if numeric:
            failures.append("admission reports numeric route names %s "
                            "(route indices, not environment names)" % numeric)
        elif unavailable:
            failures.append("admission reports unavailable routes %s" % unavailable)
        else:
            print("PASS admission routes: no numeric/unavailable route names",
                  flush=True)

        # 3. No credential material in the readiness payload.
        blob = json.dumps(ready).lower()
        for secret in list(SYNTHETIC_ENV.values()) + [env["LOCUS_STATUS_API_KEY"]]:
            if secret.lower() in blob:
                failures.append("readiness payload leaked a credential value")
                break
        else:
            print("PASS readiness payload carries no credential value", flush=True)

        # 4. The status endpoint must remain gated (401 without credential).
        status_status, _ = http_json(base + "/__locus_gateway_status")
        if status_status not in (401, 403):
            failures.append("status endpoint returned %d without a credential "
                            "(expected 401/403)" % status_status)
        else:
            print("PASS status endpoint gated: %d" % status_status, flush=True)

        if manifest:
            receipt_status, receipt_body = http_json(
                base + "/__locus_gateway_status",
                headers={STATUS_HEADER: env["LOCUS_STATUS_API_KEY"]})
            try:
                receipt_payload = json.loads(receipt_body)
            except ValueError:
                receipt_payload = {}
            if receipt_status != 200:
                failures.append("authenticated status returned %d" % receipt_status)
            else:
                failures.extend(release_identity_failures(manifest, receipt_payload))
                if not any("status receipt" in item for item in failures):
                    print("PASS staged release receipt: commit, release, and code identity match",
                          flush=True)

        print("READINESS-BODY: %s" % json.dumps(ready)[:1200], flush=True)
    finally:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
        if not args.keep:
            shutil.rmtree(state, ignore_errors=True)
        else:
            print("KEPT STATE: %s" % state, flush=True)

    if failures:
        print("ISOLATED-READINESS: FAIL (%d)" % len(failures))
        for failure in failures:
            print("  FAIL: %s" % failure)
        return 1
    print("ISOLATED-READINESS: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
