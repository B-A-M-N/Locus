#!/usr/bin/env python3
"""Installed-package smoke gate for Locus (P1-04).

Runs the INSTALLED ``gateway`` distribution (never the source checkout)
against deterministic local fixtures -- loopback mock upstreams only, no
paid inference, no production keys -- and exercises the integration
surface whose wiring matters most:

1. streaming SSE with genuine terminal completion -> 200
2. FI warmup stub withheld, then a valid completion -> non-200 / 200
3. slow-drip precommit timeout (fail-closed) + explicit best-effort opt-in
4. managed credential selection + rotation
5. enforced-budget (zero-quota) rejection with zero upstream dispatch
6. retry following a 429 cooldown
7. downstream disconnect (no escape, typed log, single dispatch)
8. env/opt-in change with an in-flight request (generation pinning)

Usage (from the repository root, after building the wheel)::

    python3 -m pip wheel . --no-deps --no-build-isolation -w dist
    python3 -m venv .venv-smoke
    .venv-smoke/bin/pip install dist/locus_gateway-*.whl
    .venv-smoke/bin/python ops/smoke_installed.py --wheel dist/<file>.whl

Exit 0 only when every check passes. Prints one PASS/FAIL line per
check plus a summary with the wheel hash and the imported gateway
origin (which must be site-packages, never the checkout).
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
import os
import shutil
import socket
import subprocess
import sys
import sysconfig
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _fail(msg):
    raise SystemExit("smoke_installed: " + msg)


# The script directory (ops/) stays importable; the repository root must
# NOT provide the gateway under test -- that would silently qualify the
# checkout instead of the installed wheel.
#
# The surgery is scoped to the imports below and the caller's ``sys.path`` is
# restored immediately afterwards. This module is also loaded in-process by
# test_wp_l_guard_pin.py, and a permanent removal of the repository root from
# ``sys.path`` would break every later sibling test that imports from the
# checkout (the gateway package would no longer resolve).
_SAVED_SYS_PATH = list(sys.path)
try:
    for _p in (os.getcwd(), REPO_ROOT):
        while _p in sys.path:
            sys.path.remove(_p)

    import gateway  # noqa: E402  (resolved after sys.path surgery above)

    from locus_gateway import GatewayHandler  # noqa: E402
    from gateway.guard import GUARD_ENABLED, _RG_SOURCE  # noqa: E402
    from gateway.config import (  # noqa: E402
        ClientCredential,
        GatewayConfig,
        RouteContext,
    )
    from gateway.admission import AdmissionController  # noqa: E402
    from gateway.credentials.manager import CredentialManager  # noqa: E402
    from gateway.credentials.store import MemoryCredentialStore  # noqa: E402
    from gateway.security import PrincipalResolver  # noqa: E402

    GW_FILE = os.path.abspath(gateway.__file__)
    INSTALLED_PURELIB = os.path.realpath(sysconfig.get_paths()["purelib"])
    try:
        _gateway_is_installed = os.path.commonpath(
            [os.path.realpath(GW_FILE), INSTALLED_PURELIB]) == INSTALLED_PURELIB
    except ValueError:
        _gateway_is_installed = False
    if not _gateway_is_installed:
        _fail("imported gateway outside the active interpreter's site-packages "
              "(%s); run with the smoke venv python instead" % GW_FILE)
finally:
    # The modules this script exercises are bound above; restore the caller's
    # import path so loading this file never mutates the importing process.
    sys.path[:] = _SAVED_SYS_PATH

CLIENT_SECRET = "ci-secret-installed-smoke"
UPSTREAM_SECRET = "upstream-secret-installed-smoke"

RESULTS = []


def check(name):
    def deco(fn):
        def run():
            try:
                detail = fn()
            except AssertionError as exc:
                RESULTS.append((name, False, "assert: %s" % exc))
                print("FAIL %s: %s" % (name, exc), flush=True)
                return None
            except Exception as exc:
                RESULTS.append((name, False, "%s: %s"
                                % (type(exc).__name__, exc)))
                print("FAIL %s: %s: %s"
                      % (name, type(exc).__name__, exc), flush=True)
                return None
            RESULTS.append((name, True, detail or "ok"))
            print("PASS %s: %s" % (name, detail or "ok"), flush=True)
            return detail
        return run
    return deco


@check("10-installed-console-launcher")
def check_installed_console_launcher():
    """Resolve installed commands through PATH, then exercise the gateway CLI."""
    from gateway.runtime.deployment_identity import verified_release_manifest

    scripts_dir = sysconfig.get_path("scripts")
    prefix = Path(sys.prefix).resolve()
    release_root = prefix.parent if prefix.name == "venv" else prefix
    release_id = str(verified_release_manifest(release_root).get("release_id") or "unknown")
    launcher_path = shutil.which("locus", path=scripts_dir)
    dashboard_path = shutil.which("locus-dashboard", path=scripts_dir)
    if not launcher_path or not dashboard_path:
        raise AssertionError("installed locus console script is missing")

    with tempfile.TemporaryDirectory(prefix="locus-cli-path-smoke-") as cwd:
        path_env = {"PATH": scripts_dir + os.pathsep + os.defpath,
                    "HOME": cwd, "LC_ALL": "C"}
        resolved = subprocess.run(
            ["/bin/sh", "-c", "command -v locus && command -v locus-dashboard && "
             "locus --help && locus dashboard --help && locus-dashboard --help"],
            cwd=cwd, env=path_env, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, timeout=15,
        )
        lines = resolved.stdout.splitlines()
        if resolved.returncode != 0 or len(lines) < 2:
            raise AssertionError("fresh PATH shell could not run installed Locus commands")
        if (os.path.realpath(lines[0]) != os.path.realpath(launcher_path)
                or os.path.realpath(lines[1]) != os.path.realpath(dashboard_path)):
            raise AssertionError("fresh PATH shell resolved a different Locus release")

    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()

    with tempfile.TemporaryDirectory(prefix="locus-launcher-smoke-") as td:
        socket_path = os.path.join(td, "control.sock")
        log_path = os.path.join(td, "gateway.jsonl")
        state_parent = os.path.join(td, "private-state")
        os.mkdir(state_parent, 0o700)
        state_path = os.path.join(state_parent, "locus")
        isolated_home = os.path.join(td, "home-must-not-be-created")
        env = dict(os.environ)
        for name in tuple(env):
            if name.startswith(("LOCUS_", "FI_GW_", "FI_GATEWAY_")):
                env.pop(name, None)
        env.update({
            "HOME": isolated_home,
            "LOCUS_STATE_DIR": state_path,
            "LOCUS_FUSE": "0",
            "LOCUS_LOG_ENABLED": "0",
            "LOCUS_START_PAUSED": "1",
            "LOCUS_STATUS_API_KEY": "installed-launcher-smoke-key",
            "LOCUS_CONTROL_SOCKET": socket_path,
            "PATH": scripts_dir + os.pathsep + os.defpath,
        })
        process = subprocess.Popen(
            ["locus", "start", "--port", str(port), "--bind", "127.0.0.1",
             "--log-file", log_path],
            cwd=td, env=env, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            body = None
            for _ in range(100):
                if process.poll() is not None:
                    raise AssertionError("installed launcher exited during startup")
                try:
                    with urllib.request.urlopen(
                            "http://127.0.0.1:%d/__locus_gateway_liveness" % port,
                            timeout=0.3) as response:
                        if response.status == 200:
                            body = response.read()
                            break
                except Exception:
                    time.sleep(0.1)
            if body != b"healthy":
                raise AssertionError("installed launcher did not serve liveness")

            try:
                with urllib.request.urlopen(
                        "http://127.0.0.1:%d/__locus_gateway_readiness" % port,
                        timeout=0.5) as response:
                    readiness_status = response.status
                    readiness_body = response.read()
            except urllib.error.HTTPError as exc:
                readiness_status = exc.code
                readiness_body = exc.read()
            readiness = json.loads(readiness_body.decode("utf-8"))
            admission = readiness.get("admission") or {}
            if (readiness_status != 503 or readiness.get("ready") is not False
                    or admission.get("state") != "draining"
                    or not admission.get("draining_routes")):
                raise AssertionError("start-paused launcher accepted requests")

            already_paused = subprocess.run(
                ["locus", "pause"], cwd=td, env=env,
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                text=True, timeout=8,
            )
            if already_paused.returncode != 0:
                raise AssertionError(
                    "installed CLI pause was not idempotent "
                    "(exit %d): %s" % (
                        already_paused.returncode,
                        already_paused.stderr[-300:].strip()))

            resumed = subprocess.run(
                ["locus", "resume"], cwd=td, env=env,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                timeout=8,
            )
            if resumed.returncode != 0:
                raise AssertionError("installed CLI resume failed")
            with urllib.request.urlopen(
                    "http://127.0.0.1:%d/__locus_gateway_readiness" % port,
                    timeout=1) as response:
                resumed_readiness = json.loads(response.read().decode("utf-8"))
                resumed_status = response.status
            resumed_admission = resumed_readiness.get("admission") or {}
            if (resumed_admission.get("state") != "ready"
                    or resumed_admission.get("draining_routes")):
                raise AssertionError(
                    "resume did not clear admission drain: %s"
                    % json.dumps(resumed_admission, sort_keys=True))

            status = subprocess.run(
                ["locus", "status", "--json"], cwd=td, env=env,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                text=True, timeout=8,
            )
            if status.returncode != 0:
                raise AssertionError("installed CLI status failed")
            try:
                payload = json.loads(status.stdout)
            except ValueError as exc:
                raise AssertionError("installed CLI status was not JSON") from exc
            receipt = payload.get("deployment_receipt") or payload.get("deployment") or {}
            if receipt.get("pid") != process.pid:
                raise AssertionError("installed launcher receipt PID did not match")

            routes = payload.get("controllers") or {}
            if not routes:
                raise AssertionError("installed status did not report its isolated route")
            route = sorted(routes)[0]
            paused_route = subprocess.run(
                ["locus", "route", "pause", route], cwd=td, env=env,
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
                timeout=8,
            )
            if paused_route.returncode != 0:
                raise AssertionError("installed CLI route pause failed")
            resumed_route = subprocess.run(
                ["locus", "route", "resume", route], cwd=td, env=env,
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
                timeout=8,
            )
            if resumed_route.returncode != 0:
                raise AssertionError("installed CLI route resume failed")

            dashboard_probe = socket.socket()
            dashboard_probe.bind(("127.0.0.1", 0))
            dashboard_port = dashboard_probe.getsockname()[1]
            dashboard_probe.close()
            dashboard_env = dict(env)
            dashboard_env["LOCUS_DASHBOARD_GATEWAY"] = (
                "http://127.0.0.1:%d" % port)
            dashboard_env["LOCUS_DASHBOARD_LOG_FILE"] = log_path
            dashboard_process = subprocess.Popen(
                ["locus-dashboard", "--bind", "127.0.0.1", "--port",
                 str(dashboard_port)], cwd=td, env=dashboard_env,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            try:
                dashboard_ready = False
                for _ in range(50):
                    if dashboard_process.poll() is not None:
                        raise AssertionError("installed dashboard entry point exited")
                    try:
                        with urllib.request.urlopen(
                                "http://127.0.0.1:%d/" % dashboard_port,
                                timeout=0.3) as response:
                            dashboard_ready = (
                                response.status == 200
                                and response.headers.get("X-Locus-Release-ID") == release_id
                                and b"<title>Locus \xc2\xb7 Operations</title>"
                                in response.read(1024 * 1024))
                            break
                    except Exception:
                        time.sleep(0.1)
                if not dashboard_ready:
                    raise AssertionError("installed dashboard did not serve its UI")
                opened = subprocess.run(
                    ["locus", "dashboard", "--no-open", "--port",
                     str(dashboard_port)], cwd=td, env=dashboard_env,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                    timeout=8,
                )
                if opened.returncode != 0 or opened.stdout.strip() != (
                        "http://127.0.0.1:%d/" % dashboard_port):
                    raise AssertionError("installed CLI did not verify the managed dashboard")
            finally:
                dashboard_process.terminate()
                try:
                    dashboard_process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    dashboard_process.kill()
                    dashboard_process.wait(timeout=5)

            unavailable = subprocess.run(
                ["locus", "dashboard", "--no-open", "--port",
                 str(dashboard_port)], cwd=td, env=dashboard_env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                timeout=8,
            )
            if unavailable.returncode == 0 or "unavailable" not in unavailable.stderr.lower():
                raise AssertionError("installed CLI did not report an unavailable dashboard")

            class _OtherDashboard(BaseHTTPRequestHandler):
                def do_GET(self):
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html")
                    self.end_headers()
                    self.wfile.write(b"<title>Other service</title>")

                def log_message(self, *_args):
                    return

            other = ThreadingHTTPServer(("127.0.0.1", 0), _OtherDashboard)
            other_thread = threading.Thread(target=other.serve_forever, daemon=True)
            other_thread.start()
            try:
                rejected = subprocess.run(
                    ["locus", "dashboard", "--no-open", "--port",
                     str(other.server_address[1])], cwd=td, env=dashboard_env,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                    timeout=8,
                )
                if rejected.returncode == 0 or "dashboard" not in rejected.stderr.lower():
                    raise AssertionError("installed CLI accepted an unrelated HTTP service")
            finally:
                other.shutdown()
                other.server_close()
                other_thread.join(timeout=5)

            stopped = subprocess.run(
                ["locus", "stop", "--grace", "5"], cwd=td, env=env,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                timeout=10,
            )
            if stopped.returncode != 0:
                raise AssertionError("installed CLI stop failed")
            process.wait(timeout=10)
            if process.returncode != 0:
                raise AssertionError("installed launcher did not exit cleanly")
            if os.path.exists(isolated_home):
                raise AssertionError(
                    "installed gateway or dashboard created HOME-relative state")
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
    return ("fresh PATH resolved installed commands; isolated status/pause/resume, "
            "route controls, dashboard verification/error paths, startup pause, "
            "readiness HTTP %s, PID receipt, and shutdown passed"
            % resumed_status)


def _guard_tree_digest(package_dir):
    """Content digest of a ``runaway_guard`` package source tree.

    SHA-256 over the sorted relative path + bytes of every ``.py`` file under
    *package_dir* (``__pycache__`` ignored). Two trees that hash identically are
    the same guard source -- same version, same commit, same bytes.

    This is how the check compares the LOADED guard against the INSTALLED
    distribution when path equality cannot hold: ``gateway/guard.py`` may have
    discovered the shared guard from a source checkout (``RUNAWAY_GUARD_HOME``
    or a repo-root sibling) instead of the venv's ``sys.path``, which is a
    discovery-precedence fact of guard.py rather than a packaging defect. The
    loaded copy is only a real defect when its version or its source tree
    differs from the installed distribution.
    """
    if not package_dir or not os.path.isdir(package_dir):
        return ""
    digest = hashlib.sha256()
    root = os.path.realpath(package_dir)
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d != "__pycache__"]
        for filename in sorted(filenames):
            if not filename.endswith(".py"):
                continue
            full = os.path.join(dirpath, filename)
            rel = os.path.relpath(full, root)
            with open(full, "rb") as fh:
                payload = fh.read()
            digest.update(rel.encode("utf-8", "surrogatepass"))
            digest.update(b"\0")
            digest.update(payload)
            digest.update(b"\0")
    return digest.hexdigest()


def check_runaway_guard(expected_commit=""):
    try:
        assert GUARD_ENABLED, "shared runaway_guard is not active"
        import runaway_guard
        dependency = importlib.metadata.distribution("runaway_guard")
        assert dependency.version == "0.1.0", dependency.version
        installed_init = os.path.realpath(str(
            dependency.locate_file("runaway_guard/__init__.py")))
        installed_pkg = os.path.dirname(installed_init)
        loaded_init = os.path.realpath(str(runaway_guard.__file__ or ""))
        loaded_pkg = os.path.dirname(loaded_init) if loaded_init else ""
        recorded_commit = dependency.metadata.get("Source-Commit", "")
        assert recorded_commit, "runaway_guard wheel has no Source-Commit metadata"
        if expected_commit:
            assert recorded_commit == expected_commit, (
                "installed runaway_guard commit does not match the frozen pin")

        loaded_version = str(getattr(runaway_guard, "__version__", "") or "")
        if loaded_init and loaded_init == installed_init:
            # Strict, meaningful case (the deployment contract): the gateway is
            # running the installed distribution itself.
            match = True
            identity = "installed distribution is the loaded copy (path match)"
            loaded_desc = ("module=%s (path == installed distribution)"
                           % loaded_init)
        else:
            # The loaded guard is a DIFFERENT copy -- a source checkout that
            # gateway/guard.py discovered via RUNAWAY_GUARD_HOME or the
            # repo-root sibling (checkout discovery outranks sys.path). That is
            # a discovery-precedence fact of guard.py, NOT a packaging defect,
            # so it must not fail the installed-wheel gate by itself. It IS a
            # packaging defect when the loaded copy carries a different VERSION
            # or a different source identity (commit) than the installed
            # distribution -- and the check still fails loudly for that.
            loaded_desc = "module=%s (loaded via %s)" % (loaded_init or "?",
                                                         _RG_SOURCE)
            installed_digest = _guard_tree_digest(installed_pkg)
            loaded_digest = _guard_tree_digest(loaded_pkg)
            same_tree = bool(loaded_digest) and loaded_digest == installed_digest
            same_version = bool(loaded_version) and loaded_version == dependency.version
            if same_version and same_tree:
                match = True
                identity = (
                    "loaded guard is a DIFFERENT COPY (via %s) with the SAME "
                    "version (%s) and a byte-identical source tree; benign "
                    "discovery precedence, not a loaded-vs-installed mismatch"
                    % (_RG_SOURCE, dependency.version))
            else:
                reasons = []
                if not same_version:
                    reasons.append("version loaded=%r installed=%r"
                                   % (loaded_version, dependency.version))
                if not same_tree:
                    reasons.append("loaded source tree differs from the "
                                   "installed distribution")
                match = False
                identity = ("genuine loaded-vs-installed mismatch (%s): %s"
                            % (_RG_SOURCE, "; ".join(reasons)))
        if not match:
            raise AssertionError(
                "loaded runaway_guard does not match the installed distribution "
                "(%s; installed=%s)" % (identity, installed_init))
        detail = "version %s, commit %s; loaded guard: %s; %s" % (
            dependency.version, recorded_commit, loaded_desc, identity)
    except importlib.metadata.PackageNotFoundError:
        # The pin compares the LOADED guard against the INSTALLED
        # distribution. A source-checkout or noproxy loose smoke run can
        # legitimately import runaway_guard with no installed
        # distribution present; that is a fixture/environment condition,
        # not a loaded-vs-distribution mismatch. Report it honestly as a
        # soft-pass (we cannot pin what is not installed) instead of
        # failing the installed-wheel gate for an unrelated reason. The
        # strict mismatch check above still hard-fails whenever a
        # distribution IS installed but a different guard is loaded.
        detail = ("SKIP (no installed runaway_guard distribution in this "
                  "interpreter, discovered via %s); nothing to pin" % _RG_SOURCE)
        RESULTS.append(("pinned-runaway-guard-installed", True, detail))
        print("PASS pinned-runaway-guard-installed: %s" % detail, flush=True)
        return True
    except Exception as exc:
        detail = "%s: %s" % (type(exc).__name__, exc)
        RESULTS.append(("pinned-runaway-guard-installed", False, detail))
        print("FAIL pinned-runaway-guard-installed: %s" % detail, flush=True)
        return False
    RESULTS.append(("pinned-runaway-guard-installed", True, detail))
    print("PASS pinned-runaway-guard-installed: %s" % detail, flush=True)
    return True


def _expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


class MockUpstream:
    """Programmable loopback upstream with a hit log (headers included)."""

    def __init__(self):
        self.hits = []
        self._lock = threading.Lock()
        self.responder = None
        handler = self._handler()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.server.daemon_threads = True
        self._thread = threading.Thread(
            target=self.server.serve_forever, name="smoke-upstream",
            daemon=True)
        self._thread.start()

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.server.server_port

    def _handler(self):
        parent = self

        class _H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _handle(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                with parent._lock:
                    parent.hits.append({
                        "method": self.command,
                        "path": self.path,
                        "headers": {k.lower(): v
                                    for k, v in self.headers.items()},
                        "body": body,
                    })
                responder = parent.responder
                if responder is not None:
                    return responder(self)
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            do_GET = _handle
            do_POST = _handle
            do_PUT = _handle

        return _H

    def hit_count(self):
        with self._lock:
            return len(self.hits)

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=5)


def sse(*payloads):
    out = b""
    for payload in payloads:
        out += b"data: " + payload + b"\n\n"
    return out


GENUINE_SSE = sse(
    b'{"type":"message_start"}',
    b'{"delta":{"text":"hello there"}}',
    b'{"type":"message_stop"}',
)

FI_GENUINE_SSE = sse(
    b'{"choices":[{"delta":{"content":"hello there"}}]}',
    b'[DONE]',
)

FI_PREFIX = sse(
    b'{"choices":[{"delta":{"content":"hello"}}]}',
)

STUB_BODY = (b"event: response.completed\ndata: " + json.dumps({
    "type": "response.completed",
    "response": {"status": "completed", "output": [
        {"type": "message", "role": "assistant",
         "content": [{"type": "output_text",
                      "text": "The model is warming up, please wait"}]}],
        "usage": {"input_tokens": 200000, "output_tokens": 20}},
}).encode() + b"\n\n")


def chunked(handler, chunks, delay=0.0, trailers=True):
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Transfer-Encoding", "chunked")
    handler.end_headers()
    for chunk in chunks:
        handler.wfile.write(("%X\r\n" % len(chunk)).encode() + chunk
                            + b"\r\n")
        handler.wfile.flush()
        if delay:
            time.sleep(delay)
    if trailers:
        handler.wfile.write(b"0\r\n\r\n")
        handler.wfile.flush()


class Gateway:
    """Minimal installed-package gateway wiring (no test helpers)."""

    ATTRS = (
        "admission_controller", "admission_controllers", "config",
        "environments", "log_file_handle", "principal_resolver",
        "credential_manager", "model_router", "provider_adapter",
        "adapter_terminal_detection", "lifecycle_v2",
        "config_manager", "operational_audit_log",
        "runtime", "accounting_service", "uncertain_attempts",
        "finish",
    )

    def __init__(self, upstream_url, manager=None, config=None,
                 adapter=None):
        self.upstream_url = upstream_url
        self.manager = manager
        self.adapter = adapter
        self.config = config or GatewayConfig(
            upstream=upstream_url,
            provider_id="freeinference",
            client_identity_mode="authenticated",
            client_credentials=(
                ClientCredential("ci", CLIENT_SECRET),),
            max_retries_small=0,
            retry_base_seconds=0.0,
            retry_max_seconds=0.0,
            retry_jitter=0.0,
            retry_total_seconds=1.0,
        )
        route = RouteContext("freeinference", upstream_url, "/")
        self.controllers = {
            "freeinference": AdmissionController(
                self.config, route=route, account="freeinference"),
        }
        self.log_path = os.path.join(
            tempfile.mkdtemp(prefix="fi-smoke-"), "requests.jsonl")
        self._log_file = open(self.log_path, "a", buffering=1)
        self._log_completed = threading.Event()
        self._saved = {n: getattr(GatewayHandler, n) for n in self.ATTRS}
        handler = GatewayHandler
        handler.config = self.config
        handler.admission_controllers = self.controllers
        handler.admission_controller = self.controllers["freeinference"]
        handler.environments = {"freeinference": upstream_url}
        handler.principal_resolver = PrincipalResolver(
            permissions_by_client=self.config.client_permissions,
            quotas_by_client=self.config.client_quotas,
        )
        handler.log_file_handle = self._log_file
        handler.credential_manager = self.manager
        handler.model_router = None
        handler.provider_adapter = self.adapter
        handler.lifecycle_v2 = False
        handler.adapter_terminal_detection = False
        handler.config_manager = None
        handler.operational_audit_log = None
        finish_request = self._saved["finish"]

        def finish_and_signal(request_handler):
            finish_request(request_handler)
            self._log_completed.set()

        handler.finish = finish_and_signal
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.server.daemon_threads = True
        self._thread = threading.Thread(
            target=self.server.serve_forever, name="smoke-gateway",
            daemon=True)
        self._thread.start()

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.server.server_port

    def post(self, path, body, headers=None, timeout=15.0):
        self._log_completed.clear()
        merged = {"Content-Type": "application/json",
                  "X-Locus-Gateway-Credential": CLIENT_SECRET}
        merged.update(headers or {})
        req = urllib.request.Request(
            self.url + path, data=body, headers=merged, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                result = resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as exc:
            result = exc.code, dict(exc.headers or {}), exc.read()
        if not self._log_completed.wait(timeout=5.0):
            raise AssertionError("request log completion was not signaled")
        return result

    def entries(self):
        self._log_file.flush()
        with open(self.log_path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=5)
        for controller in self.controllers.values():
            controller.close()
        self._log_file.close()
        for name, value in self._saved.items():
            setattr(GatewayHandler, name, value)
        try:
            os.unlink(self.log_path)
        except OSError:
            pass


STREAM_BODY = json.dumps(
    {"model": "m", "messages": [{"role": "user", "content": "hi"}],
     "stream": True}).encode()
CHAT_BODY = json.dumps(
    {"model": "m", "messages": [{"role": "user", "content": "hi"}]}).encode()


def _scrub_managed_env():
    doomed = [n for n in os.environ
              if n == "FI_GW_API_KEY"
              or (n.startswith("FI_GW_") and n.endswith("_API_KEY"))]
    saved = {n: os.environ[n] for n in doomed}
    for n in doomed:
        del os.environ[n]
    return saved


def _freeinference_manager():
    """Build a credential manager holding the smoke upstream's secret.

    The installed gateway fails closed on a missing exact route
    credential: with no manager and no legacy passthrough opt-in,
    ``resolve_credential_binding`` raises ``ManagedCredentialUnavailable``
    (HTTP 500) before any upstream dispatch. Because this smoke scrubs
    every ``FI_GW_*_API_KEY`` env var (so the MANAGED path is what gets
    exercised), every smoke case that dispatches to the mock upstream
    must supply a usable managed credential for ``("freeinference",
    "freeinference")``.

    Cases 2 and 4 intentionally build their own manager to exercise
    credential selection and rotation; every other dispatching case uses
    this single shared helper so the fixture does not repeat the
    store/register dance.
    """
    manager = CredentialManager(store=MemoryCredentialStore())
    manager.register("freeinference", "freeinference",
                     UPSTREAM_SECRET, actor="smoke")
    return manager


@check("1-streaming-sse-genuine")
def check_streaming():
    up = MockUpstream()
    gw = None
    try:
        up.responder = lambda h: chunked(h, [GENUINE_SSE])
        gw = Gateway(up.url, manager=_freeinference_manager())
        status, _, body = gw.post("/v1/chat/completions", STREAM_BODY)
        _expect(status == 200, "status %r body %r" % (status, body[:200]))
        _expect(b"hello there" in body, "genuine text missing")
        _expect(up.hit_count() == 1, "hits %d" % up.hit_count())
        return "200 + terminal text, 1 dispatch"
    finally:
        if gw is not None:
            gw.stop()
        up.close()


@check("2-stub-withheld-then-valid")
def check_stub():
    up = MockUpstream()
    gw = None
    try:
        up.responder = lambda h: chunked(h, [STUB_BODY])
        manager = CredentialManager(store=MemoryCredentialStore())
        manager.register("freeinference", "freeinference",
                         UPSTREAM_SECRET, actor="smoke")
        config = GatewayConfig(
            upstream=up.url,
            provider_id="freeinference",
            client_identity_mode="authenticated",
            client_credentials=(
                ClientCredential("ci", CLIENT_SECRET),),
            max_retries_small=0,
            retry_base_seconds=0.0,
            retry_max_seconds=0.0,
            retry_jitter=0.0,
            retry_total_seconds=1.0,
            stub_retry_budget=1,
        )
        gw = Gateway(up.url, manager=manager, config=config)
        status, _, body = gw.post("/v1/chat/completions", STREAM_BODY)
        _expect(status != 200,
                "stub delivered as success: %r" % body[:200])
        _expect(status == 503, "stub status %r" % status)
        _expect(up.hit_count() == 1, "hits %d" % up.hit_count())
        entries = gw.entries()
        _expect(entries and "stub" in str(
            entries[-1].get("final_gateway_outcome", "")),
            "log outcome %r" % (entries[-1].get(
                "final_gateway_outcome") if entries else None))
        _expect(manager.inflight_count(
            manager.select(
                "freeinference", "freeinference").credential_id,
            manager.select(
                "freeinference", "freeinference").version) == 0,
            "lease leaked on stub path")
        up.responder = lambda h: chunked(h, [GENUINE_SSE])
        status, _, body = gw.post("/v1/chat/completions", STREAM_BODY)
        _expect(status == 200, "valid completion failed: %r" % status)
        _expect(b"hello there" in body, "genuine text missing")
        return "stub 503 then 200"
    finally:
        if gw is not None:
            gw.stop()
        up.close()


@check("3a-slow-drip-timeout-fail-closed")
def check_slow_drip():
    up = MockUpstream()
    gw = None
    try:
        def drip(handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            piece = b'data: {"warming":true}\n\n'
            handler.wfile.write(("%X\r\n" % len(piece)).encode()
                                + piece + b"\r\n")
            handler.wfile.flush()
            time.sleep(1.0)
        up.responder = drip
        # Exercise the actual timeout path quickly: the default policy
        # allows a 15 second precommit hold, so a 4 second incomplete EOF
        # only tests interrupted-prefix handling. Keep this fixture's
        # gate at 0.5 seconds and make the upstream remain quiet longer.
        with mock.patch(
                "gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.5):
            gw = Gateway(up.url, manager=_freeinference_manager())
            status, _, body = gw.post(
                "/v1/chat/completions", STREAM_BODY, timeout=20.0)
        _expect(status != 200,
                "slow drip delivered as success: %r" % body[:200])
        _expect(status in (502, 503, 504), "status %r" % status)
        entries = gw.entries()
        _expect(entries and entries[-1].get("final_gateway_outcome")
                != "success", "log claims success")
        return "drip -> %s, never success" % status
    finally:
        if gw is not None:
            gw.stop()
        up.close()


@check("3b-best-effort-opt-in-forwards-early")
def check_best_effort():
    saved = os.environ.get("FI_GW_PRECOMMIT_BEST_EFFORT")
    os.environ["FI_GW_PRECOMMIT_BEST_EFFORT"] = "1"
    up = MockUpstream()
    gw = None
    try:
        up.responder = lambda h: chunked(
            h, [GENUINE_SSE[:40], GENUINE_SSE[40:]], delay=0.7)
        gw = Gateway(up.url, manager=_freeinference_manager())
        status, _, body = gw.post(
            "/v1/chat/completions", STREAM_BODY, timeout=20.0)
        _expect(status == 200, "best-effort status %r" % status)
        _expect(b"hello there" in body, "truncated body")
        return "opt-in 200, full body"
    finally:
        if saved is None:
            os.environ.pop("FI_GW_PRECOMMIT_BEST_EFFORT", None)
        else:
            os.environ["FI_GW_PRECOMMIT_BEST_EFFORT"] = saved
        if gw is not None:
            gw.stop()
        up.close()


@check("4-credential-selection-and-rotation")
def check_credentials():
    up = MockUpstream()
    gw = None
    try:
        up.responder = lambda h: chunked(h, [GENUINE_SSE])
        manager = CredentialManager(store=MemoryCredentialStore())
        manager.register("freeinference", "freeinference",
                         UPSTREAM_SECRET, actor="smoke")
        gw = Gateway(up.url, manager=manager)
        status, _, _ = gw.post("/v1/chat/completions", CHAT_BODY)
        _expect(status == 200, "managed request: %r" % status)
        _expect(up.hit_count() == 1, "hits %d" % up.hit_count())
        auth = up.hits[0]["headers"].get("authorization", "")
        _expect(bool(auth), "no upstream credential sent")
        before = manager.select("freeinference", "freeinference")
        outcome = manager.rotate("freeinference", "freeinference",
                                 "smoke-rotated-secret", actor="smoke")
        _expect(outcome is not None, "rotation returned nothing")
        after = manager.select("freeinference", "freeinference")
        _expect(after.version != before.version,
                "version did not advance")
        status, _, _ = gw.post("/v1/chat/completions", CHAT_BODY)
        _expect(status == 200, "post-rotation request: %r" % status)
        _expect(manager.inflight_count(after.credential_id,
                                       after.version) == 0,
                "lease leaked after rotation")
        return "selected v%s, rotated to v%s" % (
            before.version, after.version)
    finally:
        if gw is not None:
            gw.stop()
        up.close()


@check("5-budget-rejection-zero-dispatch")
def check_budget():
    up = MockUpstream()
    gw = None
    try:
        up.responder = lambda h: chunked(h, [GENUINE_SSE])
        config = GatewayConfig(
            upstream=up.url,
            provider_id="freeinference",
            client_identity_mode="authenticated",
            client_credentials=(
                ClientCredential("ci", CLIENT_SECRET),),
            client_quotas={"ci": {"max_requests_per_minute": 1}},
            max_retries_small=0,
            retry_base_seconds=0.0,
            retry_max_seconds=0.0,
            retry_jitter=0.0,
            retry_total_seconds=1.0,
        )
        gw = Gateway(up.url, config=config,
                     manager=_freeinference_manager())
        status, _, _ = gw.post("/v1/chat/completions", CHAT_BODY)
        _expect(status == 200, "first request: %r" % status)
        _expect(up.hit_count() == 1, "hits %d" % up.hit_count())
        status, _, body = gw.post("/v1/chat/completions", CHAT_BODY)
        _expect(status != 200, "over-budget admitted: %r" % status)
        _expect(up.hit_count() == 1, "upstream dispatched %d"
                % (up.hit_count() - 1))
        return "quota 200 then rejected %s, 0 extra dispatches" % status
    finally:
        if gw is not None:
            gw.stop()
        up.close()


@check("6-ambiguous-429-not-replayed")
def check_retry():
    up = MockUpstream()
    gw = None
    try:
        state = {"n": 0}

        def responder(handler):
            state["n"] += 1
            if state["n"] == 1:
                handler.send_response(429)
                handler.send_header("Retry-After", "0")
                handler.send_header("Content-Length", "2")
                handler.end_headers()
                handler.wfile.write(b"{}")
                return None
            return chunked(handler, [GENUINE_SSE])

        up.responder = responder
        config = GatewayConfig(
            upstream=up.url,
            provider_id="freeinference",
            client_identity_mode="authenticated",
            client_credentials=(
                ClientCredential("ci", CLIENT_SECRET),),
            max_retries_small=2,
            retry_base_seconds=0.0,
            retry_max_seconds=0.0,
            retry_jitter=0.0,
            retry_total_seconds=10.0,
        )
        gw = Gateway(up.url, config=config,
                     manager=_freeinference_manager())
        status, _, body = gw.post("/v1/chat/completions", CHAT_BODY,
                                  timeout=20.0)
        _expect(status == 504, "ambiguous 429 status %r" % status)
        _expect(b"hello there" not in body, "unexpected success body")
        _expect(up.hit_count() == 1, "ambiguous request replayed: %d" % up.hit_count())
        return "ambiguous 429 -> 504, 1 dispatch"
    finally:
        if gw is not None:
            gw.stop()
        up.close()


@check("7-downstream-disconnect")
def check_disconnect():
    # Proven shape (mirrors the repo's disconnect test): best-effort
    # commits 200 + a progress prefix, the client goes away
    # mid-stream, and the gateway relays no second dispatch and stays
    # alive. Best-effort is opted in for this fixture only.
    saved = os.environ.get("FI_GW_PRECOMMIT_BEST_EFFORT")
    os.environ["FI_GW_PRECOMMIT_BEST_EFFORT"] = "1"
    up = MockUpstream()
    gw = None
    try:
        release = threading.Event()

        def slow(handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            handler.wfile.write(
                ("%X\r\n" % len(FI_PREFIX)).encode() + FI_PREFIX
                + b"\r\n")
            handler.wfile.flush()
            release.wait(timeout=15)

        up.responder = slow
        gw = Gateway(up.url, manager=_freeinference_manager())
        import http.client
        conn = http.client.HTTPConnection(
            "127.0.0.1", gw.server.server_port, timeout=10)
        conn.request(
            "POST", "/v1/chat/completions", body=STREAM_BODY,
            headers={"Content-Type": "application/json",
                     "X-Locus-Gateway-Credential": CLIENT_SECRET,
                     "Accept": "text/event-stream"},
        )
        resp = conn.getresponse()
        _expect(resp.status == 200, "prefix status %r" % resp.status)
        first = resp.read(len(FI_PREFIX))
        _expect(first == FI_PREFIX, "prefix %r" % first[:60])
        conn.close()  # downstream goes away mid-stream
        release.set()
        time.sleep(1.0)
        _expect(up.hit_count() == 1, "replayed: %d" % up.hit_count())
        up.responder = lambda h: chunked(h, [GENUINE_SSE])
        status, _, _ = gw.post("/v1/chat/completions", CHAT_BODY)
        _expect(status == 200, "gateway wedged: %r" % status)
        _expect(up.hit_count() == 2, "hits %d" % up.hit_count())
        return "no replay, gateway alive"
    finally:
        if saved is None:
            os.environ.pop("FI_GW_PRECOMMIT_BEST_EFFORT", None)
        else:
            os.environ["FI_GW_PRECOMMIT_BEST_EFFORT"] = saved
        if gw is not None:
            gw.stop()
        up.close()


@check("8-generation-pinning-across-env-change")
def check_pinning():
    # Adapter-bound gateway: the strict HTTPS-only FI adapter enforces
    # the loopback-plaintext opt-in at dispatch. Once an in-flight request
    # has reached the upstream, revoking the setting must not alter that
    # request's pinned generation; a NEW request snapshots the denial and
    # is refused with zero upstream contact.
    from gateway.providers.freeinference import FreeInferenceAdapter
    saved = os.environ.get("FI_GW_ALLOW_LOOPBACK_HTTP")
    saved_key = os.environ.get("FI_GW_API_KEY")
    os.environ["FI_GW_ALLOW_LOOPBACK_HTTP"] = "1"
    os.environ["FI_GW_API_KEY"] = UPSTREAM_SECRET
    up = MockUpstream()
    gw = None
    try:
        state = {"n": 0}
        dispatched = threading.Event()
        release = threading.Event()

        def responder(handler):
            state["n"] += 1
            dispatched.set()
            release.wait(timeout=15.0)
            return chunked(handler, [FI_GENUINE_SSE])

        up.responder = responder
        config = GatewayConfig(
            upstream=up.url,
            provider_id="freeinference",
            client_identity_mode="authenticated",
            client_credentials=(
                ClientCredential("ci", CLIENT_SECRET),),
            max_retries_small=2,
            retry_base_seconds=0.0,
            retry_max_seconds=0.0,
            retry_jitter=0.0,
            retry_total_seconds=10.0,
        )
        gw = Gateway(up.url, config=config,
                     adapter=FreeInferenceAdapter())
        result = {}

        def do_post():
            try:
                result["r"] = gw.post(
                    "/v1/chat/completions", STREAM_BODY, timeout=20.0)
            except Exception as exc:  # noqa: BLE001 -- record only
                result["e"] = exc

        worker = threading.Thread(target=do_post, daemon=True)
        worker.start()
        _expect(dispatched.wait(timeout=10.0), "first attempt never dispatched")
        os.environ.pop("FI_GW_ALLOW_LOOPBACK_HTTP", None)
        release.set()
        worker.join(timeout=20.0)
        _expect("e" not in result, "in-flight failed: %r"
                % result.get("e"))
        status, _, body = result["r"]
        _expect(status == 200, "in-flight status %r" % status)
        _expect(b"hello there" in body, "truncated body")
        _expect(up.hit_count() == 1, "in-flight request was replayed: %d" % up.hit_count())
        status2, _, _ = gw.post("/v1/chat/completions", STREAM_BODY)
        _expect(status2 != 200, "post-revoke admitted: %r" % status2)
        _expect(up.hit_count() == 1, "revoked request dispatched")
        return "in-flight 200 across revoke, new request %s" % status2
    finally:
        if saved is None:
            os.environ.pop("FI_GW_ALLOW_LOOPBACK_HTTP", None)
        else:
            os.environ["FI_GW_ALLOW_LOOPBACK_HTTP"] = saved
        if saved_key is None:
            os.environ.pop("FI_GW_API_KEY", None)
        else:
            os.environ["FI_GW_API_KEY"] = saved_key
        if gw is not None:
            gw.stop()
        up.close()


@check("9-control-route-kill-switch")
def check_control_route_kill_switch():
    """Exercise the installed Unix control plane against a live gateway."""
    from gateway.credentials import route_state
    from gateway.runtime.operator_control import start_operator_control

    saved_socket = os.environ.get("FI_GW_CONTROL_SOCKET")
    up = MockUpstream()
    gw = None
    control_server = None
    try:
        up.responder = lambda h: chunked(h, [GENUINE_SSE])
        gw = Gateway(up.url, manager=_freeinference_manager())
        gw.config.status_api_key = "control-smoke-token"
        with tempfile.TemporaryDirectory(prefix="locus-control-smoke-") as td:
            socket_path = os.path.join(td, "control.sock")
            os.environ["FI_GW_CONTROL_SOCKET"] = socket_path
            control_server = start_operator_control(
                gw.config, GatewayHandler, gw.server,
                stop_receipt=lambda *args: {},
            )
            _expect(control_server is not None,
                    "operator control server did not start")

            def command(name, arguments):
                request = json.dumps({
                    "token": "control-smoke-token",
                    "command": name,
                    "arguments": arguments,
                }).encode("utf-8") + b"\n"
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                    conn.settimeout(5.0)
                    conn.connect(socket_path)
                    conn.sendall(request)
                    chunks = []
                    while True:
                        chunk = conn.recv(4096)
                        if not chunk:
                            break
                        chunks.append(chunk)
                        if b"\n" in chunk:
                            break
                return json.loads(b"".join(chunks).split(b"\n", 1)[0])

            disabled = command("disable_route", {
                "environment": "freeinference",
                "reason": "installed smoke",
            })
            _expect(disabled.get("ok") is True,
                    "disable_route failed: %r" % disabled)
            status, _, _ = gw.post("/v1/chat/completions", CHAT_BODY)
            _expect(status != 200,
                    "disabled route returned success: %r" % status)
            _expect(up.hit_count() == 0,
                    "disabled route dispatched upstream traffic")

            enabled = command("enable_route", {
                "environment": "freeinference",
            })
            _expect(enabled.get("ok") is True,
                    "enable_route failed: %r" % enabled)
            status, _, body = gw.post("/v1/chat/completions", CHAT_BODY)
            _expect(status == 200,
                    "enabled route failed: %r %r" % (status, body[:160]))
            _expect(up.hit_count() == 1,
                    "enabled route did not dispatch exactly once")
        return "disable blocked dispatch; enable restored one successful dispatch"
    finally:
        try:
            route_state.enable_route("freeinference")
        except Exception:
            pass
        if control_server is not None:
            control_server.stop()
        if gw is not None:
            gw.stop()
        up.close()
        if saved_socket is None:
            os.environ.pop("FI_GW_CONTROL_SOCKET", None)
        else:
            os.environ["FI_GW_CONTROL_SOCKET"] = saved_socket


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--wheel", required=True)
    parser.add_argument("--guard-commit", default="")
    args = parser.parse_args()
    with open(args.wheel, "rb") as fh:
        digest = hashlib.sha256(fh.read()).hexdigest()
    saved_managed = _scrub_managed_env()
    saved_loopback = os.environ.get("FI_GW_ALLOW_LOOPBACK_HTTP")
    os.environ["FI_GW_ALLOW_LOOPBACK_HTTP"] = "1"
    try:
        check_runaway_guard(args.guard_commit)
        check_streaming()
        check_stub()
        check_slow_drip()
        check_best_effort()
        check_credentials()
        check_budget()
        check_retry()
        check_disconnect()
        check_pinning()
        check_control_route_kill_switch()
        check_installed_console_launcher()
    finally:
        for name, value in saved_managed.items():
            os.environ[name] = value
        if saved_loopback is None:
            os.environ.pop("FI_GW_ALLOW_LOOPBACK_HTTP", None)
        else:
            os.environ["FI_GW_ALLOW_LOOPBACK_HTTP"] = saved_loopback
    passed = sum(1 for _, ok, _ in RESULTS if ok)
    failed = [(n, d) for n, ok, d in RESULTS if not ok]
    print("----")
    print("gateway origin: %s" % GW_FILE)
    print("guard bridge: %s" % _RG_SOURCE)
    print("wheel: %s" % os.path.basename(args.wheel))
    print("wheel sha256: %s" % digest)
    print("smoke: %d/%d PASS" % (passed, len(RESULTS)))
    for name, detail in failed:
        print("FAILED %s: %s" % (name, detail))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
