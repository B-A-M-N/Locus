#!/usr/bin/env python3
"""Headless browser smoke for an installed Locus dashboard wheel.

Run with the installed wheel on sys.path and from outside the source checkout:
    python /path/to/Locus/ops/smoke_dashboard_browser.py
Requires Google Chrome and the already-installed websocket-client package.
"""
from __future__ import annotations

import json
import base64
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import urlopen

# The `gateway` package name is generic enough that an unrelated installed
# distribution can claim it. If that happens, this smoke would either fail
# with a confusing ImportError or -- worse -- exercise the WRONG package and
# report a pass.
#
# Prefer an ALREADY-IMPORTABLE Locus gateway (the installed wheel, or the
# snapshot the qualification harness put on PYTHONPATH). Only when none of
# them provides Locus's own submodules do we fall back to the tree that
# owns this script.
try:
    import gateway.dashboard  # noqa: F401  (probe only)
except ImportError:
    for _stale in ("gateway", "gateway.dashboard"):
        sys.modules.pop(_stale, None)
    _REPO_ROOT = str(Path(__file__).resolve().parent.parent)
    while _REPO_ROOT in sys.path:
        sys.path.remove(_REPO_ROOT)
    sys.path.insert(0, _REPO_ROOT)

import gateway
from gateway.dashboard import make_handler
from gateway.dashboard_auth import AdminAccountStore
from gateway.dashboard_data import DashboardData
from gateway.dashboard_index import SQLiteTelemetryIndex


def _readiness_payload(*, probe_enabled=False):
    if not probe_enabled:
        return {
            "status": "unknown", "ready": False, "configured": False,
            "core_usable": [], "degraded_providers": [], "providers": [],
        }
    return {
        "status": "ready", "ready": True, "configured": True,
        "core_usable": ["staging"], "degraded_providers": [],
        "unverified_providers": ["staging"],
        "providers": [{
            "provider": "staging", "role": "core", "usable": True,
            "verified": False, "verification_state": "unverified",
            "evidence_source": "configuration",
            "last_observed_at": None,
            "reason": "Configured route; no inference outcome observed.",
            "availability_probe": {
                "configured": True, "status": "reachable",
                "source": "provider_metadata_api", "status_code": 200,
                "last_observed_at": time.time() - 7200,
                "stale": True, "freshness_state": "stale",
                "reason": "Metadata API responded; inference not tested.",
            },
        }],
    }


class StubGateway(BaseHTTPRequestHandler):
    readiness_payload = _readiness_payload()
    settings = {"max_concurrent_global": 24,
                "max_concurrent_per_client": 4,
                "max_concurrent_per_credential": 64,
                "max_concurrent_per_model": 8,
                "model_max_concurrent": 8,
                "max_queue_wait_seconds": 25,
                "circuit_breaker_threshold": 5,
                "max_retries_small": 2, "max_retries_medium": 2,
                "max_retries_large": 1, "max_retries_very_large": 1,
                "provider_limits": {"meta": 16},
                "client_permissions": {"smoke": ["traffic:use"]},
                "client_quotas": {}, "priority_clients": [],
                "environment_providers": {"staging": "meta"},
                "routing_policy": {}, "declared_models": [],
                "declared_providers": [], "declared_accounts": []}
    generation = 7
    forwarded_settings = []
    forwarded_client_keys = []
    client_keys = []
    status_hits = 0
    live_active = 1

    def do_GET(self):
        if self.path == "/__locus_gateway_status":
            self.__class__.status_hits += 1
        if self.path == "/__locus_gateway_liveness":
            body, content_type, status = b"healthy", "text/plain", 200
        elif self.path == "/__locus_gateway_readiness":
            payload = self.readiness_payload
            status = 200 if payload.get("configured") else 503
            body, content_type = json.dumps(payload).encode(), "application/json"
        elif self.path == "/__locus_gateway_credentials":
            body, content_type, status = json.dumps({
                "available": True, "credentials": [{
                    "provider": "meta", "account": "smoke-account",
                    "version": 2, "status": "active",
                    "fingerprint": "abcd1234abcd", "inflight": 0,
                }], "provider_capabilities": {"meta": {
                    "validation_supported": False,
                    "revocation_supported": False,
                }},
            }).encode(), "application/json", 200
        elif self.path == "/__locus_gateway_client_keys":
            body, content_type, status = json.dumps({
                "available": True,
                "production_environments": ["freeinference"],
                "keys": self.__class__.client_keys,
            }).encode(), "application/json", 200
        elif self.path == "/__locus_gateway_capacity":
            body, content_type, status = json.dumps({
                "schema_version": 1,
                "authority_mode": "python",
                "generated_at": 1760000000.0,
                "limit_classes": ["configured", "qualified", "learned", "effective"],
                "authority": {"reported": False},
                "summary": {"targets": 1, "unqualified": 0},
                "errors": [],
                "targets": [{
                    "target_key": "staging:meta:smoke-account:same-model",
                    "scope": "staging", "provider_id": "meta",
                    "account_id": "smoke-account", "environment": "staging",
                    "model": "same-model",
                    "configured_limit": 8, "configured_source": "model_ceiling",
                    "qualified_limit": 4, "qualified_source": "planner_approved_limit",
                    "learned_limit": 4, "learned_source": "adaptive_limit",
                    "effective_limit": 4, "effective_source": "python_admission_limit",
                    "adjustment_reason": "learned ceiling below the configured ceiling",
                    "recovery_state": "contracted", "recovery_reason": "",
                    "active": 2, "queued": 0,
                }],
            }).encode(), "application/json", 200
        else:
            body, content_type, status = json.dumps({
                "generation": self.generation, "environment": "staging",
                "provider_id": "meta", "provider_ids": ["meta"],
                "settings": self.settings,
                "route_environments": ["staging", "nvidia-nim"], "disabled_routes": {},
                "route_policies": {"staging": {
                    "environment": "staging", "runtime_disabled": False,
                    "static_disabled": False, "effective_enabled": True,
                    "reason": "", "version": 0,
                }},
                "deployment": {"commit": "wheel-smoke", "code_identity": "installed-wheel"},
                "gateway_active": self.live_active, "queued": 0, "max_concurrent_global": 24,
                "shared_budget": {"gateway_active": self.live_active,
                                  "limits": {"gateway_wide": 24}},
                "environments": {
                    "staging": {"provider_id": "meta",
                                 "health_state": "healthy",
                                 "availability_state": "CLOSED",
                                 "cooldown": "no", "draining": False,
                                 "account_rate_limit": {"active": False},
                                 "model_rate_limits": {},
                                 "queued_by_model": {"same-model": 3},
                                 "model_capacity": {"same-model": {
                                     "active": 2, "concurrency_limit": 1,
                                     "ceiling": 8, "paused": True,
                                     "paused_remaining_seconds": 4.5,
                                     "pause_reason": "429",
                                     "latency_basis": "seconds_per_output_token",
                                     "latency_contractions": 1}}},
                    "nvidia-nim": {"provider_id": "nvidia_nim",
                                   "provider_ids": ["nvidia_nim"],
                                   "endpoint_id": "nvidia-nim",
                                   "model_capacity": {}},
                },
            }).encode(), "application/json", 200
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        client_key_prefix = "/__locus_gateway_client_keys/"
        is_client_key_action = self.path.startswith(client_key_prefix)
        if self.path != "/__locus_gateway_reload" and not is_client_key_action:
            self.send_error(404)
            return
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length))
        if is_client_key_action:
            action = self.path.removeprefix(client_key_prefix)
            self.__class__.forwarded_client_keys.append({
                "path": self.path,
                "status_key_present": bool(self.headers.get(
                    "X-Locus-Gateway-Status-Key")),
                "payload": payload,
            })
            name = payload.get("name")
            if action == "plan_create":
                plan = {
                    "ready": True,
                    "blocking_reason": None,
                    "missing_permissions": [],
                    "missing_models": [],
                    "missing_quota_principals": [],
                    "applications_missing_explicit_permissions": [],
                    "requires_at_least_one_model_grant": False,
                }
                if name == "guided":
                    plan.update({
                        "ready": False,
                        "blocking_reason": "explicit grants and quota are required",
                        "missing_permissions": [
                            "account:freeinference", "provider:freeinference",
                            "traffic:use"],
                        "missing_model_grants": ["smoke-model"],
                        "missing_quota_principals": ["guided"],
                        "requires_at_least_one_model_grant": True,
                        "policy_draft": {
                            "principal_id": "guided",
                            "expected_generation": self.__class__.generation,
                            "add_permissions": [
                                "account:freeinference", "model:smoke-model",
                                "provider:freeinference", "traffic:use"],
                            "resulting_permissions": [
                                "account:freeinference", "model:smoke-model",
                                "provider:freeinference", "traffic:use"],
                            "quota_requires_operator_choice": True,
                            "applied": False,
                        },
                    })
                body = json.dumps(plan).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if action == "preview_create":
                body = json.dumps({
                    "valid": True, "name": name,
                    "principal_id": payload.get("principal_id", name),
                    "environments": payload.get(
                        "environments", ["freeinference"]),
                    "applications": payload.get("applications", []),
                    "allow_multiple": payload.get("allow_multiple", False),
                    "key_restrictions": {
                        "models": payload.get("models", []),
                        "providers": payload.get("providers", []),
                        "accounts": payload.get("accounts", []),
                    },
                    "principals": [{
                        "name": name,
                        "principal_id": payload.get("principal_id", name),
                        "permissions": ["traffic:use", "model:smoke-model"],
                        "quotas": {"max_concurrent_requests": 1},
                    }],
                    "key_lifetime_seconds": None,
                    "renew_before_expiry_seconds": 0,
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            active = next((key for key in self.__class__.client_keys
                           if key.get("name") == name and not key.get("revoked")), None)
            if action == "create" and active:
                self.send_error(409)
                return
            secret = ""
            if action in ("create", "rotate"):
                if action == "rotate" and active:
                    active["revoked"] = True
                key_id = f"smoke-key-{len(self.__class__.client_keys) + 1}"
                secret = ("locus_browser_smoke_rotated_once_only"
                          if action == "rotate"
                          else "locus_browser_smoke_once_only_" + str(name))
                key = {
                    "name": name, "key_id": key_id,
                    "environments": payload.get(
                        "environments", ["freeinference"]),
                    "created_at": time.time(), "revoked": False,
                }
                self.__class__.client_keys.append(key)
            elif action == "revoke" and active:
                active["revoked"] = True
                key = active
            else:
                self.send_error(400)
                return
            body = json.dumps({
                "success": True, "secret": secret,
                "key": {k: v for k, v in key.items()
                        if k not in ("created_at", "revoked")},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.__class__.forwarded_settings.append({
            "path": self.path,
            "status_key_present": bool(self.headers.get(
                "X-Locus-Gateway-Status-Key")),
            "payload": payload,
        })
        self.__class__.generation += 1
        self.__class__.settings.update(payload.get("config") or {})
        body = json.dumps({"generation": self.__class__.generation}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def _cdp(ws, method, params=None, command_id=1):
    ws.send(json.dumps({"id": command_id, "method": method,
                        "params": params or {}}))
    while True:
        message = json.loads(ws.recv())
        if message.get("id") == command_id:
            if "error" in message:
                raise RuntimeError(message["error"])
            return message.get("result", {})


def _capture_png(ws, path: Path, command_id: int) -> None:
    result = _cdp(ws, "Page.captureScreenshot", {
        "format": "png", "captureBeyondViewport": False,
    }, command_id)
    path.write_bytes(base64.b64decode(result["data"]))


def main():
    chrome = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
    if not chrome:
        raise SystemExit("SKIP: Chrome/Chromium is unavailable")
    try:
        import websocket
    except ImportError:
        raise SystemExit("SKIP: websocket-client is unavailable")

    with tempfile.TemporaryDirectory(
        prefix="locus-dashboard-browser-",
        ignore_cleanup_errors=True,
    ) as temp:
        temp = Path(temp)
        log = temp / "requests.jsonl"
        now = time.time() - 30
        samples = (
            ("success", "success", "", False),
            ("upstream", "upstream_error", "provider_5xx", False),
            ("disconnect", "client_disconnected", "delivery", False),
            ("uncertain", "uncertain_outcome", "transport", False),
            ("precommit", "precommit_failed", "gateway_precommit", False),
            ("delivery", "delivery_failed", "delivery", False),
            ("denied", "capacity_rejected", "gateway_capacity", True),
        )
        with log.open("w", encoding="utf-8") as stream:
            for offset, (suffix, outcome, failure, denied) in enumerate(samples):
                item = {
                    "logical_request_id": "browser-smoke-" + suffix,
                    "timestamp_started": now + offset - 0.2,
                    "timestamp_completed": now + offset,
                    "environment": "staging", "served_provider": "meta",
                    "served_model": "same-model", "final_gateway_outcome": outcome,
                    "failure_category": failure, "admission_denied": denied,
                    "duration_ms": 31, "upstream_service_ms": 22,
                    "physical_attempt_count": 1 if suffix == "success" else 0,
                    "physical_attempts": ([{
                        "request_id": f"browser-smoke-{suffix}-attempt",
                        "environment": "staging", "served_provider": "meta",
                        "served_model": "same-model", "upstream_status": 200,
                        "downstream_status": 200,
                        "upstream_service_ms": 22,
                        "transport_connect_setup_ms": 3,
                        "transport_request_write_ms": 2,
                        "transport_response_headers_wait_ms": 4,
                        "header_latency_ms": 9,
                        "first_upstream_byte_latency_ms": 11,
                        "first_answer_or_tool_latency_ms": 15,
                        "precommit_hold_ms": 1,
                        "upstream_body_stream_ms": 5,
                        "downstream_write_block_ms": 0,
                    }] if suffix == "success" else []),
                }
                stream.write(json.dumps(item) + "\n")
            long_at = now - 3
            stream.write(json.dumps({
                "logical_request_id": "browser-smoke-long",
                "timestamp_started": long_at - 57.7,
                "timestamp_completed": long_at,
                "environment": "staging", "served_provider": "meta",
                "served_model": "same-model", "final_gateway_outcome": "success",
                "duration_ms": 57_700, "upstream_service_ms": 57_600,
                "physical_attempt_count": 1,
                "physical_attempts": [{
                    "request_id": "browser-smoke-long-attempt",
                    "environment": "staging", "served_provider": "meta",
                    "served_model": "same-model", "upstream_status": 200,
                    "downstream_status": 200, "upstream_service_ms": 57_600,
                    "transport_connect_setup_ms": 80,
                    "transport_request_write_ms": 20,
                    "transport_response_headers_wait_ms": 1_000,
                    "header_latency_ms": 1_100,
                    "first_upstream_byte_latency_ms": 1_200,
                    "first_answer_or_tool_latency_ms": 5_000,
                    "precommit_hold_ms": 1,
                    "upstream_body_stream_ms": 56_400,
                    "downstream_write_block_ms": 0,
                }],
            }) + "\n")
            for suffix, observed_at, input_tokens, cached_tokens, output_tokens in (
                    ("small", now - 8, 3_100, 2_800, 373),
                    ("large", now - 7, 186_800, 182_000, 167)):
                stream.write(json.dumps({
                    "logical_request_id": "browser-token-" + suffix,
                    "timestamp_started": observed_at - 0.2,
                    "timestamp_completed": observed_at,
                    "environment": "staging", "served_provider": "meta",
                    "served_model": "same-model",
                    "final_gateway_outcome": "success",
                    "client": "browser-smoke-client",
                    "client_identity_mode": "authenticated",
                    "credential_id": "browser-smoke-credential",
                    "muse_instance_id": "browser-instance",
                    "muse_session_id": "browser-session",
                    "request_fingerprint": "d" * 64,
                    "actual_input_tokens": input_tokens,
                    "estimated_actual_input_tokens": input_tokens + 10,
                    "cache_read_tokens": cached_tokens,
                    "raw_cache_read_tokens": cached_tokens,
                    "cache_read_provenance": "reported",
                    "cache_eligible_input_tokens": input_tokens,
                    "cache_eligible_input_provenance": "reported",
                    "cache_observation_state": "HIT",
                    "input_policy_mode": "observe",
                    "input_policy_state": "exceeded_observed" if suffix == "large" else "within_limit",
                    "input_policy_limit": 128_000,
                    "input_policy_limit_source": "global",
                    "input_policy_estimate_basis": "serialized_json_bytes_conservative_2x_estimate",
                    "request_cost_warning": suffix == "large",
                    "estimated_request_cost_usd": 0.01,
                    "request_cost_provenance": "estimated",
                    "physical_attempt_count": 1,
                    "body_finished": True,
                    "terminal_event_present": True,
                    "physical_attempts": [{
                        "request_id": "browser-token-" + suffix + "-attempt",
                        "environment": "staging", "served_provider": "meta",
                        "served_model": "same-model", "upstream_status": 200,
                        "downstream_status": 200, "upstream_service_ms": 22,
                        "output_tokens": output_tokens,
                        "output_tokens_provenance": "reported",
                    }],
                }) + "\n")
            # This route has ample successful request evidence but no
            # independent metadata probe. It must not inherit the other
            # route's active probe or appear unavailable while idle.
            for number in range(419):
                observed_at = now - 180 - number * 0.01
                item = {
                    "logical_request_id": f"browser-smoke-observed-{number:03d}",
                    "timestamp_started": observed_at - 0.05,
                    "timestamp_completed": observed_at,
                    "environment": "observed-only", "served_provider": "meta",
                    "served_model": "same-model",
                    "final_gateway_outcome": "success",
                    "duration_ms": 4900, "upstream_service_ms": 4900,
                    "physical_attempt_count": 0, "physical_attempts": [],
                }
                stream.write(json.dumps(item) + "\n")
            stream.write("not-json\n")
        index = SQLiteTelemetryIndex(str(log), str(temp / "index.sqlite"))
        while index.ingest_once()["backlog"]:
            pass
        telemetry = DashboardData(index)
        upstream = ThreadingHTTPServer(("127.0.0.1", 0), StubGateway)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        assets = Path(gateway.__file__).resolve().parent
        page = (assets / "dashboard.html").read_bytes()
        admin_store = AdminAccountStore(str(temp / "dashboard-admin.json"))
        admin_store.create("dashboard-smoke", "Dashboard-Smoke-Account-2026!")
        dashboard = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(
            f"http://127.0.0.1:{upstream.server_address[1]}", "dashboard-smoke-test-key", page,
            telemetry=telemetry, asset_dir=str(assets), admin_store=admin_store))
        threading.Thread(target=dashboard.serve_forever, daemon=True).start()
        browser = None
        try:
            browser = subprocess.Popen([
                chrome, "--headless=new", "--no-sandbox", "--disable-gpu",
                "--disable-dev-shm-usage", "--remote-allow-origins=*",
                "--remote-debugging-port=0", "--user-data-dir=" + str(temp / "profile"),
                "about:blank",
            ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
               start_new_session=True)
            active_file = temp / "profile" / "DevToolsActivePort"
            deadline = time.time() + 15
            while time.time() < deadline and not active_file.exists():
                if browser.poll() is not None:
                    raise RuntimeError("Chrome exited before opening DevTools")
                time.sleep(0.1)
            if not active_file.exists():
                raise RuntimeError("Chrome DevTools endpoint did not become ready")
            port = int(active_file.read_text().splitlines()[0])
            request = __import__("urllib.request", fromlist=["Request"]).Request(
                f"http://127.0.0.1:{port}/json/new?about:blank", method="PUT")
            with urlopen(request, timeout=5) as response:
                target = json.loads(response.read())
            ws = websocket.create_connection(target["webSocketDebuggerUrl"],
                                             timeout=20, suppress_origin=True)
            try:
                _cdp(ws, "Page.enable")
                _cdp(ws, "Runtime.enable")
                _cdp(ws, "Accessibility.enable")
                _cdp(ws, "Page.addScriptToEvaluateOnNewDocument", {
                    "source": "const NativeEventSource = window.EventSource; window.EventSource = class extends NativeEventSource { constructor(...args) { super(...args); window.__smokeEventSource = this; } };",
                })
                _cdp(ws, "Emulation.setDeviceMetricsOverride", {
                    "width": 1440, "height": 1000, "deviceScaleFactor": 1,
                    "mobile": False,
                }, 8)
                _cdp(ws, "Page.navigate", {"url": f"http://127.0.0.1:{dashboard.server_address[1]}/"})
                login = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const form = document.getElementById('login-form'); const gate = document.getElementById('login-gate'); if (form && gate && !gate.hidden) { document.getElementById('login-username').value = 'dashboard-smoke'; document.getElementById('login-password').value = 'Dashboard-Smoke-Account-2026!'; form.requestSubmit(); const check = () => { if (gate.hidden) resolve(true); else if (Date.now() - start > 5000) resolve(false); else setTimeout(check, 50); }; check(); } else if (Date.now() - start > 5000) resolve(false); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 15)["result"].get("value")
                if not login:
                    raise RuntimeError("dashboard operator sign-in did not complete")
                live_start = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const seq = document.documentElement.dataset.liveSequence; if (seq && document.getElementById('live-capacity')?.textContent === '1 / 0') resolve({seq, indexed: document.documentElement.dataset.liveIndexedRequests, capacity: document.getElementById('live-capacity').textContent, gateway: document.getElementById('gateway-connection-label')?.textContent}); else if (Date.now() - start > 9000) resolve(null); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 11)["result"].get("value")
                if not live_start or live_start.get("gateway") != "Gateway connected":
                    raise RuntimeError(f"authenticated live snapshot did not arrive: {live_start!r}")
                StubGateway.live_active = 4
                live_activity = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const previous = document.documentElement.dataset.liveSequence; const poll = () => { const seq = document.documentElement.dataset.liveSequence; const capacity = document.getElementById('live-capacity')?.textContent; if (seq && seq !== previous && capacity === '4 / 0') resolve({seq, capacity}); else if (Date.now() - start > 9000) resolve(null); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 11)["result"].get("value")
                if not live_activity:
                    raise RuntimeError("synthetic live gateway activity did not update without refresh")
                second_tab = __import__("urllib.request", fromlist=["Request"]).Request(
                    f"http://127.0.0.1:{port}/json/new?http://127.0.0.1:{dashboard.server_address[1]}/",
                    method="PUT")
                with urlopen(second_tab, timeout=5) as response:
                    second_target = json.loads(response.read())
                ws2 = websocket.create_connection(
                    second_target["webSocketDebuggerUrl"], timeout=20,
                    suppress_origin=True)
                try:
                    _cdp(ws2, "Page.enable")
                    _cdp(ws2, "Runtime.enable")
                    synced = False
                    sync_deadline = time.monotonic() + 8
                    while time.monotonic() < sync_deadline:
                        first_state = _cdp(ws, "Runtime.evaluate", {
                            "expression": "({sequence: document.documentElement.dataset.liveSequence, generatedAt: document.documentElement.dataset.liveGeneratedAt, indexed: document.documentElement.dataset.liveIndexedRequests, completed: document.documentElement.dataset.liveCompletedRequests, capacity: document.getElementById('live-capacity')?.textContent})",
                            "returnByValue": True,
                        }, 5)["result"].get("value")
                        second_state = _cdp(ws2, "Runtime.evaluate", {
                            "expression": "({sequence: document.documentElement.dataset.liveSequence, generatedAt: document.documentElement.dataset.liveGeneratedAt, indexed: document.documentElement.dataset.liveIndexedRequests, completed: document.documentElement.dataset.liveCompletedRequests, capacity: document.getElementById('live-capacity')?.textContent})",
                            "returnByValue": True,
                        }, 5)["result"].get("value")
                        if (first_state and second_state and
                                first_state.get("sequence") == second_state.get("sequence") and
                                first_state.get("capacity") == second_state.get("capacity") == "4 / 0"):
                            synced = True
                            break
                        time.sleep(0.1)
                    if not synced:
                        raise RuntimeError(
                            f"two dashboard tabs did not converge on one live snapshot: {first_state!r} {second_state!r}")
                    StubGateway.live_active = 6
                    updated = False
                    update_deadline = time.monotonic() + 8
                    while time.monotonic() < update_deadline:
                        first_state = _cdp(ws, "Runtime.evaluate", {
                            "expression": "({sequence: document.documentElement.dataset.liveSequence, generatedAt: document.documentElement.dataset.liveGeneratedAt, indexed: document.documentElement.dataset.liveIndexedRequests, completed: document.documentElement.dataset.liveCompletedRequests, capacity: document.getElementById('live-capacity')?.textContent})",
                            "returnByValue": True,
                        }, 5)["result"].get("value")
                        second_state = _cdp(ws2, "Runtime.evaluate", {
                            "expression": "({sequence: document.documentElement.dataset.liveSequence, generatedAt: document.documentElement.dataset.liveGeneratedAt, indexed: document.documentElement.dataset.liveIndexedRequests, completed: document.documentElement.dataset.liveCompletedRequests, capacity: document.getElementById('live-capacity')?.textContent})",
                            "returnByValue": True,
                        }, 5)["result"].get("value")
                        if (first_state and second_state and
                                first_state.get("sequence") == second_state.get("sequence") and
                                first_state.get("capacity") == second_state.get("capacity") == "6 / 0"):
                            updated = True
                            break
                        time.sleep(0.1)
                    if not updated:
                        raise RuntimeError(
                            f"live activity did not reach both dashboard tabs: {first_state!r} {second_state!r}")
                    indexed_before = int(first_state.get("indexed") or 0)
                    completed_before = int(first_state.get("completed") or 0)
                    if telemetry.index.query(
                            "SELECT logical_id FROM requests "
                            "WHERE logical_id='browser-live-completed-once'"):
                        raise RuntimeError("live completion fixture ID already exists before append")
                    completed_at = time.time()
                    completed_record = {
                        "logical_request_id": "browser-live-completed-once",
                        "timestamp_started": completed_at - 0.2,
                        "timestamp_completed": completed_at,
                        "environment": "staging", "served_provider": "meta",
                        "served_model": "same-model", "final_gateway_outcome": "success",
                        "actual_input_tokens": 100,
                        "estimated_actual_input_tokens": 110,
                        "estimated_request_cost_usd": 0.05,
                        "request_cost_provenance": "estimated",
                        "physical_attempt_count": 1,
                        "physical_attempts": [{
                            "request_id": "browser-live-completed-once-attempt",
                            "environment": "staging", "served_provider": "meta",
                            "served_model": "same-model", "upstream_status": 200,
                            "downstream_status": 200, "output_tokens": 20,
                            "output_tokens_provenance": "reported",
                        }],
                    }
                    with log.open("a", encoding="utf-8") as stream:
                        stream.write(json.dumps(completed_record) + "\n")
                        stream.write(json.dumps(completed_record) + "\n")
                    completed_once = False
                    completion_deadline = time.monotonic() + 8
                    while time.monotonic() < completion_deadline:
                        first_state = _cdp(ws, "Runtime.evaluate", {
                            "expression": "({sequence: document.documentElement.dataset.liveSequence, generatedAt: document.documentElement.dataset.liveGeneratedAt, indexed: document.documentElement.dataset.liveIndexedRequests, completed: document.documentElement.dataset.liveCompletedRequests, capacity: document.getElementById('live-capacity')?.textContent})",
                            "returnByValue": True,
                        }, 5)["result"].get("value")
                        second_state = _cdp(ws2, "Runtime.evaluate", {
                            "expression": "({sequence: document.documentElement.dataset.liveSequence, generatedAt: document.documentElement.dataset.liveGeneratedAt, indexed: document.documentElement.dataset.liveIndexedRequests, completed: document.documentElement.dataset.liveCompletedRequests, capacity: document.getElementById('live-capacity')?.textContent})",
                            "returnByValue": True,
                        }, 5)["result"].get("value")
                        expected_completed = None
                        try:
                            generated_at = float(first_state["generatedAt"])
                            expected_completed = telemetry.index.query(
                                "SELECT COUNT(*) AS n FROM requests "
                                "WHERE completed>=? AND completed<=?",
                                (generated_at - 60.0, generated_at))[0]["n"]
                        except (KeyError, TypeError, ValueError, IndexError):
                            pass
                        if (first_state and second_state and expected_completed is not None and
                                first_state.get("sequence") == second_state.get("sequence") and
                                int(first_state.get("completed") or 0) == expected_completed and
                                int(first_state.get("indexed") or 0) >= indexed_before + 1 and
                                first_state.get("indexed") == second_state.get("indexed") and
                                first_state.get("completed") == second_state.get("completed") and
                                first_state.get("capacity") == second_state.get("capacity") == "6 / 0"):
                            completed_once = True
                            break
                        time.sleep(0.1)
                    if not completed_once:
                        completion_rows = telemetry.index.query(
                            "SELECT logical_id FROM requests "
                            "WHERE logical_id='browser-live-completed-once'")
                        ingestion_issues = telemetry.index.query(
                            "SELECT reason,COUNT(*) AS n FROM ingestion_issues "
                            "GROUP BY reason")
                        raise RuntimeError(
                            "a completed logical request did not update both tabs exactly once: "
                            f"{first_state!r} {second_state!r}; expected_completed={expected_completed!r}; "
                            f"baseline_indexed={indexed_before}; baseline_completed={completed_before}; "
                            f"index_poll={telemetry.index._last_poll!r}; "
                            f"index_source_matches_fixture={telemetry.index.log_path == str(log.resolve())}; "
                            f"fixture_size={log.stat().st_size}; "
                            f"indexed_source_offsets={telemetry.index.query('SELECT path,offset,last_size FROM source_files')!r}; "
                            f"completion_rows={completion_rows!r}; "
                            f"ingestion_issues={ingestion_issues!r}; "
                            f"indexed={telemetry.index.query('SELECT COUNT(*) AS n FROM requests')[0]['n']}")
                finally:
                    try:
                        _cdp(ws2, "Page.close")
                    except Exception:
                        pass
                    ws2.close()
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "document.fonts.ready.then(() => true)",
                    "awaitPromise": True, "returnByValue": True,
                }, 18)
                font_loads = _cdp(ws, "Runtime.evaluate", {
                    "expression": "Promise.all([document.fonts.load('400 15px \\\"IBM Plex Sans\\\"', 'Locus operations'), document.fonts.load('400 15px \\\"IBM Plex Mono\\\"', '0123456789')]).then(items => items.map(faces => faces.length > 0))",
                    "awaitPromise": True, "returnByValue": True,
                }, 18)["result"].get("value")
                expression = """new Promise(resolve => {
                  const started = Date.now();
                  const poll = () => {
                    const value = document.getElementById('kpi-rpm')?.textContent;
                    const connected = document.getElementById('connection-label')?.textContent;
                    if ((value && value !== '—' && connected === 'Dashboard connected') || Date.now() - started > 12000) {
                      resolve({title: document.title, value,
                        connected,
                        source: document.getElementById('source-label')?.textContent,
                        cachePage: !!document.querySelector('[data-view-panel="cache"]'),
                        outcomeButtons: [...document.querySelectorAll('#outcome-breakdown button')].map(button => button.getAttribute('aria-label')),
                        nonSuccess: document.getElementById('kpi-errors')?.textContent,
                        evidenceNotice: document.getElementById('evidence-notice')?.textContent,
                        readiness: document.getElementById('readiness-value')?.textContent,
                        liveness: document.getElementById('liveness-value')?.textContent,
                        providerEvidence: document.getElementById('overview-providers')?.textContent,
                        fonts: {sans: document.fonts.check('400 15px "IBM Plex Sans"', 'Locus operations'),
                          mono: document.fonts.check('400 15px "IBM Plex Mono"', '0123456789')},
                        css: [...document.styleSheets].some(s => s.href?.includes('dashboard.css'))});
                    } else setTimeout(poll, 100);
                  }; poll();
                })"""
                result = _cdp(ws, "Runtime.evaluate", {
                    "expression": expression, "awaitPromise": True,
                    "returnByValue": True,
                }, 2)
                state = result["result"].get("value")
                if not state or state.get("title") != "Locus · Operations":
                    raise RuntimeError(f"dashboard did not render: {state!r}")
                settings_update = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=settings]').click(); const start = Date.now(); const poll = () => { const input = document.querySelector('[name=max_concurrent_per_client]'); if (input) { input.value = '5'; input.dispatchEvent(new Event('input', {bubbles:true})); window.confirm = () => true; document.getElementById('settings-form').requestSubmit(); const done = () => { const message = document.getElementById('settings-message').textContent; if (message.includes('Applied as generation')) resolve({message}); else if (Date.now() - start > 5000) resolve({message}); else setTimeout(done, 50); }; done(); } else if (Date.now() - start > 5000) resolve(null); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 23)["result"].get("value")
                forwarded_settings = list(StubGateway.forwarded_settings)
                if (not settings_update or
                        not settings_update["message"].startswith("Applied as generation") or
                        not forwarded_settings or
                        forwarded_settings[-1]["path"] != "/__locus_gateway_reload" or
                        not forwarded_settings[-1]["status_key_present"] or
                        forwarded_settings[-1]["payload"].get("expected_generation") != 7 or
                        forwarded_settings[-1]["payload"].get("config", {}).get(
                            "max_concurrent_per_client") != 5 or
                        StubGateway.generation != 8 or
                        StubGateway.settings.get("max_concurrent_per_client") != 5):
                    raise RuntimeError(
                        "dashboard settings edit failed to reach the authenticated, "
                        f"generation-checked gateway path: {settings_update!r} "
                        f"{forwarded_settings!r}")
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=overview]').click(); setTimeout(resolve, 400); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 24)
                ax_nodes = _cdp(ws, "Accessibility.getFullAXTree").get("nodes", [])
                accessible_names = [
                    (node.get("role", {}).get("value", ""),
                     node.get("name", {}).get("value", ""))
                    for node in ax_nodes
                ]
                if (not any(role in ("img", "image") and "Requests and failures" in name
                             for role, name in accessible_names) or
                        not any(role == "button" and name.startswith("Verified success:")
                                for role, name in accessible_names)):
                    raise RuntimeError(
                        "dashboard chart/outcome controls lack accessible names: "
                        f"{[(role, name) for role, name in accessible_names if role != 'none' and (role in {'button', 'img', 'canvas', 'table'} or any(word in name.lower() for word in ('request', 'success', 'outcome')))]!r}")
                if (state.get("value") != "10" or not state.get("cachePage") or
                        not state.get("css") or state.get("connected") != "Dashboard connected" or
                        "wheel-smoke" not in (state.get("source") or "") or
                        len(state.get("outcomeButtons", [])) != 7 or
                        state.get("nonSuccess") != "6" or
                        state.get("readiness") != "Not monitored" or
                        state.get("liveness") != "Alive" or
                        "historical record" not in (state.get("evidenceNotice") or "") or
                        font_loads != [True, True] or
                        not state.get("fonts", {}).get("sans") or
                        not state.get("fonts", {}).get("mono") or
                        "419 observed requests" not in (state.get("providerEvidence") or "") or
                        "metadata probing disabled" not in (state.get("providerEvidence") or "") or
                        "metadata API reachable" in (state.get("providerEvidence") or "") or
                        "request reliability unverified" not in (state.get("providerEvidence") or "")):
                    raise RuntimeError(f"unmonitored gateway state failed: {state!r}")
                source_warning = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { window.__smokeEventSource?.close(); window.__smokeEventSource?.dispatchEvent(new Event('error')); window.__originalFetch = window.fetch.bind(window); window.fetch = (input, ...args) => window.__originalFetch(input, ...args).then(async response => { if (!String(input).startsWith('/api/')) return response; const payload = await response.clone().json().catch(() => null); const completeness = payload?.completeness || payload?.telemetry; if (!completeness) return response; completeness.gateway_source_match = false; const headers = new Headers(response.headers); headers.delete('content-length'); return new Response(JSON.stringify(payload), {status: response.status, statusText: response.statusText, headers}); }); document.getElementById('refresh').click(); const start = Date.now(); const poll = () => { const notice = document.getElementById('evidence-notice')?.textContent || ''; if (notice.includes('not reading the active gateway request log') && notice.includes('historical record')) resolve({notice, connected: document.getElementById('connection-label')?.textContent}); else if (Date.now() - start > 7000) resolve({notice, connected: document.getElementById('connection-label')?.textContent}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 9)["result"]["value"]
                if (not source_warning or
                        "not reading the active gateway request log" not in source_warning["notice"] or
                        "historical record" not in source_warning["notice"] or
                        source_warning["connected"] != "Dashboard connected"):
                    raise RuntimeError(f"independent source and history warnings were not preserved: {source_warning!r}")
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "window.fetch = window.__originalFetch",
                    "returnByValue": True,
                }, 3)
                # Health activation is an operator-controlled startup change;
                # the dashboard reflects it only after the status source does.
                StubGateway.readiness_payload = _readiness_payload(probe_enabled=True)
                active_state = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const readiness = document.getElementById('readiness-value')?.textContent; const evidence = document.getElementById('overview-providers')?.textContent || ''; if (readiness?.includes('provider unverified') && evidence.includes('stale · last known metadata API reachable') || Date.now() - start > 7000) resolve({readiness, evidence}); else setTimeout(poll, 100); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 8)["result"]["value"]
                if (not active_state or
                        active_state["readiness"] != "Dispatchable · provider unverified" or
                        "stale · last known metadata API reachable" not in active_state["evidence"] or
                        "request reliability unverified" not in active_state["evidence"]):
                    raise RuntimeError(f"independent provider evidence state failed: {active_state!r}")
                state["readiness"] = active_state["readiness"]
                state["providerEvidence"] = active_state["evidence"]
                if ("adaptive model cap 1 / 8" not in state["providerEvidence"] or
                        "3 queued" not in state["providerEvidence"] or
                        "paused: 429" not in state["providerEvidence"]):
                    raise RuntimeError(
                        "overview omitted live model admission evidence: "
                        f"{state['providerEvidence']!r}")
                controls = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=policies]').click(); setTimeout(() => { const rows = document.querySelector('[data-policy-rows=client_permissions]'); const readRows = rows ? [...rows.querySelectorAll('.policy-row')].map(row => [...row.querySelectorAll('input,textarea')].map(input => input.value).join('=')).join('; ') : ''; const policy = {generation: document.getElementById('policy-generation').textContent, route: document.getElementById('route-controls').textContent, permissions: readRows, policyRows: document.querySelectorAll('[data-policy-rows] .policy-row').length}; document.querySelector('[data-view=credentials]').click(); setTimeout(() => resolve({...policy, credentials: document.getElementById('credential-rows').textContent, credentialStatus: document.getElementById('credentials-status').textContent}), 300); }, 300); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 17)["result"].get("value")
                if (not controls or controls["generation"] != "Generation 8" or
                        "staging" not in controls["route"] or
                        "smoke" not in controls["permissions"] or
                        "traffic:use" not in controls["permissions"] or
                        not controls.get("policyRows") or
                        "smoke-account" not in controls["credentials"] or
                        "available" not in controls["credentialStatus"]):
                    raise RuntimeError(f"operator policy/credential views failed: {controls!r}")
                key_issue = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const form = document.getElementById('client-key-create-form'); if (!form) return resolve(null); const submit = () => { const environment = document.querySelector('#client-key-environments input[name=environments]:checked'); if (!environment) { if (Date.now() - start > 5000) return resolve({value: '', message: 'production environment selection did not load', row: document.getElementById('client-key-rows')?.textContent || ''}); return setTimeout(submit, 50); } window.confirm = () => true; form.requestSubmit(); const poll = () => { const value = document.getElementById('client-key-issued-value')?.textContent || ''; const message = document.getElementById('client-key-create-message')?.textContent || ''; if (value || Date.now() - start > 10000) resolve({value, message, row: document.getElementById('client-key-rows')?.textContent || ''}); else setTimeout(poll, 50); }; poll(); }; submit(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 25)["result"].get("value")
                key_requests = list(StubGateway.forwarded_client_keys)
                if (not key_issue or
                        key_issue["value"] != "locus_browser_smoke_once_only_muse" or
                        "Issued a key for muse" not in key_issue["message"] or
                        len(key_requests) < 3 or
                        key_requests[-3]["path"] != "/__locus_gateway_client_keys/plan_create" or
                        key_requests[-2]["path"] != "/__locus_gateway_client_keys/preview_create" or
                        key_requests[-2]["payload"] not in (
                            {"name": "muse", "principal_id": "muse", "environments": ["freeinference"]},
                            {"name": "muse", "principal_id": "muse", "environments": ["freeinference"], "allow_multiple": False}) or
                        key_requests[-1]["path"] != "/__locus_gateway_client_keys/create" or
                        not key_requests[-1]["status_key_present"] or
                        key_requests[-1]["payload"] not in (
                            {"name": "muse", "principal_id": "muse", "environments": ["freeinference"]},
                            {"name": "muse", "principal_id": "muse", "environments": ["freeinference"], "allow_multiple": False})):
                    raise RuntimeError(
                        "application key issuance did not reach the authenticated, "
                        f"scoped gateway path: {key_issue!r} {key_requests!r}")
                separate_key_issue = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const form = document.getElementById('client-key-create-form'); form.elements.namedItem('name').value = 'codex'; form.requestSubmit(); const start = Date.now(); const poll = () => { const value = document.getElementById('client-key-issued-value')?.textContent || ''; const message = document.getElementById('client-key-create-message')?.textContent || ''; const rows = document.getElementById('client-key-rows')?.textContent || ''; if ((value && rows.includes('codex')) || Date.now() - start > 5000) resolve({value, message, rows}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 26)["result"].get("value")
                key_requests = list(StubGateway.forwarded_client_keys)
                if (not separate_key_issue or
                        separate_key_issue["value"] != "locus_browser_smoke_once_only_codex" or
                        "codex" not in separate_key_issue["rows"] or
                        "muse" not in separate_key_issue["rows"] or
                        len(key_requests) != 6 or
                        key_requests[-3]["path"] != "/__locus_gateway_client_keys/plan_create" or
                        key_requests[-2]["path"] != "/__locus_gateway_client_keys/preview_create" or
                        key_requests[-2]["payload"] not in (
                            {"name": "codex", "principal_id": "muse", "environments": ["freeinference"]},
                            {"name": "codex", "principal_id": "muse", "environments": ["freeinference"], "allow_multiple": False}) or
                        key_requests[-1]["path"] != "/__locus_gateway_client_keys/create" or
                        key_requests[-1]["payload"] not in (
                            {"name": "codex", "principal_id": "muse", "environments": ["freeinference"]},
                            {"name": "codex", "principal_id": "muse", "environments": ["freeinference"], "allow_multiple": False})):
                    raise RuntimeError(
                        "dashboard did not issue distinct client identities for "
                        f"per-application keys: {separate_key_issue!r} {key_requests!r}")
                lifecycle = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { window.confirm = () => true; const row = [...document.querySelectorAll('#client-key-rows tr')].find(item => item.textContent.includes('muse')); const rotate = [...(row?.querySelectorAll('button') || [])].find(button => button.textContent === 'Rotate'); rotate?.click(); const start = Date.now(); const poll = () => { const value = document.getElementById('client-key-issued-value')?.textContent || ''; if (value.includes('rotated_once_only') || Date.now() - start > 5000) { const rows = [...document.querySelectorAll('#client-key-rows tr')].map(item => item.textContent); const codex = [...document.querySelectorAll('#client-key-rows tr')].find(item => item.textContent.includes('codex')); const revoke = [...(codex?.querySelectorAll('button') || [])].find(button => button.textContent === 'Revoke'); revoke?.click(); const finishStart = Date.now(); const finish = () => { const finalRows = [...document.querySelectorAll('#client-key-rows tr')].map(item => item.textContent); if (finalRows.some(text => text.includes('codex') && text.includes('revoked')) || Date.now() - finishStart > 5000) resolve({value, rows, finalRows}); else setTimeout(finish, 50); }; finish(); } else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 27)["result"].get("value")
                key_requests = list(StubGateway.forwarded_client_keys)
                if (not lifecycle or
                        lifecycle["value"] != "locus_browser_smoke_rotated_once_only" or
                        not any("muse" in row and "active" in row
                                for row in lifecycle["rows"]) or
                        not any("codex" in row and "revoked" in row
                                for row in lifecycle["finalRows"]) or
                        len(key_requests) != 8 or
                        key_requests[-2]["path"] != "/__locus_gateway_client_keys/rotate" or
                        key_requests[-2]["payload"] not in ({"name": "muse"}, {"name": "muse", "key_id": "smoke-key-1"}) or
                        key_requests[-1]["path"] != "/__locus_gateway_client_keys/revoke" or
                        key_requests[-1]["payload"] not in ({"name": "codex"}, {"name": "codex", "key_id": "smoke-key-2"}) or
                        not all(item["status_key_present"] for item in key_requests)):
                    raise RuntimeError(
                        "application key rotation/revocation UI did not reach the "
                        f"authenticated gateway paths: {lifecycle!r} {key_requests!r}")
                guided_policy = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const view = document.querySelector('[data-view=credentials]'); view.click(); const form = document.getElementById('client-key-create-form'); const message = document.getElementById('client-key-create-message'); const start = Date.now(); const waitForForm = () => { if (!form || !document.getElementById('client-key-environments')?.querySelector('input[type=checkbox]')) { if (Date.now() - start > 5000) return resolve(null); return setTimeout(waitForForm, 50); } form.elements.namedItem('name').value = 'guided'; form.elements.namedItem('principal_id').value = 'guided'; form.elements.namedItem('max_concurrent_requests').value = '3'; form.requestSubmit(); const waitForDraft = () => { const button = [...message.querySelectorAll('button')].find(item => item.textContent.includes('Review access and quota draft')); if (!button) { if (Date.now() - start > 7000) return resolve({stage: 'draft', message: message.textContent}); return setTimeout(waitForDraft, 50); } let confirmation = ''; window.confirm = value => { confirmation = value; return true; }; button.click(); const waitForPublish = () => { if (message.textContent.includes('Published access policy as generation')) return resolve({stage: 'published', message: message.textContent, confirmation}); if (Date.now() - start > 10000) return resolve({stage: 'publish-timeout', message: message.textContent, confirmation}); setTimeout(waitForPublish, 50); }; waitForPublish(); }; waitForDraft(); }; waitForForm(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 27)["result"].get("value")
                guided_settings = list(StubGateway.forwarded_settings)
                guided_key_requests = list(StubGateway.forwarded_client_keys)
                if (not guided_policy or guided_policy.get("stage") != "published" or
                        "No key was issued" not in guided_policy["message"] or
                        "every credential using that principal" not in guided_policy["confirmation"] or
                        not guided_settings or
                        guided_settings[-1]["path"] != "/__locus_gateway_reload" or
                        not guided_settings[-1]["status_key_present"] or
                        guided_settings[-1]["payload"].get("expected_generation") != 8 or
                        guided_settings[-1]["payload"].get("config", {}).get(
                            "client_permissions", {}).get("smoke") != ["traffic:use"] or
                        guided_settings[-1]["payload"].get("config", {}).get(
                            "client_permissions", {}).get("guided") != [
                                "account:freeinference", "model:smoke-model",
                                "provider:freeinference", "traffic:use"] or
                        guided_settings[-1]["payload"].get("config", {}).get(
                            "client_quotas", {}).get("guided") != {
                                "max_concurrent_requests": 3} or
                        any(item.get("payload", {}).get("name") == "guided"
                            and item["path"].endswith("/create")
                            for item in guided_key_requests)):
                    raise RuntimeError(
                        "guided policy draft did not publish permissions and the explicit quota through generation CAS without issuing a key: "
                        f"{guided_policy!r} {guided_settings!r} {guided_key_requests!r}")
                route_view = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=providers]').click(); const start = Date.now(); const poll = () => { const rows = [...document.querySelectorAll('#provider-rows tr')]; const row = rows.find(item => item.textContent.includes('staging')); const nim = rows.find(item => item.textContent.includes('NVIDIA NIM')); if (row && row.children.length === 17 && nim) resolve({cells: row.children.length, state: row.children[5].textContent, admission: row.children[6].textContent, nim: nim.textContent}); else if (Date.now() - start > 5000) resolve({cells: row?.children.length || 0, state: row?.children[5]?.textContent || '', admission: row?.children[6]?.textContent || '', nim: nim?.textContent || ''}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 19)["result"].get("value")
                if (not route_view or route_view["cells"] != 17 or
                        "route-level blocked" not in route_view["state"] or
                        "throttled" not in route_view["state"] or
                        "adaptive model cap 1 / 8" not in route_view["admission"] or
                        "3 queued" not in route_view["admission"] or
                        "paused: 429" not in route_view["admission"]):
                    raise RuntimeError(f"provider route state view failed: {route_view!r}")
                if ("nvidia-nim" not in route_view["nim"] or
                        "No model observed" not in route_view["nim"] or
                        not any(state in route_view["nim"] for state in
                                ("Not monitored", "Configured · unverified")) or
                        "Recent request OK" in route_view["nim"] or
                        "API reachable" in route_view["nim"]):
                    raise RuntimeError(f"idle Nvidia NIM route was not visible and explicitly unverified: {route_view!r}")
                capacity_view = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=capacity]').click(); const start = Date.now(); const poll = () => { const active = document.querySelector('[data-view-panel=capacity]')?.classList.contains('active'); const rows = [...document.querySelectorAll('#capacity-rows tr')]; const row = rows.find(item => item.textContent.includes('smoke-account')); if (active && row && row.children.length === 11) resolve({cells: row.children.length, active, text: row.textContent, summary: document.getElementById('capacity-summary').textContent, authority: document.getElementById('capacity-authority').textContent, title: document.querySelector('#view-capacity h2')?.textContent || ''}); else if (Date.now() - start > 5000) resolve({cells: row?.children.length || 0, active: !!active, text: row?.textContent || '', summary: document.getElementById('capacity-summary')?.textContent || '', authority: document.getElementById('capacity-authority')?.textContent || '', title: document.querySelector('#view-capacity h2')?.textContent || ''}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 19)["result"].get("value")
                if (not capacity_view or capacity_view["cells"] != 11 or
                        not capacity_view.get("active") or
                        capacity_view.get("title") != "Capacity" or
                        "model_ceiling" not in capacity_view["text"] or
                        "planner_approved_limit" not in capacity_view["text"] or
                        "adaptive_limit" not in capacity_view["text"] or
                        "python_admission_limit" not in capacity_view["text"] or
                        "contracted" not in capacity_view["text"] or
                        capacity_view["summary"].strip() != "1 target" or
                        "python serving" not in capacity_view["authority"]):
                    raise RuntimeError(f"capacity inspector view failed: {capacity_view!r}")
                status_hits_before_poll = StubGateway.status_hits
                poll_deadline = time.monotonic() + 6.5
                while (StubGateway.status_hits <= status_hits_before_poll
                       and time.monotonic() < poll_deadline):
                    time.sleep(0.05)
                if StubGateway.status_hits <= status_hits_before_poll:
                    raise RuntimeError("provider view did not refresh automatically")
                token_view = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=traffic]').click(); const start = Date.now(); const poll = () => { const row = [...document.querySelectorAll('#token-investigation-rows tr')].find(item => item.textContent.includes('browser-smoke-client')); if (row || Date.now() - start > 7000) resolve({text: row?.textContent || '', cells: row?.children.length || 0, title: document.querySelector('#view-traffic h2')?.textContent || ''}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 20)["result"].get("value")
                if (not token_view or token_view["cells"] != 10 or
                        "3,100" not in token_view["text"] or
                        "186,800" not in token_view["text"] or
                        "97.4%" not in token_view["text"] or
                        "small-output signal" not in token_view["text"]):
                    raise RuntimeError(f"token consumption investigation did not render evidence: {token_view!r}")
                token_detail = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const row = [...document.querySelectorAll('#token-investigation-rows tr')].find(item => item.textContent.includes('browser-smoke-client')); row?.querySelector('button')?.click(); const start = Date.now(); const poll = () => { const dialog = document.getElementById('request-dialog'); const text = dialog.textContent; if ((dialog.open && !text.includes('Loading request evidence')) || Date.now() - start > 5000) resolve({open: dialog.open, text}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 21)["result"].get("value")
                if (not token_detail or not token_detail["open"] or
                        "browser-token-large" not in token_detail["text"] or
                        "Uncached input tokens" not in token_detail["text"] or
                        "Caller identity" not in token_detail["text"] or
                        "Context capacity" not in token_detail["text"]):
                    raise RuntimeError(f"token request drilldown omitted attribution or provenance: {token_detail!r}")
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "document.getElementById('close-request').click()",
                    "returnByValue": True,
                }, 22)
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "document.querySelector('[data-view=overview]').click()",
                    "returnByValue": True,
                }, 18)
                desktop_screenshot = Path("/tmp/locus-dashboard-smoke-desktop.png")
                _capture_png(ws, desktop_screenshot, 9)
                integrity = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const link = document.getElementById('ingestion-diagnostics-link'); if (!link) return resolve(null); link.click(); const start = Date.now(); const poll = () => { const active = document.querySelector('[data-view-panel=diagnostics]').classList.contains('active'); const text = document.getElementById('ingestion-issue-rows').textContent; if (active && text.includes('Invalid JSON') || Date.now() - start > 5000) resolve({active, text, summary: document.getElementById('ingestion-issue-summary').textContent}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 13)["result"]["value"]
                if (not integrity or not integrity["active"] or
                        "Invalid JSON" not in integrity["text"] or
                        "1 indexed issue" not in integrity["summary"]):
                    raise RuntimeError(f"ingestion diagnostics drilldown failed: {integrity!r}")
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "document.querySelector('[data-view=overview]').click()",
                    "returnByValue": True,
                }, 14)
                time.sleep(0.3)
                filtered = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const button = [...document.querySelectorAll('#outcome-breakdown button')].find(x => x.getAttribute('aria-label')?.startsWith('Admission denial: 1')); if (!button) return resolve(null); button.click(); const start = Date.now(); const poll = () => { const row = [...document.querySelectorAll('#request-rows tr')].find(x => x.dataset.requestId === 'browser-smoke-denied'); if (row || Date.now() - start > 12000) resolve({view: document.querySelector('[data-view-panel=traffic]').classList.contains('active'), row: !!row, filter: document.getElementById('outcome-filter').value}); else setTimeout(poll, 100); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 3)["result"]["value"]
                if (not filtered or not filtered["view"] or not filtered["row"] or
                        filtered["filter"] != "admission_denial"):
                    raise RuntimeError(f"outcome drilldown failed: {filtered!r}")
                denied_detail = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const row = [...document.querySelectorAll('#request-rows tr')].find(x => x.dataset.requestId === 'browser-smoke-denied'); row.click(); const start = Date.now(); const poll = () => { const dialog = document.getElementById('request-dialog'); const text = dialog.textContent; if (dialog.open || Date.now() - start > 5000) resolve({open: dialog.open, text}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 11)["result"]["value"]
                if (not denied_detail or not denied_detail["open"] or
                        "browser-smoke-denied-attempt" in denied_detail["text"] or
                        "Measured attempt phases" in denied_detail["text"]):
                    raise RuntimeError(f"admission denial included provider timing evidence: {denied_detail!r}")
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.getElementById('close-request').click(); document.querySelector('[data-view=overview]').click(); setTimeout(() => resolve(true), 700); })",
                    "awaitPromise": True,
                    "returnByValue": True,
                }, 12)
                long_row = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const button = [...document.querySelectorAll('#outcome-breakdown button')].find(x => x.getAttribute('aria-label')?.startsWith('Verified success:')); if (button) { button.click(); const find = () => { const rows = [...document.querySelectorAll('#request-rows tr')]; const row = rows.find(x => x.dataset.requestId === 'browser-smoke-long'); if (row || Date.now() - start > 10000) resolve({found: !!row, ids: rows.slice(0, 12).map(x => x.dataset.requestId), view: document.querySelector('[data-view-panel=traffic]').classList.contains('active'), filter: document.getElementById('outcome-filter').value}); else setTimeout(find, 50); }; find(); } else if (Date.now() - start > 5000) resolve(null); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 12)["result"]["value"]
                if not long_row or not long_row["found"]:
                    raise RuntimeError(f"long request did not appear after clearing the outcome filter: {long_row!r}")
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "[...document.querySelectorAll('#request-rows tr')].find(x => x.dataset.requestId === 'browser-smoke-long')?.click()",
                    "returnByValue": True,
                }, 6)
                waterfall = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const dialog = document.getElementById('request-dialog'); const text = dialog.textContent; if (dialog.open && text.includes('Measured attempt phases') || Date.now() - start > 5000) resolve({open: dialog.open, phases: text.includes('Response headers'), connect: text.includes('80 ms'), timing: text.includes('57.6 s')}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 7)["result"]["value"]
                if (not waterfall or not waterfall["open"] or not waterfall["phases"] or
                        not waterfall["connect"] or not waterfall["timing"]):
                    raise RuntimeError(f"long-request latency waterfall failed: {waterfall!r}")
                _cdp(ws, "Runtime.evaluate", {
                    "expression": "document.getElementById('close-request').click()",
                    "returnByValue": True,
                }, 8)
                failure_isolated = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=overview]').click(); setTimeout(() => { const originalFetch = window.fetch.bind(window); window.__seriesFailures = 0; window.fetch = (input, ...args) => { if (String(input).startsWith('/api/timeseries')) { window.__seriesFailures += 1; return Promise.reject(new Error('injected chart failure')); } return originalFetch(input, ...args); }; const range = document.getElementById('time-range'); range.value = '1h'; range.dispatchEvent(new Event('change')); const start = Date.now(); const poll = () => { const status = document.getElementById('overview-chart-status'); const connected = document.getElementById('connection-label').textContent; if (window.__seriesFailures && !status.hidden) { window.fetch = originalFetch; resolve({status: status.textContent, hidden: status.hidden, connected, injected: window.__seriesFailures}); } else if (Date.now() - start > 5000) { window.fetch = originalFetch; resolve({status: status.textContent, hidden: status.hidden, connected, injected: window.__seriesFailures}); } else setTimeout(poll, 50); }; poll(); }, 500); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 10)["result"]["value"]
                if (not failure_isolated or failure_isolated["hidden"] or
                        "injected chart failure" not in failure_isolated["status"] or
                        failure_isolated["connected"] != "Dashboard connected"):
                    raise RuntimeError(f"chart failure affected gateway status: {failure_isolated!r}")
                _cdp(ws, "Emulation.setDeviceMetricsOverride", {
                    "width": 390, "height": 844, "deviceScaleFactor": 1,
                    "screenWidth": 390, "screenHeight": 844, "mobile": True,
                }, 41)
                _cdp(ws, "Page.reload", {}, 43)
                mobile = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const value = {navVisible: getComputedStyle(document.getElementById('nav-toggle')).display !== 'none', width: innerWidth, authenticated: document.getElementById('login-gate')?.hidden}; if (value.width === 390 && value.authenticated) resolve(value); else if (Date.now() - start > 5000) resolve(value); else setTimeout(poll, 25); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 42)["result"]["value"]
                if not mobile["navVisible"] or mobile["width"] != 390 or not mobile["authenticated"]:
                    raise RuntimeError(f"mobile navigation failed: {mobile!r}")
                mobile_overview = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=overview]').click(); setTimeout(() => resolve({title: document.getElementById('page-title').textContent, navOpen: document.body.classList.contains('nav-open'), viewport: innerWidth, documentWidth: document.documentElement.scrollWidth, outcomePanelWidth: Math.round(document.getElementById('outcome-breakdown').getBoundingClientRect().width)}), 300); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 6)["result"]["value"]
                if (mobile_overview["title"] != "Overview" or
                        mobile_overview["navOpen"] or
                        mobile_overview["outcomePanelWidth"] <= 0):
                    raise RuntimeError(f"mobile overview layout failed: {mobile_overview!r}")
                mobile_screenshot = Path("/tmp/locus-dashboard-smoke-mobile.png")
                _capture_png(ws, mobile_screenshot, 7)
                navigation = _cdp(ws, "Runtime.evaluate", {
                    "expression": "document.getElementById('nav-toggle').click(); document.querySelector('[data-view=cache]').click(); document.getElementById('page-title').textContent",
                    "returnByValue": True,
                }, 8)["result"]["value"]
                if navigation != "Cache":
                    raise RuntimeError(f"mobile view navigation failed: {navigation!r}")
                time.sleep(0.25)
                unsaved_policy = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=policies]').click(); const start = Date.now(); const poll = () => { const field = document.querySelector('#policy-fields input:not([type=checkbox])'); if (field) { const original = field.value; const generation = document.getElementById('policy-generation').textContent; field.value = `${original}-unsaved`; field.dispatchEvent(new Event('input', {bubbles:true})); const pending = field.value; setTimeout(() => resolve({pending, afterPoll: field.value, generation, afterGeneration: document.getElementById('policy-generation').textContent}), 5600); } else if (Date.now() - start > 5000) resolve(null); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 9)["result"].get("value")
                if (not unsaved_policy or
                        unsaved_policy["pending"] != unsaved_policy["afterPoll"] or
                        unsaved_policy["generation"] != unsaved_policy["afterGeneration"]):
                    raise RuntimeError(f"policy polling overwrote unsaved edits: {unsaved_policy!r}")
                policy_rows = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=policies]').click(); const start = Date.now(); const poll = () => { const field = document.querySelector('#policy-fields input:not([type=checkbox])'); if (!field) { if (Date.now() - start > 5000) resolve(null); else setTimeout(poll, 50); return; } const host = document.querySelector('[data-policy-rows]'); const before = host.querySelectorAll('.policy-row').length; document.getElementById('policy-reload').click(); setTimeout(() => { const afterReload = host.querySelectorAll('.policy-row').length; document.querySelector('[data-policy-add]').click(); const added = host.querySelectorAll('.policy-row').length; const newRow = host.querySelector('.policy-row:last-child'); newRow.querySelector('[data-policy-key]').value = 'smoke-added-row'; setTimeout(() => { const afterPollAdd = host.querySelectorAll('.policy-row').length; const preservedAdd = [...host.querySelectorAll('.policy-row')].some((row) => row.querySelector('[data-policy-key]')?.value === 'smoke-added-row'); const removeButton = newRow.querySelectorAll('button'); removeButton[removeButton.length - 1].click(); const afterRemove = host.querySelectorAll('.policy-row').length; setTimeout(() => { const afterPollRemove = host.querySelectorAll('.policy-row').length; resolve({before, afterReload, added, afterPollAdd, preservedAdd, afterRemove, afterPollRemove}); }, 5600); }, 5600); }, 800); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 9)["result"].get("value")
                if (not policy_rows or not policy_rows.get("preservedAdd") or
                        policy_rows.get("added") != (policy_rows.get("afterReload") or 0) + 1 or
                        policy_rows.get("afterPollAdd") != policy_rows.get("added") or
                        policy_rows.get("afterRemove") != (policy_rows.get("added") or 0) - 1 or
                        policy_rows.get("afterPollRemove") != policy_rows.get("afterRemove")):
                    raise RuntimeError(f"policy Add/Remove polling preservation failed: {policy_rows!r}")
                unsaved_credentials = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { document.querySelector('[data-view=credentials]').click(); const start = Date.now(); const poll = () => { const checkbox = document.querySelector('#client-key-environments input[name=environments]'); if (checkbox) { checkbox.checked = false; checkbox.dispatchEvent(new Event('change', {bubbles:true})); setTimeout(() => resolve({checked: checkbox.checked}), 5600); } else if (Date.now() - start > 5000) resolve(null); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 9)["result"].get("value")
                if not unsaved_credentials or unsaved_credentials["checked"]:
                    raise RuntimeError(f"credential polling overwrote an unsaved environment selection: {unsaved_credentials!r}")
                stalled_state = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const initialFeed = document.getElementById('live-feed-label')?.textContent; window.__smokeEventSource?.close(); const start = Date.now(); const poll = () => { const feed = document.getElementById('live-feed-label')?.textContent; const telemetry = document.getElementById('telemetry-freshness-label')?.textContent; if (feed !== 'Live stream connected' && telemetry.startsWith('Telemetry current')) resolve({initialFeed, feed, telemetry}); else if (Date.now() - start > 16000) resolve({initialFeed, feed, telemetry}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 10)["result"].get("value")
                if (not stalled_state or
                        stalled_state.get("initialFeed") != "Live stream connected" or
                        stalled_state.get("feed") == "Live stream connected" or
                        not stalled_state.get("telemetry", "").startswith("Telemetry current")):
                    raise RuntimeError(f"stalled SSE was reported as connected via fallback polling: {stalled_state!r}")
                upstream.shutdown()
                upstream.server_close()
                disconnect_state = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const gateway = document.getElementById('gateway-connection-label')?.textContent; const telemetry = document.getElementById('telemetry-freshness-label')?.textContent; if (gateway === 'Gateway unavailable' && telemetry.startsWith('Telemetry current')) resolve({gateway, telemetry}); else if (Date.now() - start > 8000) resolve({gateway, telemetry}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 10)["result"].get("value")
                if (disconnect_state.get("gateway") != "Gateway unavailable" or
                        not disconnect_state.get("telemetry", "").startswith("Telemetry current")):
                    raise RuntimeError(f"gateway disconnect was not separated from current telemetry: {disconnect_state!r}")
                index._last_poll["checked_at"] = time.time() - 30
                index.ingest_once = lambda: {"checked_at": time.time() - 30}
                stale_age_state = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const gateway = document.getElementById('gateway-connection-label')?.textContent; const telemetry = document.getElementById('telemetry-freshness-label')?.textContent; if (telemetry === 'Telemetry snapshot stale') resolve({gateway, telemetry}); else if (Date.now() - start > 20000) resolve({gateway, telemetry}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 25)["result"].get("value")
                if stale_age_state.get("telemetry") != "Telemetry snapshot stale":
                    raise RuntimeError(f"stale telemetry age was not surfaced: {stale_age_state!r}")
                log.unlink()
                stale_state = _cdp(ws, "Runtime.evaluate", {
                    "expression": "new Promise(resolve => { const start = Date.now(); const poll = () => { const gateway = document.getElementById('gateway-connection-label')?.textContent; const telemetry = document.getElementById('telemetry-freshness-label')?.textContent; if (telemetry === 'Telemetry unavailable') resolve({gateway, telemetry}); else if (Date.now() - start > 8000) resolve({gateway, telemetry}); else setTimeout(poll, 50); }; poll(); })",
                    "awaitPromise": True, "returnByValue": True,
                }, 10)["result"].get("value")
                if stale_state.get("telemetry") != "Telemetry unavailable":
                    raise RuntimeError(f"missing telemetry source was not surfaced: {stale_state!r}")
                print(json.dumps({"result": "PASS", "browser": "Chrome headless",
                                  "dashboard": state, "mobile": mobile,
                                  "settings_update": settings_update,
                                  "guided_policy_publication": guided_policy,
                                  "mobile_overview": mobile_overview,
                                  "failure_isolated": failure_isolated,
                                  "integrity": integrity,
                                  "disconnect_state": disconnect_state,
                                  "stale_age_state": stale_age_state,
                                  "stale_state": stale_state,
                                  "unsaved_policy": unsaved_policy,
                                  "policy_rows": policy_rows,
                                  "stalled_state": stalled_state,
                                  "unsaved_credentials": unsaved_credentials,
                                  "completed_once": completed_once,
                                  "mobile_navigation": navigation,
                                  "screenshots": [str(desktop_screenshot),
                                                  str(mobile_screenshot)]}, sort_keys=True))
            finally:
                ws.close()
        finally:
            if browser is not None:
                # Chrome launches renderer and utility children. Terminating
                # only the browser parent can leave profile writers running
                # while TemporaryDirectory removes the profile tree.
                try:
                    os.killpg(browser.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    browser.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(browser.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    browser.wait(timeout=5)
            dashboard.shutdown()
            dashboard.server_close()
            upstream.shutdown()
            upstream.server_close()


if __name__ == "__main__":
    main()
