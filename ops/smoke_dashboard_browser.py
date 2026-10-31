#!/usr/bin/env python3
"""Headless browser smoke for an installed Locus dashboard wheel.

Run with the installed wheel on sys.path and from outside the source checkout:
    python /path/to/Locus/ops/smoke_dashboard_browser.py
Requires Google Chrome and the already-installed websocket-client package.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import urlopen

import gateway
from gateway.dashboard import make_handler
from gateway.dashboard_data import DashboardData
from gateway.dashboard_index import SQLiteTelemetryIndex


class StubGateway(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/__fi_gateway_liveness":
            body, content_type, status = b"healthy", "text/plain", 200
        elif self.path == "/__fi_gateway_readiness":
            body, content_type, status = json.dumps({
                "status": "ready", "ready": True,
                "core_usable": ["meta"], "degraded_providers": [],
                "providers": [{"provider": "meta", "usable": True, "verified": True}],
            }).encode(), "application/json", 200
        else:
            body, content_type, status = json.dumps({
                "generation": 7, "environment": "staging",
                "provider_id": "meta", "provider_ids": ["meta"],
                "settings": {"max_concurrent_global": 24,
                             "max_concurrent_per_client": 4,
                             "provider_limits": {"meta": 16}},
                "deployment": {"commit": "wheel-smoke", "code_identity": "installed-wheel"},
                "gateway_active": 1, "queued": 0, "max_concurrent_global": 24,
                "environments": {"staging": {"provider_id": "meta",
                                                "model_capacity": {"same-model": {"concurrency_limit": 8}}}},
            }).encode(), "application/json", 200
        self.send_response(status)
        self.send_header("Content-Type", content_type)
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


def main():
    chrome = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
    if not chrome:
        raise SystemExit("SKIP: Chrome/Chromium is unavailable")
    try:
        import websocket
    except ImportError:
        raise SystemExit("SKIP: websocket-client is unavailable")

    with tempfile.TemporaryDirectory(prefix="locus-dashboard-browser-") as temp:
        temp = Path(temp)
        log = temp / "requests.jsonl"
        log.write_text(json.dumps({
            "logical_request_id": "browser-smoke-request",
            "timestamp_started": time.time() - 0.2,
            "timestamp_completed": time.time(),
            "environment": "staging", "served_provider": "meta",
            "served_model": "same-model", "final_gateway_outcome": "success",
            "duration_ms": 31, "upstream_service_ms": 22,
            "physical_attempt_count": 1, "physical_attempts": [{
                "request_id": "browser-smoke-attempt", "environment": "staging",
                "served_provider": "meta", "served_model": "same-model",
                "upstream_status": 200, "downstream_status": 200,
            }],
        }) + "\n", encoding="utf-8")
        index = SQLiteTelemetryIndex(str(log), str(temp / "index.sqlite"))
        telemetry = DashboardData(index)
        upstream = ThreadingHTTPServer(("127.0.0.1", 0), StubGateway)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        assets = Path(gateway.__file__).resolve().parent
        page = (assets / "dashboard.html").read_bytes()
        dashboard = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(
            f"http://127.0.0.1:{upstream.server_address[1]}", "", page,
            telemetry=telemetry, asset_dir=str(assets)))
        threading.Thread(target=dashboard.serve_forever, daemon=True).start()
        browser = None
        try:
            browser = subprocess.Popen([
                chrome, "--headless=new", "--no-sandbox", "--disable-gpu",
                "--disable-dev-shm-usage", "--remote-allow-origins=*",
                "--remote-debugging-port=0", "--user-data-dir=" + str(temp / "profile"),
                "about:blank",
            ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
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
                                             timeout=10, suppress_origin=True)
            try:
                _cdp(ws, "Page.enable")
                _cdp(ws, "Runtime.enable")
                _cdp(ws, "Page.navigate", {"url": f"http://127.0.0.1:{dashboard.server_address[1]}/"})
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
                if (state.get("value") != "1" or not state.get("cachePage") or
                        not state.get("css") or state.get("connected") != "Dashboard connected" or
                        "wheel-smoke" not in (state.get("source") or "")):
                    raise RuntimeError(f"dashboard telemetry/assets failed: {state!r}")
                _cdp(ws, "Emulation.setDeviceMetricsOverride", {
                    "width": 390, "height": 844, "deviceScaleFactor": 1,
                    "mobile": True,
                }, 3)
                mobile = _cdp(ws, "Runtime.evaluate", {
                    "expression": "({navVisible: getComputedStyle(document.getElementById('nav-toggle')).display !== 'none', width: innerWidth})",
                    "returnByValue": True,
                }, 4)["result"]["value"]
                if not mobile["navVisible"] or mobile["width"] != 390:
                    raise RuntimeError(f"mobile navigation failed: {mobile!r}")
                navigation = _cdp(ws, "Runtime.evaluate", {
                    "expression": "document.getElementById('nav-toggle').click(); document.querySelector('[data-view=cache]').click(); document.getElementById('page-title').textContent",
                    "returnByValue": True,
                }, 5)["result"]["value"]
                if navigation != "Cache":
                    raise RuntimeError(f"mobile view navigation failed: {navigation!r}")
                print(json.dumps({"result": "PASS", "browser": "Chrome headless",
                                  "dashboard": state, "mobile": mobile,
                                  "mobile_navigation": navigation}, sort_keys=True))
            finally:
                ws.close()
        finally:
            if browser is not None:
                browser.terminate()
                try:
                    browser.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    browser.kill()
            dashboard.shutdown()
            dashboard.server_close()
            upstream.shutdown()
            upstream.server_close()


if __name__ == "__main__":
    main()
