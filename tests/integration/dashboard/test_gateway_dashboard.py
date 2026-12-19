"""Dashboard stays local and only sends supported hot-reload settings."""
from pathlib import Path
import unittest
import json

from gateway.dashboard import (
    _loopback_bind,
    _loopback_url,
    _local_status_key,
    _RELOADABLE_SETTINGS,
    _valid_provider_limits,
)


class DashboardBoundaryTests(unittest.TestCase):
    def test_dashboard_time_formats_unix_seconds_and_iso_strings(self):
        import subprocess

        script = r"""
const fs = require('fs');
const assert = require('assert');
const source = fs.readFileSync(process.argv[1], 'utf8');
const start = source.indexOf('function time(value) {');
const end = source.indexOf('\nexport function cell(', start);
assert(start >= 0 && end > start, 'time formatter source found');
const formatter = new Function('dateFmt', `${source.slice(start, end)}; return time;`)(
  { format: value => value.toISOString() });
const expected = '2026-10-31T12:00:00.000Z';
assert.strictEqual(formatter(Date.UTC(2026, 9, 31, 12, 0, 0) / 1000), expected);
assert.strictEqual(formatter(expected), expected);
"""
        js_path = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" / "state.js")
        subprocess.run(["node", "-e", script, str(js_path)], check=True,
                       capture_output=True, text=True, timeout=30)

    def test_dashboard_fetch_failure_identifies_endpoint_without_query(self):
        import subprocess

        script = r"""
const fs = require('fs');
const assert = require('assert');
const source = fs.readFileSync(process.argv[1], 'utf8');
const start = source.indexOf('async function api(path, options = {}) {');
const end = source.indexOf('\nexport function commonFilters()', start);
assert(start >= 0 && end > start, 'dashboard API wrapper found');
const api = new Function('fetch', `${source.slice(start, end)}; return api;`)(
  async () => { throw new TypeError('NetworkError when attempting to fetch resource.'); });
api('/api/timeseries?window=15m&provider=secret-filter').then(() => {
  throw new Error('fetch should fail');
}, error => {
  assert.strictEqual(error.message,
    'Dashboard fetch failed for /api/timeseries: NetworkError when attempting to fetch resource.');
});
"""
        js_path = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" / "api.js")
        subprocess.run(["node", "-e", script, str(js_path)], check=True,
                       capture_output=True, text=True, timeout=30)

    def test_dashboard_reads_private_launcher_status_secret(self):
        import os
        import stat
        import tempfile
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / ".fi-gateway"
            state.mkdir()
            secret = state / "status_secret"
            secret.write_text("dashboard-status-secret\n", encoding="utf-8")
            secret.chmod(stat.S_IRUSR | stat.S_IWUSR)
            with mock.patch.dict(os.environ, {
                    "HOME": tmp,
                    "LOCUS_STATUS_API_KEY": "",
                    "FI_GW_STATUS_API_KEY": "",
            }):
                self.assertEqual(_local_status_key(), "dashboard-status-secret")
                os.environ["LOCUS_STATUS_API_KEY"] = "explicit-env-key"
                self.assertEqual(_local_status_key(), "explicit-env-key")

    def test_gateway_target_must_be_loopback_http(self):
        self.assertEqual(_loopback_url("http://127.0.0.1:18769"),
                         "http://127.0.0.1:18769")
        self.assertEqual(_loopback_url("http://[::1]:19000"),
                         "http://[::1]:19000")
        for target in ("https://127.0.0.1:18769", "http://example.com",
                       "http://user:pass@127.0.0.1:18769",
                       "http://127.0.0.1:18769/path"):
            with self.subTest(target=target), self.assertRaises(ValueError):
                _loopback_url(target)

    def test_dashboard_bind_is_loopback_only(self):
        self.assertTrue(_loopback_bind("127.0.0.1"))
        self.assertTrue(_loopback_bind("::1"))
        self.assertTrue(_loopback_bind("localhost"))
        self.assertFalse(_loopback_bind("0.0.0.0"))
        self.assertFalse(_loopback_bind("192.0.2.1"))

    def test_settings_api_exposes_only_hot_reloadable_controls(self):
        self.assertEqual(_RELOADABLE_SETTINGS, {
            "max_concurrent_per_client",
            "max_concurrent_per_credential",
            "max_concurrent_per_model", "model_max_concurrent",
            "max_queue_wait_seconds", "circuit_breaker_threshold",
            "max_retries_small", "max_retries_medium",
            "max_retries_large", "max_retries_very_large", "provider_limits",
            "client_permissions", "client_quotas", "priority_clients",
            "client_key_max_age_seconds", "client_key_renew_before_seconds",
            "credential_rotation_policies",
            "environment_providers", "routing_policy", "routing_mode", "declared_models",
            "declared_providers", "declared_accounts",
            "batch_enabled", "batch_execution_mode",
            "batch_max_job_size", "batch_max_active_jobs",
            "batch_scheduling_priority", "batch_budget_usd",
            "batch_retention_seconds",
            "batch_client_permissions", "batch_provider_permissions",
            "batch_native_providers",
            "batch_max_total_payload_bytes",
            "batch_staging_retention_seconds",
            "batch_foreground_headroom_enabled",
            "batch_foreground_headroom_reserve",
        })

    def test_provider_limit_overrides_are_bounded_typed_and_provider_named(self):
        self.assertTrue(_valid_provider_limits({
            "freeinference": 32, "openrouter": 48, "meta_model_api": 0,
        }))
        for invalid in (
            None, [], {"": 4}, {"provider/name": 4},
            {"openrouter": -1}, {"openrouter": 513},
            {"openrouter": True}, {"openrouter": "8"},
        ):
            with self.subTest(invalid=invalid):
                self.assertFalse(_valid_provider_limits(invalid))

    def test_dashboard_asset_is_shipped_from_gateway_package(self):
        html = Path(__file__).resolve().parents[3] / "gateway" / "dashboard.html"
        self.assertTrue(html.is_file())
        self.assertIn("Locus · Operations", html.read_text(encoding="utf-8"))
        self.assertTrue((html.parent / "dashboard.css").is_file())
        self.assertTrue((html.parent / "dashboard.js").is_file())
        modules = html.parent / "dashboard_modules"
        for name in ("state", "api", "live", "overview", "providers",
                     "requests", "capacity", "settings", "credentials",
                     "diagnostics", "batches"):
            self.assertTrue((modules / (name + ".js")).is_file(),
                            "missing dashboard module: " + name)
        font_dir = html.parent / "dashboard_fonts"
        self.assertTrue((font_dir / "IBMPlexSans-Regular.woff2").is_file())
        self.assertTrue((font_dir / "IBMPlexMono-Regular.woff2").is_file())
        self.assertIn("SIL OPEN FONT LICENSE Version 1.1",
                      (font_dir / "LICENSE.txt").read_text(encoding="utf-8"))

    def test_dashboard_renders_unknown_batch_usage_as_unknown_not_number(self):
        import subprocess

        script = r"""
const fs = require('fs');
const assert = require('assert');
const source = fs.readFileSync(process.argv[1], 'utf8');
const start = source.indexOf('function batchUsageText(');
const end = source.indexOf('\nexport function batchCostText(', start);
assert(start >= 0 && end > start, 'batch usage formatter source found');
const batchUsageText = new Function('integerFmt', `${source.slice(start, end)}; return batchUsageText;`)(
  { format: v => String(v) });
// Unknown provenance (or a missing value) must render as the word "unknown",
// never as a number.
assert.strictEqual(batchUsageText({ provenance: 'unknown', value: null }), 'unknown');
assert.strictEqual(batchUsageText({ provenance: 'unknown', value: 1234 }), 'unknown');
assert.strictEqual(batchUsageText({ value: 99 }), 'unknown');
assert.strictEqual(batchUsageText(undefined), 'unknown');
// Known is a number; estimated is visibly marked, never presented as known.
assert.strictEqual(batchUsageText({ provenance: 'known', value: 1234 }), '1234');
assert.strictEqual(batchUsageText({ provenance: 'estimated', value: 1234 }), '~1234');
"""
        js_path = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" / "batches.js")
        subprocess.run(["node", "-e", script, str(js_path)], check=True,
                       capture_output=True, text=True, timeout=30)

    def test_dashboard_renders_batch_job_state_label(self):
        import subprocess

        script = r"""
const fs = require('fs');
const assert = require('assert');
const source = fs.readFileSync(process.argv[1], 'utf8');
const start = source.indexOf('function batchStateLabel(');
const end = source.indexOf('\nexport function batchComposerError(', start);
assert(start >= 0 && end > start, 'batch state label source found');
const batchStateLabel = new Function(`${source.slice(start, end)}; return batchStateLabel;`)();
assert.strictEqual(batchStateLabel('pending'), 'PENDING — WAITING FOR EXECUTOR');
assert.strictEqual(batchStateLabel('gateway_managed'), 'GATEWAY MANAGED');
assert.strictEqual(batchStateLabel('uncertain'), 'UNCERTAIN — NEEDS RECONCILIATION');
assert.strictEqual(batchStateLabel(undefined), 'UNKNOWN');
"""
        js_path = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" / "batches.js")
        subprocess.run(["node", "-e", script, str(js_path)], check=True,
                       capture_output=True, text=True, timeout=30)

    def test_dashboard_ships_batches_view_and_batch_policy_controls(self):
        import subprocess
        html = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard.html").read_text(
            encoding="utf-8")
        self.assertIn('data-view="batches"', html)
        self.assertIn('id="view-batches"', html)
        self.assertIn('id="batch-rows"', html)
        self.assertIn('id="batch-policy-form"', html)
        # Batch policy is generation-presented on the Policies page.
        self.assertIn('id="batch-policy-generation"', html)
        # Credentials table exposes native-batch capability.
        self.assertIn("Native batch", html)
        self.assertIn("Batch mode", html)
        self.assertIn("Protocols", html)
        js = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard.js").read_text(
            encoding="utf-8")
        self.assertIn('state.view === "batches"', js)
        batches = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" /
                   "batches.js").read_text(encoding="utf-8")
        self.assertIn("batchUsageText", batches)

    def test_dashboard_formats_opencode_protocol_inventory(self):
        import subprocess

        module_path = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" /
                       "credentials.js")
        script = r"""
const fs = require('fs');
const assert = require('assert');
const source = fs.readFileSync(process.argv[1], 'utf8');
const start = source.indexOf('const protocolLabels =');
const end = source.indexOf('\nexport function setClientKeyFormEnabled', start);
assert(start >= 0 && end > start, 'provider protocol formatter source found');
const block = source.slice(start, end).replace('export function providerProtocolText', 'function providerProtocolText');
const providerProtocolText = new Function(`${block}; return providerProtocolText;`)();
assert.strictEqual(providerProtocolText({
  protocols: ['chat_completions', 'responses', 'anthropic_messages', 'gemini_generate_content', 'system_one', 'openai_decisions', 'model_catalog'],
  session_header: 'x-opencode-session',
  session_header_required: true,
  profile: 'console',
}), 'Chat Completions · Responses · Messages · Gemini Generate Content · System One decisions · OpenAI Decisions · Model catalog · Console profile · session: x-opencode-session (required)');
assert.strictEqual(providerProtocolText({
  protocols: ['chat_completions', 'responses', 'anthropic_messages', 'model_catalog'],
  session_header: 'x-opencode-session',
  session_header_required: false,
  profile: 'legacy',
}), 'Chat Completions · Responses · Messages · Model catalog · legacy URL profile · session: x-opencode-session (optional)');
assert.strictEqual(providerProtocolText({}), 'unknown');
"""
        subprocess.run(["node", "-e", script, str(module_path)], check=True,
                       capture_output=True, text=True, timeout=30)

    def test_dashboard_ships_the_capacity_inspector_as_its_own_section(self):
        html = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard.html").read_text(
            encoding="utf-8")
        # The capacity report is an operator SECTION of its own: a nav
        # entry, a view panel, and a table with its own status and
        # authority strip.
        self.assertIn('data-view="capacity"', html)
        self.assertIn('id="view-capacity"', html)
        self.assertIn('data-view-panel="capacity"', html)
        self.assertIn('id="capacity-rows"', html)
        self.assertIn('id="capacity-status"', html)
        self.assertIn('id="capacity-summary"', html)
        self.assertIn('id="capacity-authority"', html)
        for heading in ("Configured", "Qualified", "Learned", "Effective"):
            self.assertIn(f"<th>{heading}</th>", html)
        entry = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard.js").read_text(
            encoding="utf-8")
        self.assertIn('state.view === "capacity"', entry)
        providers = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" /
                     "providers.js").read_text(encoding="utf-8")
        # Each limit is rendered with the owner that declared it, so the
        # interface can never show a limit without its source.
        for source in ("configured_source", "qualified_source",
                       "learned_source", "effective_source"):
            self.assertIn(source, providers)

    def test_dashboard_renders_an_unknown_capacity_limit_as_unknown_not_zero(self):
        import subprocess

        script = r"""
const fs = require('fs');
const assert = require('assert');
const source = fs.readFileSync(process.argv[1], 'utf8');
const start = source.indexOf('export function capacityLimitText(') + 'export '.length;
const end = source.indexOf('\n}', start) + 2;
assert(start >= 0 && end > start, 'capacity limit formatter source found');
const capacityLimitText = new Function('count', `${source.slice(start, end)}; return capacityLimitText;`)(
  v => String(v));
// An unknown limit is unknown, never a bare 0.
assert.strictEqual(capacityLimitText(null), '—');
assert.strictEqual(capacityLimitText(undefined), '—');
// A limit of zero is a real limit and renders as 0.
assert.strictEqual(capacityLimitText(0), '0');
assert.strictEqual(capacityLimitText(4), '4');
"""
        js_path = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" / "providers.js")
        subprocess.run(["node", "-e", script, str(js_path)], check=True,
                       capture_output=True, text=True, timeout=30)


class DashboardProxyTests(unittest.TestCase):
    _admin_username = "operator"
    _admin_password = "Cedar7!bridge-lantern-Quartz"

    def test_provider_rows_join_only_safe_matching_managed_key_metadata(self):
        from gateway.dashboard_credential_controller import (
            DashboardCredentialController,
        )
        rows = [
            {"environment": "nvidia-nim", "provider": "nvidia_nim",
             "account": "default"},
            {"environment": "other", "provider": "nvidia_nim",
             "account": "different"},
        ]
        DashboardCredentialController.attach_to_provider_rows(
            rows, {"credentials": [{
            "provider": "nvidia_nim", "account": "default",
            "fingerprint": "a" * 12, "version": 3,
            "status": "active", "inflight": 2,
            "secret": "must-never-escape",
        }, {
            "provider": "nvidia_nim", "account": "different",
            "fingerprint": "plaintext-secret-value", "version": 4,
            "status": "active", "inflight": 0,
        }]})
        self.assertEqual(rows[0]["managed_credentials"], [{
            "fingerprint": "a" * 12, "version": 3,
            "status": "active", "in_flight": 2,
        }])
        self.assertIsNone(rows[1]["managed_credentials"][0]["fingerprint"])
        self.assertNotIn("secret", str(rows))

    def _start_proxy(self, state, *, telemetry=None, asset_dir=None,
                     live_publisher=None, dashboard_manifest=None):
        import tempfile
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from gateway.dashboard import make_handler
        from gateway.dashboard_auth import AdminAccountStore

        class Upstream(BaseHTTPRequestHandler):
            def _reply(self, status, body):
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                state["get_path"] = self.path
                state.setdefault("get_paths", []).append(self.path)
                state["get_key"] = self.headers.get(
                    "X-Locus-Gateway-Status-Key")
                status, body = state.get("get", (200, b'{"ok":true}'))
                self._reply(status, body)

            def do_POST(self):
                state["post_calls"] = state.get("post_calls", 0) + 1
                state["post_path"] = self.path
                state["post_key"] = self.headers.get(
                    "X-Locus-Gateway-Status-Key")
                state["post_content_type"] = self.headers.get("Content-Type")
                state["post_body"] = self.rfile.read(
                    int(self.headers.get("Content-Length", "0")))
                if self.path.endswith("/preview_create"):
                    status, body = (200, b'{"valid":true,"name":"muse"}')
                elif self.path.endswith("/plan_create"):
                    status, body = (200, b'{"ready":false,"missing_permissions":["traffic:use"]}')
                else:
                    status, body = state.get("post", (200, b'{"generation":2}'))
                self._reply(status, body)

            def log_message(self, *_args):
                pass

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        self.addCleanup(upstream.server_close)
        self.addCleanup(upstream.shutdown)
        admin_dir = tempfile.TemporaryDirectory()
        self.addCleanup(admin_dir.cleanup)
        admin_store = AdminAccountStore(str(Path(admin_dir.name) / "admin.json"))
        admin_store.create(self._admin_username, self._admin_password)
        state["_admin_store"] = admin_store
        if dashboard_manifest is None:
            dashboard_handler = make_handler(
                "http://127.0.0.1:%d" % upstream.server_address[1],
                "operator-secret", b"<html>locus</html>",
                telemetry=telemetry, asset_dir=asset_dir,
                admin_store=admin_store, live_publisher=live_publisher)
        else:
            from unittest.mock import patch
            with patch("gateway.dashboard.dashboard_release_manifest",
                       return_value=dashboard_manifest):
                dashboard_handler = make_handler(
                    "http://127.0.0.1:%d" % upstream.server_address[1],
                    "operator-secret", b"<html>locus</html>",
                    telemetry=telemetry, asset_dir=asset_dir,
                    admin_store=admin_store, live_publisher=live_publisher)
        read_request_body = dashboard_handler._read_request_body

        def count_dashboard_body_read(handler, *args, **kwargs):
            state["dashboard_body_reads"] = (
                state.get("dashboard_body_reads", 0) + 1)
            return read_request_body(handler, *args, **kwargs)

        dashboard_handler._read_request_body = count_dashboard_body_read
        dashboard = ThreadingHTTPServer(
            ("127.0.0.1", 0), dashboard_handler,
        )
        threading.Thread(target=dashboard.serve_forever, daemon=True).start()
        self.addCleanup(dashboard.server_close)
        self.addCleanup(dashboard.shutdown)
        return "http://127.0.0.1:%d" % dashboard.server_address[1]

    @staticmethod
    def _read_response(request, *, auth=True):
        import urllib.error
        from urllib.request import Request, urlopen
        if auth:
            from urllib.parse import urlsplit
            parsed = urlsplit(request.full_url)
            root = "%s://%s" % (parsed.scheme, parsed.netloc)
            import json
            login = Request(root + "/api/login", data=json.dumps({
                "username": DashboardProxyTests._admin_username,
                "password": DashboardProxyTests._admin_password,
            }).encode(),
                method="POST", headers={"Content-Type": "application/json", "Origin": root})
            with urlopen(login, timeout=3) as response:
                cookie = response.headers.get("Set-Cookie", "").split(";", 1)[0]
            headers = dict(request.header_items())
            headers["Cookie"] = cookie
            request = Request(request.full_url, data=request.data,
                headers=headers, method=request.get_method())
        try:
            with urlopen(request, timeout=3) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def test_opencode_go_usage_route_requires_dashboard_session_and_proxies_status_key(self):
        from urllib.request import Request

        state = {"get": (200, b'{"available":true,"provider":"opencode_go"}')}
        root = self._start_proxy(state)
        status, _body = self._read_response(
            Request(root + "/api/opencode-go/usage?account=primary"), auth=False)
        self.assertEqual(status, 401)
        self.assertNotIn("get_path", state)

        status, body = self._read_response(
            Request(root + "/api/opencode-go/usage?account=primary"))
        self.assertEqual(status, 200)
        self.assertIn(b'"provider":"opencode_go"', body)
        self.assertEqual(state["get_path"],
                         "/__locus_gateway_opencode_go_usage?account=primary")
        self.assertEqual(state["get_key"], "operator-secret")

    def test_opencode_catalog_route_requires_dashboard_session_and_proxies_provider_account(self):
        from urllib.request import Request

        state = {"get": (200, b'{"available":true,"provider":"opencode_go","models":[]}')}
        root = self._start_proxy(state)
        path = "/api/opencode/catalog?provider=opencode_go&account=primary"
        status, _body = self._read_response(Request(root + path), auth=False)
        self.assertEqual(status, 401)
        self.assertNotIn("get_path", state)

        status, body = self._read_response(Request(root + path))
        self.assertEqual(status, 200)
        self.assertIn(b'"models":[]', body)
        self.assertEqual(state["get_path"],
                         "/__locus_gateway_opencode_catalog?provider=opencode_go&account=primary")
        self.assertEqual(state["get_key"], "operator-secret")

    def test_opencode_catalog_sync_requires_session_and_forwards_explicit_selection(self):
        import json
        from urllib.request import Request

        state = {"post": (200, b'{"available":true,"config_generation":2}')}
        root = self._start_proxy(state)
        payload = {
            "provider": "opencode_zen", "account": "workspace/primary",
            "selected_model_ids": ["zen-model"], "config_generation": 1,
            "config_source_digest": "a" * 64,
        }
        encoded = json.dumps(payload).encode()
        path = "/api/opencode/catalog/sync"
        status, _body = self._read_response(Request(
            root + path, data=encoded, method="POST",
            headers={"Content-Type": "application/json", "Origin": root}),
            auth=False)
        self.assertEqual(status, 401)
        self.assertEqual(state.get("post_calls", 0), 0)

        status, body = self._read_response(Request(
            root + path, data=encoded, method="POST",
            headers={"Content-Type": "application/json", "Origin": root}))
        self.assertEqual(status, 200)
        self.assertIn(b'"config_generation":2', body)
        self.assertEqual(
            state["post_path"],
            "/__locus_gateway_opencode_catalog/sync"
            "?provider=opencode_zen&account=workspace%2Fprimary")
        self.assertEqual(state["post_key"], "operator-secret")
        self.assertEqual(json.loads(state["post_body"]), payload)

    def test_status_proxy_passes_valid_json_at_exact_size_limit(self):
        import json
        from urllib.request import Request
        from gateway.dashboard import _MAX_BODY

        prefix = b'{"ok":true}'
        body = prefix + (b" " * (_MAX_BODY - len(prefix)))
        self.assertEqual(len(body), _MAX_BODY)
        root = self._start_proxy({"get": (200, body)})
        status, response = self._read_response(Request(root + "/api/status"))
        self.assertEqual(status, 200)
        self.assertEqual(len(response), _MAX_BODY)
        self.assertEqual(json.loads(response), {"ok": True})

    def test_non_batch_api_does_not_look_up_dashboard_actor(self):
        import json
        from unittest import mock
        from urllib.request import Request, urlopen

        state = {"get": (200, b'{"ok":true}')}
        root = self._start_proxy(state)
        login = Request(root + "/api/login", data=json.dumps({
            "username": self._admin_username,
            "password": self._admin_password,
        }).encode(), method="POST", headers={
            "Content-Type": "application/json", "Origin": root})
        with urlopen(login, timeout=3) as response:
            cookie = response.headers.get("Set-Cookie", "").split(";", 1)[0]

        store = state["_admin_store"]
        with mock.patch.object(store, "current_revision",
                               wraps=store.current_revision) as revision:
            status, body = self._read_response(
                Request(root + "/api/status", headers={"Cookie": cookie}),
                auth=False)

        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"ok": True})
        # The session gate needs one revision check. A batch controller (and
        # its actor lookup) must not be constructed for this unrelated route.
        self.assertEqual(revision.call_count, 1)

    def test_capacity_report_is_proxied_to_the_gateway_owner(self):
        import json
        from urllib.request import Request

        report = {
            "authority_mode": "python",
            "limit_classes": ["configured", "qualified", "learned", "effective"],
            "targets": [{"target_key": "staging:meta:prod:same-model"}],
        }
        state = {"get": (200, json.dumps(report).encode())}
        root = self._start_proxy(state)
        status, body = self._read_response(Request(root + "/api/capacity"))
        self.assertEqual(status, 200)
        payload = json.loads(body)
        # The dashboard adds the schema marker and forwards the report
        # unchanged: it never reads a limit of its own.
        self.assertEqual(payload["schema_version"], 1)
        self.assertEqual(payload["limit_classes"],
                         ["configured", "qualified", "learned", "effective"])
        self.assertEqual(payload["targets"], report["targets"])
        self.assertEqual(state.get("get_path"), "/__locus_gateway_capacity")

    def test_capacity_report_requires_a_dashboard_session(self):
        import json
        from urllib.request import Request

        root = self._start_proxy({})
        status, body = self._read_response(Request(root + "/api/capacity"),
                                           auth=False)
        self.assertEqual(status, 401)
        self.assertEqual(json.loads(body)["error"]["code"],
                         "dashboard_auth_required")

    def test_dashboard_api_requires_session(self):
        import json
        from urllib.request import Request
        state = {}
        root = self._start_proxy(state)
        status, body = self._read_response(Request(root + "/api/status"), auth=False)
        self.assertEqual(status, 401)
        self.assertEqual(json.loads(body)["error"]["code"], "dashboard_auth_required")

    def test_dashboard_response_exposes_verified_artifact_identity_header(self):
        from urllib.request import urlopen
        from gateway import dashboard

        original = dashboard.dashboard_release_manifest
        dashboard.dashboard_release_manifest = lambda: {
            "release_id": "release-a", "artifact_identity": "a" * 64,
        }
        self.addCleanup(setattr, dashboard, "dashboard_release_manifest", original)
        root = self._start_proxy({})
        response = urlopen(root + "/", timeout=3)
        self.assertEqual(response.code, 200)
        self.assertEqual(response.headers.get("X-Locus-Release-ID"), "release-a")
        self.assertEqual(response.headers.get("X-Locus-Artifact-Identity"), "a" * 64)

    def test_live_snapshot_and_sse_require_session_and_publish_reconnectable_sequence(self):
        import json
        import time
        from urllib.request import Request, urlopen
        from gateway.dashboard_live import DashboardLivePublisher

        publisher = DashboardLivePublisher(lambda: {
            "schema_version": 1, "dashboard_connected": True,
            "gateway_connected": True, "telemetry_current": True,
            "live_capacity": {"active": 2, "queued": 1},
            "settled_history": {"completed_requests": 4},
        }, interval=0.25, max_clients=2)
        self.addCleanup(publisher.close)
        root = self._start_proxy({}, live_publisher=publisher)
        status, body = self._read_response(Request(root + "/api/live"), auth=False)
        self.assertEqual(status, 401)

        import urllib.error
        login = Request(root + "/api/login", data=json.dumps({
            "username": self._admin_username,
            "password": self._admin_password,
        }).encode(), method="POST", headers={
            "Content-Type": "application/json", "Origin": root,
        })
        with urlopen(login, timeout=3) as response:
            cookie = response.headers.get("Set-Cookie", "").split(";", 1)[0]
        status, body = self._read_response(Request(
            root + "/api/live", headers={"Cookie": cookie}))
        self.assertEqual(status, 200)
        snapshot = json.loads(body)
        self.assertEqual(snapshot["gateway_connected"], True)
        self.assertGreater(snapshot["sequence"], 0)

        def next_event(last_event_id=None):
            headers = {"Cookie": cookie}
            if last_event_id is not None:
                headers["Last-Event-ID"] = str(last_event_id)
            request = Request(root + "/api/events", headers=headers)
            response = urlopen(request, timeout=4)
            self.assertEqual(response.headers.get("Cache-Control"), "no-store")
            self.assertIn("text/event-stream", response.headers.get("Content-Type", ""))
            try:
                lines = []
                event_id = None
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    line = response.readline().decode().strip()
                    if line:
                        lines.append(line)
                    if line.startswith("id: "):
                        event_id = line[4:]
                    if line.startswith("data: "):
                        return json.loads(line[6:]), event_id
                self.fail(f"SSE snapshot missing: {lines!r}")
            finally:
                response.close()

        first, first_id = next_event()
        second, second_id = next_event(first_id)
        self.assertTrue(first_id.startswith(publisher.epoch + ":"))
        self.assertTrue(second_id.startswith(publisher.epoch + ":"))
        self.assertGreater(second["sequence"], first["sequence"])
        self.assertLessEqual(publisher.client_count, 2)

    def test_live_fallback_reuses_fresh_shared_snapshot_and_coalesces_stale_refresh(self):
        import threading
        import time
        from gateway.dashboard_live import DashboardLivePublisher

        calls = []
        def snapshot():
            calls.append(1)
            return {"schema_version": 1, "dashboard_connected": True,
                    "gateway_connected": True, "telemetry_current": True}

        publisher = DashboardLivePublisher(snapshot, interval=10.0)
        self.addCleanup(publisher.close)
        first = publisher.latest_or_refresh()
        second = publisher.latest_or_refresh()
        self.assertEqual(first["sequence"], second["sequence"])
        self.assertEqual(len(calls), 1)
        # Stale latest triggers exactly one refresh even for concurrent
        # fallback callers.
        with publisher._condition:
            publisher._latest["generated_at"] = time.time() - 100
        results = []
        threads = [threading.Thread(
            target=lambda: results.append(
                publisher.latest_or_refresh()["sequence"]))
            for _ in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len(calls), 2)
        self.assertEqual(set(results), {first["sequence"] + 1})

    def test_gateway_status_key_is_not_a_dashboard_password_and_login_is_throttled(self):
        import json
        from urllib.request import Request

        state = {}
        root = self._start_proxy(state)
        wrong_password = Request(
            root + "/api/login",
            data=json.dumps({"username": self._admin_username,
                             "password": "operator-secret"}).encode(),
            method="POST",
            headers={"Content-Type": "application/json", "Origin": root},
        )
        status, body = self._read_response(wrong_password, auth=False)
        self.assertEqual(status, 401)
        self.assertEqual(json.loads(body)["error"]["code"], "invalid_login")
        for _ in range(4):
            status, _ = self._read_response(wrong_password, auth=False)
            self.assertEqual(status, 401)
        status, body = self._read_response(wrong_password, auth=False)
        self.assertEqual(status, 429)
        self.assertEqual(json.loads(body)["error"]["code"], "invalid_login")
        audit_path = Path(str(state["_admin_store"].path) + ".audit.jsonl")
        events = [json.loads(line) for line in audit_path.read_text().splitlines()]
        self.assertEqual(sum(event["action"] == "login_failure"
                             for event in events), 6)
        self.assertNotIn(self._admin_password, audit_path.read_text())

    def test_policy_and_route_controls_forward_to_gateway_owners(self):
        import json
        from urllib.request import Request
        state = {}
        root = self._start_proxy(state)
        policy = {"config": {
            "client_permissions": {"muse": ["traffic:use"]},
            "client_quotas": {"muse": {"max_requests_per_minute": 20}},
            "environment_providers": {"staging": "meta"},
            "routing_policy": {"models": {"small": "meta/model"}},
        }, "expected_generation": 4}
        status, body = self._read_response(Request(
            root + "/api/policies", data=json.dumps(policy).encode(), method="POST",
            headers={"Content-Type": "application/json", "Origin": root}))
        self.assertEqual(status, 200)
        self.assertEqual(state["post_path"], "/__locus_gateway_reload")
        self.assertEqual(json.loads(state["post_body"]), policy)
        route = {"action": "disable", "environment": "staging"}
        status, body = self._read_response(Request(
            root + "/api/routes", data=json.dumps(route).encode(), method="POST",
            headers={"Content-Type": "application/json", "Origin": root}))
        self.assertEqual(status, 200)
        self.assertEqual(state["post_path"], "/__locus_gateway_route")
        self.assertEqual(json.loads(state["post_body"]), route)

    def test_application_key_controls_are_same_origin_and_proxy_to_gateway(self):
        import json
        from urllib.request import Request

        state = {
            "get": (200, b'{"available":true,"production_environments":["freeinference"],"keys":[]}'),
            "post": (200, b'{"success":true,"secret":"locus_one_time_secret"}'),
        }
        root = self._start_proxy(state)
        plan_payload = {
            "name": "muse", "principal_id": "shared",
            "environments": ["freeinference"],
            "models": ["code-fast"], "allow_multiple": True,
        }
        plan_request = Request(
            root + "/api/client-keys/plan",
            data=json.dumps(plan_payload).encode(), method="POST",
            headers={"Content-Type": "application/json", "Origin": root})
        status, body = self._read_response(plan_request)
        self.assertEqual(status, 200)
        self.assertEqual(state["post_path"],
                         "/__locus_gateway_client_keys/plan_create")
        self.assertEqual(json.loads(state["post_body"]), plan_payload)
        self.assertFalse(json.loads(body)["ready"])

        preview = Request(
            root + "/api/client-keys/preview",
            data=json.dumps({"name": "muse"}).encode(), method="POST",
            headers={"Content-Type": "application/json", "Origin": root})
        status, body = self._read_response(preview)
        self.assertEqual(status, 200)
        self.assertEqual(state["post_path"],
                         "/__locus_gateway_client_keys/preview_create")
        self.assertEqual(json.loads(state["post_body"]), {"name": "muse"})
        self.assertEqual(json.loads(body)["valid"], True)

        create = Request(
            root + "/api/client-keys/create",
            data=json.dumps({"name": "muse"}).encode(), method="POST",
            headers={"Content-Type": "application/json", "Origin": root})
        status, body = self._read_response(create)
        self.assertEqual(status, 200)
        self.assertEqual(state["post_path"],
                         "/__locus_gateway_client_keys/create")
        self.assertEqual(json.loads(state["post_body"]), {"name": "muse"})
        self.assertEqual(json.loads(body)["secret"], "locus_one_time_secret")

        status, body = self._read_response(Request(root + "/api/client-keys"))
        self.assertEqual(status, 200)
        self.assertIn("/__locus_gateway_client_keys", state["get_paths"])
        self.assertIn("/__locus_gateway_status", state["get_paths"])
        self.assertEqual(state["get_key"], "operator-secret")
        self.assertEqual(json.loads(body)["schema_version"], 1)

        stage_rotate = Request(
            root + "/api/client-keys/stage-rotate",
            data=json.dumps({"name": "muse", "key_id": "key123"}).encode(), method="POST",
            headers={"Content-Type": "application/json", "Origin": root})
        status, body = self._read_response(stage_rotate)
        self.assertEqual(status, 200)
        self.assertEqual(state["post_path"],
                         "/__locus_gateway_client_keys/stage_rotate")
        self.assertEqual(json.loads(state["post_body"]), {"name": "muse", "key_id": "key123"})
        self.assertEqual(json.loads(body)["secret"], "locus_one_time_secret")

        proof = "locus_" + "a" * 32 + "_" + "b" * 43
        retire = Request(
            root + "/api/client-keys/retire-rotation",
            data=json.dumps({"name": "muse", "key_id": "key123",
                             "successor_secret": proof}).encode(), method="POST",
            headers={"Content-Type": "application/json", "Origin": root})
        status, _body = self._read_response(retire)
        self.assertEqual(status, 200)
        self.assertEqual(state["post_path"],
                         "/__locus_gateway_client_keys/retire_rotation")
        self.assertEqual(json.loads(state["post_body"]), {
            "name": "muse", "key_id": "key123",
            "successor_secret": proof,
        })

        rejected = Request(
            root + "/api/client-keys/revoke",
            data=json.dumps({"name": "muse"}).encode(), method="POST",
            headers={"Content-Type": "application/json"})
        status, body = self._read_response(rejected)
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(body)["error"]["code"],
                         "same_origin_required")
        self.assertEqual(state["post_calls"], 5)

    def test_provider_secret_dashboard_routes_are_not_forwarded(self):
        import json
        from urllib.request import Request

        state = {"get": (200, b'{"available":true}'),
                 "post": (200, b'{"success":true}')}
        root = self._start_proxy(state)
        for path in ("/api/credentials/create", "/api/credentials/rotate"):
            reads_before = state.get("dashboard_body_reads", 0)
            request = Request(
                root + path,
                data=json.dumps({"provider": "test", "account": "acct",
                                 "secret": "upstream-secret-must-not-cross-http"}).encode(),
                method="POST",
                headers={"Content-Type": "application/json", "Origin": root})
            status, body = self._read_response(request)
            self.assertEqual(status, 404)
            self.assertNotIn(b"upstream-secret-must-not-cross-http", body)
            # _read_response performs one authenticated login request; the
            # provider-secret endpoint itself must be rejected without
            # consuming its HTTP request body.
            self.assertEqual(
                state.get("dashboard_body_reads", 0) - reads_before, 1)
        self.assertEqual(state.get("post_calls", 0), 0)

    def test_dashboard_accepts_provider_key_through_native_bridge(self):
        html = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard.html").read_text(
            encoding="utf-8")
        script = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" /
                  "credentials.js").read_text(encoding="utf-8")
        self.assertIn('id="provider-key-form"', html)
        self.assertIn('name="credential" type="password"', html)
        self.assertIn("function nativeCredentialHandoff", script)
        self.assertIn("window.postMessage", script)
        self.assertIn('op: "rotate", provider, account, credential', script)
        self.assertNotIn('/api/credentials/create', script)
        self.assertNotIn('/api/credentials/rotate', script)

    def test_provider_key_submission_never_uses_http(self):
        import subprocess

        script = r"""
const fs = require('fs');
const assert = require('assert');
const source = fs.readFileSync(process.argv[1], 'utf8');
const start = source.indexOf('function nativeCredentialHandoff(');
assert(start >= 0, 'native handoff helper exists');
const submit = source.slice(start).replace(
  'export async function submitProviderCredential',
  'async function submitProviderCredential');
const secret = 'synthetic-provider-key-do-not-print';
const fields = {
  provider: { value: 'openrouter' },
  account: { value: 'primary' },
  credential: { value: secret },
};
const button = { disabled: false };
const message = { className: '', textContent: '' };
const form = {
  elements: { namedItem: name => fields[name] },
  querySelector: () => button,
};
const windowStub = {
  location: { origin: 'http://127.0.0.1:18800' },
  confirm: () => true,
  setTimeout: () => 1,
  clearTimeout: () => {},
  listeners: [],
  addEventListener: (_name, fn) => windowStub.listeners.push(fn),
  removeEventListener: (_name, fn) => {
    windowStub.listeners = windowStub.listeners.filter(item => item !== fn);
  },
  messages: [],
  postMessage: payload => {
    windowStub.messages.push(payload);
    const reply = payload.request.op === 'status'
      ? { ok: true, available: true }
      : { ok: true, validation_performed: true,
          credential: { provider: 'openrouter' } };
    for (const listener of [...windowStub.listeners]) listener({
      source: windowStub, origin: windowStub.location.origin,
      data: { type: 'locus-credential-handoff-result', id: payload.id, reply },
    });
  },
};
let networkRequests = 0;
global.fetch = () => { networkRequests += 1; throw new Error('unexpected HTTP'); };
const loadCredentials = async () => {};
const text = (value, fallback) => value || fallback;
const submitProviderCredential = new Function(
  '$', 'window', 'crypto', 'loadCredentials', 'text',
  `${submit}; return submitProviderCredential;`)(
    id => id === 'provider-key-form' ? form
      : id === 'provider-key-message' ? message : null,
    windowStub,
    { randomUUID: (() => { let id = 0; return () =>
      `00000000-0000-4000-8000-${String(++id).padStart(12, '0')}`; })() },
    loadCredentials, text);
submitProviderCredential({ preventDefault() {} }).then(() => {
  assert.strictEqual(windowStub.messages.length, 2);
  assert.strictEqual(windowStub.messages[0].type,
    'locus-credential-bridge-probe');
  assert.strictEqual(windowStub.messages[1].type,
    'locus-credential-handoff');
  assert.strictEqual(windowStub.messages[1].request.credential === secret, true);
  assert.strictEqual(networkRequests, 0);
  assert.strictEqual(fields.credential.value, '');
  assert.strictEqual(button.disabled, false);
}).catch(error => { console.error(error.name); process.exitCode = 1; });
"""
        js_path = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" /
                   "credentials.js")
        subprocess.run(["node", "-e", script, str(js_path)], check=True,
                       capture_output=True, text=True, timeout=30)

    def test_client_key_controls_are_present_in_credentials_view(self):
        html = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard.html").read_text(
            encoding="utf-8")
        js = (Path(__file__).resolve().parents[3] / "gateway" / "dashboard_modules" /
              "credentials.js").read_text(encoding="utf-8")
        self.assertIn('id="client-key-create-form"', html)
        self.assertIn('name="principal_id"', html)
        self.assertIn("Authorization and quota principal", html)
        self.assertIn('id="client-key-issued-value"', html)
        self.assertIn('id="client-key-rows"', html)
        self.assertIn("<th>Key family / relation</th>", html)
        self.assertIn("<th>Last observed successful use</th>", html)
        self.assertIn('colspan="10" class="empty-cell"', html)
        self.assertIn(': "Unknown");', js)
        self.assertIn("explicitly allow multiple for staged rotation overlap", html)
        self.assertIn('id="client-key-mode-guidance"', html)
        self.assertIn("Codex (Responses)", html)
        self.assertIn("Claude Code / Anthropic Messages", html)
        self.assertIn("ANTHROPIC_AUTH_TOKEN", html)
        self.assertIn("OPENAI_BASE_URL", html)
        self.assertIn("Multiple keys can intentionally share a principal", html)
        self.assertIn("Application associations are descriptive", html)
        self.assertIn("separate principals need their own configured grants", html)
        self.assertIn("not dashboard administration", html)
        self.assertIn("Cancel staged key", js)
        self.assertIn("Retire predecessor", js)
        self.assertIn("const rotation = key.rotation ||", js)
        self.assertIn("if (rotationActions.retire)", js)
        self.assertIn("revoke.textContent = rotationActions.cancel", js)
        self.assertIn("successor of ${predecessor.key_id.slice(0, 8)}", js)
        self.assertIn('api("/api/client-keys/plan"', js)
        self.assertIn("plan.missing_permissions", js)
        self.assertIn("plan.applications_missing_explicit_permissions", js)
        self.assertIn("plan.missing_quota_principals", js)
        self.assertIn("plan.requires_at_least_one_model_grant", js)
        self.assertIn("Settings > Policies", js)
        self.assertLess(js.index('api("/api/client-keys/plan"'),
                        js.index('api("/api/client-keys/preview"'))
        for endpoint in ("/api/client-keys/create", "/api/client-keys/plan",
                         "/api/client-keys/preview", "/api/client-keys/rotate",
                         "/api/client-keys/stage_rotate",
                         "/api/client-keys/revoke",
                         "/api/client-keys/retire-rotation"):
            self.assertIn(endpoint, js)
        for mode in ("unified:", "provider_isolated:", "hybrid:"):
            self.assertIn(mode, js)
        self.assertIn('textContent = ""', js)

    def test_status_proxy_returns_typed_error_for_oversized_json(self):
        import json
        from urllib.request import Request
        from gateway.dashboard import _MAX_GATEWAY_BODY

        prefix = b'{"ok":true}'
        body = prefix + (b" " * (_MAX_GATEWAY_BODY + 1 - len(prefix)))
        root = self._start_proxy({"get": (200, body)})
        status, response = self._read_response(Request(root + "/api/status"))
        self.assertEqual(status, 502)
        self.assertEqual(json.loads(response)["error"]["code"],
                         "gateway_response_too_large")

    def test_status_proxy_rejects_invalid_upstream_json_explicitly(self):
        import json
        from urllib.request import Request

        root = self._start_proxy({"get": (200, b"{")})
        status, response = self._read_response(Request(root + "/api/status"))
        self.assertEqual(status, 502)
        self.assertEqual(json.loads(response)["error"]["code"],
                         "gateway_invalid_response")

    def test_settings_post_requires_same_origin_and_json_before_forwarding(self):
        import json
        from urllib.request import Request

        state = {}
        root = self._start_proxy(state)
        payload = b'{"config":{"max_concurrent_per_client":4},"expected_generation":1}'
        url = root + "/api/settings"
        status, body = self._read_response(Request(
            url, data=payload, method="POST",
            headers={"Content-Type": "application/json"},
        ))
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(body)["error"]["code"],
                         "same_origin_required")
        origin = root
        status, body = self._read_response(Request(
            url, data=payload, method="POST",
            headers={"Content-Type": "text/plain", "Origin": origin},
        ))
        self.assertEqual(status, 415)
        self.assertEqual(json.loads(body)["error"]["code"],
                         "application_json_required")
        status, body = self._read_response(Request(
            url, data=payload, method="POST",
            headers={"Content-Type": "application/json",
                     "Origin": "http://example.com"},
        ))
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(body)["error"]["code"],
                         "same_origin_required")
        self.assertEqual(state.get("post_calls", 0), 0)

    def test_settings_rejects_duplicate_json_properties_and_repeated_filters(self):
        import json
        import tempfile
        from urllib.request import Request
        from gateway.dashboard_data import DashboardData
        from gateway.dashboard_index import SQLiteTelemetryIndex

        state = {}
        with tempfile.TemporaryDirectory() as tmp:
            data = DashboardData(SQLiteTelemetryIndex(
                str(Path(tmp) / "missing.jsonl"), str(Path(tmp) / "index.sqlite")))
            root = self._start_proxy(state, telemetry=data)
        status, body = self._read_response(Request(
            root + "/api/settings",
            data=b'{"config":{"max_concurrent_per_client":3,"max_concurrent_per_client":4},"expected_generation":1}',
            method="POST", headers={"Content-Type": "application/json", "Origin": root},
        ))
        self.assertEqual(status, 400)
        self.assertEqual(state.get("post_calls", 0), 0)
        status, body = self._read_response(Request(root + "/api/requests?limit=1&limit=2"))
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["error"]["code"], "invalid_query")

    def test_same_origin_settings_post_forwards_admin_request(self):
        import json
        from urllib.request import Request

        state = {}
        root = self._start_proxy(state)
        payload = b'{"config":{"max_concurrent_per_client":4},"expected_generation":1}'
        status, body = self._read_response(Request(
            root + "/api/settings", data=payload, method="POST",
            headers={"Content-Type": "application/json; charset=utf-8",
                     "Origin": root},
        ))
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"generation": 2})
        self.assertEqual(state["post_calls"], 1)
        self.assertEqual(state["post_key"], "operator-secret")
        self.assertEqual(state["post_content_type"], "application/json")
        self.assertEqual(json.loads(state["post_body"]), json.loads(payload))

    def test_dashboard_release_mismatch_blocks_control_mutation(self):
        import json
        from urllib.request import Request

        state = {
            "get": (200, json.dumps({"deployment": {
                "release_id": "gateway-release",
                "artifact_identity": "b" * 64,
                "artifact_state": "verified",
            }}).encode()),
        }
        root = self._start_proxy(state, dashboard_manifest={
            "release_id": "dashboard-release",
            "artifact_identity": "a" * 64,
        })
        payload = b'{"config":{"max_concurrent_per_client":4},"expected_generation":1}'
        for path, data, content_type in (
                ("/api/settings", payload, "application/json"),
                ("/api/batches", b"{}", "application/json"),
                ("/api/batches/job-1/cancel", b"", None)):
            headers = {"Origin": root}
            if content_type:
                headers["Content-Type"] = content_type
            status, response = self._read_response(Request(
                root + path, data=data, method="POST", headers=headers,
            ))
            self.assertEqual(status, 409, path)
            self.assertEqual(json.loads(response)["error"]["code"],
                             "dashboard_release_mismatch", path)
        self.assertEqual(state.get("post_calls", 0), 0)

    def test_dashboard_release_alignment_is_visible_and_unknown_blocks_writes(self):
        import json
        from urllib.request import Request

        dashboard_manifest = {
            "release_id": "dashboard-release",
            "artifact_identity": "a" * 64,
        }
        unknown_statuses = (
            (503, b'{"error":"unavailable"}'),
            (200, b"{"),
            (200, b'{"deployment":{}}'),
            (200, json.dumps({"deployment": {
                "release_id": "gateway-release",
                "artifact_identity": "b" * 64,
                "artifact_state": "unknown",
            }}).encode()),
        )
        for get_response in unknown_statuses:
            state = {"get": get_response}
            root = self._start_proxy(state,
                                     dashboard_manifest=dashboard_manifest)
            auth_status, auth_body = self._read_response(
                Request(root + "/api/release-alignment"))
            self.assertEqual(auth_status, 200)
            self.assertEqual(json.loads(auth_body)["release_alignment"],
                             "unknown")
            status, body = self._read_response(Request(
                root + "/api/settings",
                data=b'{"config":{"max_concurrent_per_client":4},"expected_generation":1}',
                method="POST",
                headers={"Content-Type": "application/json", "Origin": root},
            ))
            self.assertEqual(status, 503)
            self.assertEqual(json.loads(body)["error"]["code"],
                             "dashboard_release_unverified")
            self.assertEqual(state.get("post_calls", 0), 0)

    def test_provider_limit_edit_sends_only_changed_key_and_preserves_other_limits(self):
        import json
        from urllib.request import Request

        state = {"get": (200, json.dumps({"generation": 5, "settings": {
            "provider_limits": {"meta": 16, "openrouter": 12},
        }}).encode())}
        root = self._start_proxy(state)
        body = json.dumps({"config": {"provider_limits": {"meta": 20}},
                           "expected_generation": 5}).encode()
        status, response = self._read_response(Request(
            root + "/api/settings", data=body, method="POST",
            headers={"Content-Type": "application/json", "Origin": root},
        ))
        self.assertEqual(status, 200)
        forwarded = json.loads(state["post_body"])
        self.assertEqual(forwarded["config"]["provider_limits"],
                         {"meta": 20, "openrouter": 12})

    def test_stale_provider_limit_generation_fails_before_admin_forward(self):
        import json
        from urllib.request import Request

        state = {"get": (200, json.dumps({"generation": 6, "settings": {
            "provider_limits": {"meta": 16},
        }}).encode())}
        root = self._start_proxy(state)
        body = b'{"config":{"provider_limits":{"meta":20}},"expected_generation":5}'
        status, response = self._read_response(Request(
            root + "/api/settings", data=body, method="POST",
            headers={"Content-Type": "application/json", "Origin": root},
        ))
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(response)["error"]["code"], "generation_conflict")
        self.assertEqual(state.get("post_calls", 0), 0)

    def test_settings_proxy_returns_typed_error_for_oversized_admin_response(self):
        import json
        from urllib.request import Request
        from gateway.dashboard import _MAX_GATEWAY_BODY

        prefix = b'{"generation":2}'
        body = prefix + (b" " * (_MAX_GATEWAY_BODY + 1 - len(prefix)))
        state = {"post": (200, body)}
        root = self._start_proxy(state)
        payload = b'{"config":{"max_concurrent_per_client":4},"expected_generation":1}'
        status, response = self._read_response(Request(
            root + "/api/settings", data=payload, method="POST",
            headers={"Content-Type": "application/json", "Origin": root},
        ))
        self.assertEqual(status, 502)
        self.assertEqual(json.loads(response)["error"]["code"],
                         "gateway_response_too_large")

    def test_dev_mode_serves_saved_html_edits_to_open_dashboard(self):
        import tempfile
        import threading
        from http.server import ThreadingHTTPServer
        from urllib.request import Request, urlopen
        from gateway.dashboard import make_handler

        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "dashboard.html"
            source.write_text('<html lang="en"><body>first</body></html>',
                              encoding="utf-8")
            server = ThreadingHTTPServer(
                ("127.0.0.1", 0),
                make_handler("http://127.0.0.1:18769", "", b"",
                             dev_page_path=str(source)),
            )
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            root = "http://127.0.0.1:%d" % server.server_port
            try:
                with urlopen(root + "/api/dev-version") as response:
                    first_version = response.read()
                with urlopen(root + "/") as response:
                    self.assertIn(b'data-dev-reload="1"', response.read())
                source.write_text('<html lang="en"><body>updated now</body></html>',
                                  encoding="utf-8")
                with urlopen(root + "/api/dev-version") as response:
                    self.assertNotEqual(response.read(), first_version)
                with urlopen(root + "/") as response:
                    self.assertIn(b"updated now", response.read())
            finally:
                server.shutdown()
                server.server_close()

    def test_versioned_telemetry_api_and_static_assets_are_bounded_and_read_only(self):
        import json
        import tempfile
        import time
        from urllib.request import Request
        from gateway.dashboard_data import DashboardData
        from gateway.dashboard_index import SQLiteTelemetryIndex

        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "requests.jsonl"
            entry = {
                "logical_request_id": "dashboard-api-1",
                "timestamp_started": time.time() - 0.05,
                "timestamp_completed": time.time(),
                "environment": "staging", "served_provider": "meta",
                "served_model": "same-name", "final_gateway_outcome": "success",
                "peer_address": "::1", "peer_port": 43210,
                "source_ip": "::1", "source_ip_evidence": "loopback",
                "physical_attempt_count": 0, "physical_attempts": [],
                "prompt": "never exposed", "response": "never exposed",
                "api_key": "never exposed",
            }
            log.write_text(json.dumps(entry) + "\n", encoding="utf-8")
            index = SQLiteTelemetryIndex(str(log), str(Path(tmp) / "index.sqlite"))
            root = self._start_proxy({}, telemetry=DashboardData(index),
                                     asset_dir=str(Path(__file__).resolve().parents[3] / "gateway"))
            status, body = self._read_response(Request(root + "/api/requests?window=5m&limit=10"))
            payload = json.loads(body)
            self.assertEqual(status, 200)
            self.assertEqual(payload["schema_version"], 1)
            summary = payload["requests"][0]
            self.assertEqual(summary["request_id"], "dashboard-api-1")
            self.assertEqual(set(summary), {
                "request_id", "timestamp", "provider", "model", "outcome",
                "duration_ms", "admission_wait_ms", "upstream_service_ms",
                "delivery_outcome", "attempt_count", "input_tokens",
                "estimated_input_tokens", "admission_token_weight",
                "cached_input_tokens", "cache_read_provenance",
                "output_tokens", "output_tokens_provenance",
                "cache_write_tokens", "cache_write_provenance",
                "cache_eligible_input_tokens",
                "cache_eligible_input_provenance", "cache_anomaly",
                "context_prompt_estimate", "context_prompt_upper_bound",
                "context_reserved_output_tokens",
                "context_estimation_basis", "context_capacity",
                "input_policy_limit", "input_policy_limit_source",
            "uncached_input_tokens", "caller_identity",
            "caller_identity_mode", "client_key_id", "peer_address", "peer_port",
                "source_ip", "source_ip_evidence", "client_machine_label",
                "client_machine_evidence", "provider_destination_host",
                "upstream_peer_address", "outbound_local_address",
                "public_egress_address", "outbound_address_evidence",
                "muse_instance_id", "muse_session_id",
                "resolved_model", "request_fingerprint", "input_policy_state",
                "estimated_request_cost_usd", "request_cost_provenance",
                "request_cost_warning", "latency_classification",
            })
            self.assertNotIn("never exposed", body.decode())
            self.assertNotIn("api_key", body.decode())
            status, filtered_body = self._read_response(Request(
                root + "/api/requests?window=5m&source_ip=%3A%3A1"))
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(filtered_body)["total_in_window"], 1)
            status, invalid_ip_body = self._read_response(Request(
                root + "/api/requests?source_ip=not-an-ip"))
            self.assertEqual(status, 400)
            self.assertEqual(json.loads(invalid_ip_body)["error"]["code"],
                             "invalid_query")
            status, detail_body = self._read_response(
                Request(root + "/api/requests/dashboard-api-1"))
            detail = json.loads(detail_body)
            self.assertEqual(status, 200)
            self.assertEqual(
                detail["request"]["logical_request_id"], "dashboard-api-1")
            self.assertEqual(detail["request"]["source_ip_evidence"], "loopback")
            self.assertNotIn("never exposed", detail_body.decode())
            status, activity_body = self._read_response(
                Request(root + "/api/muse-activity?window=5m"))
            activity = json.loads(activity_body)
            self.assertEqual(status, 200)
            self.assertEqual(activity["activity"][0]["active_state"], "unknown")
            self.assertEqual(
                activity["active_state_note"],
                "Current per-session activity is unavailable from settled request logs.")
            status, body = self._read_response(Request(root + "/api/requests?window=999d"))
            self.assertEqual(status, 400)
            self.assertEqual(json.loads(body)["error"]["code"], "invalid_query")
            status, body = self._read_response(Request(
                root + "/api/requests?window=5m&window=24h"))
            self.assertEqual(status, 400)
            self.assertEqual(json.loads(body)["error"]["code"], "invalid_query")
            status, body = self._read_response(Request(root + "/api/unknown-view"))
            self.assertEqual(status, 404)
            status, css = self._read_response(Request(root + "/static/dashboard.css"))
            self.assertEqual(status, 200)
            self.assertIn(b"@media", css)
            status, js = self._read_response(Request(root + "/static/dashboard.js"))
            self.assertEqual(status, 200)
            self.assertIn(b"/api/overview", js)
            # The front end is an ES module graph: the entry loads each
            # panel from its own URL.
            status, module = self._read_response(
                Request(root + "/static/dashboard_modules/state.js"))
            self.assertEqual(status, 200)
            self.assertIn(b"export const state", module)
            status, module = self._read_response(
                Request(root + "/static/dashboard_modules/capacity.js"))
            self.assertEqual(status, 200)
            self.assertIn(b"modelAdmissionText", module)
            status, missing = self._read_response(
                Request(root + "/static/dashboard_modules/not-a-module.js"))
            self.assertEqual(status, 404)
            status, traversal = self._read_response(
                Request(root + "/static/dashboard_modules/..%2fdashboard.py"))
            self.assertEqual(status, 404)
            status, font = self._read_response(
                Request(root + "/static/fonts/IBMPlexSans-Regular.woff2"))
            self.assertEqual(status, 200)
            self.assertEqual(font[:4], b"wOF2")
            status, _ = self._read_response(
                Request(root + "/static/fonts/not-a-font.woff2"))
            self.assertEqual(status, 404)

    def test_overview_keeps_old_gateway_log_provenance_unknown(self):
        import json
        import tempfile
        import time
        from urllib.request import Request
        from gateway.dashboard_data import DashboardData
        from gateway.dashboard_index import SQLiteTelemetryIndex

        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "active-requests.jsonl"
            log.write_text(json.dumps({
                "logical_request_id": "old-gateway-source-1",
                "timestamp_started": time.time() - 0.05,
                "timestamp_completed": time.time(),
                "served_provider": "meta", "served_model": "spark",
                "final_gateway_outcome": "success",
                "physical_attempt_count": 0, "physical_attempts": [],
            }) + "\n", encoding="utf-8")
            telemetry = DashboardData(SQLiteTelemetryIndex(
                str(log), str(Path(tmp) / "index.sqlite")))
            root = self._start_proxy({}, telemetry=telemetry)
            status, body = self._read_response(Request(root + "/api/overview"))
            self.assertEqual(status, 200)
            payload = json.loads(body)
            self.assertEqual(payload["completeness"]["indexed_requests"], 1)
            self.assertIsNone(payload["completeness"]["gateway_source_match"])

    def test_status_proxy_keeps_operator_credential_server_side(self):
        import json
        import tempfile
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from urllib.request import Request, urlopen
        from gateway.dashboard import make_handler
        from gateway.dashboard_auth import AdminAccountStore

        observed = {}

        class Upstream(BaseHTTPRequestHandler):
            def do_GET(self):
                observed["key"] = self.headers.get("X-Locus-Gateway-Status-Key")
                body = json.dumps({"health_state": "healthy"}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                pass

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        upstream_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        upstream_thread.start()
        admin_dir = tempfile.TemporaryDirectory()
        self.addCleanup(admin_dir.cleanup)
        admin_store = AdminAccountStore(str(Path(admin_dir.name) / "admin.json"))
        admin_store.create(self._admin_username, self._admin_password)
        dashboard = ThreadingHTTPServer(
            ("127.0.0.1", 0),
            make_handler("http://127.0.0.1:%d" % upstream.server_address[1],
                         "operator-secret", b"<html>locus</html>",
                         admin_store=admin_store),
        )
        dashboard_thread = threading.Thread(target=dashboard.serve_forever, daemon=True)
        dashboard_thread.start()
        try:
            root = "http://127.0.0.1:%d" % dashboard.server_address[1]
            login = Request(root + "/api/login", data=json.dumps({
                "username": self._admin_username,
                "password": self._admin_password,
            }).encode(),
                method="POST", headers={"Content-Type": "application/json", "Origin": root})
            with urlopen(login) as response:
                cookie_header = response.headers["Set-Cookie"]
                self.assertIn("HttpOnly", cookie_header)
                self.assertIn("SameSite=Strict", cookie_header)
                cookie = cookie_header.split(";", 1)[0]
            request = Request(root + "/api/status", headers={"Cookie": cookie})
            with urlopen(request) as response:
                self.assertEqual(json.loads(response.read())["health_state"], "healthy")
            self.assertEqual(observed["key"], "operator-secret")
        finally:
            dashboard.shutdown()
            dashboard.server_close()
            upstream.shutdown()
            upstream.server_close()


class DashboardClientKeysControllerTests(unittest.TestCase):
    def test_get_adds_schema_version_to_supported_gateway_responses(self):
        from gateway.dashboard_client_keys_controller import (
            DashboardClientKeysController,
        )

        controller = DashboardClientKeysController(
            proxy=lambda *_args: (503, b'{"error":"unavailable"}'),
            audit=lambda *_args, **_kwargs: None,
            actor="operator")
        status, body = controller.get()

        self.assertEqual(status, 503)
        self.assertEqual(json.loads(body), {
            "error": "unavailable", "schema_version": 1})

    def test_get_attaches_per_key_use_without_exposing_key_material(self):
        from gateway.dashboard_client_keys_controller import (
            DashboardClientKeysController,
        )

        first, second = "a" * 32, "b" * 32
        source = {
            "available": True,
            "keys": [
                {"key_id": first, "name": "muse", "principal_id": "shared",
                 "created_at": 100},
                {"key_id": second, "name": "recovery", "principal_id": "shared",
                 "created_at": 100},
            ],
        }
        controller = DashboardClientKeysController(
            proxy=lambda *_args: (200, json.dumps(source).encode()),
            audit=lambda *_args, **_kwargs: None,
            actor="operator",
            last_use=lambda _keys: {
                first: {"state": "observed", "timestamp": 123.0},
                second: {"state": "unknown", "timestamp": None},
            })
        status, body = controller.get()

        payload = json.loads(body)
        self.assertEqual(status, 200)
        self.assertEqual(payload["keys"][0]["last_successful_use"], {
            "state": "observed", "timestamp": 123.0})
        self.assertEqual(payload["keys"][1]["last_successful_use"], {
            "state": "unknown", "timestamp": None})
        self.assertEqual(payload["keys"][0]["rotation"]["state"],
                         "no staged rotation")
        self.assertTrue(payload["keys"][0]["rotation"]["actions"]["stage"])
        self.assertEqual([key["principal_id"] for key in payload["keys"]],
                         ["shared", "shared"])
        self.assertNotIn("secret", repr(payload).lower())

    def test_post_maps_rotation_alias_and_audits_without_secret(self):
        from gateway.dashboard_client_keys_controller import (
            DashboardClientKeysController,
        )

        calls = []
        events = []
        controller = DashboardClientKeysController(
            proxy=lambda *args: (calls.append(args) or (200, b'{"ok":true}')),
            audit=lambda *args, **kwargs: events.append((args, kwargs)),
            actor="operator")
        proof = "locus_" + "a" * 32 + "_" + "b" * 43
        status, body = controller.post("/api/client-keys/retire-rotation", {
            "name": "client", "key_id": "key-id",
            "successor_secret": proof,
        })

        self.assertEqual((status, body), (200, b'{"ok":true}'))
        self.assertEqual(calls[0][0:2], (
            "POST", "/__locus_gateway_client_keys/retire_rotation"))
        self.assertEqual(json.loads(calls[0][2]), {
            "name": "client", "key_id": "key-id",
            "successor_secret": proof,
        })
        self.assertEqual(events[0], (("client_api_key_retire_rotation",), {
            "actor": "operator", "outcome": "success", "target": "client"}))
        self.assertNotIn(proof, repr(events))

    def test_post_routes_issuance_preview_to_read_only_control_action(self):
        from gateway.dashboard_client_keys_controller import (
            DashboardClientKeysController,
        )

        calls = []
        events = []
        controller = DashboardClientKeysController(
            proxy=lambda *args: (calls.append(args) or (
                200, b'{"valid":true,"name":"client"}')),
            audit=lambda *args, **kwargs: events.append((args, kwargs)),
            actor="operator")
        status, body = controller.post("/api/client-keys/preview", {
            "name": "client", "principal_id": "shared",
            "environments": ["prod"],
        })

        self.assertEqual((status, json.loads(body)), (200, {
            "valid": True, "name": "client"}))
        self.assertEqual(calls[0][0:2], (
            "POST", "/__locus_gateway_client_keys/preview_create"))
        self.assertEqual(json.loads(calls[0][2]), {
            "name": "client", "principal_id": "shared",
            "environments": ["prod"],
        })
        self.assertEqual(events[0][0], ("client_api_key_preview",))

    def test_post_routes_prerequisite_plan_to_read_only_control_action(self):
        from gateway.dashboard_client_keys_controller import (
            DashboardClientKeysController,
        )

        calls = []
        events = []
        controller = DashboardClientKeysController(
            proxy=lambda *args: (calls.append(args) or (
                200, b'{"ready":false,"blocking_reason":"missing grants"}')),
            audit=lambda *args, **kwargs: events.append((args, kwargs)),
            actor="operator")
        payload = {
            "name": "client", "principal_id": "shared",
            "environments": ["prod"], "models": ["m"],
        }
        status, body = controller.post("/api/client-keys/plan", payload)

        self.assertEqual((status, json.loads(body)), (200, {
            "ready": False, "blocking_reason": "missing grants"}))
        self.assertEqual(calls[0][0:2], (
            "POST", "/__locus_gateway_client_keys/plan_create"))
        self.assertEqual(json.loads(calls[0][2]), payload)
        self.assertEqual(events[0][0], ("client_api_key_plan",))

    def test_post_rejects_invalid_payload_without_proxying(self):
        from gateway.dashboard_client_keys_controller import (
            DashboardClientKeysController,
        )

        calls = []
        controller = DashboardClientKeysController(
            proxy=lambda *args: calls.append(args),
            audit=lambda *_args, **_kwargs: None,
            actor="operator")
        with self.assertRaisesRegex(
                ValueError, "invalid application key request"):
            controller.post(
                "/api/client-keys/create", {"name": "client", "extra": 1})
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
