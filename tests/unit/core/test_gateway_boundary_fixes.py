"""Regression tests for route-boundary redirects and raw query preservation."""

import http.client
import json
import os
import shutil
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
    RouteContext,
    resolve_route,
)
from verify._harness import read_jsonl_records


def _scrub_managed_credential_env():
    """Remove the FI_GW_API_KEY / FI_GW_<NAME>_API_KEY family for one test.

    The gateway resolves managed upstream credentials from the environment
    at request time (``resolve_upstream_credential``), so a host-configured
    managed key would silently replace the client's own credential on the
    upstream request. Tests asserting client-credential pass-through must be
    hermetic against that. Returns a restore callable that puts back the
    exact prior values, including deleting keys that were previously absent.
    """
    managed = {
        name for name in os.environ
        if name == "FI_GW_API_KEY"
        or (name.startswith("FI_GW_") and name.endswith("_API_KEY"))
    }
    saved = {name: os.environ[name] for name in managed}
    for name in managed:
        os.environ.pop(name, None)

    def restore():
        for name, value in saved.items():
            os.environ[name] = value

    return restore


class OriginState:
    def __init__(self):
        self.lock = threading.Lock()
        self.status = 200
        self.location = ""
        self.response_body = b'{"ok":true}'
        self.content_type = "application/json"
        self.hits = []

    def configure(self, status=200, location="", response_body=b'{"ok":true}',
                  content_type="application/json"):
        with self.lock:
            self.status = status
            self.location = location
            self.response_body = response_body
            self.content_type = content_type

    def record(self, hit):
        with self.lock:
            self.hits.append(hit)
            return self.status, self.location, self.response_body, self.content_type

    def snapshot(self):
        with self.lock:
            return list(self.hits)


def origin_handler(state):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _respond(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            status, location, response_body, content_type = state.record({
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers.items()),
                "body": body,
            })
            self.send_response(status)
            if location:
                self.send_header("Location", location)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(response_body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(response_body)

        do_GET = _respond
        do_POST = _respond

    return Handler


class GatewayBoundaryTests(unittest.TestCase):
    def setUp(self):
        self.addCleanup(_scrub_managed_credential_env())
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        self.saved = {
            name: getattr(GatewayHandler, name)
            for name in (
                "admission_controller", "admission_controllers", "config",
                "environments", "log_file_handle",
            )
        }
        self.states = {name: OriginState() for name in ("production", "staging", "external")}
        self.origins = {}
        self.extra_servers = []
        for name, state in self.states.items():
            server = ThreadingHTTPServer(("127.0.0.1", 0), origin_handler(state))
            server.daemon_threads = True
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.origins[name] = server
        self.config = GatewayConfig(
            upstream=self.url("production"),
            upstreams={"staging": self.url("staging")},
            environment_providers={
                "freeinference": "freeinference",
                "staging": "freeinference_staging",
            },
            max_retries_small=2,
            retry_base_seconds=0,
            retry_max_seconds=0,
            retry_jitter=0,
            retry_total_seconds=1,
        )
        production_route = RouteContext("freeinference", self.url("production"), "/")
        staging_route = RouteContext("staging", self.url("staging"), "/")
        self.controllers = {
            "freeinference": AdmissionController(self.config, route=production_route),
            "staging": AdmissionController(self.config, route=staging_route),
        }
        GatewayHandler.config = self.config
        GatewayHandler.admission_controllers = self.controllers
        GatewayHandler.admission_controller = self.controllers["freeinference"]
        GatewayHandler.environments = {
            "freeinference": self.url("production"),
            "staging": self.url("staging"),
        }
        self.log_file = tempfile.NamedTemporaryFile(mode="w+", delete=False)
        GatewayHandler.log_file_handle = self.log_file
        self.gateway = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.gateway.daemon_threads = True
        threading.Thread(target=self.gateway.serve_forever, daemon=True).start()
        self.saved_proxy_env = {
            name: os.environ.get(name) for name in ("NO_PROXY", "no_proxy")
        }
        os.environ["NO_PROXY"] = "127.0.0.1,localhost"
        os.environ["no_proxy"] = "127.0.0.1,localhost"

    def tearDown(self):
        self.gateway.shutdown()
        self.gateway.server_close()
        for server in self.origins.values():
            server.shutdown()
            server.server_close()
        for server in self.extra_servers:
            server.shutdown()
            server.server_close()
        for controller in self.controllers.values():
            controller.close()
        self.log_file.flush()
        self.log_file.close()
        try:
            os.unlink(self.log_file.name)
        except FileNotFoundError:
            pass
        for name, value in self.saved_proxy_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        for name, value in self.saved.items():
            setattr(GatewayHandler, name, value)

    def url(self, name):
        return f"http://127.0.0.1:{self.origins[name].server_port}"

    def request(self, path, method="GET", body=None, token="synthetic-token",
                request_id=None):
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "X-FI-Local-Client": "boundary-test",
        }
        if request_id:
            headers["X-Request-ID"] = request_id
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.gateway.server_port}{path}",
            data=body,
            method=method,
            headers=headers,
        )
        try:
            with urllib.request.urlopen(request, timeout=3) as response:
                return response.status, dict(response.headers.items()), response.read()
        except urllib.error.HTTPError as error:
            return error.code, dict(error.headers.items()), error.read()

    def read_log(self):
        # The gateway is still serving, so the log can end in a row that
        # is only half written: read the COMPLETE records only.
        self.log_file.flush()
        return read_jsonl_records(self.log_file.name)

    def test_route_resolver_preserves_raw_query_for_primary_and_staging(self):
        config = self.config
        cases = (
            ("/v1/models?b=2&a=&b=1&encoded=%2f+%20", "freeinference",
             "/v1/models?b=2&a=&b=1&encoded=%2f+%20"),
            ("/v1/models?", "freeinference", "/v1/models?"),
            ("/staging/v1/models?b=2&a=&b=1&encoded=%2f+%20", "staging",
             "/v1/models?b=2&a=&b=1&encoded=%2f+%20"),
            ("/staging/api/alpha/decisions?trace=sample", "staging",
             "/api/alpha/decisions?trace=sample"),
            ("/staging/anthropic/v1/messages?url=https%3A%2F%2Fx.test%2Fa%3Fb%3D1",
             "staging", "/anthropic/v1/messages?url=https%3A%2F%2Fx.test%2Fa%3Fb%3D1"),
            ("/anthropic/v1/messages?x=staging&x=production", "freeinference",
             "/anthropic/v1/messages?x=staging&x=production"),
        )
        for target, environment, forwarded in cases:
            with self.subTest(target=target):
                route = resolve_route(target, config)
                self.assertEqual(route.environment, environment)
                self.assertEqual(route.forwarded_path, forwarded)

    def test_http_query_bytes_and_credentials_reach_only_selected_origin(self):
        cases = (
            ("/v1/models?b=2&a=&b=1&encoded=%2f+%20", "production", "prod-synthetic", "GET", None),
            ("/staging/v1/models?", "staging", "stage-synthetic", "GET", None),
            ("/v1/chat/completions?tag=one&tag=&encoded=%2F%2f", "production", "prod-synthetic", "POST", b'{"model":"glm-5.2","messages":[]}'),
            ("/staging/v1/chat/completions?url=https%3A%2F%2Fx.test%2Fa%3Fb%3D1", "staging", "stage-synthetic", "POST", b'{"model":"glm-5.3-flash","messages":[]}'),
            ("/anthropic/v1/messages?word=staging&word=production", "production", "prod-synthetic", "POST", b'{"model":"glm-5.2","messages":[]}'),
            ("/staging/anthropic/v1/messages?url=https%3A%2F%2Fx.test%2Fa%3Fb%3D1", "staging", "stage-synthetic", "POST", b'{"model":"glm-5.3-flash","messages":[]}'),
        )
        for path, origin_name, token, method, body in cases:
            with self.subTest(path=path):
                status, _headers, _payload = self.request(
                    path, token=token, method=method, body=body
                )
                self.assertEqual(status, 200)
                hit = self.states[origin_name].snapshot()[-1]
                expected_path = path.replace("/staging/", "/", 1) if path.startswith("/staging/") else path
                self.assertEqual(hit["path"], expected_path)
                self.assertEqual(hit["method"], method)
                self.assertEqual(hit["body"], body or b"")
                route_key = (
                    "locus-test-staging-route-key" if origin_name == "staging"
                    else "locus-test-production-route-key")
                self.assertEqual(
                    hit["headers"].get("Authorization"), f"Bearer {route_key}")

    def test_redirect_matrix_never_follows_or_exposes_location(self):
        cases = (
            ("staging", "production", 300),
            ("staging", "production", 301),
            ("staging", "production", 302),
            ("staging", "production", 303),
            ("staging", "production", 304),
            ("staging", "production", 305),
            ("staging", "production", 307),
            ("staging", "production", 308),
            ("production", "staging", 302),
            ("production", "staging", 307),
            ("staging", "external", 302),
            ("staging", "staging", 301),
        )
        for source_name, target_name, redirect_status in cases:
            with self.subTest(source=source_name, target=target_name, status=redirect_status):
                source = self.states[source_name]
                target = self.states[target_name]
                source_before = len(source.snapshot())
                target_before = len(target.snapshot())
                private_location = self.url(target_name) + "/private-location-must-not-leak"
                source.configure(
                    status=redirect_status,
                    location=private_location,
                    response_body=b"private redirect body must not be relayed",
                )
                local_path = "/staging/v1/responses" if source_name == "staging" else "/v1/responses"
                payload = json.dumps({
                    "model": "glm-5.3-flash",
                    "stream": True,
                    "input": "synthetic redirect regression",
                }).encode()
                request_id = f"redirect-{source_name}-{target_name}-{redirect_status}"
                status, headers, body = self.request(
                    local_path, method="POST", body=payload,
                    token=f"{source_name}-synthetic",
                    request_id=request_id,
                )
                self.assertEqual(status, 502)
                self.assertEqual(
                    {key.lower(): value for key, value in headers.items()}.get("content-type"),
                    "application/json",
                )
                decoded = json.loads(body)
                self.assertEqual(decoded["error"]["code"], "upstream_redirect_rejected")
                self.assertEqual(decoded["error_code"], "upstream_redirect_rejected")
                self.assertEqual(decoded["gateway_error_code"], "upstream_redirect_rejected")
                self.assertEqual(decoded["upstream_status"], redirect_status)
                self.assertEqual(decoded["downstream_status"], 502)
                self.assertNotIn("Location", headers)
                self.assertFalse(any(key.lower().startswith(("x-fi-served-", "x-locus-served-")) for key in headers))
                source_hit = source.snapshot()[-1]
                self.assertEqual(source_hit["method"], "POST")
                self.assertEqual(source_hit["body"], payload)
                route_key = (
                    "locus-test-staging-route-key" if source_name == "staging"
                    else "locus-test-production-route-key")
                self.assertEqual(
                    source_hit["headers"].get("Authorization"),
                    f"Bearer {route_key}")
                self.assertEqual(len(source.snapshot()), source_before + 1)
                if target_name == source_name:
                    self.assertEqual(len(target.snapshot()), target_before + 1)
                else:
                    self.assertEqual(len(target.snapshot()), target_before)
                deadline = time.monotonic() + 2
                entry = None
                while time.monotonic() < deadline:
                    entry = next((item for item in self.read_log()
                                  if item.get("incoming_request_id") == request_id), None)
                    if entry is not None:
                        break
                    time.sleep(0.01)
                self.assertIsNotNone(entry, "redirect request log was not written")
                self.assertEqual(
                    entry["provider_id"],
                    "freeinference_staging" if source_name == "staging"
                    else "freeinference",
                )
                self.assertEqual(entry["endpoint_id"], self.url(source_name) + "/")
                self.assertEqual(entry["upstream_status"], redirect_status)
                self.assertEqual(entry["downstream_status"], 502)
                self.assertEqual(entry["physical_attempt_count"], 1)
                self.assertEqual(len(entry["physical_attempts"]), 1)
                self.assertEqual(entry["physical_attempts"][0]["upstream_status"], redirect_status)
                self.assertEqual(entry["physical_attempts"][0]["downstream_status"], 502)
                self.assertEqual(entry["gateway_error_code"], "upstream_redirect_rejected")
                self.assertEqual(entry["upstream_failure_category"], "upstream_redirect_rejected")
                self.assertEqual(entry["served_model"], "")
                self.assertEqual(entry["served_endpoint_id"], "")
                self.assertEqual(entry["served_provider"], "")
                self.assertNotIn(private_location, json.dumps(entry))
                self.assertNotIn("private redirect body", json.dumps(entry))
                source.configure()

    def test_unknown_environment_and_absolute_form_fail_before_upstream(self):
        before = {key: len(state.snapshot()) for key, state in self.states.items()}
        status, _headers, _body = self.request("/missing/v1/models?x=1")
        self.assertEqual(status, 400)
        connection = http.client.HTTPConnection("127.0.0.1", self.gateway.server_port, timeout=3)
        connection.putrequest("GET", "http://example.invalid/v1/models", skip_accept_encoding=True)
        connection.putheader("Host", "example.invalid")
        connection.endheaders()
        response = connection.getresponse()
        self.assertEqual(response.status, 400)
        response.read()
        connection.close()
        self.assertEqual(before, {key: len(state.snapshot()) for key, state in self.states.items()})

    def reset_controller(self, environment):
        # Credential health is a process-global authority that survives
        # controller replacement (as in production generation reloads).
        # Each isolation subtest starts from a clean slate, so reset it
        # alongside the controllers; within-subtest suppression is
        # unaffected because nothing resets mid-subtest.
        try:
            from gateway.credentials.health import default_registry
            default_registry().reset()
        except Exception:
            pass
        self.controllers[environment].close()
        provider_id = "freeinference" if environment == "freeinference" else "staging"
        origin_name = "production" if environment == "freeinference" else "staging"
        self.controllers[environment] = AdmissionController(
            self.config,
            route=RouteContext(provider_id, self.url(origin_name), "/"),
        )
        GatewayHandler.admission_controllers = self.controllers

    def test_429_and_503_are_isolated_in_both_route_directions(self):
        for status_code in (429, 503):
            for source_name in ("production", "staging"):
                environment = "freeinference" if source_name == "production" else "staging"
                target_name = "staging" if source_name == "production" else "production"
                with self.subTest(status=status_code, source=source_name):
                    self.reset_controller(environment)
                    target_environment = "freeinference" if target_name == "production" else "staging"
                    self.reset_controller(target_environment)
                    self.states[source_name].configure(status=status_code)
                    before_source = len(self.states[source_name].snapshot())
                    before_target = len(self.states[target_name].snapshot())
                    prefix = "" if source_name == "production" else "/staging"
                    gateway_status, _headers, response_body = self.request(
                        f"{prefix}/v1/models", token=f"{source_name}-synthetic"
                    )
                    # A generic upstream 429 does not prove that inference
                    # did not execute. Preserve uncertainty and do not replay.
                    expected_status = 504 if status_code == 429 else status_code
                    self.assertEqual(gateway_status, expected_status)
                    self.assertEqual(
                        len(self.states[source_name].snapshot()),
                        before_source + 1,
                    )
                    if status_code == 429:
                        self.assertEqual(
                            json.loads(response_body)["error_code"],
                            "UPSTREAM_OUTCOME_UNCERTAIN",
                        )
                    self.assertEqual(len(self.states[target_name].snapshot()), before_target)
                    self.assertEqual(
                        self.controllers[target_name if target_name == "staging" else "freeinference"]
                        .get_status()["last_upstream_status"], 0,
                    )
                    self.states[source_name].configure()

    def test_wrong_synthetic_credentials_are_checked_only_at_selected_origin(self):
        for source_name in ("production", "staging"):
            with self.subTest(source=source_name):
                source = self.states[source_name]
                target_name = "staging" if source_name == "production" else "production"
                before_target = len(self.states[target_name].snapshot())
                source.configure(status=401)
                prefix = "" if source_name == "production" else "/staging"
                status, _headers, _body = self.request(
                    f"{prefix}/v1/models", token=f"wrong-{source_name}-synthetic"
                )
                self.assertEqual(status, 401)
                self.assertEqual(len(self.states[target_name].snapshot()), before_target)
                source.configure()

    def test_concurrent_production_and_staging_requests_keep_route_identity(self):
        paths = (
            ("/v1/models?lane=production", "production", "prod-concurrent-synthetic"),
            ("/staging/v1/models?lane=staging", "staging", "stage-concurrent-synthetic"),
        )
        barrier = threading.Barrier(2)

        def do_request(path, _origin, token):
            barrier.wait(timeout=2)
            return self.request(path, token=token)[0]

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(do_request, *item) for item in paths]
            self.assertEqual([future.result(timeout=5) for future in futures], [200, 200])
        for path, origin_name, token in paths:
            hit = self.states[origin_name].snapshot()[-1]
            expected_path = path.replace("/staging/", "/", 1) if path.startswith("/staging/") else path
            self.assertEqual(hit["path"], expected_path)
            route_key = (
                "locus-test-staging-route-key" if origin_name == "staging"
                else "locus-test-production-route-key")
            self.assertEqual(
                hit["headers"].get("Authorization"), f"Bearer {route_key}")

    def test_streaming_request_uses_only_staging_route(self):
        stream_body = b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\ndata: [DONE]\n\n'
        self.states["staging"].configure(
            response_body=stream_body, content_type="text/event-stream"
        )
        body = json.dumps({
            "model": "glm-5.3-flash", "stream": True, "messages": [{"role": "user", "content": "test"}],
        }).encode()
        status, _headers, response_body = self.request(
            "/staging/v1/chat/completions?stream=true",
            method="POST", body=body, token="stage-stream-synthetic",
        )
        self.assertEqual(status, 200)
        self.assertIn(b"data: [DONE]", response_body)
        self.assertEqual(len(self.states["production"].snapshot()), 0)
        self.assertEqual(self.states["staging"].snapshot()[0]["path"], "/v1/chat/completions?stream=true")

    def test_https_to_http_redirect_is_rejected_without_contacting_staging(self):
        openssl = shutil.which("openssl")
        if not openssl:
            self.skipTest("openssl is unavailable for the disposable TLS fixture")
        with tempfile.TemporaryDirectory(prefix="fi-gateway-tls-") as cert_dir:
            cert_path = os.path.join(cert_dir, "cert.pem")
            key_path = os.path.join(cert_dir, "key.pem")
            subprocess.run([
                openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-keyout", key_path, "-out", cert_path, "-days", "1",
                "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
            ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            tls_state = OriginState()
            tls_state.configure(
                status=302, location=self.url("staging") + "/v1/responses",
                response_body=b"TLS redirect body must not leak",
            )
            server = ThreadingHTTPServer(("127.0.0.1", 0), origin_handler(tls_state))
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(cert_path, key_path)
            server.socket = context.wrap_socket(server.socket, server_side=True)
            server.daemon_threads = True
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.extra_servers.append(server)
            tls_url = f"https://127.0.0.1:{server.server_port}"
            config = replace(self.config, upstream=tls_url)
            self.controllers["freeinference"].close()
            self.controllers["freeinference"] = AdmissionController(
                config, route=RouteContext("freeinference", tls_url, "/")
            )
            self.config = config
            GatewayHandler.config = config
            GatewayHandler.admission_controllers = self.controllers
            GatewayHandler.admission_controller = self.controllers["freeinference"]
            before_staging = len(self.states["staging"].snapshot())
            prior_cert = os.environ.get("SSL_CERT_FILE")
            os.environ["SSL_CERT_FILE"] = cert_path
            try:
                status, headers, body = self.request(
                    "/v1/responses", method="POST",
                    body=b'{"model":"glm-5.2","input":"synthetic TLS redirect"}',
                    token="prod-tls-synthetic",
                )
            finally:
                if prior_cert is None:
                    os.environ.pop("SSL_CERT_FILE", None)
                else:
                    os.environ["SSL_CERT_FILE"] = prior_cert
                server.shutdown()
                server.server_close()
            self.assertEqual(status, 502)
            self.assertEqual(json.loads(body)["error"]["code"], "upstream_redirect_rejected")
            self.assertNotIn("Location", headers)
            self.assertEqual(len(self.states["staging"].snapshot()), before_staging)
            self.assertEqual(len(tls_state.snapshot()), 1)
            entry = self.read_log()[-1]
            self.assertEqual(entry["endpoint_id"], tls_url + "/")
            self.assertEqual(entry["upstream_status"], 302)
            self.assertEqual(entry["downstream_status"], 502)


if __name__ == "__main__":
    unittest.main()
