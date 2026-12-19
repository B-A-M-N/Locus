"""End-to-end tests for bounded client-supplied fields in the JSONL log.

The request-log entry carries three CLIENT-SUPPLIED strings verbatim: the
request path (``endpoint``) and the body's model id twice (``model`` and
``resolved_model``). Unbounded, a single request with a 1 MiB model id
produced a ~2.1 MB log line -- a disk-amplification defect.

These tests pin the fix: values at or below 128 characters are logged
byte-identical; longer values fold to ``<first 64>#<sha256[:32]>`` -- the
same shape the admission controller already uses for its model-state key.
Crucially, the bound applies to the LOG ONLY: the upstream must still
receive the client's original model value unchanged.

Also covers the cookie-hygiene regression guard: an upstream ``Set-Cookie``
must never be forwarded to the client.

Modelled on test_security_integration.py: mock upstreams record every hit,
the gateway runs in-process with ThreadingHTTPServer, and NO_PROXY is
pinned so loopback requests bypass any ambient system proxy.
"""

import hashlib
import json
import os
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway.config import ClientCredential
from gateway.security import PrincipalResolver
from verify._harness import complete_jsonl_lines
from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
    RouteContext,
)


class OriginState:
    def __init__(self):
        self.lock = threading.Lock()
        self.hits = []

    def record(self, hit):
        with self.lock:
            self.hits.append(hit)

    def snapshot(self):
        with self.lock:
            return list(self.hits)


def origin_handler(state, extra_headers=None):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _respond(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            state.record({
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers.items()),
                "body": body,
            })
            response_body = b'{"ok":true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response_body)))
            for name, value in (extra_headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(response_body)

        do_GET = _respond
        do_POST = _respond

    return Handler


class LogBoundsSecurityTests(unittest.TestCase):
    credential_secret = "ci-secret-9f2a"

    def setUp(self):
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        self.saved = {
            name: getattr(GatewayHandler, name)
            for name in (
                "admission_controller", "admission_controllers", "config",
                "environments", "log_file_handle", "principal_resolver",
            )
        }
        self.states = {name: OriginState() for name in ("production", "staging")}
        self.origins = {}
        for name, state in self.states.items():
            server = ThreadingHTTPServer(("127.0.0.1", 0), origin_handler(state))
            server.daemon_threads = True
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.origins[name] = server
        self.cookie_origin = None
        self.cookie_state = None
        self.gateway = None
        self.controllers = []
        self.log_file = tempfile.NamedTemporaryFile(mode="w+", delete=False)
        self.saved_proxy_env = {
            name: os.environ.get(name) for name in ("NO_PROXY", "no_proxy")
        }
        os.environ["NO_PROXY"] = "127.0.0.1,localhost"
        os.environ["no_proxy"] = "127.0.0.1,localhost"
        self.auth_headers = {
            "Content-Type": "application/json",
            "X-FI-Gateway-Credential": self.credential_secret,
        }

    def tearDown(self):
        if self.gateway is not None:
            self.gateway.shutdown()
            self.gateway.server_close()
        for server in self.origins.values():
            server.shutdown()
            server.server_close()
        if self.cookie_origin is not None:
            self.cookie_origin.shutdown()
            self.cookie_origin.server_close()
        for controller in self.controllers:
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

    def start_gateway(self, config, resolver=None):
        production_route = RouteContext(
            "freeinference", self.url("production"), "/"
        )
        staging_route = RouteContext("staging", self.url("staging"), "/")
        controllers = {
            "freeinference": AdmissionController(config, route=production_route),
            "staging": AdmissionController(config, route=staging_route),
        }
        self.controllers.extend(controllers.values())
        GatewayHandler.config = config
        GatewayHandler.admission_controllers = controllers
        GatewayHandler.admission_controller = controllers["freeinference"]
        GatewayHandler.environments = {
            "freeinference": self.url("production"),
            "staging": self.url("staging"),
        }
        GatewayHandler.principal_resolver = resolver or PrincipalResolver(
            permissions_by_client=config.client_permissions,
            quotas_by_client=config.client_quotas,
        )
        GatewayHandler.log_file_handle = self.log_file
        self.gateway = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.gateway.daemon_threads = True
        threading.Thread(
            target=self.gateway.serve_forever, daemon=True
        ).start()

    def base_config(self, **overrides):
        config = GatewayConfig(
            upstream=self.url("production"),
            upstreams={"staging": self.url("staging")},
            max_retries_small=0,
            retry_base_seconds=0,
            retry_max_seconds=0,
            retry_jitter=0,
            retry_total_seconds=1,
        )
        if overrides:
            config = replace(config, **overrides)
        return config

    def authenticated_config(self):
        return self.base_config(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("ci", self.credential_secret),),
        )

    def request(self, path, method="GET", body=None, headers=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.gateway.server_port}{path}",
            data=body,
            method=method,
            headers=headers or {},
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status, dict(response.headers.items()), response.read()
        except urllib.error.HTTPError as error:
            return error.code, dict(error.headers.items()), error.read()

    def chat_post(self, model):
        body = json.dumps({"model": model, "messages": []}).encode("utf-8")
        return self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers=self.auth_headers,
        )

    def read_log_lines(self, minimum=1):
        # The entry is written when the logical request completes, which can
        # lag the client-visible response by a scheduler tick; poll until
        # the EXPECTED number of lines is present, not merely the first:
        # returning early on line one drops a second request's write that
        # lands a tick later (observed under full-suite load).
        deadline = time.monotonic() + 5.0
        lines = []
        while time.monotonic() < deadline:
            self.log_file.flush()
            with open(self.log_file.name, "rb") as stream:
                # Only a line that carries its terminator is a record:
                # the row still being written is not one yet.
                lines = complete_jsonl_lines(stream.read())
            if len(lines) >= minimum:
                return lines
            time.sleep(0.05)
        return lines

    def read_log(self, expect=1):
        return [json.loads(line)
                for line in self.read_log_lines(minimum=expect)]

    def expected_bounded(self, value):
        digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]
        return value[:64] + "#" + digest

    # -- short values stay verbatim ---------------------------------------------

    def test_short_model_is_logged_verbatim(self):
        # Regression guard: bounding must not touch any realistic model name.
        self.start_gateway(self.authenticated_config())
        status, _headers, _payload = self.chat_post("glm-5.3-flash")
        self.assertEqual(status, 200)
        entries = self.read_log()
        self.assertTrue(entries)
        self.assertEqual(entries[-1]["model"], "glm-5.3-flash")
        self.assertEqual(entries[-1]["resolved_model"], "glm-5.3-flash")

    # -- long values are bounded in the log ---------------------------------------

    def test_long_model_is_bounded_in_the_log(self):
        long_model = "m" * 4096
        self.start_gateway(self.authenticated_config())
        status, _headers, _payload = self.chat_post(long_model)
        self.assertEqual(status, 200)
        entries = self.read_log()
        self.assertTrue(entries)
        expected = self.expected_bounded(long_model)
        self.assertEqual(len(expected), 97)
        self.assertEqual(entries[-1]["model"], expected)
        self.assertEqual(entries[-1]["resolved_model"], expected)

    def test_long_model_does_not_amplify_the_log(self):
        # The assertion that failed BEFORE the fix: a 1 MiB model id produced
        # a 2,100,954-byte log line because the id was written twice verbatim.
        long_model = "x" * (1024 * 1024)
        # This checks log size, not a one-second processing deadline for a
        # megabyte-sized model identifier on a busy test host.
        self.start_gateway(replace(self.authenticated_config(), retry_total_seconds=10))
        status, _headers, _payload = self.chat_post(long_model)
        self.assertEqual(status, 200, _payload[:500])
        lines = self.read_log_lines()
        self.assertTrue(lines)
        # Every log line must stay small even though the request body was
        # ~1 MiB.
        for line in lines:
            self.assertLess(len(line), 100 * 1024)

    def test_two_different_long_models_get_different_log_keys(self):
        # The hash (not a plain truncation) keeps two different long ids from
        # collapsing onto one log value, even with a long shared prefix.
        first = "shared-prefix-" + "a" * 200 + "1"
        second = "shared-prefix-" + "a" * 200 + "2"
        self.start_gateway(self.authenticated_config())
        for model in (first, second):
            status, _headers, _payload = self.chat_post(model)
            self.assertEqual(status, 200)
        entries = self.read_log(expect=2)
        self.assertEqual(len(entries), 2)
        first_value = entries[0]["model"]
        second_value = entries[1]["model"]
        self.assertNotEqual(first_value, second_value)
        self.assertEqual(first_value, self.expected_bounded(first))
        self.assertEqual(second_value, self.expected_bounded(second))

    # -- the bound applies to the LOG only -----------------------------------------

    def test_upstream_still_receives_the_original_model(self):
        # Most important guard: the bounded value is a log-field convention.
        # Routing, admission keying and the upstream body still see the
        # client's ORIGINAL model value, byte for byte.
        long_model = "upstream-original-" + "b" * 4096
        self.start_gateway(self.authenticated_config())
        body = json.dumps({"model": long_model, "messages": []}).encode("utf-8")
        status, _headers, _payload = self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers=self.auth_headers,
        )
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(json.loads(hits[0]["body"]).get("model"), long_model)

    # -- upstream cookie hygiene -----------------------------------------------------

    def test_upstream_set_cookie_is_not_forwarded(self):
        # Cookie hygiene: an upstream Set-Cookie must never reach the client,
        # or any provider could drop cookies into the client's origin. Other
        # provider headers (content-type, x-request-id) still flow.
        self.cookie_state = OriginState()
        self.cookie_origin = ThreadingHTTPServer(
            ("127.0.0.1", 0),
            origin_handler(self.cookie_state, extra_headers={
                "Set-Cookie": "session=upstream-cookie-value; Path=/",
                "X-Request-ID": "prov-req-42",
            }),
        )
        self.cookie_origin.daemon_threads = True
        threading.Thread(target=self.cookie_origin.serve_forever, daemon=True).start()
        config = replace(
            self.authenticated_config(),
            upstream=f"http://127.0.0.1:{self.cookie_origin.server_port}",
        )
        self.start_gateway(config)
        status, headers, _payload = self.chat_post("glm-5.3-flash")
        self.assertEqual(status, 200)
        lowered = {name.lower(): value for name, value in headers.items()}
        self.assertNotIn("set-cookie", lowered)
        self.assertNotIn("set-cookie2", lowered)
        self.assertIn("content-type", lowered)
        self.assertEqual(lowered.get("x-request-id"), "prov-req-42")


if __name__ == "__main__":
    unittest.main()
