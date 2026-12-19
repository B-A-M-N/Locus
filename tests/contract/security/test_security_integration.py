"""End-to-end integration tests for the Principal security wiring.

Covers the Work Package A acceptance cases:

- authenticated identity mode rejects missing/invalid gateway credentials
  with 401 BEFORE any request body is read and before any upstream contact;
- per-principal destination authorization (account/provider scope grants);
- the deny-by-default outbound-header allowlist, so gateway control headers
  (notably ``X-FI-Gateway-Status-Key``) and hop-by-hop/cookie metadata never
  reach an upstream;
- managed versus pass-through upstream credential handling;
- credential-fingerprint audit fields in the structured request log;
- per-principal rate-limit quotas (429 ``gateway_client_quota_exceeded``);
- cooperative mode requires an explicit stable client label.
"""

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
from verify._harness import read_jsonl_records
from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
    RouteContext,
)


def _scrub_managed_credential_env():
    """Remove all canonical and legacy provider keys for one test.

    This prevents workstation credentials from affecting route selection or
    pass-through assertions. The test fixture installs synthetic route keys
    after scrubbing and restores the exact prior environment on cleanup.
    """
    managed = {
        name for name in os.environ
        if (name == "LOCUS_API_KEY"
            or (name.startswith("LOCUS_") and name.endswith("_API_KEY"))
            or name == "FI_GW_API_KEY"
            or (name.startswith("FI_GW_") and name.endswith("_API_KEY"))
            or name == "FI_GATEWAY_API_KEY"
            or (name.startswith("FI_GATEWAY_") and name.endswith("_API_KEY")))
    }
    saved = {name: os.environ[name] for name in managed}
    for name in managed:
        os.environ.pop(name, None)

    def restore():
        for name in tuple(os.environ):
            if (name == "LOCUS_API_KEY"
                or (name.startswith("LOCUS_") and name.endswith("_API_KEY"))
                or name == "FI_GW_API_KEY"
                or (name.startswith("FI_GW_") and name.endswith("_API_KEY"))
                or name == "FI_GATEWAY_API_KEY"
                or (name.startswith("FI_GATEWAY_") and name.endswith("_API_KEY"))):
                os.environ.pop(name, None)
        for name, value in saved.items():
            os.environ[name] = value

    return restore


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


def origin_handler(state):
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
            self.end_headers()
            self.wfile.write(response_body)

        do_GET = _respond
        do_POST = _respond

    return Handler


class SecurityIntegrationTests(unittest.TestCase):
    credential_secret = "ci-secret-9f2a"

    def setUp(self):
        self.addCleanup(_scrub_managed_credential_env())
        # Normal cases exercise gateway-owned route credentials. Dedicated
        # compatibility cases clear these values and opt in explicitly.
        os.environ["LOCUS_API_KEY"] = "test-freeinference-route-key"
        os.environ["LOCUS_STAGING_API_KEY"] = "test-staging-route-key"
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
        self.gateway = None
        self.controllers = []
        self.log_file = tempfile.NamedTemporaryFile(mode="w+", delete=False)
        self.saved_proxy_env = {
            name: os.environ.get(name) for name in ("NO_PROXY", "no_proxy")
        }
        os.environ["NO_PROXY"] = "127.0.0.1,localhost"
        os.environ["no_proxy"] = "127.0.0.1,localhost"

    def tearDown(self):
        if self.gateway is not None:
            self.gateway.shutdown()
            self.gateway.server_close()
        for server in self.origins.values():
            server.shutdown()
            server.server_close()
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

    def authenticated_config(self, permissions=None, quotas=None, **overrides):
        return self.base_config(
            client_identity_mode="authenticated",
            client_credentials=(
                ClientCredential("ci", self.credential_secret),
            ),
            client_permissions=permissions or {},
            client_quotas=quotas or {},
            **overrides,
        )

    def request(self, path, method="GET", body=None, headers=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.gateway.server_port}{path}",
            data=body,
            method=method,
            headers=headers or {},
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, dict(response.headers.items()), response.read()
        except urllib.error.HTTPError as error:
            return error.code, dict(error.headers.items()), error.read()

    def error_code(self, payload):
        return json.loads(payload.decode("utf-8")).get("error", {}).get("code")

    def read_log(self):
        # The gateway is still serving, so the log can end in a row that
        # is only half written: read the COMPLETE records only.
        self.log_file.flush()
        return read_jsonl_records(self.log_file.name)

    def await_log(self, predicate, timeout=15.0):
        """Poll the request log until predicate(entries) is truthy.

        The gateway writes the terminal log row after delivery returns,
        so a loaded machine can lag between the HTTP response and the
        flushed row. Same poll-for-content discipline as the other
        suites; assertions themselves are unchanged.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            entries = self.read_log()
            if predicate(entries):
                return entries
            time.sleep(0.05)
        return self.read_log()

    # -- authentication ---------------------------------------------------

    def test_missing_gateway_credential_is_401_and_never_reaches_upstream(self):
        self.start_gateway(self.authenticated_config())
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(status, 401)
        self.assertEqual(self.error_code(payload), "gateway_authentication_required")
        self.assertEqual(self.states["production"].snapshot(), [])

    def test_invalid_gateway_credential_is_401_and_never_reaches_upstream(self):
        self.start_gateway(self.authenticated_config())
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers={
                "Content-Type": "application/json",
                "X-FI-Gateway-Credential": "wrong-secret",
            },
        )
        self.assertEqual(status, 401)
        self.assertEqual(self.error_code(payload), "gateway_authentication_required")
        self.assertEqual(self.states["production"].snapshot(), [])

    def test_valid_gateway_credential_is_forwarded(self):
        self.start_gateway(self.authenticated_config())
        body = b'{"model":"glm-5.3-flash","messages":[]}'
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers={
                "Content-Type": "application/json",
                "X-FI-Gateway-Credential": self.credential_secret,
            },
        )
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["body"], body)

    # -- destination authorization ----------------------------------------

    def test_unauthorized_environment_is_403_and_never_reaches_upstream(self):
        # The primary environment is named ``freeinference`` in this setup.
        # A configured grant list REPLACES the default permission set
        # (resolve_authenticated has no per-token fallback), so traffic:use
        # must be granted explicitly alongside the scope restriction.
        config = self.authenticated_config(
            permissions={"ci": ("traffic:use", "account:freeinference")},
        )
        self.start_gateway(config)
        auth_headers = {
            "Content-Type": "application/json",
            "X-FI-Gateway-Credential": self.credential_secret,
        }
        status, _headers, payload = self.request(
            "/staging/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=auth_headers,
        )
        self.assertEqual(status, 403)
        self.assertEqual(self.error_code(payload), "gateway_forbidden")
        self.assertEqual(self.states["staging"].snapshot(), [])
        # The inverse: the same client IS allowed on production.
        status, _headers, _payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=auth_headers,
        )
        self.assertEqual(status, 200)
        self.assertEqual(len(self.states["production"].snapshot()), 1)

    # -- outbound header hygiene -------------------------------------------

    def test_gateway_control_headers_never_reach_the_upstream(self):
        self.start_gateway(self.authenticated_config())
        body = b'{"model":"glm-5.3-flash","messages":[]}'
        status, _headers, _payload = self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer client-token",
                "X-FI-Gateway-Status-Key": "status-secret",
                "X-FI-Gateway-Credential": self.credential_secret,
                "X-FI-Request-Intent": "interactive",
                "X-FI-Local-Client": "spoofed",
                "X-FI-Local-Session": "spoofed",
                "Cookie": "a=b",
                "Proxy-Authorization": "Basic zzz",
                "Keep-Alive": "timeout=5",
                "X-Custom-Thing": "nope",
            },
        )
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        received = hits[0]["headers"]
        lowered = {name.lower() for name in received}
        for forbidden in (
            "x-fi-gateway-status-key", "x-fi-gateway-credential",
            "x-fi-request-intent", "x-fi-local-client", "x-fi-local-session",
            "cookie", "proxy-authorization", "keep-alive", "x-custom-thing",
        ):
            self.assertNotIn(forbidden, lowered)
        # The synthetic gateway-owned key replaces the caller credential.
        self.assertEqual(
            received.get("Authorization"),
            "Bearer test-freeinference-route-key")

    def test_managed_upstream_credential_replaces_the_client_authorization(self):
        saved = {name: os.environ.get(name) for name in (
            "LOCUS_API_KEY", "FI_GW_API_KEY")}
        os.environ.pop("LOCUS_API_KEY", None)
        os.environ["FI_GW_API_KEY"] = "managed-key"
        try:
            self.start_gateway(self.authenticated_config())
            status, _headers, _payload = self.request(
                "/v1/chat/completions", method="POST",
                body=b'{"model":"glm-5.3-flash","messages":[]}',
                headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer client-token",
                    "X-FI-Gateway-Credential": self.credential_secret,
                },
            )
        finally:
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["headers"].get("Authorization"), "Bearer managed-key")

    def test_pass_through_authorization_is_preserved_without_a_managed_key(self):
        saved = {name: os.environ.get(name) for name in (
            "LOCUS_API_KEY", "FI_GW_API_KEY")}
        os.environ.pop("LOCUS_API_KEY", None)
        os.environ.pop("FI_GW_API_KEY", None)
        try:
            self.start_gateway(self.authenticated_config(
                allow_legacy_credential_passthrough=True))
            status, _headers, _payload = self.request(
                "/v1/chat/completions", method="POST",
                body=b'{"model":"glm-5.3-flash","messages":[]}',
                headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer client-token",
                    "X-FI-Gateway-Credential": self.credential_secret,
                },
            )
        finally:
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(
            hits[0]["headers"].get("Authorization"), "Bearer client-token"
        )

    # -- audit fields --------------------------------------------------------

    def test_principal_audit_fields_are_recorded(self):
        self.start_gateway(self.authenticated_config())
        status, _headers, _payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers={
                "Content-Type": "application/json",
                "X-FI-Gateway-Credential": self.credential_secret,
            },
        )
        self.assertEqual(status, 200)
        entries = [e for e in self.await_log(
            lambda rows: any(r.get("client") == "ci" for r in rows))
            if e.get("client") == "ci"]
        self.assertTrue(entries)
        entry = entries[-1]
        credential_id = entry.get("credential_id", "")
        self.assertEqual(len(credential_id), 12)
        int(credential_id, 16)  # 12-character hex fingerprint
        self.assertNotEqual(credential_id, self.credential_secret)
        self.assertEqual(entry.get("client_identity_mode"), "authenticated")

    # -- quotas ---------------------------------------------------------------

    def test_rate_limited_client_gets_429(self):
        # Per-client quota grants apply to authenticated principals only:
        # resolve_cooperative deliberately always uses the default quotas
        # (gateway/security/auth.py), so this test runs in authenticated mode.
        config = self.authenticated_config(
            quotas={"ci": {"max_requests_per_minute": 1}}
        )
        self.start_gateway(config)
        headers = {
            "Content-Type": "application/json",
            "X-FI-Gateway-Credential": self.credential_secret,
        }
        body = b'{"model":"glm-5.3-flash","messages":[]}'
        status, _headers, _payload = self.request(
            "/v1/chat/completions", method="POST", body=body, headers=headers,
        )
        self.assertEqual(status, 200)
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST", body=body, headers=headers,
        )
        self.assertEqual(status, 429)
        self.assertEqual(
            self.error_code(payload), "gateway_client_quota_exceeded"
        )

    # -- ordering and regression guard ---------------------------------------

    def test_unauthenticated_body_is_not_buffered_before_rejection(self):
        self.start_gateway(self.authenticated_config())
        body = b'{"model":"glm-5.3-flash","messages":[]}'
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(status, 401)
        self.assertEqual(self.error_code(payload), "gateway_authentication_required")
        self.assertEqual(self.states["production"].snapshot(), [])

    def test_cooperative_mode_requires_explicit_client_label(self):
        self.start_gateway(self.base_config())
        body = b'{"model":"glm-5.3-flash","messages":[]}'
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(status, 400)
        self.assertEqual(self.error_code(payload), "invalid_client_identity")
        self.assertEqual(self.states["production"].snapshot(), [])

        status, _headers, _payload = self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers={
                "Content-Type": "application/json",
                "X-FI-Local-Client": "muse-code",
            },
        )
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["body"], body)


if __name__ == "__main__":
    unittest.main()
