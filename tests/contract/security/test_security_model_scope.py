"""End-to-end tests for per-principal model-scope enforcement.

Covers the model family of the per-client permission grants:

- a configured ``model:`` grant admits the granted model and DENIES any
  other model with 403 ``gateway_forbidden`` BEFORE admission, so a denied
  request never occupies an admission slot and never contacts the upstream;
- the ``model:*`` wildcard and the "no grants in the family means
  unrestricted" rule (grant lists describe RESTRICTIONS, not allowlists);
- scoped model listings fail closed when no registry can filter them;
- the canonical-vs-raw stability of the comparison (the grant on the
  canonical id admits the decorated form the client sends, a different
  model stays denied);
- the cooperative-mode regression guard: with the default configuration the
  model family is inert, exactly as before.

Modelled on test_security_integration.py: mock upstreams record every hit,
the gateway runs in-process with ThreadingHTTPServer, and NO_PROXY is
pinned so loopback requests bypass any ambient system proxy.
"""

import json
import os
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from gateway.config import ClientCredential
from gateway.security import PrincipalResolver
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


class ModelScopeSecurityTests(unittest.TestCase):
    credential_secret = "ci-secret-9f2a"

    def setUp(self):
        self.saved_credential_env = {
            name: os.environ.get(name) for name in (
                "LOCUS_API_KEY", "LOCUS_STAGING_API_KEY",
                "FI_GW_API_KEY", "FI_GW_STAGING_API_KEY")
        }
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
        # Reusable header set for the authenticated ``ci`` client.
        self.auth_headers = {
            "Content-Type": "application/json",
            "X-FI-Gateway-Credential": self.credential_secret,
            "X-FI-Local-Client": "freeze-test",
        }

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
        for name, value in self.saved_credential_env.items():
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

    def authenticated_config(self, permissions=None, quotas=None):
        return self.base_config(
            client_identity_mode="authenticated",
            client_credentials=(
                ClientCredential("ci", self.credential_secret),
            ),
            client_permissions=permissions or {},
            client_quotas=quotas or {},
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

    def chat_post(self, model):
        body = json.dumps({"model": model, "messages": []}).encode("utf-8")
        return self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers=self.auth_headers,
        )

    def upstream_hits(self):
        return self.states["production"].snapshot()

    # -- granted model admitted, other model denied before any upstream hit --

    def test_model_grant_allows_the_granted_model(self):
        config = self.authenticated_config(
            permissions={"ci": ("traffic:use", "model:code-fast")},
        )
        self.start_gateway(config)
        status, _headers, _payload = self.chat_post("code-fast")
        self.assertEqual(status, 200)
        hits = self.upstream_hits()
        self.assertEqual(len(hits), 1)
        self.assertEqual(
            json.loads(hits[0]["body"]).get("model"), "code-fast"
        )

    def test_model_grant_denies_a_different_model(self):
        config = self.authenticated_config(
            permissions={"ci": ("traffic:use", "model:code-fast")},
        )
        self.start_gateway(config)
        status, _headers, payload = self.chat_post("totally-different-model")
        self.assertEqual(status, 403)
        self.assertEqual(self.error_code(payload), "gateway_forbidden")
        # The denial precedes any upstream contact.
        self.assertEqual(self.upstream_hits(), [])
        # The granted model still works for the SAME client afterwards.
        status, _headers, _payload = self.chat_post("code-fast")
        self.assertEqual(status, 200)
        self.assertEqual(len(self.upstream_hits()), 1)

    def test_model_denial_precedes_admission(self):
        config = self.authenticated_config(
            permissions={"ci": ("traffic:use", "model:code-fast")},
        )
        self.start_gateway(config)
        controller = GatewayHandler.admission_controller
        status, _headers, payload = self.chat_post("totally-different-model")
        self.assertEqual(status, 403)
        self.assertEqual(self.error_code(payload), "gateway_forbidden")
        # No admission slot is held and no queue entry was created for the
        # denied request: it was rejected before admission was ever entered.
        self.assertEqual(controller.get_status()["active_upstream"], 0)
        self.assertEqual(controller.get_status()["queued"], 0)
        self.assertEqual(self.upstream_hits(), [])

    # -- wildcard and unrestricted-family rules --------------------------------

    def test_model_wildcard_grant_allows_any_model(self):
        config = self.authenticated_config(
            permissions={"ci": ("traffic:use", "model:*")},
        )
        self.start_gateway(config)
        for model in ("arbitrary-model", "code-fast", "glm-5.3-flash"):
            status, _headers, _payload = self.chat_post(model)
            self.assertEqual(status, 200)
        self.assertEqual(len(self.upstream_hits()), 3)

    def test_client_without_model_grants_is_unrestricted(self):
        # A grant list describes RESTRICTIONS, not an allowlist: a family with
        # NO grants is entirely unrestricted (this is the regression guard
        # for the "family with no grants" rule).
        config = self.authenticated_config(permissions={"ci": ("traffic:use",)})
        self.start_gateway(config)
        for model in ("arbitrary-model", "code-fast"):
            status, _headers, _payload = self.chat_post(model)
            self.assertEqual(status, 200)
        self.assertEqual(len(self.upstream_hits()), 2)

    def test_scoped_model_catalog_without_registry_fails_closed(self):
        # A scoped caller cannot receive the provider-native catalog when
        # Locus has no registry with which to filter it. This is a catalog
        # availability failure, not a model-scope denial, and must not reach
        # the upstream with an unfiltered listing request.
        config = self.authenticated_config(
            permissions={"ci": ("traffic:use", "model:code-fast")},
        )
        self.start_gateway(config)
        status, _headers, payload = self.request(
            "/v1/models", headers=self.auth_headers,
        )
        self.assertEqual(status, 503)
        self.assertEqual(
            self.error_code(payload),
            "gateway_model_catalog_unavailable",
        )
        self.assertEqual(self.upstream_hits(), [])

    def test_request_with_a_body_but_no_model_is_denied(self):
        # The missing half of the coverage above: a body-bearing POST with NO
        # "model" field would be forwarded unchanged and silently use the
        # PROVIDER's default model -- the same bypass as naming a different
        # model, just quieter. For a client holding model: grants it must be
        # denied before any upstream contact.
        config = self.authenticated_config(
            permissions={"ci": ("traffic:use", "model:code-fast")},
        )
        self.start_gateway(config)
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST", body=b'{"messages":[]}',
            headers=self.auth_headers,
        )
        self.assertEqual(status, 403)
        self.assertEqual(self.error_code(payload), "gateway_forbidden")
        self.assertEqual(self.upstream_hits(), [])

    # -- canonicalization stability --------------------------------------------

    def test_model_grant_is_case_and_decorator_stable(self):
        # canonical_model_id only strips a trailing [decorator], so a grant on
        # "glm-5.3-flash" must admit the client's decorated form
        # "glm-5.3-flash[fast]" (raw grants the operator sees) while a
        # DIFFERENT model stays denied.
        config = self.authenticated_config(
            permissions={"ci": ("traffic:use", "model:glm-5.3-flash")},
        )
        self.start_gateway(config)
        status, _headers, _payload = self.chat_post("glm-5.3-flash[fast]")
        self.assertEqual(status, 200)
        self.assertEqual(len(self.upstream_hits()), 1)
        # The other half: a different model is still denied.
        status, _headers, payload = self.chat_post("glm-5.3-flashstream")
        self.assertEqual(status, 403)
        self.assertEqual(self.error_code(payload), "gateway_forbidden")
        self.assertEqual(len(self.upstream_hits()), 1)

    # -- regression guard: cooperative mode unchanged ---------------------------

    def test_cooperative_mode_is_unaffected(self):
        # Cooperative mode (default) never carries model grants, so the model
        # family must be inert there: any model, 200, upstream contacted.
        self.start_gateway(self.base_config())
        for model in ("arbitrary-model", "code-fast"):
            status, _headers, _payload = self.chat_post(model)
            self.assertEqual(status, 200)
        self.assertEqual(len(self.upstream_hits()), 2)

    def test_client_key_level_model_and_destination_restriction(self):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        with tempfile.TemporaryDirectory() as temp:
            store_path = Path(temp) / "keys.json"
            store = ClientAPIKeyStore(store_path)
            key, secret = store.create(
                "ci", ["freeinference"], ["freeinference"],
                models=["code-fast"], providers=["freeinference"]
            )
            config = self.authenticated_config(
                permissions={"ci": ("traffic:use", "model:code-fast", "model:general", "provider:freeinference", "account:freeinference")},
                quotas={"ci": {"max_concurrent_requests": 4}},
            )
            config.production_environments = ("freeinference",)
            config.client_key_store_path = str(store_path)
            self.start_gateway(config)

            headers = {
                "Content-Type": "application/json",
                "Authorization": f"Bearer {secret}",
            }
            # Granted model "code-fast" succeeds:
            status, _, _ = self.request(
                "/v1/chat/completions", method="POST",
                body=b'{"model":"code-fast","messages":[]}',
                headers=headers,
            )
            self.assertEqual(status, 200)

            # Principal allows "general", but key restricts to "code-fast":
            status, _, payload = self.request(
                "/v1/chat/completions", method="POST",
                body=b'{"model":"general","messages":[]}',
                headers=headers,
            )
            self.assertEqual(status, 403)
            self.assertEqual(self.error_code(payload), "gateway_forbidden")


if __name__ == "__main__":
    unittest.main()
