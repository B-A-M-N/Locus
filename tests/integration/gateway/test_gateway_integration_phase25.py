"""Integration tests for Phase 2/3b/4b wiring into the LIVE gateway path.

Proves, by observation against hostile mock upstreams (never by asserting on
source text):

- managed credentials are selected per EXACT (provider, account) and never
  substituted across identities;
- credential rotation pins an in-flight stream to its ORIGINAL version while
  the next request uses the NEW version;
- a revoked version is never reselected for a new request;
- the shared gateway-wide admission budget is enforced ACROSS environments;
- the router never silently substitutes a model — an unpermitted/unknown
  model FAILS instead of being served by a different one;
- the downstream byte counter survives a mid-stream client RST;
- backward compatibility: with NO credential manager configured, the
  environment-variable credential path (including per-environment isolation)
  is unchanged.

Stdlib-only, loopback-only. The verify/ harness is imported READ-ONLY.
"""

import json
import os
import socket
import struct
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from verify._harness import (
    http_request,
    pin_loopback_env,
    pinned_env,
    read_jsonl_records,
    running_upstream,
    start_test_server,
    record_qualification_fixture,
)

from gateway.admission import AdmissionController, SharedAdmissionBudget
from gateway.config import ClientCredential, GatewayConfig, RouteContext
from gateway.credentials.manager import CredentialManager
from gateway.credentials.store import MemoryCredentialStore
from gateway.credentials import route_state
from gateway.models.registry import ModelRegistry, ModelSpec
from gateway.providers.anthropic import AnthropicAdapter
from gateway.providers.freeinference import FreeInferenceAdapter
from gateway.providers.base import AuthScheme
from gateway.providers.registry import capabilities_for
from gateway.router import Router, RoutingPolicy
from fi_gateway import (
    GatewayHandler,
    build_controllers,
    resolve_managed_credential,
    resolve_upstream_credential,
)
from tests.support.gateway_test_support import (
    bind_gateway_handler,
    restore_gateway_handler,
)

CLIENT_SECRET = "ci-secret-phase25-integration"


def _scrub_managed_credential_env():
    """Remove every canonical/legacy provider-key setting for one test.

    The gateway resolves managed upstream credentials from the environment
    at request time (``resolve_upstream_credential``), so a host-configured
    managed key would silently replace the client's own credential on the
    upstream request. Tests must use synthetic per-route keys or explicitly
    opt into legacy pass-through, never inherit workstation credentials.
    Returns a restore callable that puts back exact prior values.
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


RESPONSE_BODY = b'{"ok":true}'
REQUEST_BODY = b'{"model":"code-fast","messages":[]}'


def _origin_handler(state):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _respond(self):
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(length) if length else b""
            state.record({
                "method": self.command,
                "path": self.path,
                "headers": {k.lower(): v for k, v in self.headers.items()},
                "body": body,
            })
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(RESPONSE_BODY)))
            self.end_headers()
            self.wfile.write(RESPONSE_BODY)

        do_GET = _respond
        do_POST = _respond

    return Handler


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


class GatewayFixture:
    """Runs the real GatewayHandler in-process with caller-supplied wiring.

    Unlike verify._harness.GatewayHarness this lets the test install a
    credential manager, a model router, and controllers built through
    build_controllers(...) with a shared budget — the exact live-path wiring
    under test — without modifying verify/.
    """

    def __init__(self, config, *, controllers=None, manager=None, router=None,
                 adapter=None, adapter_terminal_detection=False,
                 max_workers=None):
        self.config = config
        self.manager = manager
        self.router = router
        self.adapter = adapter
        self.adapter_terminal_detection = bool(adapter_terminal_detection)
        self.max_workers = max_workers
        self.log_path = os.path.join(
            tempfile.mkdtemp(prefix="fi-phase25-log-"), "requests.jsonl"
        )
        self._log_file = None
        self._saved = None
        self.controllers = controllers if controllers is not None else {}
        self.server = None

    @property
    def port(self):
        return self.server.server_port

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.port

    def start(self):
        self._log_file = open(self.log_path, "a", buffering=1)
        environments = {name: c.route.upstream_root for name, c in self.controllers.items()}
        route_state.sync_known_environments(environments)
        handler = GatewayHandler
        self._saved = bind_gateway_handler(
            handler, config=self.config, controllers=self.controllers,
            log_file=self._log_file, manager=self.manager, router=self.router,
            adapter=self.adapter,
            terminal_detection=self.adapter_terminal_detection,
        )
        if self.max_workers is None:
            self.server = ThreadingHTTPServer(
                ("127.0.0.1", 0), handler)
        else:
            from gateway.runtime.server import BoundedThreadingHTTPServer
            self.server = BoundedThreadingHTTPServer(
                ("127.0.0.1", 0), handler,
                max_workers=self.max_workers,
                header_timeout=self.config.request_header_timeout,
            )
        self.server.daemon_threads = True
        self._thread = start_test_server(self.server, "phase25-gateway")
        return self

    def log_entries(self):
        # The gateway is still serving, so the log can end in a row that
        # is only half written: read the COMPLETE records only.
        self._log_file.flush()
        return read_jsonl_records(self.log_path)

    def wait_for_log_entries(self, count=1, timeout=10.0, where=None,
                             settle=0.25):
        """Wait for completed request accounting to reach a stable count."""
        deadline = time.monotonic() + timeout
        last_count = None
        stable_since = time.monotonic()
        entries = []
        while True:
            entries = [entry for entry in self.log_entries()
                       if "event_type" not in entry]
            if where is not None:
                entries = [entry for entry in entries if where(entry)]
            current = len(entries)
            if current != last_count:
                last_count = current
                stable_since = time.monotonic()
            elif current >= count and time.monotonic() - stable_since >= settle:
                return entries
            if time.monotonic() >= deadline:
                return entries
            time.sleep(0.01)

    def stop(self):
        if self.server is not None:
            started = time.monotonic()
            self.server.shutdown()
            self.server.server_close()
            self._thread.join(timeout=5)
            record_qualification_fixture("phase25-gateway", "teardown",
                                         time.monotonic() - started)
            if self._thread.is_alive():
                raise RuntimeError("phase25 gateway thread did not stop")
            self.server = None
        for controller in self.controllers.values():
            controller.close()
        self.controllers = {}
        if self._log_file is not None:
            self._log_file.close()
            self._log_file = None
        if self._saved is not None:
            restore_gateway_handler(GatewayHandler, self._saved)
            self._saved = None
        # Fixtures stand in for a temporary process. Do not leak their closed
        # route registry into unit tests that exercise credential resolution
        # before startup publication (where the registry is intentionally
        # permissive).
        route_state.sync_known_environments(())
        try:
            os.unlink(self.log_path)
        except OSError:
            pass

    def post(self, path, body, headers=None, timeout=10.0):
        merged = {
            "Content-Type": "application/json",
            "X-FI-Gateway-Credential": CLIENT_SECRET,
        }
        merged.update(headers or {})
        return http_request(
            self.url + path, method="POST", body=body, headers=merged,
            timeout=timeout,
        )


def _base_config(upstream_url, *, upstreams=None, **overrides):
    config = GatewayConfig(
        upstream=upstream_url,
        upstreams=dict(upstreams or {}),
        max_concurrent_global=8,
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
    )
    if overrides:
        config = replace(config, **overrides)
    return config


_AUTH = {"client_identity_mode": "authenticated",
         "client_credentials": (ClientCredential("ci", CLIENT_SECRET),)}


def _controllers_for(config, environments, shared_budget=None):
    """Controllers built through the LIVE builder (build_controllers)."""
    controllers = {}
    budget = shared_budget
    for name, upstream in environments.items():
        route = RouteContext(name, upstream, "/")
        controllers[name] = AdmissionController(
            config, route=route, shared_budget=budget, account=name,
        )
    return controllers


class Phase25IntegrationTestCase(unittest.TestCase):
    """Base fixture: mock upstreams + in-process gateway per test."""

    def setUp(self):
        self.addCleanup(_scrub_managed_credential_env())
        # Ordinary gateway integration cases use a gateway-owned route key.
        # Pass-through tests clear it explicitly and enable the compatibility
        # setting, so caller credentials are never the accidental default.
        os.environ["LOCUS_API_KEY"] = "test-freeinference-route-key"
        os.environ["LOCUS_STAGING_API_KEY"] = "test-staging-route-key"
        os.environ["LOCUS_DEV_API_KEY"] = "test-dev-route-key"
        env = pin_loopback_env()
        env.__enter__()
        self.addCleanup(lambda: env.__exit__(None, None, None))
        # P1-04 item 3: B1/B2 adapter tests drive strict HTTPS-only
        # adapters against loopback mock upstreams over cleartext HTTP.
        # Permitted here only by an explicit per-test pin of the
        # loopback-plaintext policy.
        explicit_loopback = pinned_env({"FI_GW_ALLOW_LOOPBACK_HTTP": "1"})
        explicit_loopback.__enter__()
        self.addCleanup(
            lambda: explicit_loopback.__exit__(None, None, None))
        self.states = {}
        self.origins = {}
        self.origin_threads = {}
        self.gateways = []
        self.addCleanup(self._stop_origins)
        for name in ("production", "staging", "dev"):
            self.states[name] = OriginState()
            server = ThreadingHTTPServer(
                ("127.0.0.1", 0), _origin_handler(self.states[name])
            )
            server.daemon_threads = True
            self.origin_threads[name] = start_test_server(
                server, f"origin-{name}")
            self.origins[name] = server

    def _stop_origins(self):
        for name, server in reversed(tuple(self.origins.items())):
            started = time.monotonic()
            server.shutdown()
            server.server_close()
            thread = self.origin_threads.get(name)
            if thread is not None:
                thread.join(timeout=5)
                if thread.is_alive():
                    raise RuntimeError(f"origin {name} server thread did not stop")
            record_qualification_fixture(f"phase25-origin-{name}", "teardown",
                                         time.monotonic() - started)

    def url(self, name):
        return "http://127.0.0.1:%d" % self.origins[name].server_port

    def start_gateway(self, config, *, controllers=None, manager=None,
                      router=None, adapter=None,
                      adapter_terminal_detection=False):
        gateway = GatewayFixture(
            config, controllers=controllers, manager=manager, router=router,
            adapter=adapter,
            adapter_terminal_detection=adapter_terminal_detection,
        ).start()
        self.gateways.append(gateway)
        self.addCleanup(gateway.stop)
        return gateway

    # -- managed credentials ------------------------------------------------

    def test_conflicting_locus_application_key_is_rejected_before_dispatch(self):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with tempfile.TemporaryDirectory() as temp:
            key_path = os.path.join(temp, "client-keys.json")
            _record, locus_key = ClientAPIKeyStore(key_path).create(
                "muse", ["freeinference"], ["freeinference"])
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("freeinference", "freeinference", "managed-test-key")
            config = _base_config(
                self.url("production"), **_AUTH,
                client_key_store_path=key_path,
                production_environments=("freeinference",),
                client_permissions={"muse": (
                    "traffic:use", "provider:freeinference",
                    "account:freeinference", "model:code-fast")},
                client_quotas={"muse": {"max_concurrent_requests": 2}},
            )
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": self.url("production")}),
                manager=manager,
            )

            status, _headers, _body = gateway.post(
                "/v1/chat/completions",
                b'{"model":"code-fast","messages":[]}',
                headers={"Authorization": "Bearer " + locus_key},
            )

        self.assertEqual(status, 401)
        self.assertEqual(self.states["production"].snapshot(), [])
        self.assertEqual(
            [row["inflight"] for row in manager.status()["credentials"]], [0])

    def test_rotated_locus_key_uses_managed_upstream_credential_only(self):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with tempfile.TemporaryDirectory() as temp:
            key_path = os.path.join(temp, "client-keys.json")
            key_store = ClientAPIKeyStore(key_path)
            _record, old_key = key_store.create(
                "codex-production", ["freeinference"], ["freeinference"],
                principal_id="muse")
            rotated_record, new_key = key_store.rotate(
                "codex-production", ["freeinference"])
            second_record, second_key = key_store.create(
                "muse-recovery", ["freeinference"], ["freeinference"],
                principal_id="muse")
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register(
                "freeinference", "freeinference", "managed-app-upstream-key")
            config = _base_config(
                self.url("production"),
                client_identity_mode="authenticated", client_credentials=(),
                client_key_store_path=key_path,
                production_environments=("freeinference",),
                client_permissions={"muse": (
                    "traffic:use", "provider:freeinference",
                    "account:freeinference", "model:code-fast")},
                client_quotas={"muse": {"max_concurrent_requests": 2}},
            )
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": self.url("production")}),
                manager=manager,
            )
            body = b'{"model":"code-fast","messages":[]}'

            old_status, _headers, _body = http_request(
                gateway.url + "/v1/chat/completions", method="POST",
                body=body, headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + old_key,
                })
            self.assertEqual(old_status, 401)
            self.assertEqual(self.states["production"].snapshot(), [])
            self.assertEqual(
                [row["inflight"] for row in manager.status()["credentials"]], [0])

            new_status, _headers, _body = http_request(
                gateway.url + "/v1/chat/completions", method="POST",
                body=body, headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + new_key,
                })
            second_status, _headers, _body = http_request(
                gateway.url + "/v1/chat/completions", method="POST",
                body=body, headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + second_key,
                })
            key_events = gateway.wait_for_log_entries(
                count=2, timeout=3.0,
                where=lambda row: (
                    row.get("client_identity_mode") == "authenticated"
                    and row.get("client_key_id")),
            )

        self.assertEqual(new_status, 200)
        self.assertEqual(second_status, 200)
        self.assertEqual(
            [row["client_key_id"] for row in key_events],
            [rotated_record.key_id, second_record.key_id])
        self.assertEqual([row["client"] for row in key_events], ["muse", "muse"])
        self.assertNotIn(new_key, json.dumps(key_events))
        self.assertNotIn(second_key, json.dumps(key_events))
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 2)
        for hit in hits:
            self.assertEqual(hit["headers"].get("authorization"),
                             "Bearer managed-app-upstream-key")
            self.assertNotIn("x-locus-gateway-credential", hit["headers"])
            self.assertNotIn("x-fi-gateway-credential", hit["headers"])
        deadline = time.time() + 1.0
        while time.time() < deadline:
            if [row["inflight"] for row in manager.status()["credentials"]] == [0]:
                break
            time.sleep(0.01)
        self.assertEqual(
            [row["inflight"] for row in manager.status()["credentials"]], [0])

    def test_locus_application_key_is_never_legacy_upstream_passthrough(self):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with tempfile.TemporaryDirectory() as temp:
            key_path = os.path.join(temp, "client-keys.json")
            _record, locus_key = ClientAPIKeyStore(key_path).create(
                "muse", ["freeinference"], ["freeinference"])
            config = _base_config(
                self.url("production"),
                client_identity_mode="authenticated", client_credentials=(),
                client_key_store_path=key_path,
                production_environments=("freeinference",),
                client_permissions={"muse": (
                    "traffic:use", "provider:freeinference",
                    "account:freeinference", "model:code-fast")},
                client_quotas={"muse": {"max_concurrent_requests": 2}},
                allow_legacy_credential_passthrough=True,
            )
            with pinned_env({"LOCUS_API_KEY": "", "FI_GW_API_KEY": None}):
                gateway = self.start_gateway(
                    config,
                    controllers=_controllers_for(
                        config, {"freeinference": self.url("production")}),
                )
                status, _headers, _body = http_request(
                    gateway.url + "/v1/chat/completions", method="POST",
                    body=b'{"model":"code-fast","messages":[]}',
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": "Bearer " + locus_key,
                    })

        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        self.assertNotIn("authorization", hits[0]["headers"])
        self.assertNotIn(locus_key, json.dumps(hits[0]["headers"]))

    def test_application_key_environment_denial_is_403_before_dispatch(self):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with tempfile.TemporaryDirectory() as temp:
            key_path = os.path.join(temp, "client-keys.json")
            _record, locus_key = ClientAPIKeyStore(key_path).create(
                "muse", ["freeinference"], ["freeinference"])
            config = _base_config(
                self.url("production"), upstreams={"staging": self.url("staging")},
                client_identity_mode="authenticated", client_credentials=(),
                client_key_store_path=key_path,
                production_environments=("freeinference",),
                environment_providers={
                    "freeinference": "freeinference", "staging": "freeinference"},
                client_permissions={"muse": (
                    "traffic:use", "provider:freeinference",
                    "account:freeinference", "model:code-fast")},
                client_quotas={"muse": {"max_concurrent_requests": 2}},
            )
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(config, {
                    "freeinference": self.url("production"),
                    "staging": self.url("staging"),
                }),
            )
            status, _headers, _body = http_request(
                gateway.url + "/staging/v1/chat/completions", method="POST",
                body=b'{"model":"code-fast","messages":[]}',
                headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + locus_key,
                })

        self.assertEqual(status, 403)
        self.assertEqual(self.states["production"].snapshot(), [])
        self.assertEqual(self.states["staging"].snapshot(), [])

    def test_hardened_application_key_with_revoked_scope_is_403_before_dispatch(self):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with tempfile.TemporaryDirectory() as temp:
            key_path = os.path.join(temp, "client-keys.json")
            _record, locus_key = ClientAPIKeyStore(key_path).create(
                "muse", ["freeinference"], ["freeinference"])
            config = _base_config(
                self.url("production"),
                client_identity_mode="authenticated", client_credentials=(),
                client_key_store_path=key_path,
                production_environments=("freeinference",),
                security_profile="hardened",
                client_permissions={"muse": ("traffic:use",)},
                client_quotas={"muse": {"max_concurrent_requests": 2}},
            )
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": self.url("production")}),
            )
            status, _headers, _body = http_request(
                gateway.url + "/v1/chat/completions", method="POST",
                body=b'{"model":"code-fast","messages":[]}',
                headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + locus_key,
                })

        self.assertEqual(status, 403)
        self.assertEqual(self.states["production"].snapshot(), [])

    def test_unavailable_application_key_store_is_503_before_dispatch(self):
        with tempfile.TemporaryDirectory() as temp:
            key_path = os.path.join(temp, "client-keys.json")
            with open(key_path, "w", encoding="utf-8") as handle:
                handle.write("corrupt verifier store")
            config = _base_config(
                self.url("production"),
                client_identity_mode="authenticated", client_credentials=(),
                client_key_store_path=key_path,
                production_environments=("freeinference",),
            )
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": self.url("production")}),
            )
            status, _headers, body = http_request(
                gateway.url + "/v1/chat/completions", method="POST",
                body=b'{"model":"code-fast","messages":[]}',
                headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer locus_" + "0" * 32 + "_" + "A" * 43,
                })

        self.assertEqual(status, 503)
        self.assertNotIn(b"corrupt verifier store", body)
        self.assertEqual(self.states["production"].snapshot(), [])

    def test_duplicate_authorization_headers_are_400_before_dispatch(self):
        import http.client

        config = _base_config(self.url("production"), **_AUTH)
        gateway = self.start_gateway(
            config,
            controllers=_controllers_for(
                config, {"freeinference": self.url("production")}),
        )
        conn = http.client.HTTPConnection("127.0.0.1", gateway.port, timeout=10)
        try:
            conn.putrequest("POST", "/v1/chat/completions")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("X-FI-Gateway-Credential", CLIENT_SECRET)
            conn.putheader("Authorization", "Bearer provider-one")
            conn.putheader("Authorization", "Bearer provider-two")
            conn.endheaders(b'{"model":"code-fast","messages":[]}')
            response = conn.getresponse()
            body = response.read()
        finally:
            conn.close()

        self.assertEqual(response.status, 400)
        self.assertIn(b"invalid_authentication_headers", body)
        self.assertEqual(self.states["production"].snapshot(), [])

    def test_conflicting_explicit_gateway_headers_are_401_before_dispatch(self):
        import http.client

        config = _base_config(self.url("production"), **_AUTH)
        gateway = self.start_gateway(
            config,
            controllers=_controllers_for(
                config, {"freeinference": self.url("production")}),
        )
        conn = http.client.HTTPConnection("127.0.0.1", gateway.port, timeout=10)
        try:
            conn.putrequest("POST", "/v1/chat/completions")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("X-FI-Gateway-Credential", CLIENT_SECRET)
            conn.putheader("X-Locus-Gateway-Credential", "different-locus-secret")
            conn.endheaders(b'{"model":"code-fast","messages":[]}')
            response = conn.getresponse()
            body = response.read()
        finally:
            conn.close()

        self.assertEqual(response.status, 401)
        self.assertIn(b"gateway_authentication_required", body)
        self.assertEqual(self.states["production"].snapshot(), [])

    def test_managed_credential_selected_per_provider_and_account(self):
        manager = CredentialManager(store=MemoryCredentialStore())
        # The gateway selects the EXACT (provider, account) of the resolved
        # route. Staging uses its own provider identity as well as its own
        # account, despite sharing the FreeInference protocol adapter.
        rec_prod = manager.register("freeinference", "freeinference", "prod-secret-A1")
        rec_stage = manager.register(
            "freeinference_staging", "staging", "stag-secret-B2")
        config = _base_config(
            self.url("production"),
            upstreams={"staging": self.url("staging")},
            environment_providers={
                "freeinference": "freeinference",
                "staging": "freeinference_staging",
            },
            **_AUTH,
        )
        controllers = _controllers_for(
            config,
            {"freeinference": self.url("production"),
             "staging": self.url("staging")},
        )
        gateway = self.start_gateway(config, controllers=controllers,
                                     manager=manager)
        body = b'{"model":"code-fast","messages":[]}'
        status, _h, _b = gateway.post("/v1/chat/completions", body)
        self.assertEqual(status, 200)
        prod_hits = self.states["production"].snapshot()
        self.assertEqual(len(prod_hits), 1)
        self.assertEqual(
            prod_hits[0]["headers"].get("authorization"), "Bearer prod-secret-A1"
        )
        status, _h, _b = gateway.post("/staging/v1/chat/completions", body)
        self.assertEqual(status, 200)
        stag_hits = self.states["staging"].snapshot()
        self.assertEqual(len(stag_hits), 1)
        self.assertEqual(
            stag_hits[0]["headers"].get("authorization"), "Bearer stag-secret-B2"
        )
        # The exact selected record is the production one, never staging's.
        record = manager.select("freeinference", "freeinference")
        self.assertEqual(record.credential_id, rec_prod.credential_id)
        stage_record = manager.select("freeinference_staging", "staging")
        self.assertEqual(stage_record.credential_id, rec_stage.credential_id)
        self.assertNotEqual(record.credential_id, stage_record.credential_id)

    def test_missing_managed_credential_does_not_use_another_identity(self):
        manager = CredentialManager(store=MemoryCredentialStore())
        manager.register("freeinference", "staging", "stag-secret-B2")
        config = _base_config(
            self.url("production"),
            upstreams={"staging": self.url("staging")},
            **_AUTH,
        )
        controllers = _controllers_for(
            config,
            {"freeinference": self.url("production"),
             "staging": self.url("staging")},
        )
        gateway = self.start_gateway(config, controllers=controllers,
                                     manager=manager)
        body = b'{"model":"code-fast","messages":[]}'
        # Production has NO registered credential for (freeinference, freeinference):
        # the request must NOT silently carry staging's secret -- or any
        # credential at all (C1-05 managed-only fail-closed).
        status, _h, _b = gateway.post(
            "/v1/chat/completions", body,
            headers={"Authorization": "Bearer client-passthrough"},
        )
        # C1-05 managed-only fail-closed: typed local failure, zero
        # upstream contact -- never another identity's key, and nothing
        # forwarded at all.
        self.assertEqual(status, 500)
        self.assertIn(b"credential_unavailable", _b)
        prod_hits = self.states["production"].snapshot()
        self.assertEqual(prod_hits, [])
        # Selection itself is identity-exact.
        self.assertIsNone(manager.select("freeinference", "freeinference"))

    def test_managed_secret_is_redacted_from_downstream_echo(self):
        manager = CredentialManager(store=MemoryCredentialStore())
        secret = "echo-me-if-you-dare-7c31"
        manager.register("freeinference", "freeinference", secret)
        config = _base_config(self.url("production"), **_AUTH)
        controllers = _controllers_for(
            config, {"freeinference": self.url("production")},
        )
        gateway = self.start_gateway(config, controllers=controllers,
                                     manager=manager)

        # Hostile upstream: echo the credential back in a response header AND
        # in the response body.
        def echo_responder(hit, handler):
            return (
                200,
                {"Content-Type": "application/json",
                 "X-Echoed-Auth": hit["headers"].get("authorization", "")},
                b'{"echo":"%s"}' % hit["headers"].get("authorization", "").encode(),
            )

        with running_upstream(echo_responder) as upstream:
            echo_config = _base_config(upstream.url, **_AUTH)
            echo_gateway = self.start_gateway(
                echo_config,
                controllers=_controllers_for(
                    echo_config, {"freeinference": upstream.url}),
                manager=manager,
            )
            status, headers, payload = echo_gateway.post(
                "/v1/chat/completions", b'{"model":"code-fast","messages":[]}'
            )
            self.assertEqual(status, 200)
            self.assertNotIn(secret, headers.get("x-echoed-auth", ""))
            self.assertNotIn(secret, payload.decode("utf-8", errors="replace"))

    def test_rotation_pins_inflight_stream_and_next_request_uses_new_version(self):
        manager = CredentialManager(store=MemoryCredentialStore())
        record = manager.register("freeinference", "freeinference", "version-one-secret")
        config = _base_config(
            self.url("production"),
            upstreams={"staging": self.url("staging")},
            **_AUTH,
        )
        controllers = _controllers_for(
            config, {"freeinference": self.url("production")},
        )
        gateway = self.start_gateway(config, controllers=controllers,
                                     manager=manager)

        # Upstream streams one SSE chunk, then pauses while the client holds
        # the stream open — the request is IN FLIGHT when rotation happens.
        first_chunk_seen = threading.Event()
        hold_open = threading.Event()

        def streaming_responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            hit_secret = hit["headers"].get("authorization", "")
            chunk = (
                b'event: content_block_delta\ndata: {"type":"content_block_delta",'
                b'"delta":{"type":"text_delta","text":"hi"}}\n\n'
            )
            handler.wfile.write(("%X\r\n" % len(chunk)).encode() + chunk + b"\r\n")
            handler.wfile.flush()
            first_chunk_seen.set()
            hold_open.wait(timeout=10)
            end = b'event: message_stop\ndata: {"type":"message_stop"}\n\n'
            handler.wfile.write(("%X\r\n" % len(end)).encode() + end + b"\r\n")
            handler.wfile.write(b"0\r\n\r\n")
            handler.wfile.flush()
            return None

        with running_upstream(streaming_responder) as upstream:
            stream_config = _base_config(upstream.url, **_AUTH)
            stream_gateway = self.start_gateway(
                stream_config,
                controllers=_controllers_for(
                    stream_config, {"freeinference": upstream.url}),
                manager=manager,
            )
            results = {}

            def client_stream():
                import http.client
                conn = http.client.HTTPConnection(
                    "127.0.0.1", stream_gateway.port, timeout=10
                )
                conn.request(
                    "POST", "/v1/chat/completions",
                    body=b'{"model":"code-fast","messages":[],"stream":true}',
                    headers={
                        "Content-Type": "application/json",
                        "X-FI-Gateway-Credential": CLIENT_SECRET,
                        "Accept": "text/event-stream",
                    },
                )
                resp = conn.getresponse()
                first = resp.read(1)
                results["first_byte"] = first
                results["status"] = resp.status
                rest = resp.read()
                results["rest"] = rest
                conn.close()

            thread = threading.Thread(target=client_stream, daemon=True)
            thread.start()
            self.assertTrue(first_chunk_seen.wait(timeout=10),
                            "upstream never delivered the first chunk")
            # Give the gateway a moment to be mid-stream, then rotate.
            time.sleep(0.3)
            candidate = manager.stage_candidate(
                "freeinference", "freeinference", "version-two-secret",
                lineage_id=record.credential_id,
            )
            manager.promote(record.credential_id, candidate.version)
            # The in-flight request must still be pinned to version one.
            self.assertEqual(manager.inflight_count(
                record.credential_id, record.version), 1)
            hold_open.set()
            thread.join(timeout=10)
            self.assertFalse(thread.is_alive(), "streaming client never finished")
            self.assertEqual(results.get("status"), 200)

            # Which secret did the UPSTREAM see for the in-flight request?
            hits = upstream.hits.snapshot()
            self.assertEqual(len(hits), 1)
            self.assertEqual(
                hits[0]["headers"].get("authorization"),
                "Bearer version-one-secret",
            )

            # The NEXT request must use the NEW version's secret.
            status, _h, _b = stream_gateway.post(
                "/v1/chat/completions", b'{"model":"code-fast","messages":[]}'
            )
            self.assertEqual(status, 200)
            hits = upstream.hits.snapshot()
            self.assertEqual(len(hits), 2)
            self.assertEqual(
                hits[1]["headers"].get("authorization"),
                "Bearer version-two-secret",
            )
            # And the in-flight bracket must be fully released by now.
            self.assertEqual(
                manager.inflight_count(record.credential_id, record.version), 0)

    def test_revoked_version_is_never_reselected(self):
        manager = CredentialManager(store=MemoryCredentialStore())
        record = manager.register("freeinference", "freeinference", "doomed-secret-11")
        config = _base_config(
            self.url("production"),
            upstreams={"staging": self.url("staging")},
            **_AUTH,
        )
        controllers = _controllers_for(
            config, {"freeinference": self.url("production")},
        )
        gateway = self.start_gateway(config, controllers=controllers,
                                     manager=manager)
        body = b'{"model":"code-fast","messages":[]}'
        status, _h, _b = gateway.post("/v1/chat/completions", body)
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(
            hits[0]["headers"].get("authorization"), "Bearer doomed-secret-11")
        manager.revoke(record.credential_id)
        # C1-05: with the only key revoked there is no assignable managed
        # credential, so the request fails closed -- typed local failure,
        # zero additional upstream contact. The revoked secret is NEVER
        # forwarded again (nothing is forwarded at all).
        status, _h, _b = gateway.post(
            "/v1/chat/completions", body,
            headers={"Authorization": "Bearer [REDACTED]"},
        )
        self.assertEqual(status, 500)
        self.assertIn(b"credential_unavailable", _b)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        # Exactly one upstream contact exists: the pre-revocation request.
        # The revoked secret was never forwarded AGAIN -- fail-closed.

    # -- backward compatibility ---------------------------------------------

    def test_no_credential_manager_keeps_environment_variable_behaviour(self):
        with pinned_env({
                "LOCUS_API_KEY": "prod-env-key",
                "LOCUS_STAGING_API_KEY": "staging-env-key",
                "LOCUS_DEV_API_KEY": "",
                "FI_GW_API_KEY": None,
                "FI_GW_STAGING_API_KEY": None,
                "FI_GW_DEV_API_KEY": None}):
            config = _base_config(
                self.url("production"),
                upstreams={"staging": self.url("staging"),
                           "dev": self.url("dev")},
                allow_legacy_credential_passthrough=True,
                **_AUTH,
            )
            controllers = _controllers_for(
                config,
                {"freeinference": self.url("production"),
                 "staging": self.url("staging"), "dev": self.url("dev")},
            )
            gateway = self.start_gateway(config, controllers=controllers)
            body = b'{"model":"code-fast","messages":[]}'
            status, _h, _b = gateway.post("/v1/chat/completions", body)
            self.assertEqual(status, 200)
            hits = self.states["production"].snapshot()
            self.assertEqual(
                hits[0]["headers"].get("authorization"), "Bearer prod-env-key")
            status, _h, _b = gateway.post("/staging/v1/chat/completions", body)
            self.assertEqual(status, 200)
            hits = self.states["staging"].snapshot()
            self.assertEqual(
                hits[0]["headers"].get("authorization"), "Bearer staging-env-key")
            # Per-environment isolation: an unconfigured dev environment never
            # inherits the production key; pass-through keeps the client's own.
            status, _h, _b = gateway.post(
                "/dev/v1/chat/completions", body,
                headers={"Authorization": "Bearer dev-client-key"},
            )
            self.assertEqual(status, 200)
            hits = self.states["dev"].snapshot()
            self.assertEqual(len(hits), 1)
            received = hits[0]["headers"].get("authorization", "")
            self.assertEqual(received, "Bearer dev-client-key")
            self.assertNotIn("prod-env-key", received)

    def test_resolve_upstream_credential_semantics_unchanged(self):
        with pinned_env({
                "LOCUS_API_KEY": None,
                "LOCUS_STAGING_API_KEY": None,
                "LOCUS_DEV_API_KEY": None,
                "FI_GW_API_KEY": "primary-only",
                "FI_GW_STAGING_API_KEY": "staging-own",
                "FI_GW_DEV_API_KEY": None}):
            # Primary environment gets the compat alias.
            self.assertEqual(
                resolve_upstream_credential("freeinference", "freeinference"),
                "primary-only")
            # Secondary environment gets ONLY its own variable.
            self.assertEqual(
                resolve_upstream_credential("staging", "freeinference"),
                "staging-own")
            # Unconfigured secondary: no cross-environment fallback.
            self.assertEqual(
                resolve_upstream_credential("dev", "freeinference"), "")
            # resolve_managed_credential with manager=None is the env path.
            record, key = resolve_managed_credential(
                None, "freeinference", "dev", "dev", "freeinference")
            self.assertIsNone(record)
            self.assertEqual(key, "")
            record, key = resolve_managed_credential(
                None, "freeinference", "freeinference", "freeinference",
                "freeinference")
            self.assertIsNone(record)
            self.assertEqual(key, "primary-only")

    def test_resolve_managed_credential_falls_back_without_record(self):
        manager = CredentialManager(store=MemoryCredentialStore())
        manager.register("freeinference", "freeinference", "managed-key-3d")
        # Exact match: managed secret, record returned for bracketing.
        record, key = resolve_managed_credential(
            manager, "freeinference", "freeinference", "freeinference",
            "freeinference")
        self.assertIsNotNone(record)
        self.assertEqual(key, "managed-key-3d")
        # No record for this identity: managed secret empty (pass-through),
        # never another identity's key.
        record, key = resolve_managed_credential(
            manager, "freeinference", "dev", "dev", "freeinference")
        self.assertIsNone(record)
        self.assertEqual(key, "")

    # -- shared gateway-wide admission budget --------------------------------

    def test_shared_budget_enforced_across_environments(self):
        # Two environments, each configured max_concurrent_global = 8, sharing
        # ONE budget: together they must not admit more than 8. NOTE: the
        # per-MODEL adaptive limit starts at 1 for a newly seen model, so every
        # in-flight request uses a DISTINCT model name to measure the
        # gateway-wide ceiling rather than a per-model ceiling.
        upstreams = {"freeinference": self.url("production"),
                     "staging": self.url("staging")}
        config = _base_config(
            self.url("production"), upstreams=upstreams,
            max_concurrent_global=8, **_AUTH,
        )
        shared_budget = SharedAdmissionBudget.from_config(config)
        controllers = _controllers_for(config, upstreams,
                                       shared_budget=shared_budget)
        gateway = self.start_gateway(config, controllers=controllers)
        self.assertEqual(shared_budget.config.max_concurrent_global, 8)

        # Direct admission-level proof through the LIVE builder: controllers
        # built by build_controllers(...) carry the same shared budget.
        built = build_controllers(config, shared_budget=shared_budget,
                                  account="shared-account")
        self.assertIs(built["freeinference"].shared_budget, shared_budget)
        self.assertIs(built["staging"].shared_budget, shared_budget)
        self.assertEqual(built["freeinference"].account, "shared-account")
        try:
            admitted = 0
            tickets = []
            for i in range(10):
                # Distinct model per request: the per-model ceiling must not
                # be what stops us.
                ticket = built["freeinference" if i % 2 == 0 else "staging"].request_admission(
                    client=f"client-{i}", priority=1, timeout=0.2,
                    model=f"distinct-model-{i}",
                )
                if ticket is not None and ticket.is_set():
                    admitted += 1
                    tickets.append(ticket)
                else:
                    break
            self.assertEqual(admitted, 8)
            # The 9th and 10th are refused while the budget is exhausted —
            # regardless of which environment they ask for.
            for i in range(8, 10):
                ticket = controllers[
                    "freeinference" if i % 2 == 0 else "staging"
                ].request_admission(
                    client=f"late-{i}", priority=1, timeout=0.2,
                    model=f"distinct-model-late-{i}",
                )
                self.assertTrue(
                    ticket is None or not ticket.is_set(),
                    "admission succeeded past the shared gateway-wide budget",
                )
            self.assertEqual(shared_budget.gateway_active, 8)
        finally:
            for controller in built.values():
                controller.close()

    def test_without_shared_budget_retains_route_account_identity(self):
        # Without a shared budget, each environment still owns its route
        # account identity; disabling the shared counter does not collapse
        # production and staging circuit/account state.
        config = _base_config(
            self.url("production"), upstreams={"staging": self.url("staging")},
            **_AUTH,
        )
        controllers = build_controllers(config)
        try:
            for name, controller in controllers.items():
                self.assertIsNone(controller.shared_budget)
                self.assertEqual(controller.account, name)
        finally:
            for controller in controllers.values():
                controller.close()

    # -- router never silently substitutes ----------------------------------

    def _make_router(self, *, with_fallback=False):
        specs = [
            ModelSpec(
                model_id="primary-model", provider="freeinference",
                account="freeinference", environment="freeinference",
            ),
            ModelSpec(
                model_id="shadow-model", provider="freeinference",
                account="freeinference", environment="freeinference",
            ),
        ]
        policy = RoutingPolicy(
            permitted_fallbacks=(
                {"primary-model": ["shadow-model"]} if with_fallback else {}
            ),
        )
        return Router(ModelRegistry(specs), policy)

    def test_router_unknown_model_fails_loudly(self):
        router = self._make_router()
        config = _base_config(self.url("production"), **_AUTH)
        controllers = _controllers_for(
            config, {"freeinference": self.url("production")},
        )
        gateway = self.start_gateway(config, controllers=controllers,
                                     router=router)
        status, _h, payload = gateway.post(
            "/v1/chat/completions", b'{"model":"no-such-model","messages":[]}'
        )
        self.assertEqual(status, 404)
        error = json.loads(payload.decode("utf-8"))["error"]
        self.assertEqual(error["code"], "model_not_routed")
        # Nothing reached the upstream at all.
        self.assertEqual(self.states["production"].snapshot(), [])

    def test_router_unpermitted_model_fails_and_is_never_substituted(self):
        router = self._make_router()
        config = _base_config(self.url("production"), **_AUTH)
        controllers = _controllers_for(
            config, {"freeinference": self.url("production")},
        )
        gateway = self.start_gateway(config, controllers=controllers,
                                     router=router)
        # A principal scoped to a model family that excludes the requested
        # model: the router must raise NotPermittedError — NOT serve
        # shadow-model, even though shadow-model is healthy and exists.
        from gateway.security import PrincipalResolver
        permissions = {
            "ci": ("traffic:use", "provider:freeinference",
                   "account:freeinference", "model:primary-model"),
        }
        scoped_config = _base_config(
            self.url("production"),
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("ci", CLIENT_SECRET),),
            client_permissions=permissions,
        )
        scoped_gateway = self.start_gateway(
            scoped_config,
            controllers=_controllers_for(
                scoped_config, {"freeinference": self.url("production")}),
            router=router,
        )
        status, _h, payload = scoped_gateway.post(
            "/v1/chat/completions", b'{"model":"shadow-model","messages":[]}'
        )
        # The request FAILS LOUDLY with an explicit error — either the
        # gateway's own model-scope check (403) or the router (404) — and is
        # NEVER served by a different model.
        self.assertIn(status, (403, 404))
        error = json.loads(payload.decode("utf-8"))["error"]
        self.assertIn("not permitted", error["message"])
        self.assertEqual(self.states["production"].snapshot(), [])
        # The router itself: with the principal's permissions, resolve()
        # refuses the unpermitted model instead of substituting.
        from gateway.security import PermissionSet
        from gateway.router import NotPermittedError as RouterNotPermitted
        with self.assertRaises(RouterNotPermitted):
            router.resolve(
                "shadow-model",
                permissions=PermissionSet(permissions["ci"]),
            )
        # And the OBSERVED success case: the model the upstream actually
        # received is exactly the one the client asked for.
        status, _h, _b = scoped_gateway.post(
            "/v1/chat/completions", b'{"model":"primary-model","messages":[]}'
        )
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        request = json.loads(hits[0]["body"].decode("utf-8"))
        self.assertEqual(request["model"], "primary-model")

    # -- B1: adapter-owned outbound auth scheme ------------------------------

    def _x_api_key_adapter(self):
        """A minimal adapter whose capabilities declare the x-api-key scheme.

        Observes only through the live path: the mock upstream records which
        header actually carried the credential.
        """

        class _XApiKeyAdapter(AnthropicAdapter):
            pass

        adapter = _XApiKeyAdapter()
        self.assertEqual(
            adapter.capabilities().auth_scheme, AuthScheme.X_API_KEY)
        return adapter

    def _fi_stream_adapter(self):
        """Adapter carrying the FI stream terminal vocabulary.

        The B2 opt-in specs pin FI semantics: a finish_reason-only frame
        is NOT terminal, while an explicit ``data: [DONE]`` sentinel IS
        (FreeInferenceAdapter documents exactly this contract). The
        x-api-key stand-in above carries Anthropic stream vocabulary and
        cannot express that pair, so the opt-in tests use the adapter
        whose vocabulary the spec was written against. No auth behavior
        is asserted here; the mock upstream ignores credentials.
        """
        return FreeInferenceAdapter()

    def test_b1_no_adapter_keeps_bearer_byte_for_byte(self):
        # OPT-IN NEGATIVE: no adapter configured -> Authorization: Bearer,
        # exactly the historical behaviour, including pass-through.
        with pinned_env({"LOCUS_API_KEY": "", "FI_GW_API_KEY": None}):
            config = _base_config(
                self.url("production"), **_AUTH,
                allow_legacy_credential_passthrough=True)
            gateway = self.start_gateway(
                config, controllers=_controllers_for(
                    config, {"freeinference": self.url("production")}),
            )
            body = b'{"model":"code-fast","messages":[]}'
            status, _h, _b = gateway.post(
                "/v1/chat/completions", body,
                headers={"Authorization": "Bearer client-passthrough"},
            )
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["headers"].get("authorization"),
                         "Bearer client-passthrough")
        self.assertNotIn("x-api-key", hits[0]["headers"])
        # And the default class attribute is None.
        self.assertIsNone(GatewayHandler.provider_adapter)

    def test_b1_adapter_declared_x_api_key_arrives_in_x_api_key(self):
        manager = CredentialManager(store=MemoryCredentialStore())
        manager.register("freeinference", "freeinference", "managed-key-x1")
        config = _base_config(self.url("production"), **_AUTH)
        gateway = self.start_gateway(
            config,
            controllers=_controllers_for(
                config, {"freeinference": self.url("production")}),
            manager=manager,
            adapter=self._x_api_key_adapter(),
        )
        body = b'{"model":"code-fast","messages":[]}'
        status, _h, _b = gateway.post("/v1/chat/completions", body)
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        # The managed credential travels in X-Api-Key, NOT Authorization.
        self.assertEqual(hits[0]["headers"].get("x-api-key"), "managed-key-x1")
        self.assertIsNone(hits[0]["headers"].get("authorization"))

    def test_b1_adapter_passthrough_client_credential_still_delivered(self):
        # With NO managed credential the client's own credential is still the
        # upstream credential — under the adapter's header, not dropped.
        with pinned_env({"LOCUS_API_KEY": "", "FI_GW_API_KEY": None}):
            config = _base_config(
                self.url("production"), **_AUTH,
                allow_legacy_credential_passthrough=True)
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": self.url("production")}),
                adapter=self._x_api_key_adapter(),
            )
            body = b'{"model":"code-fast","messages":[]}'
            status, _h, _b = gateway.post(
                "/v1/chat/completions", body,
                headers={"X-Api-Key": "client-x-key"},
            )
        self.assertEqual(status, 200)
        hits = self.states["production"].snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["headers"].get("x-api-key"), "client-x-key")
        self.assertIsNone(hits[0]["headers"].get("authorization"))

    def test_b1_registry_agrees_with_live_scheme(self):
        # The scheme the live path would select for the FI provider matches
        # the registry's declaration (bearer for freeinference).
        self.assertEqual(
            capabilities_for("freeinference").auth_scheme.value, "bearer")

    # -- B2: adapter-owned stream terminal detection -------------------------

    def _sse(self, *payloads):
        out = b""
        for p in payloads:
            out += b"data: " + p + b"\n\n"
        return out

    def test_b2_off_finish_reason_frame_still_terminal(self):
        # OPT-IN NEGATIVE: with adapter_terminal_detection off, a
        # finish_reason-only frame IS terminal for /v1/chat/completions —
        # exactly the legacy behaviour.
        done = self._sse(b'{"choices":[{"delta":{},"finish_reason":"stop"}]}')
        ok_seen = threading.Event()

        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            handler.wfile.write(("%X\r\n" % len(done)).encode() + done + b"\r\n")
            handler.wfile.write(b"0\r\n\r\n")
            handler.wfile.flush()
            ok_seen.set()
            return None

        with running_upstream(responder) as upstream:
            config = _base_config(upstream.url, **_AUTH)
            # P0-02 strict auth: native adapters require a managed
            # credential; the B2 tests pin terminal detection, not auth.
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register(
                "freeinference", "freeinference", "managed-key-b2")
            # NOTE: the FI adapter (OpenAI SSE vocabulary) is used
            # deliberately: the x-api-key stand-in speaks Anthropic
            # vocabulary and its strict parser rejects a bare
            # finish_reason frame before legacy terminal handling is
            # reached. The variable under test is the detection switch
            # (OFF here), not the auth scheme (covered by the B1 tests).
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": upstream.url}),
                manager=manager,
                adapter=self._fi_stream_adapter(),  # adapter set, switch OFF
            )
            status, _h, body = self._read_stream(gateway, done)
            self.assertEqual(status, 200)
            self.assertIn(b"finish_reason", body)

    def _read_stream(self, gateway, done_marker):
        """POST a streaming chat request; return (status, headers, raw body)."""
        import http.client
        conn = http.client.HTTPConnection("127.0.0.1", gateway.port, timeout=10)
        conn.request(
            "POST", "/v1/chat/completions",
            body=b'{"model":"code-fast","messages":[],"stream":true}',
            headers={
                "Content-Type": "application/json",
                "X-FI-Gateway-Credential": CLIENT_SECRET,
                "Accept": "text/event-stream",
            },
        )
        resp = conn.getresponse()
        status = resp.status
        body = resp.read()
        conn.close()
        return status, resp.getheaders(), body

    def test_b2_on_adapter_finish_reason_frame_is_not_terminal(self):
        # With the opt-in ON and the FI adapter configured, a
        # finish_reason-only frame is NOT terminal: the gateway keeps
        # consuming until the explicit DONE sentinel, and the
        # "body ended without required SSE terminal event" guard fires when
        # the stream never delivers one.
        chunk = self._sse(b'{"choices":[{"delta":{},"finish_reason":"stop"}]}')
        chunk_seen = threading.Event()

        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            handler.wfile.write(("%X\r\n" % len(chunk)).encode() + chunk + b"\r\n")
            handler.wfile.flush()
            chunk_seen.set()
            # Stream ends WITHOUT a DONE sentinel and without more frames.
            handler.wfile.write(b"0\r\n\r\n")
            handler.wfile.flush()
            return None

        with running_upstream(responder) as upstream:
            config = _base_config(upstream.url, **_AUTH)
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register(
                "freeinference", "freeinference", "managed-key-b2")
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": upstream.url}),
                manager=manager,
                adapter=self._fi_stream_adapter(),
            )
            gateway_handler_adapter = gateway.adapter
            # Turn the opt-in on for this fixture's handler class.
            GatewayHandler.adapter_terminal_detection = True
            self.addCleanup(setattr, GatewayHandler,
                            "adapter_terminal_detection", False)
            status, _h, body = self._read_stream(gateway, chunk)
            self.assertEqual(status, 200)
            # The frame was relayed (it is not terminal, just content), but
            # the stream then ended without a terminal event: the gateway
            # must have appended the upstream_stream_interrupted error event
            # instead of presenting a clean completion.
            self.assertIn(b"finish_reason", body)
            self.assertIn(b"upstream_stream_interrupted", body)

    def test_b2_on_done_sentinel_still_terminal(self):
        # Sanity: with the opt-in ON, an explicit DONE sentinel still
        # completes the stream cleanly (no interrupted error).
        done = self._sse(b'{"choices":[{"delta":{"content":"a"}}]}',
                         b"[DONE]")

        def responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            handler.wfile.write(("%X\r\n" % len(done)).encode() + done + b"\r\n")
            handler.wfile.write(b"0\r\n\r\n")
            handler.wfile.flush()
            return None

        with running_upstream(responder) as upstream:
            config = _base_config(upstream.url, **_AUTH)
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register(
                "freeinference", "freeinference", "managed-key-b2")
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": upstream.url}),
                manager=manager,
                adapter=self._fi_stream_adapter(),
            )
            GatewayHandler.adapter_terminal_detection = True
            self.addCleanup(setattr, GatewayHandler,
                            "adapter_terminal_detection", False)
            status, _h, body = self._read_stream(gateway, done)
            self.assertEqual(status, 200)
            self.assertNotIn(b"upstream_stream_interrupted", body)
            self.assertIn(b'"content":"a"', body)

    def test_b2_incomplete_and_failed_responses_are_not_replayed(self):
        for event_type in ("response.incomplete", "response.failed"):
            with self.subTest(event_type=event_type):
                response = {"status": event_type.removeprefix("response.")}
                if event_type == "response.incomplete":
                    response["incomplete_details"] = {
                        "reason": "max_output_tokens"}
                else:
                    response["error"] = {
                        "code": "server_error",
                        "message": "synthetic provider failure",
                    }
                payload = json.dumps({
                    "type": event_type, "response": response,
                }).encode()
                frame = (b"event: " + event_type.encode()
                         + b"\ndata: " + payload + b"\n\n")

                def responder(_hit, handler):
                    handler.send_response(200)
                    handler.send_header("Content-Type", "text/event-stream")
                    handler.send_header("Transfer-Encoding", "chunked")
                    handler.end_headers()
                    handler.wfile.write(
                        ("%X\r\n" % len(frame)).encode() + frame + b"\r\n")
                    handler.wfile.write(b"0\r\n\r\n")
                    handler.wfile.flush()
                    return None

                with running_upstream(responder) as upstream:
                    config = _base_config(
                        upstream.url, max_retries_small=4,
                        retry_total_seconds=10, **_AUTH)
                    manager = CredentialManager(store=MemoryCredentialStore())
                    manager.register(
                        "freeinference", "freeinference", "managed-key-b2")
                    gateway = self.start_gateway(
                        config,
                        controllers=_controllers_for(
                            config, {"freeinference": upstream.url}),
                        manager=manager,
                        adapter=self._fi_stream_adapter(),
                        adapter_terminal_detection=True,
                    )
                    GatewayHandler.lifecycle_v2 = True
                    self.addCleanup(setattr, GatewayHandler,
                                    "lifecycle_v2", False)
                    status, _headers, body = self._read_stream(gateway, frame)

                if event_type == "response.incomplete":
                    # Once streaming headers are committed, the wire status
                    # remains 200; the appended terminal error carries the
                    # incomplete disposition.
                    self.assertEqual(status, 200, body[:300])
                    self.assertIn(b"upstream_stream_interrupted", body)
                else:
                    self.assertEqual(status, 504, body[:300])
                    self.assertIn(b"GATEWAY_PRECOMMIT_FAILED", body)
                self.assertEqual(upstream.hit_count(), 1)
                deadline = time.time() + 2
                entries = []
                while time.time() < deadline:
                    entries = [entry for entry in gateway.log_entries()
                               if "event_type" not in entry]
                    if entries:
                        break
                    time.sleep(0.05)
                self.assertEqual(len(entries), 1)
                self.assertEqual(entries[0]["physical_attempt_count"], 1)
                expected_outcome = (
                    "upstream_incomplete"
                    if event_type == "response.incomplete"
                    else "precommit_failed")
                self.assertEqual(entries[0]["final_gateway_outcome"],
                                 expected_outcome)
                expected_retry = (
                    "no_retry_incomplete"
                    if event_type == "response.incomplete"
                    else "precommit_unknown_no_replay")
                self.assertEqual(entries[0]["retry_decision"], expected_retry)

    # -- B3: uncertain execution outcome is NOT replayed ---------------------

    def _lifecycle_transport_case(self, *, v2_on, exc_kind,
                                  config_overrides=None):
        """Common rig: upstream accepts the request bytes then RSTs.

        exc_kind "reset": the connection is reset after the request was
        written (post-send, outcome UNKNOWN). exc_kind "refused": nothing is
        listening (NOT_SENT).
        """
        if exc_kind == "refused":
            dead_url = "http://127.0.0.1:1"  # nothing listens on port 1
            upstream = None
            gateway = self.start_gateway(
                _base_config(dead_url, **_AUTH),
                controllers=_controllers_for(
                    _base_config(dead_url, **_AUTH),
                    {"freeinference": dead_url}),
            )
        else:
            def reset_responder(hit, handler):
                # Consume the request, then hard-close the socket mid-response
                # so the gateway sees a post-send transport failure.
                handler.close_connection = True
                try:
                    handler.connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                return None

            upstream_ctx = running_upstream(reset_responder)
            upstream_obj = upstream_ctx.__enter__()
            self._reset_upstream = upstream_obj
            self.addCleanup(lambda: upstream_ctx.__exit__(None, None, None))
            config = _base_config(
                upstream_obj.url, max_retries_small=3, retry_total_seconds=5,
                **_AUTH, **(config_overrides or {}),
            )
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": upstream_obj.url}),
            )
        if v2_on:
            GatewayHandler.lifecycle_v2 = True
            self.addCleanup(setattr, GatewayHandler, "lifecycle_v2", False)
        return gateway

    def test_b3_off_non_idempotent_unknown_still_never_replays(self):
        # Even the legacy unknown-retry flag cannot authorize replay of a
        # billable inference POST with an unobserved execution outcome.
        gateway = self._lifecycle_transport_case(v2_on=False, exc_kind="reset")
        status, _h, _b = gateway.post(
            "/v1/chat/completions", b'{"model":"code-fast","messages":[]}'
        )
        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", _b)
        deadline = time.time() + 2
        entries = []
        while time.time() < deadline:
            entries = [e for e in gateway.log_entries()
                       if "event_type" not in e]
            if entries:
                break
            time.sleep(0.2)
        self.assertTrue(entries, "no logical log entry settled")
        self.assertEqual(entries[-1]["physical_attempt_count"], 1)
        self.assertEqual(
            entries[-1]["physical_attempts"][0]["execution_outcome"],
            "unknown")
        self.assertEqual(entries[-1]["retry_decision"], "uncertain_outcome")
        self.assertEqual(self._reset_upstream.hit_count(), 1)
        self.assertEqual(entries[-1]["lifecycle_attempt_count"], 1)

    def test_b3_on_unknown_outcome_is_uncertain_and_never_replayed(self):
        # With the switch ON, a post-send transport failure is UNCERTAIN:
        # exactly ONE dispatch reaches the upstream; the client gets a 504
        # naming the uncertain outcome.
        gateway = self._lifecycle_transport_case(v2_on=True, exc_kind="reset")
        status, _h, body = gateway.post(
            "/v1/chat/completions", b'{"model":"code-fast","messages":[]}'
        )
        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)
        # Poll for the completion log entry (it can lag the response).
        deadline = time.time() + 2
        entry = None
        while time.time() < deadline:
            entries = [
                e for e in gateway.log_entries() if "event_type" not in e
            ]
            if entries:
                entry = entries[-1]
                break
            time.sleep(0.1)
        self.assertIsNotNone(entry, "log entry never settled")
        self.assertEqual(entry["retry_decision"], "uncertain_outcome")
        self.assertEqual(entry["final_gateway_outcome"], "uncertain_outcome")
        self.assertEqual(entry["physical_attempt_count"], 1)
        self.assertEqual(entry["physical_attempts"][0]["execution_outcome"],
                         "unknown")
        self.assertEqual(entry["lifecycle_attempt_count"], 1)
        self.assertEqual(self._reset_upstream.hit_count(), 1)

    def test_partial_request_write_reset_is_unknown_and_never_replayed(self):
        """A reset after the provider receives a body prefix cannot replay."""
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(4)
        listener.settimeout(5)
        observed = {"connections": 0}
        finished = threading.Event()

        def reset_after_prefix():
            try:
                connection, _address = listener.accept()
                observed["connections"] += 1
                connection.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                data = bytearray()
                while b"\r\n\r\n" not in data:
                    chunk = connection.recv(4096)
                    if not chunk:
                        raise AssertionError("upstream closed before request headers")
                    data.extend(chunk)
                header, body_prefix = bytes(data).split(b"\r\n\r\n", 1)
                content_length = next(
                    int(line.split(b":", 1)[1].strip())
                    for line in header.split(b"\r\n")
                    if line.lower().startswith(b"content-length:"))
                while len(body_prefix) < 1024:
                    chunk = connection.recv(1024 - len(body_prefix))
                    if not chunk:
                        break
                    body_prefix += chunk
                observed["content_length"] = content_length
                observed["body_bytes_received"] = len(body_prefix)
                connection.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER,
                    struct.pack("ii", 1, 0))
                connection.close()

                # Count a second connection if an unsafe retry is attempted.
                listener.settimeout(0.35)
                try:
                    duplicate, _address = listener.accept()
                except socket.timeout:
                    return
                observed["connections"] += 1
                duplicate.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER,
                    struct.pack("ii", 1, 0))
                duplicate.close()
            except BaseException as exc:
                observed["error"] = type(exc).__name__
            finally:
                finished.set()

        server_thread = threading.Thread(
            target=reset_after_prefix, name="partial-write-reset-upstream",
            daemon=True)
        server_thread.start()

        def stop_reset_upstream():
            listener.close()
            server_thread.join(timeout=3)
            if server_thread.is_alive():
                raise RuntimeError("partial-write reset fixture leaked its thread")

        self.addCleanup(stop_reset_upstream)

        upstream_url = "http://127.0.0.1:%d" % listener.getsockname()[1]
        config = _base_config(
            upstream_url, max_body_size=40 * 1024 * 1024,
            max_retries_small=3, retry_total_seconds=5, **_AUTH)
        gateway = self.start_gateway(
            config, controllers=_controllers_for(
                config, {"freeinference": upstream_url}))
        content = b"x" * (24 * 1024 * 1024)
        body = (b'{"model":"code-fast","messages":[{"role":"user",'
                b'"content":"' + content + b'"}]}')
        status, _headers, response_body = gateway.post(
            "/v1/chat/completions", body, timeout=20)
        self.assertTrue(finished.wait(3), "reset fixture did not finish")
        server_thread.join(timeout=1)

        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", response_body)
        self.assertEqual(observed.get("error"), None)
        self.assertGreater(observed["body_bytes_received"], 0)
        self.assertLess(observed["body_bytes_received"],
                        observed["content_length"])
        self.assertEqual(observed["connections"], 1)

        entries = gateway.wait_for_log_entries(1, timeout=5)
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry["physical_attempt_count"], 1)
        self.assertEqual(entry["lifecycle_attempt_count"], 1)
        self.assertEqual(entry["retry_decision"], "uncertain_outcome")
        self.assertEqual(entry["physical_attempts"][0]["execution_outcome"],
                         "unknown")
        self.assertEqual(
            entry["physical_attempts"][0]["transport_failure_phase"],
            "request_write")

    def test_client_resubmission_after_unknown_is_distinct_from_gateway_replay(self):
        """Ten client retries after UNKNOWN stay eleven distinct requests."""
        gateway = self._lifecycle_transport_case(
            v2_on=True, exc_kind="reset",
            config_overrides={"circuit_breaker_threshold": 20,
                              "long_failure_threshold": 20})
        body = b'{"model":"code-fast","messages":[]}'
        headers = {
            "X-Request-ID": "client-reused-correlation",
            "X-Muse-Turn-ID": "turn-reused-correlation",
        }

        # One initial submission plus the client's maximum ten retries. The
        # identical request/turn IDs are correlation hints, not idempotency
        # keys and cannot prove that upstream work was not performed.
        client_submissions = 11
        responses = [gateway.post("/v1/chat/completions", body, headers)
                     for _ in range(client_submissions)]
        statuses = [status for status, _h, _body in responses]
        self.assertEqual(statuses, [504] * client_submissions)
        for status, _headers, response_body in responses:
            if status == 504:
                self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", response_body)
        upstream_hits = self._reset_upstream.hit_count()
        self.assertEqual(upstream_hits, client_submissions)

        entries = gateway.wait_for_log_entries(
            client_submissions, timeout=5,
            where=lambda entry: entry.get("incoming_request_id")
            == "client-reused-correlation")
        self.assertEqual(len(entries), client_submissions)
        self.assertEqual(len({entry["logical_request_id"] for entry in entries}),
                         client_submissions)
        self.assertEqual({entry["incoming_request_id"] for entry in entries},
                         {"client-reused-correlation"})
        self.assertEqual({entry["muse_turn_id"] for entry in entries},
                         {"turn-reused-correlation"})
        self.assertTrue(all(entry["physical_attempt_count"] == 1
                            for entry in entries))
        self.assertEqual(sum(entry["physical_attempt_count"]
                             for entry in entries), upstream_hits)
        self.assertEqual(sum(entry.get("http_status") == 504
                             for entry in entries), upstream_hits)
        self.assertTrue(all(entry["retry_decision"] == "uncertain_outcome"
                            for entry in entries
                            if entry["physical_attempt_count"] == 1))

    def test_b3_on_not_sent_failure_still_retryable(self):
        # A connect-phase failure (nothing listening) never reached the
        # provider: NOT_SENT. With the switch ON the request is still
        # retried per the existing policy (attempt budget applies), so the
        # client sees the usual 502 transport error, not UNCERTAIN.
        gateway = self._lifecycle_transport_case(v2_on=True, exc_kind="refused")
        status, _h, body = gateway.post(
            "/v1/chat/completions", b'{"model":"code-fast","messages":[]}'
        )
        self.assertEqual(status, 502)
        self.assertNotIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)

    def test_billable_inference_post_does_not_retry_upstream_503(self):
        hits = []

        def busy_provider(_hit, _handler):
            hits.append(1)
            body = b'{"error":{"message":"busy"}}'
            return (503, {"Content-Type": "application/json",
                          "Content-Length": str(len(body))}, body)

        with running_upstream(busy_provider) as upstream:
            config = _base_config(
                upstream.url, max_retries_small=3, retry_total_seconds=5,
                **_AUTH)
            gateway = self.start_gateway(
                config, controllers=_controllers_for(
                    config, {"freeinference": upstream.url}))
            status, _headers, _body = gateway.post(
                "/v1/chat/completions",
                b'{"model":"code-fast","messages":[]}')
        self.assertEqual(status, 503)
        self.assertEqual(len(hits), 1,
                         "billable POST replayed after upstream response")

    def test_provider_error_statuses_are_not_replayed(self):
        for status_code in (429, 500, 502, 503, 504):
            with self.subTest(status_code=status_code):
                response_body = json.dumps({
                    "error": {
                        "type": "server_error",
                        "message": "synthetic provider response",
                    },
                }).encode()

                def responder(_hit, handler):
                    handler.send_response(status_code)
                    handler.send_header("Content-Type", "application/json")
                    handler.send_header(
                        "Content-Length", str(len(response_body)))
                    handler.end_headers()
                    handler.wfile.write(response_body)
                    return None

                with running_upstream(responder) as upstream:
                    config = _base_config(
                        upstream.url, max_retries_small=4,
                        retry_total_seconds=10, **_AUTH)
                    manager = CredentialManager(store=MemoryCredentialStore())
                    manager.register(
                        "freeinference", "freeinference", "managed-key-b3")
                    gateway = self.start_gateway(
                        config,
                        controllers=_controllers_for(
                            config, {"freeinference": upstream.url}),
                        manager=manager,
                        adapter=self._fi_stream_adapter(),
                    )
                    response_status, _headers, _body = gateway.post(
                        "/v1/chat/completions", REQUEST_BODY)

                self.assertGreaterEqual(response_status, 400)
                self.assertEqual(upstream.hit_count(), 1)
                deadline = time.time() + 2
                entries = []
                while time.time() < deadline:
                    entries = [entry for entry in gateway.log_entries()
                               if "event_type" not in entry]
                    if entries:
                        break
                    time.sleep(0.05)
                self.assertEqual(len(entries), 1)
                self.assertEqual(entries[0]["physical_attempt_count"], 1)
                self.assertEqual(entries[0]["upstream_status"], status_code)
                self.assertNotEqual(entries[0]["final_gateway_outcome"],
                                    "success")

    def test_pre_dispatch_route_refusal_is_not_a_physical_provider_attempt(self):
        """Lifecycle attempts and actual provider dispatches are distinct."""
        config = _base_config(self.url("production"), **_AUTH)
        gateway = self.start_gateway(
            config,
            controllers=_controllers_for(
                config, {"freeinference": self.url("production")}))

        from gateway.runtime import coordinator_dispatch
        original_authorize = coordinator_dispatch.authorize_dispatch
        calls = []

        def disable_before_final_check(**kwargs):
            calls.append(True)
            route_state.disable_route("freeinference", "integration test")
            return original_authorize(**kwargs)

        coordinator_dispatch.authorize_dispatch = disable_before_final_check
        self.addCleanup(setattr, coordinator_dispatch,
                        "authorize_dispatch", original_authorize)
        self.addCleanup(route_state.enable_route, "freeinference")

        status, _headers, body = gateway.post(
            "/v1/chat/completions", REQUEST_BODY)
        self.assertEqual(len(calls), 1,
                         "request did not reach final dispatch authorization")
        self.assertEqual(status, 503, body)
        self.assertEqual(self.states["production"].snapshot(), [])

        deadline = time.time() + 2
        entries = []
        while time.time() < deadline:
            entries = [e for e in gateway.log_entries()
                       if "event_type" not in e]
            if entries:
                break
            time.sleep(0.05)
        self.assertTrue(entries, "pre-dispatch denial was not logged")
        entry = entries[-1]
        self.assertEqual(entry["physical_attempt_count"], 0)
        self.assertEqual(entry["physical_attempts"], [])
        self.assertEqual(entry["lifecycle_attempt_count"], 1)

    def test_drain_rejection_http_and_log_reasons_match_without_dispatch(self):
        config = _base_config(self.url("production"), **_AUTH)
        controllers = _controllers_for(
            config, {"freeinference": self.url("production")})
        gateway = self.start_gateway(config, controllers=controllers)
        controllers["freeinference"].set_draining(True)

        status, _headers, body = gateway.post(
            "/v1/chat/completions", REQUEST_BODY)
        payload = json.loads(body)
        self.assertEqual(status, 503)
        self.assertEqual(payload["error_code"], "GATEWAY_DRAINING")
        self.assertEqual(payload["retry_admission_reason"], "gateway_draining")
        self.assertEqual(self.states["production"].snapshot(), [])

        entries = gateway.wait_for_log_entries(count=1, timeout=3)
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry["http_status"], status)
        self.assertEqual(entry["gateway_error_code"], payload["error_code"])
        self.assertEqual(
            entry["retry_admission_reason"],
            payload["retry_admission_reason"],
        )
        self.assertEqual(entry["physical_attempt_count"], 0)
        self.assertEqual(entry["physical_attempts"], [])
        self.assertEqual(controllers["freeinference"].get_status()["queued"], 0)

    # -- B4: operational views + distinct liveness/readiness -----------------

    def test_b4_off_status_has_no_operational_views_and_health_is_ok(self):
        # OPT-IN NEGATIVE: no operational views configured -> status payload
        # carries NO operational_views key and /__fi_gateway_health is the
        # exact plain-text "ok".
        import urllib.request
        import urllib.error
        config = _base_config(
            self.url("production"), status_api_key="status-key", **_AUTH)
        gateway = self.start_gateway(
            config, controllers=_controllers_for(
                config, {"freeinference": self.url("production")}),
        )
        self.assertIsNone(GatewayHandler.operational_views)
        self.assertIsNone(GatewayHandler.health_service)
        request = urllib.request.Request(
            gateway.url + "/__fi_gateway_status",
            headers={"X-FI-Gateway-Status-Key": "status-key"},
        )
        response = urllib.request.urlopen(request, timeout=10)
        payload = json.loads(response.read())
        self.assertNotIn("operational_views", payload)
        self.assertEqual(payload["operational_health"], {
            "schema_version": 1,
            "liveness": {"status": "healthy", "process_alive": True},
            "readiness": {
                "status": "unknown", "ready": False, "configured": False,
                "core_usable": [], "degraded_providers": [], "providers": [],
                "unverified_providers": [],
                "reason": "Operational health monitoring is disabled.",
                "admission": {
                    "state": "ready",
                    "draining_routes": [],
                    "shutting_down_routes": [],
                    "unavailable_routes": [],
                },
            },
        })
        self.assertEqual(payload["provider_readiness"],
                         payload["operational_health"]["readiness"])
        # BUT: without the status credential the endpoint stays gated 401.
        try:
            urllib.request.urlopen(
                gateway.url + "/__fi_gateway_status", timeout=10)
            raised = None
        except urllib.error.HTTPError as exc:
            raised = exc.code
        self.assertEqual(raised, 401)
        response = urllib.request.urlopen(
            gateway.url + "/__fi_gateway_health", timeout=10)
        self.assertEqual(response.read(), b"ok")
        self.assertEqual(response.status, 200)

    def test_b4_on_views_are_fed_from_the_live_path(self):
        from gateway.observability.views import OperationalViews
        views = OperationalViews()
        config = _base_config(self.url("production"), **_AUTH)
        gateway = self.start_gateway(
            config,
            controllers=_controllers_for(
                config, {"freeinference": self.url("production")}),
        )
        GatewayHandler.operational_views = views
        self.addCleanup(setattr, GatewayHandler, "operational_views", None)
        body = b'{"model":"code-fast","messages":[]}'
        status, _h, _b = gateway.post("/v1/chat/completions", body)
        self.assertEqual(status, 200)
        deadline = time.time() + 2
        snapshot = {}
        while time.time() < deadline:
            snapshot = views.snapshot()
            providers = snapshot["provider_health"]["providers"]
            routes = snapshot["route_capacity"]["routes"]
            if any(p["provider"] == "freeinference" and p["state"] == "healthy"
                   for p in providers) and routes:
                break
            time.sleep(0.1)
        providers = snapshot["provider_health"]["providers"]
        self.assertTrue(
            any(p["provider"] == "freeinference" and p["state"] == "healthy"
                for p in providers),
            "provider success never reached the views",
        )
        routes = snapshot["route_capacity"]["routes"]
        self.assertTrue(
            any(r["route"] == "freeinference" for r in routes),
            "route capacity never reached the views",
        )
        # Client usage is per-client: one cooperative request was recorded
        # under the authenticated client identity ("ci").
        deadline = time.time() + 2
        usage = {"requests": 0}
        while time.time() < deadline:
            usage = views.client_usage_view("ci")
            if usage["requests"] >= 1:
                break
            time.sleep(0.1)
        self.assertEqual(usage["requests"], 1)

    def test_b4_on_failure_recorded_in_views(self):
        from gateway.observability.views import OperationalViews
        views = OperationalViews()
        gateway = self._lifecycle_transport_case(
            v2_on=False, exc_kind="refused")
        GatewayHandler.operational_views = views
        self.addCleanup(setattr, GatewayHandler, "operational_views", None)
        status, _h, _b = gateway.post(
            "/v1/chat/completions", b'{"model":"code-fast","messages":[]}')
        self.assertIn(status, (502, 503))
        deadline = time.time() + 2
        snapshot = {}
        while time.time() < deadline:
            snapshot = views.snapshot()
            providers = snapshot["provider_health"]["providers"]
            if any(p["state"] == "failing" for p in providers):
                break
            time.sleep(0.1)
        providers = snapshot["provider_health"]["providers"]
        self.assertTrue(
            any(p["provider"] == "freeinference" and p["state"] == "failing"
                for p in providers),
            "transport failure never reached the views",
        )
        self.assertTrue(snapshot["errors"]["errors"])

    def test_b4_liveness_and_readiness_are_distinct(self):
        from gateway.observability.health import (
            HealthService, ROLE_CORE, ROLE_OPTIONAL,
        )
        health = HealthService()
        config = _base_config(
            self.url("production"), status_api_key="status-key", **_AUTH)
        controllers = _controllers_for(
            config, {"freeinference": self.url("production")})
        gateway = self.start_gateway(
            config, controllers=controllers,
        )
        GatewayHandler.health_service = health
        self.addCleanup(setattr, GatewayHandler, "health_service", None)
        import urllib.request
        import urllib.error
        # Liveness is process-level: HEALTHY regardless of provider state.
        response = urllib.request.urlopen(
            gateway.url + "/__fi_gateway_liveness", timeout=10)
        self.assertEqual(response.status, 200)
        self.assertEqual(response.read(), b"healthy")
        # Readiness: core provider usable -> ready.
        health.report_provider("freeinference", ROLE_CORE, True)
        health.report_provider("aux-upstream", ROLE_OPTIONAL, False)
        response = urllib.request.urlopen(
            gateway.url + "/__fi_gateway_readiness", timeout=10)
        payload = json.loads(response.read())
        self.assertEqual(response.status, 200)
        self.assertTrue(payload["ready"])
        self.assertEqual(payload["status"], "degraded")
        self.assertIn("aux-upstream", payload["degraded_providers"])
        # A provider can be healthy while admission has deliberately stopped
        # accepting new work. Readiness must withdraw the instance then.
        controllers["freeinference"].set_draining(True)
        try:
            urllib.request.urlopen(
                gateway.url + "/__fi_gateway_readiness", timeout=10)
            self.fail("draining admission should withdraw readiness")
        except urllib.error.HTTPError as exc:
            self.assertEqual(exc.code, 503)
            draining_payload = json.loads(exc.read())
        self.assertFalse(draining_payload["ready"])
        self.assertEqual(draining_payload["admission"]["state"], "draining")
        self.assertEqual(
            draining_payload["admission"]["draining_routes"],
            ["freeinference"],
        )
        self.assertIn("gateway_draining",
                      draining_payload["degraded_reasons"])
        status_request = urllib.request.Request(
            gateway.url + "/__fi_gateway_status",
            headers={"X-FI-Gateway-Status-Key": "status-key"},
        )
        status_payload = json.loads(
            urllib.request.urlopen(status_request, timeout=10).read())
        self.assertEqual(
            status_payload["operational_health"]["readiness"]["admission"],
            draining_payload["admission"],
        )
        controllers["freeinference"].set_draining(False)
        controllers["freeinference"].close()
        try:
            urllib.request.urlopen(
                gateway.url + "/__fi_gateway_readiness", timeout=10)
            self.fail("shutting down admission should withdraw readiness")
        except urllib.error.HTTPError as exc:
            self.assertEqual(exc.code, 503)
            shutdown_payload = json.loads(exc.read())
        self.assertEqual(shutdown_payload["admission"]["state"],
                         "shutting_down")
        self.assertIn("controller_shutdown",
                      shutdown_payload["degraded_reasons"])
        # The optional failure degraded ONLY its route, not the gateway.
        # Now the CORE provider fails -> the gateway is unready.
        health.report_provider("freeinference", ROLE_CORE, False)
        try:
            urllib.request.urlopen(
                gateway.url + "/__fi_gateway_readiness", timeout=10)
            self.fail("readiness should have been 503")
        except urllib.error.HTTPError as exc:
            self.assertEqual(exc.code, 503)
            payload = json.loads(exc.read())
        self.assertFalse(payload["ready"])
        # Liveness is STILL healthy — process liveness is provider-independent.
        response = urllib.request.urlopen(
            gateway.url + "/__fi_gateway_liveness", timeout=10)
        self.assertEqual(response.read(), b"healthy")

    # -- B5: config reload, SIGHUP, generation pinning -----------------------

    def _reload_request(self, gateway, body=None, *, status_key="status-key",
                        method="POST"):
        import urllib.request
        import urllib.error
        headers = {"Content-Type": "application/json"}
        if status_key is not None:
            headers["X-FI-Gateway-Status-Key"] = status_key
        data = body if body is not None else b"{}"
        request = urllib.request.Request(
            gateway.url + "/__fi_gateway_reload", data=data,
            headers=headers, method=method,
        )
        try:
            response = urllib.request.urlopen(request, timeout=10)
            return response.status, json.loads(response.read())
        except urllib.error.HTTPError as exc:
            payload = json.loads(exc.read()) if exc.code != 401 else {}
            return exc.code, payload

    def _b5_gateway(self):
        from gateway.config import ConfigManager
        from gateway.observability.audit import OperationalAuditLog
        import tempfile
        audit_path = os.path.join(
            tempfile.mkdtemp(prefix="fi-phase25-audit-"), "audit.jsonl")
        config = _base_config(
            self.url("production"), status_api_key="status-key", **_AUTH)
        manager = ConfigManager(config, source="startup")
        audit_log = OperationalAuditLog(path=audit_path)
        gateway = self.start_gateway(
            config, controllers=_controllers_for(
                config, {config.provider_id: self.url("production")}),
        )
        GatewayHandler.config_manager = manager
        GatewayHandler.operational_audit_log = audit_log
        self.addCleanup(setattr, GatewayHandler, "config_manager", None)
        self.addCleanup(setattr, GatewayHandler, "operational_audit_log", None)
        return gateway, manager, audit_log

    def test_b5_off_reload_endpoint_unavailable(self):
        # OPT-IN NEGATIVE: config_manager unset -> reload is 404 and nothing
        # about the request path changes.
        config = _base_config(
            self.url("production"), status_api_key="status-key", **_AUTH)
        gateway = self.start_gateway(
            config, controllers=_controllers_for(
                config, {config.provider_id: self.url("production")}),
        )
        self.assertIsNone(GatewayHandler.config_manager)
        code, payload = self._reload_request(gateway)
        self.assertEqual(code, 404)

    def test_b5_reload_requires_status_credential(self):
        gateway, manager, _audit = self._b5_gateway()
        # Missing credential -> 401.
        code, _payload = self._reload_request(gateway, status_key=None)
        self.assertEqual(code, 401)
        # Wrong credential -> 401.
        code, _payload = self._reload_request(gateway, status_key="wrong")
        self.assertEqual(code, 401)
        # The generation is unchanged by both rejected attempts.
        self.assertEqual(manager.generation, 1)

    def test_b5_valid_reload_installs_new_generation(self):
        gateway, manager, audit = self._b5_gateway()
        code, payload = self._reload_request(gateway, body=b"{}")
        self.assertEqual(code, 200)
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["generation"], 2)
        self.assertEqual(manager.generation, 2)
        # A second reload increments again.
        code, payload = self._reload_request(gateway, body=b"{}")
        self.assertEqual(payload["generation"], 3)
        # The reload was audited.
        deadline = time.time() + 2
        records = []
        while time.time() < deadline:
            records = audit.read_all()
            if records:
                break
            time.sleep(0.1)
        self.assertTrue(records)
        self.assertTrue(
            any(r.detail.get("category") == "configuration.change"
                for r in records),
            f"no configuration change audited: {records}",
        )

    def test_b5_reload_uses_serving_runtime_over_stale_handler_mirrors(self):
        from types import SimpleNamespace
        from gateway.runtime.application import GatewayApplication
        from gateway.runtime.composition import build_runtime

        gateway, manager, audit = self._b5_gateway()
        config = manager.snapshot.config
        runtime = build_runtime(config, source="startup")
        runtime.manager = manager
        runtime.audit_log = audit
        gateway.server.application = GatewayApplication(runtime=runtime)

        stale_manager = type(manager)(config, source="stale-handler")

        class StaleAudit:
            def __init__(self):
                self.calls = 0

            def record_configuration_change(self, **_kwargs):
                self.calls += 1

        stale_audit = StaleAudit()
        GatewayHandler.config_manager = stale_manager
        GatewayHandler.operational_audit_log = stale_audit
        GatewayHandler.runtime = SimpleNamespace(
            manager=stale_manager, generation=SimpleNamespace(config=config))
        self.addCleanup(setattr, GatewayHandler, "runtime", None)

        code, payload = self._reload_request(gateway, body=json.dumps({
            "config": {"max_concurrent_global": 7},
        }).encode())

        self.assertEqual(code, 200, payload)
        self.assertEqual(manager.generation, 2)
        self.assertEqual(stale_manager.generation, 1)
        self.assertEqual(runtime.generation.config.max_concurrent_global, 7)
        self.assertIs(GatewayHandler.runtime, runtime)
        self.assertEqual(stale_audit.calls, 0)
        self.assertTrue(audit.read_all())

    def test_b5_attached_application_without_runtime_ignores_stale_handler(self):
        from types import SimpleNamespace
        from gateway.runtime.application import GatewayApplication

        gateway, manager, _audit = self._b5_gateway()
        config = manager.snapshot.config
        stale_manager = type(manager)(config, source="stale-handler")
        stale_runtime = SimpleNamespace(manager=stale_manager)
        GatewayHandler.config_manager = stale_manager
        GatewayHandler.runtime = stale_runtime
        self.addCleanup(setattr, GatewayHandler, "runtime", None)
        gateway.server.application = GatewayApplication(runtime=None)

        code, payload = self._reload_request(gateway, body=b"{}")

        self.assertEqual(code, 404, payload)
        self.assertEqual(manager.generation, 1)
        self.assertEqual(stale_manager.generation, 1)
        self.assertIs(GatewayHandler.runtime, stale_runtime)

    def test_b5_invalid_candidate_leaves_previous_generation_active(self):
        gateway, manager, _audit = self._b5_gateway()
        baseline = manager.generation
        code, payload = self._reload_request(gateway, body=json.dumps({
            "config": {"max_concurrent_global": -5},
        }).encode())
        self.assertEqual(code, 400)
        self.assertIn("config_reload_rejected",
                      json.dumps(payload))
        self.assertEqual(manager.generation, baseline,
                         "an invalid candidate changed the generation")
        # The active config is unchanged and the gateway still serves.
        status, _h, _b = gateway.post(
            "/v1/chat/completions", b'{"model":"code-fast","messages":[]}')
        self.assertEqual(status, 200)

    def test_b5_inflight_request_pinned_to_accepted_generation(self):
        # A request accepted under generation 1 is served from the snapshot
        # taken at acceptance: the per-request pin in _proxy sets
        # self.config ONCE from the manager snapshot, so a mid-flight reload
        # can never mix two generations inside one logical request.
        gateway, manager, _audit = self._b5_gateway()
        accepted_config = manager.snapshot.config
        # Simulate the acceptance pin (the same one-line operation _proxy
        # performs): the request captured this object reference.
        pinned_at_accept = manager.snapshot
        self.assertEqual(pinned_at_accept.generation, 1)
        self.assertIs(pinned_at_accept.config, accepted_config)
        # A reload installs generation 2 with a DIFFERENT config object; the
        # accepted snapshot and its config object are unchanged.
        code, payload = self._reload_request(gateway, body=json.dumps({
            "config": {"max_concurrent_global": 7},
        }).encode())
        self.assertEqual(payload["generation"], 2)
        self.assertEqual(pinned_at_accept.generation, 1)
        self.assertIs(pinned_at_accept.config, accepted_config)
        self.assertIsNot(manager.snapshot.config, accepted_config)
        self.assertEqual(manager.snapshot.config.max_concurrent_global, 7)
        self.assertEqual(accepted_config.max_concurrent_global, 8)
        # The gateway still serves under the new generation.
        status, _h, _b = gateway.post(
            "/v1/chat/completions", b'{"model":"code-fast","messages":[]}')
        self.assertEqual(status, 200)

    def test_b5_rebuilt_generation_changes_effective_config(self):
        # A reload with a changed concurrency limit installs a config whose
        # controllers the NEXT request picks up (per-request snapshot).
        gateway, manager, _audit = self._b5_gateway()
        code, payload = self._reload_request(gateway, body=json.dumps({
            "config": {"max_concurrent_global": 7},
        }).encode())
        self.assertEqual(code, 200)
        self.assertEqual(payload["generation"], 2)
        self.assertEqual(manager.snapshot.config.max_concurrent_global, 7)
        # The next request snapshots generation 2 and sees the new limit.
        status, _h, _b = gateway.post(
            "/v1/chat/completions", b'{"model":"code-fast","messages":[]}')
        self.assertEqual(status, 200)
        self.assertEqual(manager.generation, 2)

    # -- downstream byte counter on mid-stream disconnect -------------------

    def test_downstream_bytes_survive_midstream_client_rst(self):
        # Scenario: upstream streams one chunk then pauses; the client reads
        # the first chunk then hard-closes with SO_LINGER 0 so the gateway
        # sees an RST while writing the framing of a later chunk. The log
        # entry must record downstream_bytes >= len(first chunk) —
        # CONSISTENTLY, over several repeats, not intermittently.
        import http.client

        CHUNK1 = b'{"delta":"first"}'
        CHUNK2 = b'{"delta":"second"}'
        chunk1_seen = threading.Event()

        def slow_responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "application/json")
            handler.send_header("Transfer-Encoding", "chunked")
            handler.end_headers()
            handler.wfile.write(("%X\r\n" % len(CHUNK1)).encode() + CHUNK1 + b"\r\n")
            handler.wfile.flush()
            chunk1_seen.set()
            time.sleep(1.0)
            handler.wfile.write(("%X\r\n" % len(CHUNK2)).encode() + CHUNK2 + b"\r\n")
            handler.wfile.write(b"0\r\n\r\n")
            handler.wfile.flush()
            return None

        with running_upstream(slow_responder) as upstream:
            config = _base_config(upstream.url, **_AUTH)
            gateway = self.start_gateway(
                config,
                controllers=_controllers_for(
                    config, {"freeinference": upstream.url}),
            )
            for attempt_index in range(5):
                chunk1_seen.clear()
                sock = socket.create_connection(("127.0.0.1", gateway.port))
                request = (
                    "POST /v1/chat/completions HTTP/1.1\r\n"
                    "Host: 127.0.0.1:%d\r\n"
                    "Content-Type: application/json\r\n"
                    "X-FI-Gateway-Credential: %s\r\n"
                    "Content-Length: %d\r\n"
                    "Connection: close\r\n\r\n" % (
                        gateway.port, CLIENT_SECRET, len(REQUEST_BODY))
                )
                sock.sendall(request.encode() + REQUEST_BODY)
                # Read until the first chunk's payload has been received.
                buffer = b""
                sock.settimeout(10)
                while CHUNK1 not in buffer:
                    data = sock.recv(4096)
                    if not data:
                        break
                    buffer += data
                self.assertIn(CHUNK1, buffer,
                              f"[{attempt_index}] first chunk never arrived")
                # Hard close with SO_LINGER 0: the gateway sees an RST.
                sock.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER,
                    struct.pack("ii", 1, 0),
                )
                sock.close()
                self.assertTrue(chunk1_seen.wait(timeout=10))
                # The server response and socket close can precede request
                # finalization. Wait for stable completed accounting before
                # asserting the physical dispatch and terminal disposition.
                entries = gateway.wait_for_log_entries(
                    count=attempt_index + 1,
                    timeout=15,
                    where=lambda e: e.get("model") == "code-fast",
                )
                self.assertEqual(
                    len(entries), attempt_index + 1,
                    f"[{attempt_index}] expected one settled logical request",
                )
                entry = entries[attempt_index]
                self.assertEqual(
                    upstream.hit_count(), attempt_index + 1,
                    f"[{attempt_index}] client disconnect caused a second "
                    "upstream dispatch",
                )
                self.assertGreaterEqual(
                    entry["downstream_bytes"], len(CHUNK1),
                    f"[{attempt_index}] downstream_bytes lost on RST: "
                    f"{entry['downstream_bytes']}",
                )
                self.assertEqual(
                    entry.get("cancellation_cause"), "client_disconnected",
                    f"[{attempt_index}] expected disconnect to be observed")
                self.assertEqual(entry.get("physical_attempt_count"), 1)
                self.assertEqual(len(entry.get("physical_attempts", ())), 1)
                self.assertEqual(entry.get("downstream_outcome"), "disconnected")
                # Depending on whether the upstream terminal is observed
                # before or after the downstream RST, this can settle as
                # uncertain (provider completion not observed) or as a
                # completed upstream operation with client delivery lost.
                # Both paths must preserve the disconnect and must not report
                # end-to-end success.
                final_outcome = entry.get("final_gateway_outcome")
                self.assertIn(
                    final_outcome, {"uncertain_outcome", "client_disconnected"})
                expected_upstream = (
                    "unknown" if final_outcome == "uncertain_outcome"
                    else "success")
                self.assertEqual(
                    entry.get("upstream_outcome"), expected_upstream)


class LogReaderTestCase(unittest.TestCase):
    """Reading a log that the gateway is still writing.

    The gateway appends one JSON row per line while it serves, so a
    reader can catch a row that is only half written. That is a race
    with the writer, not a defect: the reader must see the rows that
    ARE complete and skip the one that is not. A malformed COMPLETE
    row is a real defect and must not be swallowed.
    """

    def test_a_row_that_is_still_being_written_is_not_a_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "requests.jsonl")
            complete = json.dumps({"request_id": "r1"}) + "\n"
            torn = json.dumps({"request_id": "r2"})[:12]
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(complete)
                handle.write(torn)
            records = read_jsonl_records(path)
            self.assertEqual([row["request_id"] for row in records], ["r1"])

    def test_a_malformed_complete_row_is_still_a_defect(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "requests.jsonl")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("{not json}\n")
            with self.assertRaises(json.JSONDecodeError):
                read_jsonl_records(path)


if __name__ == "__main__":
    unittest.main()
