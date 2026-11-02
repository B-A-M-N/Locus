"""Review round 2 fixes: readiness feeding, active-generation control plane,
bounded views, readline ceiling, and the provider-adapter opt-in.

Every test observes LIVE gateway behaviour (real GatewayHandler in process
over 127.0.0.1:0, real mock upstreams) or the exact module-level helper
main() calls, never source-text assertions. Stdlib-only, loopback-only.

Covers, per the round-2 review:

- readiness is seeded from the configured environment table at startup and
  fed from the live request path (hard failures degrade a provider, success
  restores it, a 429 throttles WITHOUT degrading);
- an OPTIONAL provider failure degrades only that route; a CORE failure
  makes the gateway unready; liveness stays healthy in every case;
- the control plane (status key gate + reload candidate) follows the ACTIVE
  configuration generation; consecutive body reloads compose; a successful
  reload (admin or SIGHUP-equivalent) rebinds the class config; an invalid
  candidate leaves the previous generation active; a status_api_key rotated
  via env reload is enforced immediately;
- _AccountedUpstreamReader.readline never returns more than a positive
  limit, preserving leftovers;
- the per-client usage map and the cost-entry collection are bounded with
  deterministic LRU/oldest-first eviction;
- FI_GW_PROVIDER_ADAPTER binds the adapter from the provider registry
  (unset -> byte-for-byte unchanged; known -> adapter owns the scheme;
  unknown -> loud startup failure);
- the adapter capabilities() fallback to bearer is visible (warning +
  audit), and the raw shim delegates unknown attributes without recursion.
"""

import json
import os
import tempfile
import threading
import time
import types
import unittest
import urllib.error
import urllib.request
from dataclasses import replace
from http.server import ThreadingHTTPServer

from verify._harness import (
    MockUpstream,
    http_request,
    pin_loopback_env,
    pinned_env,
    running_upstream,
)

from gateway.admission import AdmissionController
from gateway.config import (
    ClientCredential,
    ConfigManager,
    ConfigValidationError,
    GatewayConfig,
    RouteContext,
    resolve_environments,
)
from gateway.credentials.manager import CredentialManager
from gateway.credentials.store import MemoryCredentialStore
from gateway.observability.audit import OperationalAuditLog
from gateway.observability.health import (
    DEGRADED,
    HEALTHY,
    ROLE_CORE,
    ROLE_OPTIONAL,
    UNREADY,
    HealthService,
)
from gateway.observability.views import (
    _MAX_CLIENT_USAGE_ENTRIES,
    _MAX_COST_ENTRIES,
    OperationalViews,
)
from gateway.providers.base import UnknownProviderError
from gateway.providers.registry import get as registry_get
from gateway.security import PrincipalResolver
from fi_gateway import (
    GatewayHandler,
    _AccountedRawShim,
    _AccountedUpstreamReader,
    _bind_provider_adapter_from_env,
    _reload_config_from_env,
    _seed_health_providers,
)


def setUpModule():
    from gateway.credentials import route_state
    route_state.sync_known_environments(())

CLIENT_SECRET = "ci-secret-review-round2"
REQUEST_BODY = b'{"model":"code-fast","messages":[]}'
AUTH = {"client_identity_mode": "authenticated",
        "client_credentials": (ClientCredential("ci", CLIENT_SECRET),)}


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


def _controllers_for(config, environments):
    """Controllers built through the LIVE AdmissionController wiring."""
    controllers = {}
    for name, upstream in environments.items():
        route = RouteContext(name, upstream, "/")
        controllers[name] = AdmissionController(config, route=route, account=name)
    return controllers


class _OriginState:
    """A mock upstream whose status/body the test can flip mid-run."""

    def __init__(self, status=200, body=b'{"ok":true}'):
        self.lock = threading.Lock()
        self.status = status
        self.body = body

    def set(self, status, body=b'{"ok":true}'):
        with self.lock:
            self.status = status
            self.body = body

    def responder(self):
        def respond(hit, handler):
            with self.lock:
                status, body = self.status, self.body
            headers = {"Content-Type": "application/json"}
            if status == 429:
                headers["Retry-After"] = "0"
            return (status, headers, body)
        return respond


class GatewayFixture:
    """Runs the real GatewayHandler in-process with the Phase 2-5 wiring.

    Mirrors main()'s binding: the health service is SEEDED through the same
    ``_seed_health_providers`` helper main() calls, and the config manager /
    audit log / adapter attributes are bound exactly as main() binds them.
    """

    _SAVED_ATTRS = (
        "admission_controller", "admission_controllers", "config",
        "environments", "environment_adapters", "log_file_handle",
        "principal_resolver",
        "credential_manager", "model_router", "provider_adapter",
        "adapter_terminal_detection", "lifecycle_v2", "config_manager",
        "operational_audit_log", "operational_views", "health_service",
        "runtime", "accounting_service", "uncertain_attempts",
    )

    def __init__(self, config, *, controllers, manager=None, adapter=None,
                 terminal_detection=False, health_service=None,
                 operational_views=None, config_manager=None, audit_log=None):
        self.config = config
        self.manager = manager
        self.adapter = adapter
        self.terminal_detection = terminal_detection
        self.health_service = health_service
        self.operational_views = operational_views
        self.config_manager = config_manager
        self.audit_log = audit_log
        self.controllers = controllers
        self.log_path = os.path.join(
            tempfile.mkdtemp(prefix="fi-round2-log-"), "requests.jsonl"
        )
        self._log_file = None
        self._saved = None
        self._restore_route_credentials = None
        self.server = None
        self._thread = None

    @property
    def port(self):
        return self.server.server_port

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.port

    def start(self):
        from test_route_credentials import isolate_test_route_credentials
        self._restore_route_credentials = isolate_test_route_credentials()
        self._log_file = open(self.log_path, "a", buffering=1)
        self._saved = {
            name: getattr(GatewayHandler, name) for name in self._SAVED_ATTRS
        }
        handler = GatewayHandler
        from gateway.credentials import route_state
        route_state.sync_known_environments(self.controllers.keys())
        handler.config = self.config
        handler.admission_controllers = self.controllers
        handler.admission_controller = self.controllers.get(
            self.config.provider_id
        ) or (next(iter(self.controllers.values())) if self.controllers else None)
        handler.environments = {
            name: c.route.upstream_root for name, c in self.controllers.items()
        }
        handler.principal_resolver = PrincipalResolver(
            permissions_by_client=self.config.client_permissions,
            quotas_by_client=self.config.client_quotas,
        )
        handler.log_file_handle = self._log_file
        handler.credential_manager = self.manager
        handler.model_router = None
        handler.provider_adapter = self.adapter
        handler.environment_adapters = {}
        handler.adapter_terminal_detection = self.terminal_detection
        handler.lifecycle_v2 = False
        handler.config_manager = self.config_manager
        handler.operational_audit_log = self.audit_log
        handler.operational_views = self.operational_views
        handler.health_service = self.health_service
        if self.health_service is not None:
            # The same seeding main() performs at startup.
            _seed_health_providers(
                self.health_service,
                resolve_environments(self.config),
                self.config.provider_id,
            )
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.server.daemon_threads = True
        self._thread = threading.Thread(
            target=self.server.serve_forever, name="round2-gateway", daemon=True
        )
        self._thread.start()
        return self

    def stop(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self._thread.join(timeout=5)
            self.server = None
        for controller in self.controllers.values():
            controller.close()
        self.controllers = {}
        if self._log_file is not None:
            self._log_file.close()
            self._log_file = None
        if self._saved is not None:
            for name, value in self._saved.items():
                setattr(GatewayHandler, name, value)
            self._saved = None
        if self._restore_route_credentials is not None:
            self._restore_route_credentials()
            self._restore_route_credentials = None
        from gateway.credentials import route_state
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

    def get_json(self, path, timeout=10.0):
        status, body = self.get_text(path, timeout=timeout)
        try:
            return status, json.loads(body)
        except (ValueError, UnicodeDecodeError):
            return status, {}

    def get_text(self, path, timeout=10.0):
        request = urllib.request.Request(self.url + path)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.status, response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read().decode("utf-8", errors="replace")


class ReadinessTestCase(unittest.TestCase):
    """FIX 1: readiness fed from the startup seed and the live request path."""

    def setUp(self):
        env = pin_loopback_env()
        env.__enter__()
        self.addCleanup(lambda: env.__exit__(None, None, None))

    def _gateway(self, core_url, staging_url=None, health=None):
        upstreams = {"staging": staging_url} if staging_url else {}
        config = _base_config(core_url, upstreams=upstreams, **AUTH)
        environments = {config.provider_id: core_url}
        if staging_url:
            environments["staging"] = staging_url
        gateway = GatewayFixture(
            config,
            controllers=_controllers_for(config, environments),
            health_service=health if health is not None else HealthService(),
        ).start()
        self.addCleanup(gateway.stop)
        return gateway

    def test_readiness_ready_before_any_traffic(self):
        # Seeded from the environment table at startup: a healthy gateway
        # reports READY without a single request having flowed.
        health = HealthService()
        with running_upstream() as core, running_upstream() as staging:
            gateway = self._gateway(core.url, staging.url, health=health)
            status, payload = gateway.get_json("/__fi_gateway_readiness")
            self.assertEqual(status, 200, payload)
            self.assertTrue(payload["ready"])
            self.assertEqual(payload["status"], HEALTHY)
            # Roles come from the configured environment table: the primary
            # environment is the CORE provider, the rest are OPTIONAL.
            self.assertEqual(payload["core_usable"], ["freeinference"])
            self.assertEqual(payload["degraded_providers"], [])
            # Nothing on the live path had to run first.
            self.assertEqual(core.hits.snapshot(), [])
            self.assertEqual(staging.hits.snapshot(), [])

    def test_seed_uses_configured_roles(self):
        health = HealthService()
        _seed_health_providers(
            health, {"freeinference": "http://a", "staging": "http://b"},
            "freeinference",
        )
        readiness = health.readiness()
        self.assertEqual(readiness["core_usable"], ["freeinference"])
        self.assertTrue(readiness["ready"])
        with self.assertRaises(ValueError):
            health.report_provider("freeinference", "not-a-role", True)

    def test_optional_provider_failure_degrades_only_that_route(self):
        health = HealthService()
        with running_upstream() as core:
            staging_state = _OriginState(status=503, body=b'{"err":"down"}')
            with running_upstream(staging_state.responder()) as staging:
                gateway = self._gateway(core.url, staging.url, health=health)
                # Drive the failure through the LIVE path: staging answers 5xx.
                status, _h, _b = gateway.post(
                    "/staging/v1/chat/completions", REQUEST_BODY)
                self.assertIn(status, (502, 503), _b)
                # The gateway stays READY; only the staging route is degraded.
                status, payload = gateway.get_json("/__fi_gateway_readiness")
                self.assertEqual(status, 200, payload)
                self.assertTrue(payload["ready"])
                self.assertEqual(payload["status"], DEGRADED)
                self.assertIn("staging", payload["degraded_providers"])
                self.assertEqual(payload["core_usable"], ["freeinference"])
                # Process liveness is provider-independent.
                status, body = gateway.get_text("/__fi_gateway_liveness")
                self.assertEqual(status, 200)
                self.assertEqual(body, "healthy")
                # The core route still serves.
                status, _h, _b = gateway.post(
                    "/v1/chat/completions", REQUEST_BODY)
                self.assertEqual(status, 200)

    def test_core_provider_failure_makes_gateway_unready(self):
        health = HealthService()
        # A connection error is a HARD failure: wire the gateway against a
        # live upstream, then kill the upstream so the next request is
        # refused at the socket.
        core_state = _OriginState()
        core_upstream = MockUpstream(core_state.responder())
        closed = []

        def _close_once():
            if not closed:
                closed.append(True)
                core_upstream.close()

        self.addCleanup(_close_once)
        with running_upstream() as staging:
            gateway = self._gateway(core_upstream.url, staging.url,
                                    health=health)
            # Sanity: ready before the failure.
            status, payload = gateway.get_json("/__fi_gateway_readiness")
            self.assertEqual(status, 200, payload)
            _close_once()  # now the core upstream is unreachable
            status, _h, _b = gateway.post("/v1/chat/completions", REQUEST_BODY)
            self.assertIn(status, (502, 503))
            status, payload = gateway.get_json("/__fi_gateway_readiness")
            self.assertEqual(status, 503, payload)
            self.assertFalse(payload["ready"])
            self.assertEqual(payload["status"], UNREADY)
            self.assertEqual(payload["core_usable"], [])
            self.assertIn("freeinference", payload["degraded_providers"])
            # Liveness is STILL healthy: a dead upstream says nothing about
            # the process.
            status, body = gateway.get_text("/__fi_gateway_liveness")
            self.assertEqual(status, 200)
            self.assertEqual(body, "healthy")

    def test_429_throttles_without_making_gateway_unready(self):
        # FI staging returning 429 -> FI production continues: a 429 is a
        # THROTTLE and must NOT flip any provider to unusable.
        health = HealthService()
        with running_upstream() as core:
            staging_state = _OriginState(status=429, body=b'{"err":"slow"}')
            with running_upstream(staging_state.responder()) as staging:
                gateway = self._gateway(core.url, staging.url, health=health)
                status, _h, body = gateway.post(
                    "/staging/v1/chat/completions", REQUEST_BODY)
                self.assertEqual(status, 504, body)
                self.assertEqual(
                    json.loads(body)["error_code"],
                    "UPSTREAM_OUTCOME_UNCERTAIN",
                )
                self.assertEqual(len(staging.hits.snapshot()), 1)
                self.assertEqual(len(core.hits.snapshot()), 0)
                status, payload = gateway.get_json("/__fi_gateway_readiness")
                self.assertEqual(status, 200, payload)
                self.assertTrue(payload["ready"])
                self.assertNotIn("staging", payload["degraded_providers"])
                self.assertEqual(payload["core_usable"], ["freeinference"])
                # Production continues serving.
                status, _h, _b = gateway.post(
                    "/v1/chat/completions", REQUEST_BODY)
                self.assertEqual(status, 200)

    def test_success_after_failure_flips_provider_back(self):
        health = HealthService()
        with running_upstream() as core:
            staging_state = _OriginState(status=503, body=b'{"err":"down"}')
            with running_upstream(staging_state.responder()) as staging:
                gateway = self._gateway(core.url, staging.url, health=health)
                gateway.post("/staging/v1/chat/completions", REQUEST_BODY)
                _s, payload = gateway.get_json("/__fi_gateway_readiness")
                self.assertIn("staging", payload["degraded_providers"])
                # The upstream recovers; the next success restores readiness.
                staging_state.set(200)
                status, _h, _b = gateway.post(
                    "/staging/v1/chat/completions", REQUEST_BODY)
                self.assertEqual(status, 200)
                status, payload = gateway.get_json("/__fi_gateway_readiness")
                self.assertEqual(status, 200, payload)
                self.assertEqual(payload["status"], HEALTHY)
                self.assertEqual(payload["degraded_providers"], [])


class ControlPlaneGenerationTestCase(unittest.TestCase):
    """FIX 2: the control plane follows the active configuration generation."""

    def setUp(self):
        env = pin_loopback_env()
        env.__enter__()
        self.addCleanup(lambda: env.__exit__(None, None, None))

    def _manager_gateway(self, **config_overrides):
        audit_path = os.path.join(
            tempfile.mkdtemp(prefix="fi-round2-audit-"), "audit.jsonl")
        overrides = {"status_api_key": "status-key"}
        overrides.update(config_overrides)
        upstream_cm = running_upstream()
        upstream = upstream_cm.__enter__()
        self.addCleanup(upstream_cm.__exit__, None, None, None)
        config = _base_config(upstream.url, **AUTH, **overrides)
        manager = ConfigManager(config, source="startup")
        audit_log = OperationalAuditLog(path=audit_path)
        gateway = GatewayFixture(
            config,
            controllers=_controllers_for(
                config, {config.provider_id: upstream.url}),
            config_manager=manager,
            audit_log=audit_log,
        ).start()
        self.addCleanup(gateway.stop)
        return gateway, manager, audit_log

    def _reload(self, gateway, body=None, *, key="status-key"):
        headers = {"Content-Type": "application/json"}
        if key is not None:
            headers["X-FI-Gateway-Status-Key"] = key
        data = body if body is not None else b"{}"
        status, _h, raw = http_request(
            gateway.url + "/__fi_gateway_reload", method="POST", body=data,
            headers=headers,
        )
        try:
            payload = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            payload = {}
        return status, payload

    def test_consecutive_body_reloads_compose(self):
        # Reload A changes one knob; reload B changes another. B must LAYER
        # on A's generation, never silently revert it by rebuilding from the
        # startup config.
        gateway, manager, _audit = self._manager_gateway()
        self.assertEqual(manager.snapshot.config.max_concurrent_global, 8)
        status, payload = self._reload(gateway, json.dumps({
            "config": {"max_concurrent_global": 7},
        }).encode())
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["generation"], 2)
        self.assertEqual(manager.snapshot.config.max_concurrent_global, 7)
        status, payload = self._reload(gateway, json.dumps({
            "config": {"connect_timeout": 5.0},
        }).encode())
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["generation"], 3)
        active = manager.snapshot.config
        # BOTH reloads are in effect: the second did not revert the first.
        self.assertEqual(active.max_concurrent_global, 7)
        self.assertEqual(active.connect_timeout, 5.0)
        # The class attribute followed the active generation.
        self.assertIs(GatewayHandler.config, active)

    def test_invalid_reload_leaves_previous_generation_active(self):
        gateway, manager, _audit = self._manager_gateway()
        previous = manager.snapshot
        status, payload = self._reload(gateway, json.dumps({
            "config": {"max_concurrent_global": -5},
        }).encode())
        self.assertEqual(status, 400)
        self.assertIn("config_reload_rejected", json.dumps(payload))
        self.assertIs(manager.snapshot, previous)
        self.assertEqual(previous.config.max_concurrent_global, 8)
        self.assertIs(GatewayHandler.config, previous.config)

    def test_status_key_rotation_via_env_reload(self):
        # The operator rotates FI_GW_STATUS_API_KEY and SIGHUPs. The reload
        # itself is a signal (not key-gated); afterwards the control plane
        # must accept ONLY the new key. _reload_config_from_env is the exact
        # body of main()'s SIGHUP worker.
        gateway, manager, _audit = self._manager_gateway()
        status, _payload = self._reload(gateway, key="old-key-not-valid")
        self.assertEqual(status, 401)
        status, _payload = self._reload(gateway, key="status-key")
        self.assertEqual(status, 200)
        with pinned_env({"FI_GW_STATUS_API_KEY": "rotated-key"}):
            result = _reload_config_from_env()
            self.assertIsNotNone(result)
            previous, new_generation = result
            self.assertEqual(new_generation, previous + 1)
            self.assertEqual(manager.snapshot.config.status_api_key,
                             "rotated-key")
            # Class attribute follows the active generation.
            self.assertIs(GatewayHandler.config, manager.snapshot.config)
            # The OLD key is rejected...
            status, _payload = self._reload(gateway, key="status-key")
            self.assertEqual(status, 401)
            # ...the NEW key is accepted.
            status, _payload = self._reload(gateway, key="rotated-key")
            self.assertEqual(status, 200)

    def test_sighup_env_reload_rejects_invalid_env_unchanged(self):
        gateway, manager, _audit = self._manager_gateway()
        previous = manager.snapshot
        with pinned_env({"FI_GW_MAX_CONCURRENT": "0"}):
            with self.assertRaises(ConfigValidationError):
                _reload_config_from_env()
        self.assertIs(manager.snapshot, previous)
        self.assertIs(GatewayHandler.config, previous.config)


class ReadlineLimitTestCase(unittest.TestCase):
    """FIX 3 (and FIX 7a): the accounted reader never over-returns."""

    class _FakeRaw:
        def __init__(self, chunks=()):
            self._chunks = list(chunks)
            self._sock = None

        def read(self, n=-1):
            if self._chunks:
                return self._chunks.pop(0)
            return b""

    def _reader(self, buf=b"", chunks=()):
        return _AccountedUpstreamReader(self._FakeRaw(chunks), initial=buf)

    def test_positive_limit_is_never_exceeded(self):
        # The reviewed defect: a newline-free buffer run longer than the
        # limit returned MORE than limit. A positive limit is a hard ceiling.
        reader = self._reader(buf=b"abcde")
        self.assertEqual(reader.readline(3), b"abc")
        # Leftover stays buffered for the next call.
        self.assertEqual(reader.readline(3), b"de")
        self.assertEqual(reader.readline(3), b"")

    def test_newline_within_limit_terminates(self):
        reader = self._reader(buf=b"ab\ncd")
        self.assertEqual(reader.readline(3), b"ab\n")
        self.assertEqual(reader.read(2), b"cd")

    def test_newline_beyond_limit_is_left_buffered(self):
        reader = self._reader(buf=b"abcdef\nx")
        self.assertEqual(reader.readline(4), b"abcd")
        # The newline was NOT consumed past the ceiling.
        self.assertEqual(reader.readline(), b"ef\n")
        self.assertEqual(reader.read(1), b"x")

    def test_unlimited_readline_unchanged(self):
        reader = self._reader(buf=b"hello\nrest")
        self.assertEqual(reader.readline(), b"hello\n")
        self.assertEqual(reader.read(4), b"rest")

    def test_limit_zero_returns_nothing(self):
        reader = self._reader(buf=b"abc")
        self.assertEqual(reader.readline(0), b"")
        self.assertEqual(reader.read(3), b"abc")

    def test_streaming_chunks_still_assemble(self):
        reader = self._reader(chunks=[b"xy", b"z\nw"])
        self.assertEqual(reader.readline(), b"xyz\n")
        self.assertEqual(reader.read(1), b"w")

    def test_buffered_bytes_served_before_raw(self):
        reader = self._reader(buf=b"ab", chunks=[b"cdef"])
        self.assertEqual(reader.readline(5), b"abcde")
        self.assertEqual(reader.read(1), b"f")


class RawShimTestCase(unittest.TestCase):
    """FIX 7a: unknown attributes delegate without recursion."""

    def test_delegates_unknown_attributes(self):
        shim = _AccountedRawShim(_ShimTarget())
        self.assertEqual(shim.fileno(), 42)
        self.assertEqual(shim.some_attr, "value")

    def test_sock_guard_prevents_recursion(self):
        # An instance missing _sock must raise AttributeError, not recurse.
        shim = _AccountedRawShim.__new__(_AccountedRawShim)
        with self.assertRaises(AttributeError):
            shim._sock
        with self.assertRaises(AttributeError):
            shim.anything  # delegates to self._sock -> AttributeError again

    def test_delegation_exposes_the_wrapped_object(self):
        target = _ShimTarget()
        shim = _AccountedRawShim(target)
        self.assertIs(shim._sock, target)


class _ShimTarget:
    _sock = None
    some_attr = "value"

    def fileno(self):
        return 42


class BoundedViewsTestCase(unittest.TestCase):
    """FIX 4: client-supplied labels cannot grow view state without bound."""

    def test_client_usage_map_is_bounded_lru(self):
        views = OperationalViews()
        for i in range(_MAX_CLIENT_USAGE_ENTRIES + 50):
            views.record_client_request("client-%04d" % i)
        usage_map = views._client_usage
        self.assertLessEqual(len(usage_map), _MAX_CLIENT_USAGE_ENTRIES)
        # Deterministic eviction: the 50 oldest are gone, the newest stay.
        self.assertNotIn("client-0000", usage_map)
        self.assertNotIn("client-0049", usage_map)
        self.assertIn("client-0050", usage_map)
        self.assertIn("client-%04d" % (_MAX_CLIENT_USAGE_ENTRIES + 49),
                      usage_map)

    def test_client_usage_recency_refreshes_entry(self):
        views = OperationalViews()
        for i in range(_MAX_CLIENT_USAGE_ENTRIES):
            views.record_client_request("client-%04d" % i)
        # Touch the oldest entry: it becomes newest, so the next insert
        # evicts the SECOND-oldest instead.
        views.record_client_request("client-0000")
        views.record_client_request("intruder")
        self.assertIn("client-0000", views._client_usage)
        self.assertNotIn("client-0001", views._client_usage)
        self.assertIn("intruder", views._client_usage)

    def test_client_usage_data_survives_within_the_bound(self):
        views = OperationalViews()
        for i in range(_MAX_CLIENT_USAGE_ENTRIES + 10):
            views.record_client_request("client-%04d" % i, tokens=3, cost=0.5)
        view = views.client_usage_view(
            "client-%04d" % (_MAX_CLIENT_USAGE_ENTRIES + 9))
        self.assertEqual(view["requests"], 1)
        self.assertEqual(view["tokens"], 3)
        self.assertEqual(view["cost"], 0.5)

    def test_cost_entries_are_bounded(self):
        views = OperationalViews()
        for i in range(_MAX_COST_ENTRIES + 100):
            views.record_cost("freeinference", "prod", "client-a", 0.1)
        self.assertLessEqual(len(views._cost_entries), _MAX_COST_ENTRIES)
        # The aggregate still reflects the retained entries.
        total = views.cost_view()["total"]
        self.assertAlmostEqual(total, round(0.1, 6) * _MAX_COST_ENTRIES,
                               places=3)


class ProviderAdapterOptInTestCase(unittest.TestCase):
    """FIX 5: FI_GW_PROVIDER_ADAPTER is an operator-controllable opt-in."""

    def setUp(self):
        env = pin_loopback_env()
        env.__enter__()
        self.addCleanup(lambda: env.__exit__(None, None, None))
        # P1-04 item 3: the end-to-end adapter test drives a strict
        # HTTPS-only adapter against a loopback mock upstream over
        # cleartext HTTP. Permitted here only by an explicit per-test
        # pin of the loopback-plaintext policy.
        explicit_loopback = pinned_env({"FI_GW_ALLOW_LOOPBACK_HTTP": "1"})
        explicit_loopback.__enter__()
        self.addCleanup(
            lambda: explicit_loopback.__exit__(None, None, None))
        self._saved_adapter = GatewayHandler.provider_adapter
        self._saved_terminal = GatewayHandler.adapter_terminal_detection
        self.addCleanup(self._restore)

    def _restore(self):
        GatewayHandler.provider_adapter = self._saved_adapter
        GatewayHandler.adapter_terminal_detection = self._saved_terminal

    def _scheme(self):
        return GatewayHandler._outbound_auth_scheme(
            types.SimpleNamespace(
                provider_adapter=GatewayHandler.provider_adapter,
                operational_audit_log=None,
            ))

    def test_unset_leaves_default_unchanged(self):
        with pinned_env({"FI_GW_PROVIDER_ADAPTER": None}):
            _bind_provider_adapter_from_env()
            self.assertIsNone(GatewayHandler.provider_adapter)
            self.assertFalse(GatewayHandler.adapter_terminal_detection)
            self.assertEqual(self._scheme(), "bearer")

    def test_freeinference_binds_registry_adapter(self):
        with pinned_env({"FI_GW_PROVIDER_ADAPTER": "freeinference"}):
            _bind_provider_adapter_from_env()
            # The registry's own shared instance, not a parallel construct.
            self.assertIs(GatewayHandler.provider_adapter,
                          registry_get("freeinference"))
            # The adapter carries its own terminal vocabulary.
            self.assertTrue(GatewayHandler.adapter_terminal_detection)
            self.assertEqual(self._scheme(), "bearer")

    def test_unknown_adapter_fails_loudly(self):
        with pinned_env({"FI_GW_PROVIDER_ADAPTER": "no-such-provider"}):
            with self.assertRaises(UnknownProviderError):
                _bind_provider_adapter_from_env()
            # The failure is loud: state is left untouched, never silently
            # rebound to a default adapter.
            self.assertIs(GatewayHandler.provider_adapter, self._saved_adapter)
            self.assertFalse(GatewayHandler.adapter_terminal_detection)

    def test_unset_default_bearer_is_byte_for_byte_unchanged(self):
        # End-to-end: with the switch unset and a managed credential, the
        # upstream receives exactly the historical Bearer header.
        manager = CredentialManager(store=MemoryCredentialStore())
        manager.register("freeinference", "freeinference", "managed-secret-1")
        with running_upstream() as upstream:
            with pinned_env({"FI_GW_PROVIDER_ADAPTER": None}):
                _bind_provider_adapter_from_env()
                config = _base_config(upstream.url, **AUTH)
                gateway = GatewayFixture(
                    config,
                    controllers=_controllers_for(
                        config, {"freeinference": upstream.url}),
                    manager=manager,
                ).start()
                try:
                    status, _h, _b = gateway.post(
                        "/v1/chat/completions", REQUEST_BODY)
                    self.assertEqual(status, 200)
                    hits = upstream.hits.snapshot()
                    self.assertEqual(len(hits), 1)
                    self.assertEqual(
                        hits[0]["headers"].get("authorization"),
                        "Bearer managed-secret-1",
                    )
                    self.assertIsNone(GatewayHandler.provider_adapter)
                finally:
                    gateway.stop()

    def test_adapter_owns_outbound_scheme_end_to_end(self):
        # With an adapter bound, the ADAPTER decides the credential header:
        # anthropic expects X-Api-Key, and the gateway must not also forward
        # an Authorization header carrying the credential.
        manager = CredentialManager(store=MemoryCredentialStore())
        manager.register("freeinference", "freeinference", "managed-secret-2")
        with running_upstream() as upstream:
            with pinned_env({"FI_GW_PROVIDER_ADAPTER": "anthropic"}):
                _bind_provider_adapter_from_env()
                self.assertEqual(self._scheme(), "x-api-key")
                config = _base_config(upstream.url, **AUTH)
                gateway = GatewayFixture(
                    config,
                    controllers=_controllers_for(
                        config, {"freeinference": upstream.url}),
                    manager=manager,
                    adapter=GatewayHandler.provider_adapter,
                ).start()
                try:
                    status, _h, _b = gateway.post(
                        "/v1/chat/completions", REQUEST_BODY)
                    self.assertEqual(status, 200)
                    hits = upstream.hits.snapshot()
                    self.assertEqual(len(hits), 1)
                    self.assertEqual(
                        hits[0]["headers"].get("x-api-key"),
                        "managed-secret-2",
                    )
                    self.assertNotIn("authorization", hits[0]["headers"])
                finally:
                    gateway.stop()


class AuthSchemeFallbackVisibilityTestCase(unittest.TestCase):
    """R5: a bound adapter whose capabilities() raises fails closed.
    Substituting a default scheme for a configured provider is unsafe;
    ProviderUnavailableError is raised instead of downgrading.
    """

    def test_broken_adapter_fails_closed(self):
        from gateway.providers import ProviderUnavailableError

        audit_path = os.path.join(
            tempfile.mkdtemp(prefix="fi-round2-audit-"), "audit.jsonl")
        audit_log = OperationalAuditLog(path=audit_path)

        class _BrokenAdapter:
            def capabilities(self):
                raise RuntimeError("capabilities exploded")

        probe = types.SimpleNamespace(
            provider_adapter=_BrokenAdapter(),
            operational_audit_log=audit_log,
        )
        with self.assertRaises(ProviderUnavailableError) as ctx:
            GatewayHandler._outbound_auth_scheme(probe)
        self.assertEqual(ctx.exception.code, "provider_unavailable")
        # Failing closed records nothing as a silent downgrade.
        records = audit_log.read_all()
        self.assertFalse(
            any(r.action == "adapter.auth_scheme_fallback" for r in records),
            [r.action for r in records],
        )


if __name__ == "__main__":
    unittest.main()
