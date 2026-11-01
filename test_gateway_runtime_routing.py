"""Wave 3 R4: executable routing decisions.

Proves the RoutingDecision — not the preliminary environment route —
selects the actual provider/account/credential/model/destination, and that
denials (unknown alias, disallowed model, missing capability,
cross-environment fallback) make zero upstream calls.

Two mock upstreams stand in for two providers with different endpoints,
credentials and model IDs. The gateway must demonstrably send the correct
body to the intended provider alone.
"""

from __future__ import annotations

import json
import threading
import tempfile
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
import sys

sys.path.insert(0, str(Path(__file__).parent))

import fi_gateway
from fi_gateway import GatewayConfig, GatewayHandler
from gateway.credentials.manager import CredentialManager
from gateway.models import ModelCapabilities, ModelRegistry, ModelSpec
from gateway.models.capabilities import (
    FEATURE_REASONING,
    FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT,
    FEATURE_TOOLS,
)
from gateway.router import (
    CrossEnvironmentFallbackDenied,
    NotPermittedError,
    Router,
    RoutingPolicy,
    UnknownRequestModelError,
)
from gateway.router.errors import NoCapabilityMatchError
from gateway.router.execution import (
    apply_target_model,
    context_requirement_tokens,
    request_requirements,
    resolve_executable_target,
)
from gateway.runtime.coordinator import RequestCoordinator
from gateway.runtime.context import RequestPlan, RuntimeGeneration
from gateway.security import PERMISSION_ALL, PermissionSet
from gateway.usage import estimate_tokens


SECRET_ALPHA = "managed-secret-alpha-001"
SECRET_BETA = "managed-secret-beta-002"

INBOUND_ENV = "freeinference"

UPSTREAM_MODEL_BETA = "beta/deep-1"


class _UpstreamBase(BaseHTTPRequestHandler):
    request_count = 0
    last_path = ""
    last_headers: dict = {}
    last_body = b""

    def do_POST(self):  # noqa: N802 - handler protocol
        length = int(self.headers.get("Content-Length", 0) or 0)
        body = self.rfile.read(length) if length else b""
        type(self).last_path = self.path
        type(self).last_headers = dict(self.headers)
        type(self).last_body = body
        type(self).request_count += 1
        response = json.dumps({
            "id": "msg_test",
            "model": "served-by-mock",
            "content": [{"type": "text", "text": "ok"}],
            "usage": {"input_tokens": 10, "output_tokens": 5},
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, *args):  # silence test output
        pass


class UpstreamAlpha(_UpstreamBase):
    pass


class UpstreamBeta(_UpstreamBase):
    pass


def reset_upstreams() -> None:
    for cls in (UpstreamAlpha, UpstreamBeta):
        cls.request_count = 0
        cls.last_path = ""
        cls.last_headers = {}
        cls.last_body = b""


def make_registry(root_alpha: str, root_beta: str,
                  beta_environment: str = INBOUND_ENV,
                  beta_features=frozenset({FEATURE_TOOLS, FEATURE_STREAMING}),
                  beta_context_window: int | None = 128_000,
                  ) -> ModelRegistry:
    return ModelRegistry([
        ModelSpec(
            model_id="fast",
            provider="alpha",
            account="prod",
            upstream_model_id="alpha/fast-1",
            capabilities=ModelCapabilities(
                features=frozenset({FEATURE_TOOLS, FEATURE_STREAMING}),
                context_window=32_000,
            ),
            environment=INBOUND_ENV,
            upstream_root=root_alpha,
            forwarded_path="/v1/chat/completions",
            aliases=("route-fast",),
        ),
        ModelSpec(
            model_id="deep",
            provider="beta",
            account="lab",
            upstream_model_id=UPSTREAM_MODEL_BETA,
            capabilities=ModelCapabilities(
                features=beta_features,
                context_window=beta_context_window,
            ),
            environment=beta_environment,
            upstream_root=root_beta,
            forwarded_path="/v1/chat/completions",
            aliases=("route-deep",),
        ),
    ])


def make_router(registry: ModelRegistry) -> Router:
    return Router(
        registry,
        RoutingPolicy(preferred_targets=("fast", "deep"), health={}),
    )


class ExecutableTargetSelectionTests(unittest.TestCase):
    """The decision carries the full executable identity of the target."""

    def test_alias_selects_intended_target(self):
        router = make_router(make_registry("https://alpha.example",
                                           "https://beta.example"))
        decision = resolve_executable_target(
            router=router,
            requested_model="route-deep",
            permissions=None,
            inbound_environment=INBOUND_ENV,
        )
        target = decision.target
        self.assertEqual(target.provider, "beta")
        self.assertEqual(target.account, "lab")
        self.assertEqual(target.model_id, UPSTREAM_MODEL_BETA)
        self.assertEqual(target.environment, INBOUND_ENV)
        self.assertEqual(target.upstream_root, "https://beta.example")
        # Requested, resolved and served identities stay distinct.
        self.assertEqual(decision.requested_model, "route-deep")
        self.assertEqual(decision.served_model, "deep")
        self.assertNotEqual(decision.requested_model, target.model_id)

    def test_capabilities_travel_into_routing(self):
        router = make_router(make_registry("https://alpha.example",
                                           "https://beta.example"))
        body = json.dumps({
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": True,
            "tools": [{"type": "function",
                       "function": {"name": "f", "parameters": {}}}],
        }).encode()
        features, _ = request_requirements(body)
        self.assertIn(FEATURE_TOOLS, features)
        self.assertIn(FEATURE_STREAMING, features)
        decision = resolve_executable_target(
            router=router,
            requested_model="route-deep",
            permissions=None,
            inbound_environment=INBOUND_ENV,
            required_features=features,
        )
        self.assertEqual(decision.target.provider, "beta")

    def test_body_carries_upstream_model_id(self):
        body = json.dumps({
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        rewritten, changed = apply_target_model(body, UPSTREAM_MODEL_BETA)
        self.assertTrue(changed)
        self.assertEqual(json.loads(rewritten)["model"], UPSTREAM_MODEL_BETA)
        # Non-JSON bodies pass through untouched: translation must never
        # silently corrupt a payload it does not understand.
        untouched, changed = apply_target_model(b"\x00\x01", "beta/deep-1")
        self.assertFalse(changed)
        self.assertEqual(untouched, b"\x00\x01")


class RoutingDenialTests(unittest.TestCase):
    """Denials are typed; the coordinator maps them without new policy."""

    def setUp(self):
        self.router = make_router(
            make_registry("https://alpha.example", "https://beta.example"))
        self.coordinator = RequestCoordinator(SimpleNamespace())

    def _execution(self, **kwargs):
        kwargs.setdefault("router", self.router)
        kwargs.setdefault("permissions", None)
        kwargs.setdefault("inbound_environment", INBOUND_ENV)
        return self.coordinator.resolve_execution(**kwargs)

    def test_unknown_alias_is_404(self):
        with self.assertRaises(UnknownRequestModelError):
            resolve_executable_target(
                router=self.router, requested_model="no-such-model",
                permissions=None, inbound_environment=INBOUND_ENV)
        outcome = self._execution(requested_model="no-such-model")
        self.assertEqual(outcome[:3], ("routing_error", 404, "model_not_routed"))

    def test_context_requirement_includes_reserved_output(self):
        body = json.dumps({"model": "deep", "input": "hello",
                           "max_completion_tokens": 256}).encode()
        self.assertEqual(
            context_requirement_tokens(body, 3.5),
            estimate_tokens(body, 3.5) + 256,
        )

    def test_unknown_context_requirement_stays_unknown(self):
        self.assertIsNone(context_requirement_tokens(b"not-json", 3.5))

    def test_disallowed_model_is_404(self):
        perms = PermissionSet(("model:granted-elsewhere",))
        with self.assertRaises(NotPermittedError):
            resolve_executable_target(
                router=self.router, requested_model="route-deep",
                permissions=perms, inbound_environment=INBOUND_ENV)
        outcome = self._execution(
            requested_model="route-deep", permissions=perms)
        self.assertEqual(outcome[:3], ("routing_error", 404, "model_not_routed"))

    def test_scoped_principal_allowed_on_executable_target(self):
        perms = PermissionSet(
            ("provider:beta", "account:lab", "model:deep"))
        decision = resolve_executable_target(
            router=self.router, requested_model="deep",
            permissions=perms, inbound_environment=INBOUND_ENV)
        self.assertEqual(decision.target.provider, "beta")

    def test_wrong_provider_scope_denies_executable_target(self):
        perms = PermissionSet(("provider:alpha", "model:deep"))
        outcome = self._execution(
            requested_model="deep", permissions=perms)
        self.assertEqual(outcome[:3], ("routing_error", 404, "model_not_routed"))

    def test_missing_capability_is_503(self):
        registry = make_registry(
            "https://alpha.example", "https://beta.example",
            beta_features=frozenset({FEATURE_STREAMING}))
        router = make_router(registry)
        with self.assertRaises(NoCapabilityMatchError):
            resolve_executable_target(
                router=router, requested_model="route-deep",
                permissions=None, inbound_environment=INBOUND_ENV,
                required_features=(FEATURE_TOOLS,))
        coordinator = RequestCoordinator(SimpleNamespace())
        outcome = coordinator.resolve_execution(
            router=router, requested_model="route-deep", permissions=None,
            inbound_environment=INBOUND_ENV,
            required_features=(FEATURE_TOOLS,))
        self.assertEqual(outcome[:2], ("routing_error", 503))
        self.assertEqual(outcome[2], "model_unroutable")

    def test_cross_environment_fallback_denied_is_403(self):
        registry = make_registry(
            "https://alpha.example", "https://beta.example",
            beta_environment="staging")
        router = make_router(registry)
        with self.assertRaises(CrossEnvironmentFallbackDenied):
            resolve_executable_target(
                router=router, requested_model="route-deep",
                permissions=None, inbound_environment=INBOUND_ENV)
        coordinator = RequestCoordinator(SimpleNamespace())
        outcome = coordinator.resolve_execution(
            router=router, requested_model="route-deep", permissions=None,
            inbound_environment=INBOUND_ENV)
        self.assertEqual(
            outcome[:3],
            ("routing_error", 403, "cross_environment_fallback_denied"))


class BindExecutableTargetTests(unittest.TestCase):
    """The router's decision binds onto the plan as one immutable target."""

    def test_bind_attaches_validated_target(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        perms = PermissionSet(
            ("provider:beta", "account:lab", "model:deep"))
        decision = resolve_executable_target(
            router=router, requested_model="deep", permissions=perms,
            inbound_environment=INBOUND_ENV)
        self.assertEqual(decision.target.provider, "beta")
        inbound = RequestPlan(
            logical_request_id="bind-1",
            generation=RuntimeGeneration(generation=1, config=None),
            route=SimpleNamespace(environment=INBOUND_ENV),
            principal=SimpleNamespace(name="client-1"),
            route_provider="alpha",
        )
        bound = RequestCoordinator(SimpleNamespace()).bind_executable_target(
            inbound, decision)
        self.assertIs(bound.target, decision.target)
        self.assertEqual(bound.target_provider, decision.target.provider)
        self.assertEqual(bound.target_model, decision.served_model)
        self.assertEqual(
            bound.upstream_model_id, decision.target.model_id)
        # The frozen inbound plan is untouched.
        self.assertIsNone(inbound.target)
        self.assertEqual(inbound.target_provider, "")


class GenerationRouterCredentialHealthTests(unittest.TestCase):
    def test_alias_skips_model_with_exhausted_declared_credential(self):
        from unittest import mock
        from gateway.credentials.health import CredentialHealthRegistry
        from gateway.runtime.generation_components import _build_model_router

        health = CredentialHealthRegistry()
        config = SimpleNamespace(
            provider_id="provider",
            declared_models=(
                {"id": "primary", "provider": "provider",
                 "account": "account-a", "credential_id": "key-a",
                 "environment": INBOUND_ENV, "aliases": ("chat",)},
                {"id": "backup", "provider": "provider",
                 "account": "account-b", "credential_id": "key-b",
                 "environment": INBOUND_ENV, "aliases": ("chat",)},
            ),
        )
        health.mark_exhausted("key-a", reason="quota")
        with mock.patch(
                "gateway.credentials.health.default_registry",
                return_value=health):
            router = _build_model_router(config)

        decision = router.resolve("chat")
        self.assertEqual(decision.served_model, "backup")
        self.assertEqual(decision.target.credential_id, "key-b")

    def test_permitted_equivalent_fallback_is_reachable_in_execution_path(self):
        registry = ModelRegistry([
            ModelSpec(
                model_id="primary", provider="provider", account="account",
                credential_id="key-a", environment=INBOUND_ENV,
                equivalent_group="chat-family"),
            ModelSpec(
                model_id="backup", provider="provider", account="account",
                credential_id="key-b", environment=INBOUND_ENV,
                equivalent_group="chat-family"),
        ])
        router = Router(registry, RoutingPolicy(
            permitted_fallbacks={"primary": ("backup",)},
            health={"primary": False, "backup": True},
        ))

        decision = resolve_executable_target(
            router=router, requested_model="primary", permissions=None,
            inbound_environment=INBOUND_ENV)

        self.assertEqual(decision.served_model, "backup")
        self.assertTrue(decision.fallback.substituted)


class LiveExecutableRoutingTests(unittest.TestCase):
    """Two providers, two endpoints, two credentials: the gateway sends the
    correct body to the intended provider alone."""

    @classmethod
    def setUpClass(cls):
        cls.alpha = HTTPServer(("127.0.0.1", 0), UpstreamAlpha)
        cls.alpha_port = cls.alpha.server_address[1]
        cls.beta = HTTPServer(("127.0.0.1", 0), UpstreamBeta)
        cls.beta_port = cls.beta.server_address[1]
        for server in (cls.alpha, cls.beta):
            thread = threading.Thread(target=server.serve_forever)
            thread.daemon = True
            thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.alpha.shutdown()
        cls.beta.shutdown()

    def setUp(self):
        reset_upstreams()
        self.saved = {
            name: getattr(GatewayHandler, name, None)
            for name in (
                "config", "admission_controller", "admission_controllers",
                "environments", "credential_manager", "model_router",
                "provider_adapter", "environment_adapters",
                "principal_resolver", "operational_views", "health_service",
                "config_manager", "log_file_handle", "runtime",
            )
        }
        self.manager = CredentialManager()
        self.manager.register("alpha", "prod", SECRET_ALPHA, actor="op")
        self.manager.register("beta", "lab", SECRET_BETA, actor="op")
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{self.alpha_port}",
            log_enabled=False,
        )
        from fi_gateway import AdmissionController, build_controllers
        from gateway.config import resolve_environments

        controllers = build_controllers(config)
        GatewayHandler.config = config
        GatewayHandler.admission_controller = controllers.get("freeinference")
        GatewayHandler.admission_controllers = controllers
        GatewayHandler.environments = resolve_environments(config)
        GatewayHandler.credential_manager = self.manager
        GatewayHandler.provider_adapter = None
        GatewayHandler.environment_adapters = None
        GatewayHandler.operational_views = None
        GatewayHandler.health_service = None
        GatewayHandler.config_manager = None
        GatewayHandler.log_file_handle = None
        GatewayHandler.runtime = None
        from gateway.security import PrincipalResolver

        GatewayHandler.principal_resolver = PrincipalResolver()
        self._install_router(beta_environment=INBOUND_ENV)
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.server = server
        self.port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()

    def _install_router(self, beta_environment=INBOUND_ENV,
                        beta_features=frozenset(
                            {FEATURE_TOOLS, FEATURE_STREAMING}),
                        beta_context_window: int | None = 128_000):
        registry = make_registry(
            f"http://127.0.0.1:{self.alpha_port}",
            f"http://127.0.0.1:{self.beta_port}",
            beta_environment=beta_environment,
            beta_features=beta_features,
            beta_context_window=beta_context_window,
        )
        GatewayHandler.model_router = make_router(registry)

    def tearDown(self):
        self.server.shutdown()
        for controller in GatewayHandler.admission_controllers.values():
            try:
                controller.close()
            except Exception:
                pass
        for name, value in self.saved.items():
            try:
                setattr(GatewayHandler, name, value)
            except Exception:
                pass
        self.assert_manager_balanced()

    def assert_manager_balanced(self):
        for (provider, account) in (("alpha", "prod"), ("beta", "lab")):
            try:
                record = self.manager.select(provider, account)
            except Exception:
                continue
            self.assertEqual(
                self.manager.inflight_count(
                    record.credential_id, record.version), 0,
                f"leaked in-flight lease for {provider}/{account}")

    def _post(self, payload: dict):
        body = json.dumps(payload).encode()
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/v1/chat/completions",
            data=body, method="POST",
            headers={"Content-Type": "application/json",
                     "X-FI-Local-Client": "freeze-test"},
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def test_routes_to_intended_provider_alone(self):
        status, raw = self._post({
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
        })
        self.assertEqual(status, 200, raw[:500])
        # The intended provider got exactly one call; the other got none.
        self.assertEqual(UpstreamBeta.request_count, 1)
        self.assertEqual(UpstreamAlpha.request_count, 0)
        # The body carries the target's upstream model id, and the
        # credential is the target's own — no cross-provider substitution.
        self.assertEqual(
            json.loads(UpstreamBeta.last_body)["model"], UPSTREAM_MODEL_BETA)
        self.assertEqual(
            UpstreamBeta.last_headers.get("Authorization"),
            f"Bearer {SECRET_BETA}")
        self.assertEqual(UpstreamBeta.last_path, "/v1/chat/completions")

    def test_enforced_input_limit_rejects_before_provider_dispatch(self):
        # This request's conservative estimate is about 187k tokens; the
        # selected test model can carry it so the independent request cap is
        # the pre-dispatch rejection owner.
        self._install_router(beta_context_window=250_000)
        GatewayHandler.config.input_guard_mode = "enforce"
        GatewayHandler.config.input_hard_limit_tokens = 128_000
        request_payload = {
            "model": "route-deep",
            "messages": [{"role": "user", "content": "x" * 327_000}],
        }
        self.assertGreater(estimate_tokens(json.dumps(request_payload).encode()),
                           128_000)
        GatewayHandler.config.log_enabled = True
        with tempfile.TemporaryFile(mode="w+t") as log_file:
            GatewayHandler.log_file_handle = log_file
            status, raw = self._post(request_payload)
            log_file.seek(0)
            logged = json.loads(log_file.readline())
        self.assertEqual(status, 413, raw[:500])
        self.assertIn(b"input_token_policy_exceeded", raw)
        self.assertIn(b"128000 tokens (global)", raw)
        self.assertIn(b"serialized_json_bytes_conservative_2x_estimate", raw)
        self.assertEqual(logged["gateway_error_code"], "input_token_policy_exceeded")
        self.assertEqual(logged["input_policy_state"], "exceeded_enforced")
        self.assertEqual(logged["input_policy_limit"], 128_000)
        self.assertEqual(UpstreamBeta.request_count, 0)
        self.assertEqual(UpstreamAlpha.request_count, 0)

    def test_observe_mode_allows_oversized_request_to_continue(self):
        self._install_router(beta_context_window=250_000)
        GatewayHandler.config.input_guard_mode = "observe"
        GatewayHandler.config.input_hard_limit_tokens = 128_000
        captured = []
        settled = threading.Event()
        original_log_request = GatewayHandler._log_request
        def capture_log(handler, entry):
            captured.append(entry)
            settled.set()
        GatewayHandler._log_request = capture_log
        try:
            status, raw = self._post({
                "model": "route-deep",
                "messages": [{"role": "user", "content": "x" * 327_000}],
            })
            self.assertTrue(settled.wait(2), "request log did not settle")
        finally:
            GatewayHandler._log_request = original_log_request
        self.assertEqual(status, 200, raw[:500])
        self.assertEqual(UpstreamBeta.request_count, 1)
        self.assertEqual(UpstreamAlpha.request_count, 0)
        # Observe annotates, it does not change delivery: the warning
        # must be recorded on the request log entry.
        self.assertEqual(captured[0].input_policy_mode, "observe")
        self.assertEqual(captured[0].input_policy_state, "exceeded_observed")
        self.assertEqual(captured[0].input_policy_limit, 128_000)

    def test_unknown_alias_makes_zero_upstream_calls(self):
        status, raw = self._post({
            "model": "no-such-model",
            "messages": [{"role": "user", "content": "hi"}],
        })
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(raw)["error"]["code"], "model_not_routed")
        self.assertEqual(UpstreamAlpha.request_count, 0)
        self.assertEqual(UpstreamBeta.request_count, 0)

    def test_missing_capability_makes_zero_upstream_calls(self):
        self._install_router(
            beta_features=frozenset({FEATURE_STREAMING}))
        status, raw = self._post({
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function",
                       "function": {"name": "f", "parameters": {}}}],
        })
        self.assertEqual(status, 503, raw[:500])
        self.assertEqual(
            json.loads(raw)["error"]["code"], "model_unroutable")
        self.assertEqual(UpstreamAlpha.request_count, 0)
        self.assertEqual(UpstreamBeta.request_count, 0)

class _BlockingUpstream(BaseHTTPRequestHandler):
    """Upstream that holds the request open until the test releases it."""

    entered = threading.Event()
    release = threading.Event()
    request_count = 0

    @classmethod
    def reset(cls):
        cls.entered = threading.Event()
        cls.release = threading.Event()
        cls.request_count = 0

    def do_POST(self):  # noqa: N802 - handler protocol
        length = int(self.headers.get("Content-Length", 0) or 0)
        if length:
            self.rfile.read(length)
        type(self).request_count += 1
        type(self).entered.set()
        type(self).release.wait(timeout=30)
        response = json.dumps({
            "id": "msg_blocking",
            "model": "served-by-mock",
            "content": [{"type": "text", "text": "ok"}],
            "usage": {"input_tokens": 10, "output_tokens": 5},
        }).encode()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *args):  # silence test output
        pass


class LiveReloadRaceTests(LiveExecutableRoutingTests):
    """C3: faults combined with lifecycle events over real HTTP.

    Each test checks all three dimensions: the client-visible result,
    internal settlement (leases balanced by tearDown, exact upstream
    call counts so no retry storm or silent substitution), and the
    follow-up request that proves no leaked reservation.
    """

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.blocking = ThreadingHTTPServer(
            ("127.0.0.1", 0), _BlockingUpstream)
        cls.blocking_port = cls.blocking.server_address[1]
        thread = threading.Thread(target=cls.blocking.serve_forever)
        thread.daemon = True
        thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.blocking.shutdown()
        super().tearDownClass()

    def setUp(self):
        super().setUp()
        _BlockingUpstream.reset()

    def _install_beta_router(self, beta_url, **kwargs):
        registry = make_registry(
            f"http://127.0.0.1:{self.alpha_port}",
            beta_url,
            **kwargs,
        )
        GatewayHandler.model_router = make_router(registry)

    def _deep_tools_payload(self):
        return {
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function",
                       "function": {"name": "f", "parameters": {}}}],
        }

    def test_router_swap_midflight_keeps_pinned_binding(self):
        # Reload race: the in-flight request was bound before republication
        # and must complete on its pinned destination; later requests use
        # the republished router. No silent substitution, no double dispatch.
        self._install_beta_router(
            f"http://127.0.0.1:{self.blocking_port}")
        results = {}

        def run():
            try:
                results["status"], results["raw"] = self._post(
                    self._deep_tools_payload())
            except Exception as exc:  # client-visible failure, if any
                results["error"] = exc

        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(
            _BlockingUpstream.entered.wait(timeout=15),
            "upstream never received the in-flight request")
        self._install_beta_router(f"http://127.0.0.1:{self.alpha_port}")
        _BlockingUpstream.release.set()
        thread.join(timeout=20)
        self.assertIsNone(results.get("error"), results.get("error"))
        self.assertEqual(results["status"], 200, results.get("raw", b"")[:500])
        self.assertEqual(_BlockingUpstream.request_count, 1)
        self.assertEqual(UpstreamAlpha.request_count, 0)
        status, raw = self._post(self._deep_tools_payload())
        self.assertEqual(status, 200, raw[:500])
        self.assertEqual(UpstreamAlpha.request_count, 1)
        self.assertEqual(_BlockingUpstream.request_count, 1)

    def test_cancel_midflight_releases_for_followup(self):
        # Client cancel during upstream flight: exactly one upstream call
        # (no retry storm), the cancel is client-visible, and a follow-up
        # request is served (no leaked reservation blocks it).
        self._install_beta_router(
            f"http://127.0.0.1:{self.blocking_port}")
        import http.client
        conn = http.client.HTTPConnection(
            "127.0.0.1", self.port, timeout=10)
        body = json.dumps(self._deep_tools_payload()).encode()
        errors = []

        def read():
            try:
                response = conn.getresponse()
                response.read()
            except Exception as exc:
                errors.append(exc)

        reader = threading.Thread(target=read)
        conn.request(
            "POST", "/v1/chat/completions", body=body,
            headers={"Content-Type": "application/json",
                     "X-FI-Local-Client": "freeze-test"})
        reader.start()
        self.assertTrue(
            _BlockingUpstream.entered.wait(timeout=15),
            "upstream never received the request")
        conn.close()
        reader.join(timeout=15)
        self.assertTrue(errors, "client-side cancel was not observed")
        # The cancelled request caused exactly one upstream call: no retry
        # storm after the client went away.
        self.assertEqual(_BlockingUpstream.request_count, 1)
        _BlockingUpstream.release.set()
        status, raw = self._post(self._deep_tools_payload())
        self.assertEqual(status, 200, raw[:500])
        self.assertEqual(_BlockingUpstream.request_count, 2)

    def test_empty_tools_list_routes_like_no_tools(self):
        # B1 over HTTP: an empty tools declaration demands no capability,
        # so it routes exactly like a body without the key — even when no
        # provider supports tools. A non-empty declaration still fails
        # closed (see test_missing_capability_makes_zero_upstream_calls).
        self._install_router(
            beta_features=frozenset({FEATURE_STREAMING}))
        status, raw = self._post({
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [],
        })
        self.assertEqual(status, 200, raw[:500])
        self.assertEqual(UpstreamBeta.request_count, 1)
        self.assertEqual(UpstreamAlpha.request_count, 0)

    def test_cross_environment_fallback_makes_zero_upstream_calls(self):
        self._install_router(beta_environment="staging")
        status, raw = self._post({
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
        })
        self.assertEqual(status, 403, raw[:500])
        self.assertEqual(
            json.loads(raw)["error"]["code"],
            "cross_environment_fallback_denied")
        self.assertEqual(UpstreamAlpha.request_count, 0)
        self.assertEqual(UpstreamBeta.request_count, 0)


def _compat_tool_body(pattern):
    tool = {"function": {"name": "f", "parameters": {
        "properties": {"q": {"type": "string", "pattern": pattern}},
    }}}
    return json.dumps({"model": "route-deep", "tools": [tool]}).encode()


class ProviderSchemaCompatibilityTests(unittest.TestCase):
    """Unsupported regex dialects are refused per bound provider (F-01).

    The gateway preserves caller validation semantics: a tool schema the
    bound provider cannot represent is an explicit eligibility failure,
    never a silent rewrite.
    """

    BODY_UNICODE = _compat_tool_body(r"^\p{L}+$")
    BODY_CLEAN = _compat_tool_body(r"^[a-z]+$")

    def test_freeinference_refuses_unicode_property_pattern(self):
        from gateway.router.execution import check_provider_schema_compatibility
        result = check_provider_schema_compatibility(self.BODY_UNICODE, "freeinference")
        self.assertIsNotNone(result)
        status, code, message = result
        self.assertEqual(status, 400)
        self.assertEqual(code, "SCHEMA_PATTERN_UNSUPPORTED")
        self.assertIn("\\p{L}", message)

    def test_freeinference_alias_is_checked(self):
        from gateway.router.execution import check_provider_schema_compatibility
        result = check_provider_schema_compatibility(self.BODY_UNICODE, "fi")
        self.assertIsNotNone(result)
        self.assertEqual(result[0], 400)
        self.assertEqual(result[1], "SCHEMA_PATTERN_UNSUPPORTED")

    def test_other_providers_pass_through_unchanged(self):
        from gateway.router.execution import check_provider_schema_compatibility
        self.assertIsNone(check_provider_schema_compatibility(self.BODY_UNICODE, "openai"))
        self.assertIsNone(check_provider_schema_compatibility(self.BODY_UNICODE, "meta"))

    def test_clean_body_passes_for_freeinference(self):
        from gateway.router.execution import check_provider_schema_compatibility
        self.assertIsNone(check_provider_schema_compatibility(self.BODY_CLEAN, "freeinference"))


class RequestRequirementsTests(unittest.TestCase):
    """B1: presence in JSON is not a requirement; empties demand nothing.

    The adapters gate on truthiness (``if request.tools``,
    ``if request.response_format``, ``if request.reasoning``), so an
    empty declaration must not route as if the capability were needed.
    """

    @staticmethod
    def _features(**fields):
        body = {"model": "m", "messages": [{"role": "user", "content": "hi"}]}
        body.update(fields)
        features, _ = request_requirements(json.dumps(body).encode())
        return features

    def test_empty_tools_list_demands_no_capability(self):
        self.assertEqual(self._features(tools=[]), ())

    def test_empty_tools_matches_missing_tools_key(self):
        self.assertEqual(self._features(tools=[]), self._features())

    def test_usable_tools_still_demand_tool_capability(self):
        # Overcorrection guard: a real tool declaration keeps routing.
        features = self._features(tools=[{
            "type": "function",
            "function": {"name": "f", "parameters": {}},
        }])
        self.assertIn(FEATURE_TOOLS, features)

    def test_tool_calls_in_messages_still_demand_tool_capability(self):
        body = {"model": "m", "messages": [
            {"role": "assistant", "tool_calls": [{"id": "c1"}]}]}
        features, _ = request_requirements(json.dumps(body).encode())
        self.assertIn(FEATURE_TOOLS, features)

    def test_empty_response_format_and_reasoning_demand_nothing(self):
        self.assertEqual(
            self._features(response_format={}, reasoning={}), ())

    def test_nonempty_response_format_and_reasoning_demand_capabilities(self):
        features = self._features(
            response_format={"type": "json_object"},
            reasoning={"effort": "high"},
        )
        self.assertIn(FEATURE_STRUCTURED_OUTPUT, features)
        self.assertIn(FEATURE_REASONING, features)


if __name__ == "__main__":
    unittest.main()
