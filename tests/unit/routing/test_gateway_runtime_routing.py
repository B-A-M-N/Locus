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
from unittest import mock
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

import fi_gateway
from fi_gateway import GatewayConfig, GatewayHandler
from gateway.credentials.manager import CredentialManager
from gateway.models import ModelCapabilities, ModelRegistry, ModelSpec
from gateway.models.capabilities import (
    FEATURE_MULTIMODAL,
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
from gateway.security.authorization import EffectiveAccessPolicy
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

    def do_GET(self):  # noqa: N802 - model-list passthrough fixture
        type(self).last_path = self.path
        type(self).last_headers = dict(self.headers)
        type(self).last_body = b""
        type(self).request_count += 1
        response = json.dumps({"object": "list", "data": [
            {"id": "provider-native-model"},
        ]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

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


class _RetryTargetUpstream(BaseHTTPRequestHandler):
    lock = threading.Lock()
    calls = []

    @classmethod
    def reset(cls):
        with cls.lock:
            cls.calls = []

    def do_POST(self):  # noqa: N802 - retry pinning fixture
        length = int(self.headers.get("Content-Length", 0) or 0)
        body = self.rfile.read(length) if length else b""
        with type(self).lock:
            type(self).calls.append((dict(self.headers), body))
        response = json.dumps({
            "id": "retry_ok", "model": "served-by-retry-fixture",
            "choices": [{"index": 0, "message": {
                "role": "assistant", "content": "ok"},
                "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1},
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, *args):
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

    def test_application_key_restriction_is_checked_on_bound_alias_target(self):
        policy = EffectiveAccessPolicy(
            principal_permissions=PermissionSet((
                "provider:beta", "account:lab", "model:deep")),
            key_providers=("alpha",),
            key_accounts=("lab",),
            key_models=("route-deep",),
            application_key=True,
            requested_models=("route-deep",),
        )
        with self.assertRaises(NotPermittedError):
            resolve_executable_target(
                router=self.router, requested_model="route-deep",
                permissions=policy, inbound_environment=INBOUND_ENV)

    def test_application_key_and_principal_intersect_for_bound_alias_target(self):
        policy = EffectiveAccessPolicy(
            principal_permissions=PermissionSet((
                "provider:beta", "account:lab", "model:deep")),
            key_providers=("beta",),
            key_accounts=("lab",),
            key_models=("route-deep",),
            application_key=True,
            requested_models=("route-deep",),
        )
        decision = resolve_executable_target(
            router=self.router, requested_model="route-deep",
            permissions=policy, inbound_environment=INBOUND_ENV)
        self.assertEqual(decision.target.provider, "beta")

    def test_wrong_provider_scope_denies_executable_target(self):
        perms = PermissionSet(("provider:alpha", "model:deep"))
        outcome = self._execution(
            requested_model="deep", permissions=perms)
        self.assertEqual(outcome[:3], ("routing_error", 404, "model_not_routed"))

    def test_missing_capability_is_422(self):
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
        self.assertEqual(outcome[:2], ("routing_error", 422))
        self.assertEqual(outcome[2], "model_requirements_unsatisfied")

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

    def test_unified_frontdoor_routes_exact_targets_and_keeps_key_scope(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example",
            beta_environment="staging"))
        unified = PermissionSet((
            "provider:alpha", "provider:beta",
            "account:prod", "account:lab",
            "model:fast", "model:deep",
        ))
        for model, expected_provider in (("fast", "alpha"),
                                         ("route-deep", "beta")):
            decision = resolve_executable_target(
                router=router, requested_model=model, permissions=unified,
                inbound_environment=INBOUND_ENV, routing_mode="unified")
            self.assertEqual(decision.target.provider, expected_provider)

        isolated = PermissionSet((
            "provider:alpha", "account:prod", "model:fast"))
        with self.assertRaises(NotPermittedError):
            resolve_executable_target(
                router=router, requested_model="route-deep",
                permissions=isolated, inbound_environment=INBOUND_ENV,
                routing_mode="unified")

        # The same exact target remains blocked on the legacy provider-route
        # frontdoor when it crosses the inbound environment boundary.
        with self.assertRaises(CrossEnvironmentFallbackDenied):
            resolve_executable_target(
                router=router, requested_model="route-deep", permissions=unified,
                inbound_environment=INBOUND_ENV, routing_mode="provider_routes")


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


def _boom_alias(_name):
    raise RuntimeError("membership store unavailable")


class ProviderPassthroughTests(unittest.TestCase):
    """Unregistered explicit models bind to the authorized inbound provider."""

    def _handler(self, router, authorize=None):
        handler = SimpleNamespace()
        handler._authorize_model = (
            authorize if authorize is not None
            else lambda principal, raw, route, method: None)
        handler.config = SimpleNamespace(chars_per_token=3.5)
        handler.model_router = router
        handler.path = "/v1/chat/completions"
        return handler

    def _plan(self, handler, mode="provider_passthrough",
              perms=(), adapter=None):
        generation = RuntimeGeneration(
            generation=1,
            config=SimpleNamespace(
                provider_id="alpha",
                environment_providers={},
                direct_model_mode=mode,
                chars_per_token=3.5,
            ),
            model_router=getattr(handler, "model_router", None),
            provider_adapter=adapter,
        )
        route = SimpleNamespace(
            environment=INBOUND_ENV,
            upstream_root="https://alpha.example",
            forwarded_path="/v1/chat/completions",
        )
        principal = SimpleNamespace(name="client-1", permissions=perms)
        return RequestPlan(
            logical_request_id="pt-1", generation=generation, route=route,
            principal=principal, route_provider="alpha")

    def _bind(self, handler, plan, route_model, body):
        raw = json.loads(body.decode())["model"] if body else route_model
        return RequestCoordinator(handler).bind_executable_plan(
            plan, body, raw, route_model, "POST")

    def test_alias_lookup_failure_rejects_without_passthrough(self):
        # A broken alias table must raise a typed routing error, never
        # return False into the direct-model branch.
        from gateway.router.errors import RoutingError
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        router._aliases = SimpleNamespace(has=_boom_alias)  # type: ignore[attr-defined]
        handler = self._handler(router)
        plan = self._plan(handler)
        body = json.dumps({
            "model": "direct-x",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        with self.assertRaises(RoutingError):
            self._bind(handler, plan, "direct-x", body)

    def test_registry_lookup_failure_rejects_without_passthrough(self):
        from gateway.router.errors import RoutingError
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        router._registry = SimpleNamespace(has=_boom_alias)  # type: ignore[attr-defined]
        handler = self._handler(router)
        plan = self._plan(handler)
        body = json.dumps({
            "model": "direct-x",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        with self.assertRaises(RoutingError):
            self._bind(handler, plan, "direct-x", body)

    def test_unreadable_policy_ceiling_rejects(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))

        class _CeilingBlindRouter:
            direct_model_mode = "provider_passthrough"

            @property
            def policy_context_limit(self):
                raise RuntimeError("policy store unavailable")

            def __init__(self, real):
                self.__dict__["_real"] = real

            def __getattr__(self, name):
                return getattr(self.__dict__["_real"], name)

        handler = self._handler(_CeilingBlindRouter(router))
        plan = self._plan(handler)
        body = json.dumps({
            "model": "direct-x",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        outcome = self._bind(handler, plan, "direct-x", body)
        self.assertEqual(
            outcome[:3], ("error", 500, "routing_unavailable"))

    def test_direct_model_binds_inbound_provider(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        plan = self._plan(handler)
        body = json.dumps({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        status, bound, _, route_model, served = self._bind(handler, plan, "minimax-direct-1", body)
        self.assertEqual(status, "ok")
        # Pinned to the authorized inbound provider/account/environment,
        # carrying the explicitly requested model id.
        self.assertEqual(bound.target.provider, "alpha")
        self.assertEqual(bound.target.environment, INBOUND_ENV)
        self.assertEqual(bound.target_model, "minimax-direct-1")
        self.assertEqual(bound.upstream_model_id, "minimax-direct-1")
        self.assertEqual(served, "minimax-direct-1")
        self.assertEqual(bound.context_capacity, "unknown")

    def test_context_estimation_uses_pinned_generation_config(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        handler.config = SimpleNamespace(chars_per_token=99.0)
        plan = self._plan(handler)
        plan.generation.config.chars_per_token = 1.0
        body = json.dumps({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        from gateway.router import execution
        with mock.patch.object(
                execution, "context_requirement",
                wraps=execution.context_requirement) as estimate:
            outcome = self._bind(
                handler, plan, "minimax-direct-1", body)
        self.assertEqual(outcome[0], "ok")
        estimate.assert_called_once_with(body, 1.0)

    def test_direct_model_cannot_escape_application_key_environment(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        from gateway.security.authorization import EffectiveAccessPolicy
        policy = EffectiveAccessPolicy(
            principal_permissions=PermissionSet({
                "provider:alpha", "account:freeinference",
                "model:direct-x",
            }),
            key_environments=("openrouter",),
            application_key=True,
        )
        plan = self._plan(handler, perms=policy)
        body = json.dumps({
            "model": "direct-x",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        outcome = self._bind(handler, plan, "direct-x", body)
        self.assertEqual(outcome[:3], ("error", 403, "gateway_forbidden"))

    def test_kimi_style_direct_model_routes(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        plan = self._plan(handler)
        body = json.dumps({
            "model": "kimi-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        status, bound, _, _, served = self._bind(handler, plan, "kimi-direct-1", body)
        self.assertEqual(status, "ok")
        self.assertEqual(bound.target.provider, "alpha")
        self.assertEqual(served, "kimi-direct-1")

    def test_strict_mode_rejects_unregistered_model(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        plan = self._plan(handler, mode="strict")
        body = json.dumps({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        outcome = self._bind(handler, plan, "minimax-direct-1", body)
        self.assertEqual(outcome[:3], ("error", 404, "model_not_routed"))

    def test_alias_stays_on_strict_routing(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        plan = self._plan(handler)
        body = json.dumps({
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        status, bound, _, _, served = self._bind(handler, plan, "route-deep", body)
        self.assertEqual(status, "ok")
        # The alias resolves through the registry, not the inbound route.
        self.assertEqual(bound.target.provider, "beta")
        self.assertEqual(bound.upstream_model_id, UPSTREAM_MODEL_BETA)

    def test_registered_model_keeps_declared_target(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        plan = self._plan(handler)
        body = json.dumps({
            "model": "deep",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        status, bound, _, _, _ = self._bind(handler, plan, "deep", body)
        self.assertEqual(status, "ok")
        # Declared provider/account identity wins over the inbound route.
        self.assertEqual(bound.target.provider, "beta")
        self.assertEqual(bound.upstream_model_id, UPSTREAM_MODEL_BETA)

    def test_unauthorized_direct_model_rejected(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        perms = PermissionSet(("provider:alpha", "model:other-model"))
        plan = self._plan(handler, perms=perms)
        body = json.dumps({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        outcome = self._bind(handler, plan, "minimax-direct-1", body)
        self.assertEqual(outcome[:3], ("error", 403, "gateway_forbidden"))

    def test_adapter_gap_rejects_without_dispatch(self):
        from gateway.providers.types import (
            AuthScheme, ProviderCapabilities, TranslationMode,
        )

        class _StubAdapter:
            name = "alpha"

            def capabilities(self):
                return ProviderCapabilities(
                    provider="alpha", protocol_family="test",
                    translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
                    auth_scheme=AuthScheme.BEARER,
                    features=frozenset({
                        FEATURE_TOOLS, FEATURE_STREAMING,
                        FEATURE_STRUCTURED_OUTPUT, FEATURE_MULTIMODAL,
                    }),
                )

        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        plan = self._plan(handler, adapter=_StubAdapter())
        # Reasoning metadata with an adapter that explicitly cannot
        # preserve it: rejected, never dispatched.
        body = json.dumps({
            "model": "kimi-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
            "reasoning": {"effort": "high"},
        }).encode()
        outcome = self._bind(handler, plan, "kimi-direct-1", body)
        self.assertEqual(
            outcome[:3], ("error", 422, "model_requirements_unsatisfied"))
        # Tools the adapter does preserve still route.
        plan = self._plan(handler, adapter=_StubAdapter())
        body = json.dumps({
            "model": "kimi-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function",
                       "function": {"name": "f", "parameters": {}}}],
        }).encode()
        status, bound, _, _, _ = self._bind(
            handler, plan, "kimi-direct-1", body)
        self.assertEqual(status, "ok")
        self.assertEqual(bound.target.provider, "alpha")

    def test_no_adapter_with_feature_demand_rejects(self):
        # No bound adapter and a tools-demanding body: no verifiable
        # preservation contract, so reject instead of silently
        # downgrading through verbatim forwarding.
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        plan = self._plan(handler)  # adapter=None
        body = json.dumps({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function",
                       "function": {"name": "f", "parameters": {}}}],
        }).encode()
        outcome = self._bind(handler, plan, "minimax-direct-1", body)
        self.assertEqual(
            outcome[:3], ("error", 422, "model_requirements_unsatisfied"))

    def test_no_adapter_feature_free_keeps_verbatim_contract(self):
        # A feature-free body with no bound adapter keeps legacy
        # byte-preserving behavior.
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        plan = self._plan(handler)  # adapter=None
        body = json.dumps({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        status, bound, _, _, served = self._bind(
            handler, plan, "minimax-direct-1", body)
        self.assertEqual(status, "ok")
        self.assertEqual(bound.target.provider, "alpha")
        self.assertEqual(served, "minimax-direct-1")

    def test_policy_context_ceiling_applies_to_direct_requests(self):
        from gateway.router import Router, RoutingPolicy
        registry = make_registry(
            "https://alpha.example", "https://beta.example")
        router = Router(registry, RoutingPolicy(context_tokens=100))
        handler = self._handler(router)
        plan = self._plan(handler)
        oversized = json.dumps({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 100_000,
        }).encode()
        outcome = self._bind(handler, plan, "minimax-direct-1", oversized)
        self.assertEqual(
            outcome[:3], ("error", 422, "model_requirements_unsatisfied"))
        # A request under the ceiling still routes with unknown model
        # window explicitly marked unknown, never invented.
        small = json.dumps({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        }).encode()
        status, bound, _, _, _ = self._bind(
            handler, plan, "minimax-direct-1", small)
        self.assertEqual(status, "ok")
        self.assertEqual(bound.context_capacity, "unknown")

    def test_enforced_spending_still_requires_a_model(self):
        router = make_router(make_registry(
            "https://alpha.example", "https://beta.example"))
        handler = self._handler(router)
        generation = RuntimeGeneration(
            generation=1,
            config=SimpleNamespace(
                provider_id="alpha", environment_providers={},
                direct_model_mode="provider_passthrough"),
            accounting_service=SimpleNamespace(
                budget_mode="enforce", _strict_unpriced=False),
        )
        route = SimpleNamespace(
            environment=INBOUND_ENV,
            upstream_root="https://alpha.example",
            forwarded_path="/v1/chat/completions")
        plan = RequestPlan(
            logical_request_id="pt-2", generation=generation, route=route,
            principal=SimpleNamespace(name="client-1", permissions=()),
            route_provider="alpha")
        body = json.dumps({
            "messages": [{"role": "user", "content": "hi"}]}).encode()
        outcome = RequestCoordinator(handler).bind_executable_plan(
            plan, body, "", "", "POST")
        self.assertEqual(outcome[:3], ("error", 422, "MISSING_MODEL"))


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
        for (provider, account) in (
                ("alpha", "prod"), ("beta", "lab"),
                (INBOUND_ENV, INBOUND_ENV), ("openrouter", "openrouter")):
            try:
                record = self.manager.select(provider, account)
            except Exception:
                continue
            if record is None:
                continue
            self.assertEqual(
                self.manager.inflight_count(
                    record.credential_id, record.version), 0,
                f"leaked in-flight lease for {provider}/{account}")

    def _post(self, payload: dict, *, headers=None):
        request_headers = {
            "Content-Type": "application/json",
            "X-FI-Local-Client": "freeze-test",
        }
        request_headers.update(headers or {})
        body = json.dumps(payload).encode()
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/v1/chat/completions",
            data=body, method="POST",
            headers=request_headers,
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def _get(self, path: str, *, headers=None):
        request_headers = {"X-FI-Local-Client": "freeze-test"}
        request_headers.update(headers or {})
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            method="GET", headers=request_headers,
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

    def test_capacity_mode_pins_are_released_after_denial_and_settlement(self):
        """Admission owns every pin until a holder accepts or rejects it."""
        import gateway.runtime.capacity_authority as capacity_authority

        capacity_authority.reset_pinned_modes()
        with (mock.patch.dict("os.environ", {"LOCUS_CAPACITY_MODE": "python"}),
              mock.patch.object(capacity_authority, "MAX_PINNED_MODES", 2)):
            with mock.patch.object(GatewayHandler, "_admit_request",
                                   return_value=None):
                status, raw = self._post({
                    "model": "fast",
                    "messages": [{"role": "user", "content": "denied"}],
                })
                self.assertIn(status, (429, 503), raw[:500])

            # A denial must not strand a pin. Successful requests also need
            # the plan's logical id on their holder when no shared-budget
            # ticket is present; otherwise it cannot release at settlement.
            for prompt in ("first", "second"):
                status, raw = self._post({
                    "model": "fast",
                    "messages": [{"role": "user", "content": prompt}],
                })
                self.assertEqual(status, 200, raw[:500])
            # The downstream response can become visible a few instructions
            # before the handler's terminal settlement callback releases the
            # request-owned authority pin. Wait for that lifecycle edge.
            import time
            deadline = time.monotonic() + 1.0
            while capacity_authority._pinned_modes and time.monotonic() < deadline:
                time.sleep(0.005)
            self.assertEqual(capacity_authority._pinned_modes, {})

        self.assertEqual(UpstreamAlpha.request_count, 2)

    def test_unscoped_model_listing_reuses_one_request_plan(self):
        self.manager.register(
            "freeinference", "freeinference", "managed-secret-model-list")
        resolver = GatewayHandler.principal_resolver
        with mock.patch.object(
                resolver, "resolve_cooperative",
                wraps=resolver.resolve_cooperative) as resolve_identity:
            status, raw = self._get("/v1/models")

        self.assertEqual(status, 200, raw[:500])
        self.assertEqual(json.loads(raw)["data"][0]["id"],
                         "provider-native-model")
        self.assertEqual(resolve_identity.call_count, 1)
        self.assertEqual(UpstreamAlpha.request_count, 1)
        self.assertEqual(UpstreamBeta.request_count, 0)

    def test_unified_primary_ingress_uses_application_key_target_scope(self):
        from dataclasses import replace
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        from gateway.security import PrincipalResolver

        with tempfile.TemporaryDirectory() as temp:
            key_path = Path(temp) / "client-keys.json"
            _record, locus_key = ClientAPIKeyStore(key_path).create(
                "opencode", ("openrouter",), ("openrouter",))
            config = GatewayHandler.config
            config.client_identity_mode = "authenticated"
            config.client_credentials = ()
            config.client_key_store_path = str(key_path)
            config.client_key_mode = "unified"
            config.routing_mode = "unified"
            config.production_environments = (INBOUND_ENV, "openrouter")
            config.environment_providers = {
                INBOUND_ENV: "freeinference", "openrouter": "openrouter"}
            config.upstreams = {
                "openrouter": f"http://127.0.0.1:{self.beta_port}",
                "groq": f"http://127.0.0.1:{self.alpha_port}",
            }
            config.production_environments = (
                INBOUND_ENV, "openrouter", "groq")
            config.environment_providers["groq"] = "groq"
            config.client_permissions = {"opencode": (
                "traffic:use", "provider:openrouter", "account:openrouter",
                "model:deep", "model:route-deep")}
            config.client_quotas = {
                "opencode": {"max_concurrent_requests": 2}}
            from gateway.security.client_key_policy import (
                application_key_grant_error,
            )
            self.assertEqual(application_key_grant_error(
                config, "opencode", ("openrouter",)), "")
            for controller in GatewayHandler.admission_controllers.values():
                controller.config = config
            self.manager.register(
                "openrouter", "lab", SECRET_BETA + "-neutral", actor="op")
            registry = make_registry(
                f"http://127.0.0.1:{self.alpha_port}",
                f"http://127.0.0.1:{self.beta_port}",
                beta_environment="openrouter")
            registry = ModelRegistry([
                replace(registry.get("fast"), provider="freeinference",
                        account="freeinference"),
                replace(registry.get("deep"), provider="openrouter",
                        account="lab"),
            ])
            GatewayHandler.model_router = make_router(registry)
            GatewayHandler.principal_resolver = PrincipalResolver(
                permissions_by_client=config.client_permissions,
                quotas_by_client=config.client_quotas,
            )

            auth = {"Authorization": "Bearer " + locus_key}
            status, raw = self._post({
                "model": "route-deep",
                "messages": [{"role": "user", "content": "hi"}],
            }, headers=auth)
            self.assertEqual(status, 200, raw[:500])
            self.assertEqual(UpstreamBeta.request_count, 1)
            self.assertEqual(UpstreamAlpha.request_count, 0)

            # Explicitly naming the primary environment remains scoped even
            # when unified routing is enabled. Reject before parsing the body
            # or reaching the primary provider.
            scoped_primary = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/{INBOUND_ENV}/v1/chat/completions",
                data=b"not-json", method="POST",
                headers={"Content-Type": "application/json", **auth},
            )
            try:
                with urllib.request.urlopen(
                        scoped_primary, timeout=10) as response:
                    scoped_status, scoped_raw = response.status, response.read()
            except urllib.error.HTTPError as exc:
                scoped_status, scoped_raw = exc.code, exc.read()
            self.assertEqual(scoped_status, 403, scoped_raw[:500])
            self.assertEqual(UpstreamAlpha.request_count, 0)

            # An explicit environment path remains an early scope check,
            # even in unified mode. Invalid JSON would produce 400 if the
            # request body were read before the key's route scope was checked.
            scoped_request = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/groq/v1/chat/completions",
                data=b"not-json", method="POST",
                headers={"Content-Type": "application/json", **auth},
            )
            try:
                with urllib.request.urlopen(scoped_request, timeout=10) as response:
                    scoped_status, scoped_raw = response.status, response.read()
            except urllib.error.HTTPError as exc:
                scoped_status, scoped_raw = exc.code, exc.read()
            self.assertEqual(scoped_status, 403, scoped_raw[:500])
            self.assertEqual(UpstreamAlpha.request_count, 0)

            status, raw = self._post({
                "model": "route-fast",
                "messages": [{"role": "user", "content": "must be denied"}],
            }, headers=auth)
            self.assertIn(status, (403, 404), raw[:500])
            self.assertEqual(UpstreamAlpha.request_count, 0)

            status, raw = self._get("/v1/models", headers=auth)
            self.assertEqual(status, 200, raw[:500])
            self.assertEqual(
                {row["id"] for row in json.loads(raw)["data"]},
                {"deep", "route-deep"})

    def test_application_key_cannot_escape_its_scope_through_alias_routing(self):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        from gateway.security import PrincipalResolver

        with tempfile.TemporaryDirectory() as temp:
            key_path = Path(temp) / "client-keys.json"
            _record, locus_key = ClientAPIKeyStore(key_path).create(
                "muse", [INBOUND_ENV, "openrouter"],
                [INBOUND_ENV, "openrouter"],
                models=["route-deep"],
                providers=[INBOUND_ENV])
            config = GatewayHandler.config
            config.client_identity_mode = "authenticated"
            config.client_credentials = ()
            config.client_key_store_path = str(key_path)
            config.production_environments = (INBOUND_ENV, "openrouter")
            config.upstreams = {
                "openrouter": f"http://127.0.0.1:{self.beta_port}"}
            config.environment_providers = {
                INBOUND_ENV: "freeinference", "openrouter": "openrouter"}
            config.client_permissions = {"muse": (
                "traffic:use", "provider:freeinference",
                "provider:openrouter", "account:freeinference",
                "account:openrouter",
                "model:route-deep", "model:deep")}
            config.client_quotas = {
                "muse": {"max_concurrent_requests": 2}}
            for controller in GatewayHandler.admission_controllers.values():
                controller.config = config
            from dataclasses import replace as dc_replace
            registry = make_registry(
                f"http://127.0.0.1:{self.alpha_port}",
                f"http://127.0.0.1:{self.beta_port}")
            registry = ModelRegistry([
                registry.get("fast"),
                dc_replace(registry.get("deep"), provider="openrouter"),
            ])
            GatewayHandler.model_router = make_router(registry)
            GatewayHandler.principal_resolver = PrincipalResolver(
                permissions_by_client=config.client_permissions,
                quotas_by_client=config.client_quotas,
            )

            status, raw = self._post({
                "model": "route-deep",
                "messages": [{"role": "user", "content": "hi"}],
            }, headers={"Authorization": "Bearer " + locus_key})

        self.assertEqual(status, 404, raw[:500])
        self.assertEqual(UpstreamBeta.request_count, 0)
        self.assertEqual(UpstreamAlpha.request_count, 0)

    def test_application_key_model_catalog_intersects_provider_and_model_scope(self):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        from gateway.security import PrincipalResolver

        with tempfile.TemporaryDirectory() as temp:
            key_path = Path(temp) / "client-keys.json"
            _record, locus_key = ClientAPIKeyStore(key_path).create(
                "muse", [INBOUND_ENV, "openrouter"],
                [INBOUND_ENV, "openrouter"],
                models=["route-fast"], providers=[INBOUND_ENV])
            config = GatewayHandler.config
            config.client_identity_mode = "authenticated"
            config.client_credentials = ()
            config.client_key_store_path = str(key_path)
            config.client_key_mode = "hybrid"
            config.production_environments = (INBOUND_ENV, "openrouter")
            config.environment_providers = {
                INBOUND_ENV: INBOUND_ENV, "openrouter": "openrouter"}
            config.upstreams = {
                "openrouter": f"http://127.0.0.1:{self.beta_port}"}
            config.client_permissions = {"muse": (
                "traffic:use", "provider:freeinference", "provider:openrouter",
                "account:freeinference", "account:openrouter",
                "model:route-fast", "model:deep")}
            config.client_quotas = {
                "muse": {"max_concurrent_requests": 2}}
            for controller in GatewayHandler.admission_controllers.values():
                controller.config = config
            from dataclasses import replace as dc_replace
            registry = make_registry(
                f"http://127.0.0.1:{self.alpha_port}",
                f"http://127.0.0.1:{self.beta_port}")
            registry = ModelRegistry([
                dc_replace(registry.get("fast"), provider=INBOUND_ENV,
                           account=INBOUND_ENV),
                dc_replace(registry.get("deep"), provider="openrouter",
                           account="lab"),
            ])
            self.manager.register(
                INBOUND_ENV, INBOUND_ENV, "managed-secret-catalog-alpha")
            self.manager.register(
                "openrouter", "lab", "managed-secret-catalog-openrouter")
            GatewayHandler.model_router = make_router(registry)
            GatewayHandler.principal_resolver = PrincipalResolver(
                permissions_by_client=config.client_permissions,
                quotas_by_client=config.client_quotas,
            )

            responses = [self._get(
                path, headers={"Authorization": "Bearer " + locus_key})
                for path in ("/v1/models", "/anthropic/v1/models")]

        for index, (status, raw) in enumerate(responses):
            self.assertEqual(status, 200, raw[:500])
            payload = json.loads(raw)
            if index == 0:
                self.assertEqual(payload["object"], "list")
            else:
                self.assertFalse(payload["has_more"])
            model_ids = {item["id"] for item in payload["data"]}
            self.assertEqual(model_ids, {"route-fast"})
        self.assertEqual(UpstreamAlpha.request_count, 0)
        self.assertEqual(UpstreamBeta.request_count, 0)

    def test_application_key_modes_bind_routes_capabilities_and_catalogs(self):
        from dataclasses import replace
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        from gateway.security import PrincipalResolver

        cases = (
            ("unified", (INBOUND_ENV, "openrouter"),
             ("fast", "deep", "route-fast", "route-deep"),
             ("freeinference", "openrouter"),
             ("freeinference", "openrouter"), None),
            ("provider_isolated", (INBOUND_ENV,),
             ("fast", "deep", "route-fast", "route-deep"),
             ("freeinference", "openrouter"),
             ("freeinference", "openrouter"),
             {"providers": ("freeinference",),
              "accounts": ("freeinference",)}),
            ("hybrid", (INBOUND_ENV, "openrouter"),
             ("fast", "deep", "route-fast", "route-deep"),
             ("freeinference", "openrouter"),
             ("freeinference", "openrouter"),
             {"models": ("fast", "deep", "route-fast", "route-deep"),
              "providers": ("freeinference",),
              "accounts": ("freeinference",)}),
        )
        self.manager.register(
            INBOUND_ENV, INBOUND_ENV, SECRET_ALPHA + "-app-mode", actor="op")
        self.manager.register(
            "openrouter", "openrouter", SECRET_BETA + "-app-mode", actor="op")
        for (mode, environments, model_grants, provider_grants,
             account_grants, restrictions) in cases:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temp:
                reset_upstreams()
                config = GatewayHandler.config
                config.client_identity_mode = "authenticated"
                config.client_credentials = ()
                config.client_key_store_path = str(
                    Path(temp) / "client-keys.json")
                config.client_key_mode = mode
                config.production_environments = (INBOUND_ENV, "openrouter")
                config.environment_providers = {
                    INBOUND_ENV: INBOUND_ENV, "openrouter": "openrouter"}
                config.upstreams = {
                    "openrouter": f"http://127.0.0.1:{self.beta_port}"}
                config.client_permissions = {"app": (
                    "traffic:use",
                    *(f"model:{model}" for model in model_grants),
                    *(f"provider:{provider}" for provider in provider_grants),
                    *(f"account:{account}" for account in account_grants),
                )}
                config.client_quotas = {
                    "app": {"max_concurrent_requests": 2}}
                for controller in GatewayHandler.admission_controllers.values():
                    controller.config = config

                GatewayHandler.credential_manager = self.manager
                GatewayHandler.principal_resolver = PrincipalResolver(
                    permissions_by_client=config.client_permissions,
                    quotas_by_client=config.client_quotas,
                )
                registry = make_registry(
                    f"http://127.0.0.1:{self.alpha_port}",
                    f"http://127.0.0.1:{self.beta_port}")
                fast = replace(
                    registry.get("fast"), provider=INBOUND_ENV,
                    account=INBOUND_ENV,
                    capabilities=replace(
                        registry.get("fast").capabilities,
                        features=frozenset()),
                )
                deep = replace(
                    registry.get("deep"), provider="openrouter",
                    account="openrouter")
                GatewayHandler.model_router = make_router(
                    ModelRegistry([fast, deep]))
                kwargs = restrictions or {}
                _record, locus_key = ClientAPIKeyStore(
                    config.client_key_store_path).create(
                        "app", environments, config.production_environments,
                        models=kwargs.get("models"),
                        providers=kwargs.get("providers"),
                        accounts=kwargs.get("accounts"),
                    )
                auth = {"Authorization": "Bearer " + locus_key}

                # The alias resolves to the pinned target model and only its
                # provider receives the request under every issuance mode.
                status, raw = self._post({
                    "model": "route-fast",
                    "messages": [{"role": "user", "content": "hi"}],
                }, headers=auth)
                self.assertEqual(status, 200, raw[:500])
                self.assertEqual(
                    json.loads(UpstreamAlpha.last_body)["model"],
                    "alpha/fast-1")
                self.assertEqual(UpstreamAlpha.request_count, 1)
                self.assertEqual(UpstreamBeta.request_count, 0)
                self.assertEqual(
                    UpstreamAlpha.last_headers.get("Authorization"),
                    "Bearer " + SECRET_ALPHA + "-app-mode")

                # An explicit model id also keeps its provider and upstream
                # model identity under every credential mode.
                reset_upstreams()
                status, raw = self._post({
                    "model": "fast",
                    "messages": [{"role": "user", "content": "hi"}],
                }, headers=auth)
                self.assertEqual(status, 200, raw[:500])
                self.assertEqual(UpstreamAlpha.request_count, 1)
                self.assertEqual(UpstreamBeta.request_count, 0)
                self.assertEqual(
                    json.loads(UpstreamAlpha.last_body)["model"],
                    "alpha/fast-1")

                # Unsupported tool requirements fail explicitly before either
                # provider is contacted for every key mode.
                reset_upstreams()
                status, raw = self._post({
                    "model": "route-fast",
                    "messages": [{"role": "user", "content": "hi"}],
                    "tools": [{"type": "function", "function": {
                        "name": "lookup", "parameters": {
                            "type": "object", "properties": {}}}}],
                }, headers=auth)
                self.assertEqual(status, 422, raw[:500])
                self.assertEqual(UpstreamAlpha.request_count, 0)
                self.assertEqual(UpstreamBeta.request_count, 0)

                unsupported_requirements = (
                    ("reasoning", {"reasoning": {"effort": "high"}}),
                    ("vision", {"messages": [{"role": "user", "content": [
                        {"type": "text", "text": "describe this"},
                        {"type": "image_url", "image_url": {
                            "url": "https://example.invalid/image.png"}},
                    ]}]}),
                    ("structured_output", {"response_format": {
                        "type": "json_object"}}),
                    ("streaming", {"stream": True}),
                )
                for requirement, fields in unsupported_requirements:
                    with self.subTest(mode=mode, requirement=requirement):
                        reset_upstreams()
                        payload = {
                            "model": "route-fast",
                            "messages": [{"role": "user", "content": "hi"}],
                            **fields,
                        }
                        status, raw = self._post(payload, headers=auth)
                        self.assertEqual(status, 422, raw[:500])
                        self.assertEqual(UpstreamAlpha.request_count, 0)
                        self.assertEqual(UpstreamBeta.request_count, 0)

                if mode == "unified":
                    # One unified key inherits both explicitly granted
                    # provider routes, with each upstream identity preserved.
                    status, raw = self._post({
                        "model": "route-deep",
                        "messages": [{"role": "user", "content": "hi"}],
                    }, headers=auth)
                    self.assertEqual(status, 200, raw[:500])
                    self.assertEqual(UpstreamBeta.request_count, 1)
                    self.assertEqual(UpstreamAlpha.request_count, 0)
                    self.assertEqual(
                        json.loads(UpstreamBeta.last_body)["model"],
                        UPSTREAM_MODEL_BETA)
                    self.assertEqual(
                        UpstreamBeta.last_headers.get("Authorization"),
                        "Bearer " + SECRET_BETA + "-app-mode")
                else:
                    # The bound provider or the narrower hybrid key prevents
                    # crossing to openrouter, with no upstream dispatch.
                    status, raw = self._post({
                        "model": "route-deep",
                        "messages": [{"role": "user", "content": "hi"}],
                    }, headers=auth)
                    self.assertEqual(status, 404, raw[:500])
                    self.assertEqual(UpstreamAlpha.request_count, 0)
                    self.assertEqual(UpstreamBeta.request_count, 0)

                for path in ("/v1/models", "/anthropic/v1/models"):
                    before_counts = (UpstreamAlpha.request_count,
                                     UpstreamBeta.request_count)
                    status, raw = self._get(path, headers=auth)
                    self.assertEqual(status, 200, raw[:500])
                    visible = {item["id"] for item in json.loads(raw)["data"]}
                    expected = ({"route-fast", "route-deep"}
                                if mode == "unified" else {"route-fast"})
                    expected |= {"fast"}
                    if mode == "unified":
                        expected.add("deep")
                    self.assertEqual(visible, expected)
                    self.assertEqual(
                        (UpstreamAlpha.request_count, UpstreamBeta.request_count),
                        before_counts)

    def test_fallback_dispatch_stays_within_the_application_key_scope(self):
        from dataclasses import replace
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        from gateway.security import PrincipalResolver

        all_models = ("fast", "deep", "route-fast", "route-deep")
        all_providers = ("freeinference", "openrouter")
        all_accounts = ("freeinference", "openrouter")
        for mode in ("unified", "hybrid"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temp:
                reset_upstreams()
                config = GatewayHandler.config
                config.client_identity_mode = "authenticated"
                config.client_credentials = ()
                config.client_key_store_path = str(
                    Path(temp) / "client-keys.json")
                config.client_key_mode = mode
                config.production_environments = (INBOUND_ENV, "openrouter")
                config.environment_providers = {
                    INBOUND_ENV: INBOUND_ENV, "openrouter": "openrouter"}
                config.upstreams = {
                    "openrouter": f"http://127.0.0.1:{self.beta_port}"}
                config.client_permissions = {"app": (
                    "traffic:use",
                    *(f"model:{model}" for model in all_models),
                    *(f"provider:{provider}" for provider in all_providers),
                    *(f"account:{account}" for account in all_accounts),
                )}
                config.client_quotas = {
                    "app": {"max_concurrent_requests": 2}}
                for controller in GatewayHandler.admission_controllers.values():
                    controller.config = config
                self.manager.register(
                    INBOUND_ENV, INBOUND_ENV,
                    SECRET_ALPHA + "-fallback", actor="op")
                self.manager.register(
                    "openrouter", "openrouter",
                    SECRET_BETA + "-fallback", actor="op")
                GatewayHandler.credential_manager = self.manager
                GatewayHandler.principal_resolver = PrincipalResolver(
                    permissions_by_client=config.client_permissions,
                    quotas_by_client=config.client_quotas,
                )
                registry = make_registry(
                    f"http://127.0.0.1:{self.alpha_port}",
                    f"http://127.0.0.1:{self.beta_port}")
                fast = replace(
                    registry.get("fast"), provider=INBOUND_ENV,
                    account=INBOUND_ENV, equivalent_group="chat-family")
                deep = replace(
                    registry.get("deep"), provider="openrouter",
                    account="openrouter", equivalent_group="chat-family")
                router = Router(
                    ModelRegistry([fast, deep]),
                    RoutingPolicy(
                        preferred_targets=("fast", "deep"),
                        permitted_fallbacks={"fast": ("deep",)},
                        health={"fast": False, "deep": True},
                    ),
                )
                GatewayHandler.model_router = router
                restrictions = ({
                    "providers": ("freeinference",),
                    "accounts": ("freeinference",),
                } if mode == "hybrid" else {})
                _record, locus_key = ClientAPIKeyStore(
                    config.client_key_store_path).create(
                        "app", (INBOUND_ENV, "openrouter"),
                        config.production_environments,
                        models=(all_models if mode == "hybrid" else None),
                        providers=restrictions.get("providers"),
                        accounts=restrictions.get("accounts"),
                    )

                request_payload = {
                    "model": "route-fast",
                    "messages": [{"role": "user", "content": "hi"}],
                }
                if mode == "hybrid":
                    with mock.patch.object(
                            router, "resolve", wraps=router.resolve) as resolve:
                        status, raw = self._post(
                            request_payload,
                            headers={"Authorization": "Bearer " + locus_key})
                    fallback_calls = [
                        call for call in resolve.call_args_list
                        if call.args and call.args[0] == "deep"]
                    self.assertEqual(len(fallback_calls), 1)
                    fallback_policy = fallback_calls[0].kwargs["permissions"]
                    self.assertEqual(
                        fallback_policy.key_providers, ("freeinference",))
                    self.assertEqual(
                        fallback_policy.key_accounts, ("freeinference",))
                else:
                    status, raw = self._post(
                        request_payload,
                        headers={"Authorization": "Bearer " + locus_key})
                if mode == "unified":
                    self.assertEqual(status, 200, raw[:500])
                    self.assertEqual(UpstreamAlpha.request_count, 0)
                    self.assertEqual(UpstreamBeta.request_count, 1)
                    self.assertEqual(
                        json.loads(UpstreamBeta.last_body)["model"],
                        UPSTREAM_MODEL_BETA)
                    self.assertEqual(
                        UpstreamBeta.last_headers.get("Authorization"),
                        "Bearer " + SECRET_BETA + "-fallback")
                else:
                    self.assertEqual(status, 503, raw[:500])
                    self.assertEqual(
                        json.loads(raw)["error"]["code"], "model_unroutable")
                    self.assertEqual(UpstreamAlpha.request_count, 0)
                    self.assertEqual(UpstreamBeta.request_count, 0)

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

    def test_request_input_policy_uses_pinned_generation_config(self):
        from dataclasses import replace
        from gateway.runtime import handler_proxy

        original_prepare = handler_proxy.prepare_proxy_request

        def prepare_then_stale_handler(handler, *args, **kwargs):
            prepared = original_prepare(handler, *args, **kwargs)
            handler.config = replace(
                handler.config,
                input_guard_mode="enforce",
                input_hard_limit_tokens=1,
            )
            return prepared

        request = {
            "model": "route-deep",
            "messages": [{"role": "user", "content": "hi"}],
        }
        with mock.patch.object(
                handler_proxy, "prepare_proxy_request",
                side_effect=prepare_then_stale_handler):
            status, raw = self._post(request)
        self.assertEqual(status, 200, raw[:500])
        self.assertEqual(UpstreamBeta.request_count, 1)
        self.assertEqual(UpstreamAlpha.request_count, 0)

    def test_observe_mode_allows_oversized_request_to_continue(self):
        self._install_router(beta_context_window=250_000)
        GatewayHandler.config.input_guard_mode = "observe"
        GatewayHandler.config.input_hard_limit_tokens = 128_000
        captured = []
        settled = threading.Event()
        original_log_request = GatewayHandler._log_request
        def capture_log(handler, entry, **kwargs):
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
        self.assertEqual(status, 422, raw[:500])
        self.assertEqual(
            json.loads(raw)["error"]["code"], "model_requirements_unsatisfied")
        self.assertEqual(UpstreamAlpha.request_count, 0)
        self.assertEqual(UpstreamBeta.request_count, 0)

    def _enable_provider_passthrough(self):
        import dataclasses
        GatewayHandler.config = dataclasses.replace(
            GatewayHandler.config,
            direct_model_mode="provider_passthrough")
        self.manager.register(
            "freeinference", "freeinference",
            "managed-secret-fi-003", actor="op")

    def test_passthrough_direct_model_routes_to_inbound_provider(self):
        # The registry declares only route-fast/route-deep; the requested
        # model is in neither. In passthrough mode it binds to the
        # authorized inbound provider instead of 404ing.
        self._enable_provider_passthrough()
        status, raw = self._post({
            "model": "minimax-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        })
        self.assertEqual(status, 200, raw[:500])
        self.assertEqual(UpstreamAlpha.request_count, 1)
        self.assertEqual(UpstreamBeta.request_count, 0)
        self.assertEqual(
            json.loads(UpstreamAlpha.last_body)["model"], "minimax-direct-1")

    def test_passthrough_kimi_style_direct_model_routes(self):
        self._enable_provider_passthrough()
        status, raw = self._post({
            "model": "kimi-direct-1",
            "messages": [{"role": "user", "content": "hi"}],
        })
        self.assertEqual(status, 200, raw[:500])
        self.assertEqual(UpstreamAlpha.request_count, 1)
        self.assertEqual(UpstreamBeta.request_count, 0)
        self.assertEqual(
            json.loads(UpstreamAlpha.last_body)["model"], "kimi-direct-1")

    def test_passthrough_concurrent_direct_models_both_route(self):
        import concurrent.futures
        self._enable_provider_passthrough()

        def post(model):
            return self._post({
                "model": model,
                "messages": [{"role": "user", "content": "hi"}],
            })

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            first, second = list(pool.map(
                post, ["minimax-direct-1", "kimi-direct-1"]))
        self.assertEqual(first[0], 200, first[1][:500])
        self.assertEqual(second[0], 200, second[1][:500])
        # Both distinct direct models dispatched through the shared
        # inbound admission without cross-talk or rejection.
        self.assertEqual(UpstreamAlpha.request_count, 2)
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

    def test_retry_keeps_key_scoped_provider_account_model_and_credential(self):
        import dataclasses
        import time
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        from gateway.security import PrincipalResolver

        _RetryTargetUpstream.reset()
        import socket
        port_probe = socket.socket()
        port_probe.bind(("127.0.0.1", 0))
        retry_port = port_probe.getsockname()[1]
        port_probe.close()
        retry_root = f"http://127.0.0.1:{retry_port}"
        retry_server = None
        try:
            config = dataclasses.replace(
                GatewayHandler.config,
                client_identity_mode="authenticated",
                client_credentials=(),
                client_key_store_path=str(
                    Path(tempfile.mkdtemp()) / "retry-keys.json"),
                client_key_mode="hybrid",
                production_environments=(INBOUND_ENV,),
                environment_providers={INBOUND_ENV: INBOUND_ENV},
                retry_base_seconds=0.5,
                retry_max_seconds=0.5,
                retry_jitter=0,
                max_retries_small=2,
            )
            GatewayHandler.config = config
            retry_credential = SECRET_ALPHA + "-retry"
            self.manager.register(
                INBOUND_ENV, INBOUND_ENV, retry_credential, actor="op")
            for controller in GatewayHandler.admission_controllers.values():
                controller.config = config
            config.client_permissions = {"retry-app": (
                "traffic:use", "model:deep", "model:route-deep",
                f"provider:{INBOUND_ENV}", f"account:{INBOUND_ENV}")}
            config.client_quotas = {
                "retry-app": {"max_concurrent_requests": 2}}
            GatewayHandler.principal_resolver = PrincipalResolver(
                permissions_by_client=config.client_permissions,
                quotas_by_client=config.client_quotas,
            )
            initial = make_registry(
                f"http://127.0.0.1:{self.alpha_port}", retry_root)
            initial_deep = dataclasses.replace(
                initial.get("deep"), provider=INBOUND_ENV,
                account=INBOUND_ENV)
            GatewayHandler.model_router = Router(
                ModelRegistry([initial.get("fast"), initial_deep]),
                RoutingPolicy(preferred_targets=("fast", "deep"), health={}),
            )
            key_path = config.client_key_store_path
            _record, locus_key = ClientAPIKeyStore(key_path).create(
                "retry-app", (INBOUND_ENV,), (INBOUND_ENV,),
                models=("deep", "route-deep"),
                providers=(INBOUND_ENV,), accounts=(INBOUND_ENV,))

            result = {}

            def send_request():
                result["response"] = self._post({
                    "model": "route-deep",
                    "messages": [{"role": "user", "content": "retry"}],
                }, headers={"Authorization": "Bearer " + locus_key})

            request_thread = threading.Thread(target=send_request)
            request_thread.start()
            # The first connection is refused before dispatch, which is
            # retryable without assuming that an executed inference is safe
            # to replay. Publish a new alias target during the bounded wait.
            time.sleep(0.15)
            self.assertTrue(request_thread.is_alive(),
                            f"request ended before the pinned retry: {result}")

            # If a retry resolves the alias again, it now points at a
            # different provider/account/model. The key allows only the
            # original freeinference target.
            changed = make_registry(
                f"http://127.0.0.1:{self.alpha_port}",
                f"http://127.0.0.1:{self.alpha_port}")
            changed_deep = dataclasses.replace(
                changed.get("deep"), provider="alpha", account="prod",
                upstream_model_id="alpha/rebound")
            GatewayHandler.model_router = type(GatewayHandler.model_router)(
                ModelRegistry([changed.get("fast"), changed_deep]),
                RoutingPolicy(preferred_targets=("fast", "deep"), health={}),
            )
            retry_server = HTTPServer(
                ("127.0.0.1", retry_port), _RetryTargetUpstream)
            retry_thread = threading.Thread(
                target=retry_server.serve_forever, daemon=True)
            retry_thread.start()
            request_thread.join(timeout=20)
            self.assertFalse(request_thread.is_alive(), "request did not finish")
            status, raw = result["response"]
            self.assertEqual(status, 200, raw[:500])

            with _RetryTargetUpstream.lock:
                calls = list(_RetryTargetUpstream.calls)
            self.assertEqual(len(calls), 1,
                             "expected one dispatched retry after NOT_SENT")
            self.assertEqual(UpstreamAlpha.request_count, 0)
            for headers, body in calls:
                self.assertEqual(
                    headers.get("Authorization"), "Bearer " + retry_credential)
                self.assertEqual(json.loads(body)["model"], UPSTREAM_MODEL_BETA)
        finally:
            if retry_server is not None:
                retry_server.shutdown()
                retry_server.server_close()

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

    def test_unified_v1_frontdoor_reaches_two_providers(self):
        import dataclasses

        self._install_router(beta_environment="staging")
        GatewayHandler.config = dataclasses.replace(
            GatewayHandler.config, routing_mode="unified")
        for model in ("route-fast", "route-deep"):
            status, raw = self._post({
                "model": model,
                "messages": [{"role": "user", "content": "hi"}],
            })
            self.assertEqual(status, 200, raw[:500])
            self.assertEqual(json.loads(raw)["model"], "served-by-mock")
        self.assertEqual(UpstreamAlpha.request_count, 1)
        self.assertEqual(UpstreamBeta.request_count, 1)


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

    The refusal is the ADAPTER's knowledge: the router asks the bound
    adapter -- the one the shared selector binds for the routed
    (provider, environment) -- and translates its answer. A provider
    NAME never decides the outcome, so the check cannot drift onto an
    adapter the deployment never bound.
    """

    BODY_UNICODE = _compat_tool_body(r"^\p{L}+$")
    BODY_CLEAN = _compat_tool_body(r"^[a-z]+$")

    @staticmethod
    def _freeinference_adapter():
        from gateway.providers.freeinference import FreeInferenceAdapter
        return FreeInferenceAdapter()

    def test_freeinference_refuses_unicode_property_pattern(self):
        from gateway.router.execution import check_provider_schema_compatibility
        result = check_provider_schema_compatibility(
            self.BODY_UNICODE, self._freeinference_adapter())
        self.assertIsNotNone(result)
        status, code, message = result
        self.assertEqual(status, 400)
        self.assertEqual(code, "SCHEMA_PATTERN_UNSUPPORTED")
        self.assertIn("\\p{L}", message)

    def test_the_refusal_follows_the_adapter_not_the_provider_name(self):
        """The bound adapter decides; the caller never names a provider."""
        from gateway.router.execution import check_provider_schema_compatibility

        class _Refuses:
            def schema_incompatibility_reason(self, body):
                return "this adapter refuses the pattern"

        result = check_provider_schema_compatibility(
            self.BODY_UNICODE, _Refuses())
        self.assertIsNotNone(result)
        self.assertEqual(result[0], 400)
        self.assertEqual(result[1], "SCHEMA_PATTERN_UNSUPPORTED")

    def test_an_adapter_without_the_constraint_gets_no_opinion(self):
        from gateway.router.execution import check_provider_schema_compatibility
        from gateway.providers.base import ProviderAdapter

        class _Plain(ProviderAdapter):
            name = "plain"

            def capabilities(self):
                raise NotImplementedError

            def build_request(self, *args, **kwargs):
                raise NotImplementedError

            def classify_error(self, response):
                return None

            def parse_usage(self, *args, **kwargs):
                raise NotImplementedError

            def interpret_stream(self, chunks):
                return iter(())

            def transport_policy(self):
                raise NotImplementedError

        self.assertIsNone(
            check_provider_schema_compatibility(self.BODY_UNICODE, _Plain()))
        self.assertIsNone(
            check_provider_schema_compatibility(self.BODY_UNICODE, None))

    def test_clean_body_passes_for_freeinference(self):
        from gateway.router.execution import check_provider_schema_compatibility
        self.assertIsNone(check_provider_schema_compatibility(
            self.BODY_CLEAN, self._freeinference_adapter()))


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
