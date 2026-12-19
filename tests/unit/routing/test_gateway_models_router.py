"""Focused unit tests for gateway.models + gateway.router (Phase 3b).

Covers: distinct identity kinds, RouteTarget -> RouteContext conversion,
alias validation and deterministic resolution, the ModelRegistry catalog and
unknown-model errors, the routing filter chain (permission -> capability ->
context -> budget -> health), typed failure distinctions, decision audit
trail, and conservative fallback ("never silently substitute").
"""

from __future__ import annotations

import unittest

from gateway.models import (
    AliasResolutionError,
    AliasTable,
    AliasValidationError,    ModelCapabilities,
    ModelRegistry,
    ModelRegistryError,
    ModelSpec,
    UnknownModelError,
)
from gateway.router import (
    AllUnhealthyError,
    FallbackDeniedError,
    NoCapabilityMatchError,
    NotPermittedError,
    REJECT_BUDGET,
    REJECT_CAPABILITY,
    REJECT_CONTEXT,
    REJECT_HEALTH,
    REJECT_PERMISSION,
    Rejection,
    RouteTarget,
    Router,
    RoutingDecision,
    RoutingPolicy,
    UnknownRequestModelError,
)
from gateway.security import (
    PERMISSION_ALL,
    PERMISSION_TRAFFIC,
    PermissionSet,
)

FEATURE_TOOLS = "tools"
FEATURE_STRUCTURED_OUTPUT = "structured_output"
FEATURE_STREAMING = "streaming"
FEATURE_MULTIMODAL = "multimodal"
FEATURE_REASONING = "reasoning"


def full_permissions() -> PermissionSet:
    return PermissionSet((PERMISSION_ALL,))


def make_registry() -> ModelRegistry:
    """Two-provider registry:

    * fast-a  : provider "alpha", account "prod", cheap, tools+streaming
    * deep-a  : provider "alpha", account "prod", reasoning+tools, 128k window
    * fast-b  : provider "beta",  account "lab",  cheap, tools+streaming
    * deep-b  : provider "beta",  account "lab",  reasoning+multimodal, 200k
    """
    return ModelRegistry(
        [
            ModelSpec(
                model_id="fast-a",
                provider="alpha",
                account="prod",
                upstream_model_id="alpha/fast-1",
                capabilities=ModelCapabilities(
                    features=frozenset({FEATURE_TOOLS, FEATURE_STREAMING}),
                    context_window=32_000,
                ),
                environment="prod",
                upstream_root="https://alpha.example",
                forwarded_path="/v1/fast",
                aliases=("code-fast", "default"),
            ),
            ModelSpec(
                model_id="deep-a",
                provider="alpha",
                account="prod",
                upstream_model_id="alpha/deep-1",
                capabilities=ModelCapabilities(
                    features=frozenset(
                        {FEATURE_TOOLS, FEATURE_STREAMING, FEATURE_REASONING}
                    ),
                    context_window=128_000,
                ),
                environment="prod",
                upstream_root="https://alpha.example",
                forwarded_path="/v1/deep",
                aliases=("code-deep", "default"),
            ),
            ModelSpec(
                model_id="fast-b",
                provider="beta",
                account="lab",
                upstream_model_id="beta/fast-1",
                capabilities=ModelCapabilities(
                    features=frozenset({FEATURE_TOOLS, FEATURE_STREAMING}),
                    context_window=32_000,
                ),
                environment="lab",
                upstream_root="https://beta.example",
                forwarded_path="/v1/fast",
                aliases=("local-general", "default"),
            ),
            ModelSpec(
                model_id="deep-b",
                provider="beta",
                account="lab",
                upstream_model_id="beta/deep-1",
                capabilities=ModelCapabilities(
                    features=frozenset(
                        {FEATURE_REASONING, FEATURE_MULTIMODAL, FEATURE_STREAMING}
                    ),
                    context_window=200_000,
                ),
                environment="lab",
                upstream_root="https://beta.example",
                forwarded_path="/v1/deep",
                aliases=("research-large", "default"),
            ),
        ]
    )


def make_router(registry: ModelRegistry | None = None, **policy_kwargs) -> Router:
    registry = registry or make_registry()
    policy_kwargs.setdefault(
        "preferred_targets", ("fast-a", "deep-a", "fast-b", "deep-b")
    )
    policy_kwargs.setdefault("health", {})
    return Router(registry, RoutingPolicy(**policy_kwargs))


class TestFiveIdentities(unittest.TestCase):
    """The five identities are distinct and never compare equal across kinds."""

    def test_route_target_keeps_identities_distinct(self) -> None:
        target = RouteTarget(
            provider="alpha",
            account="prod",
            model_id="alpha/fast-1",
            environment="prod",
            upstream_root="https://alpha.example",
            forwarded_path="/v1/fast",
            credential_id="cred-7",
            registry_model="fast-a",
        )
        self.assertEqual(target.provider, "alpha")
        self.assertEqual(target.account, "prod")
        self.assertEqual(target.model_id, "alpha/fast-1")
        self.assertEqual(target.credential_id, "cred-7")
        self.assertNotEqual(target.provider, target.account)
        self.assertNotEqual(target.account, target.model_id)
        self.assertNotEqual(target.model_id, target.credential_id)
        # The credential field is a reference, never a secret payload.
        self.assertNotIn("sk-", target.as_dict()["credential_id"])

    def test_model_spec_keeps_registry_key_and_upstream_model_distinct(self) -> None:
        spec = ModelSpec(
            model_id="fast-a",
            provider="alpha",
            account="prod",
            upstream_model_id="alpha/fast-1",
        )
        self.assertEqual(spec.model_id, "fast-a")
        self.assertEqual(spec.upstream_model_id, "alpha/fast-1")
        self.assertEqual(spec.provider, "alpha")
        self.assertEqual(spec.account, "prod")

    def test_route_target_to_route_context_preserves_triple(self) -> None:
        target = RouteTarget(
            provider="alpha",
            account="prod",
            model_id="alpha/fast-1",
            environment="prod",
            upstream_root="https://alpha.example",
            forwarded_path="/v1/fast",
        )
        ctx = target.to_route_context()
        self.assertEqual(ctx.environment, "prod")
        self.assertEqual(ctx.upstream_root, "https://alpha.example")
        self.assertEqual(ctx.forwarded_path, "/v1/fast")

    def test_route_target_is_not_a_route_context(self) -> None:
        target = RouteTarget(
            provider="alpha", account="prod", model_id="m",
            environment="prod", upstream_root="https://alpha.example",
            forwarded_path="/v1/fast",
        )
        ctx = target.to_route_context()
        self.assertIsInstance(target, RouteTarget)
        self.assertNotIsInstance(target, type(ctx))


class TestAliasValidation(unittest.TestCase):
    def test_rejects_whitespace_only_name(self) -> None:
        with self.assertRaises(AliasValidationError):
            AliasTable.build({"   ": ["fast-a"]})

    def test_rejects_internal_whitespace(self) -> None:
        with self.assertRaises(AliasValidationError):
            AliasTable.build({"co de": ["fast-a"]})

    def test_rejects_control_characters(self) -> None:
        with self.assertRaises(AliasValidationError):
            AliasTable.build({"co\x00de": ["fast-a"]})

    def test_rejects_oversized_name(self) -> None:
        with self.assertRaises(AliasValidationError):
            AliasTable.build({"x" * 129: ["fast-a"]})

    def test_rejects_edge_whitespace_and_empty_candidates(self) -> None:
        with self.assertRaises(AliasValidationError):
            AliasTable.build({" padded ": ["fast-a"]})
        with self.assertRaises(AliasValidationError):
            AliasTable.build({"empty": []})

    def test_accepts_reasonable_name(self) -> None:
        table = AliasTable.build({"code-fast": ["fast-a", "fast-b"]})
        self.assertEqual(table.candidates("code-fast"), ("fast-a", "fast-b"))


class TestAliasFailureClosed(unittest.TestCase):
    def test_is_alias_failure_raises_rather_than_misrouting(self) -> None:
        # An indeterminate alias table must reject, never read as
        # "not an alias" (which would send the request down the
        # direct-model path in passthrough mode).
        from types import SimpleNamespace
        from gateway.router import Router, RoutingPolicy
        from gateway.router.errors import RoutingError
        from gateway.models.registry import ModelRegistry
        router = Router(ModelRegistry(), RoutingPolicy())

        def _boom(_name: str) -> bool:
            raise RuntimeError("alias store unavailable")

        router._aliases = SimpleNamespace(has=_boom)  # type: ignore[attr-defined]
        with self.assertRaises(RoutingError):
            router.is_alias("anything")


class TestRegisteredModelMembership(unittest.TestCase):
    def test_public_membership_contract_and_fail_closed_error(self) -> None:
        from types import SimpleNamespace
        from gateway.router.errors import RoutingError

        router = make_router()
        self.assertTrue(router.is_registered_model("fast-a"))
        self.assertFalse(router.is_registered_model("unknown-direct-model"))

        def unavailable(_name: str) -> bool:
            raise RuntimeError("registry unavailable")

        router._registry = SimpleNamespace(has=unavailable)
        with self.assertRaises(RoutingError):
            router.is_registered_model("unknown-direct-model")


class TestAliasResolution(unittest.TestCase):
    def test_alias_resolves_deterministically(self) -> None:
        # INVARIANT 7: same table + registry => same result, every time.
        registry = make_registry()
        table = registry.alias_table()
        results = {table.resolve("code-fast", registry.has) for _ in range(20)}
        self.assertEqual(results, {"fast-a"})
        self.assertEqual(table.candidates("default"),
                         ("fast-a", "deep-a", "fast-b", "deep-b"))

    def test_alias_candidate_order_decides(self) -> None:
        table = AliasTable.build({"flippy": ["deep-a", "fast-a"]})
        registry = make_registry()
        self.assertEqual(table.resolve("flippy", registry.has), "deep-a")

    def test_alias_resolving_to_nothing_raises(self) -> None:
        table = AliasTable.build({"ghost": ["nope-1", "nope-2"]})
        with self.assertRaises(AliasResolutionError):
            table.resolve("ghost", make_registry().has)

    def test_unknown_alias_raises(self) -> None:
        with self.assertRaises(AliasResolutionError):
            AliasTable.build({"a": ["fast-a"]}).candidates("missing")


class TestModelRegistry(unittest.TestCase):
    def test_input_token_limits_in_model_metadata_are_validated(self) -> None:
        caps = ModelCapabilities(metadata={
            "input_token_hard_limit": 128_000,
            "input_token_warn_limit": 64_000,
        })
        self.assertEqual(caps.metadata["input_token_hard_limit"], 128_000)
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            ModelCapabilities(metadata={"input_token_hard_limit": True})

    def test_catalog_is_sorted_and_complete(self) -> None:
        catalog = make_registry().catalog()
        self.assertEqual([entry["model_id"] for entry in catalog],
                         ["deep-a", "deep-b", "fast-a", "fast-b"])
        entry = catalog[2]
        self.assertEqual(entry["provider"], "alpha")
        self.assertEqual(entry["account"], "prod")
        self.assertEqual(entry["upstream_model_id"], "alpha/fast-1")
        self.assertIn("code-fast", entry["aliases"])

    def test_unknown_model_raises_typed_error(self) -> None:
        registry = make_registry()
        with self.assertRaises(UnknownModelError):
            registry.get("no-such-model")
        self.assertFalse(registry.has("no-such-model"))
        self.assertIsNone(registry.get_or_none("no-such-model"))

    def test_duplicate_registration_rejected(self) -> None:
        registry = make_registry()
        with self.assertRaises(ModelRegistryError):
            registry.register(make_registry().get("fast-a"))

    def test_equivalents_found_via_group(self) -> None:
        registry = ModelRegistry(
            [
                ModelSpec(model_id="m1", provider="p", account="a",
                          equivalent_group="cheap-chat"),
                ModelSpec(model_id="m2", provider="p", account="a",
                          model_family="cheap-chat"),
                ModelSpec(model_id="m3", provider="p", account="a"),
            ]
        )
        self.assertEqual(registry.find_equivalents(registry.get("m1")), ["m2"])
        self.assertEqual(registry.find_equivalents(registry.get("m3")), [])


class TestRoutingFilterChain(unittest.TestCase):
    # INVARIANT 2: permission filters first, even when the target is the
    # only healthy one.
    def test_principal_without_scope_never_reaches_scoped_target(self) -> None:
        registry = ModelRegistry(
            [ModelSpec(model_id="only", provider="beta", account="lab")]
        )
        router = make_router(registry, preferred_targets=("only",))
        scoped_out = PermissionSet((PERMISSION_TRAFFIC, "provider:alpha"))
        with self.assertRaises(NotPermittedError):
            router.resolve("only", permissions=scoped_out)

    def test_account_scope_also_enforced(self) -> None:
        router = make_router()
        perms = PermissionSet((PERMISSION_TRAFFIC, "provider:*", "account:prod"))
        with self.assertRaises(NotPermittedError):
            router.resolve("local-general", permissions=perms)

    def test_wildcard_permissions_allow_everything(self) -> None:
        router = make_router()
        decision = router.resolve("code-fast", permissions=full_permissions())
        self.assertEqual(decision.served_model, "fast-a")

    def test_model_scope_restriction(self) -> None:
        router = make_router()
        perms = PermissionSet(
            (PERMISSION_TRAFFIC, "provider:*", "account:*", "model:deep-a")
        )
        with self.assertRaises(NotPermittedError):
            router.resolve("code-fast", permissions=perms)
        decision = router.resolve("code-deep", permissions=perms)
        self.assertEqual(decision.served_model, "deep-a")

    # INVARIANT 3: missing capability never routes there.
    def test_required_capability_filters_target(self) -> None:
        router = make_router(preferred_targets=("fast-a", "deep-a"))
        decision = router.resolve(
            "default", permissions=full_permissions(),
            required_features=(FEATURE_REASONING,),
        )
        self.assertEqual(decision.served_model, "deep-a")
        reasons = {r.model_id: r.reason for r in decision.rejections()}
        self.assertEqual(reasons.get("fast-a"), REJECT_CAPABILITY)

    # INVARIANT 4: oversized context never routes there.
    def test_context_window_filters_target(self) -> None:
        router = make_router(preferred_targets=("fast-a", "deep-a"))
        decision = router.resolve(
            "default", permissions=full_permissions(), context_tokens=64_000,
        )
        self.assertEqual(decision.served_model, "deep-a")
        reasons = {r.model_id: r.reason for r in decision.rejections()}
        self.assertEqual(reasons.get("fast-a"), REJECT_CONTEXT)

    # INVARIANT 5: over-budget target never routes there.
    def test_budget_filters_target(self) -> None:
        registry = make_registry()
        fast_a = registry.get("fast-a")
        # Per-target budget ceiling on fast-a (via spec metadata).
        spec = ModelSpec(
            model_id="fast-a",
            provider=fast_a.provider,
            account=fast_a.account,
            upstream_model_id=fast_a.upstream_model_id,
            capabilities=ModelCapabilities(
                features=fast_a.capabilities.features,
                context_window=fast_a.capabilities.context_window,
                metadata={"max_cost_budget": 1.0},
            ),
            environment=fast_a.environment,
            upstream_root=fast_a.upstream_root,
            forwarded_path=fast_a.forwarded_path,
            aliases=("code-fast", "default"),
        )
        registry = ModelRegistry(
            [spec, registry.get("deep-a"), registry.get("fast-b"),
             registry.get("deep-b")]
        )
        router = Router(
            registry, RoutingPolicy(preferred_targets=("fast-a", "fast-b")),
            aliases=AliasTable.build({"code-fast": ["fast-a", "fast-b"]}),
        )
        decision = router.resolve(
            "code-fast", permissions=full_permissions(), max_cost=5.0,
        )
        self.assertEqual(decision.served_model, "fast-b")
        reasons = {r.model_id: r.reason for r in decision.rejections()}
        self.assertEqual(reasons.get("fast-a"), REJECT_BUDGET)

    def test_budget_exhausted_everywhere_is_a_400_class_failure(self) -> None:
        registry = make_registry()
        fast_a = registry.get("fast-a")
        spec = ModelSpec(
            model_id="fast-a",
            provider=fast_a.provider,
            account=fast_a.account,
            upstream_model_id=fast_a.upstream_model_id,
            capabilities=ModelCapabilities(
                features=fast_a.capabilities.features,
                context_window=fast_a.capabilities.context_window,
                metadata={"max_cost_budget": 1.0},
            ),
            environment=fast_a.environment,
            upstream_root=fast_a.upstream_root,
            forwarded_path=fast_a.forwarded_path,
            aliases=("code-fast",),
        )
        registry = ModelRegistry([spec])
        router = Router(registry, RoutingPolicy(preferred_targets=("fast-a",)))
        # Only candidate is over budget: 400-class failure, not a silent
        # route to a pricier model.
        with self.assertRaises(NoCapabilityMatchError):
            router.resolve(
                "code-fast", permissions=full_permissions(), max_cost=5.0,
            )

    # INVARIANT 6: unhealthy target skipped for a healthy permitted alternative.
    def test_unhealthy_target_skipped(self) -> None:
        router = make_router(
            preferred_targets=("fast-a", "fast-b"),
            health={"fast-a": False},
        )
        decision = router.resolve("default", permissions=full_permissions())
        self.assertEqual(decision.served_model, "fast-b")
        reasons = {r.model_id: r.reason for r in decision.rejections()}
        self.assertEqual(reasons.get("fast-a"), REJECT_HEALTH)

    def test_unhealthy_callable_health_source(self) -> None:
        router = make_router(
            preferred_targets=("fast-a", "fast-b"),
            health=lambda key: key != "fast-a",
        )
        decision = router.resolve("default", permissions=full_permissions())
        self.assertEqual(decision.served_model, "fast-b")

    # INVARIANT 8: unknown alias/model raises typed error, no silent default.
    def test_unknown_request_raises_typed_error(self) -> None:
        router = make_router()
        with self.assertRaises(UnknownRequestModelError):
            router.resolve("totally-unknown", permissions=full_permissions())
        with self.assertRaises(UnknownRequestModelError):
            router.resolve("ghost-alias", permissions=full_permissions())

    def test_no_capability_match_distinct_from_unhealthy_and_permission(self) -> None:
        # 'code-fast' resolves to the single candidate fast-a, so a required
        # capability fast-a lacks must fail the whole request (no silent
        # fall-through to another model).
        router = make_router(preferred_targets=("fast-a", "fast-b"))
        with self.assertRaises(NoCapabilityMatchError):
            router.resolve(
                "code-fast", permissions=full_permissions(),
                required_features=(FEATURE_REASONING,),
            )
        sick_router = make_router(
            preferred_targets=("fast-a",),
            health={"fast-a": False},
        )
        with self.assertRaises(AllUnhealthyError):
            sick_router.resolve("code-fast", permissions=full_permissions())
        scoped_router = make_router(preferred_targets=("fast-b",))
        with self.assertRaises(NotPermittedError):
            scoped_router.resolve(
                "local-general",
                permissions=PermissionSet((PERMISSION_TRAFFIC, "provider:alpha")),
            )

    def test_mixed_capability_and_health_reports_capability(self) -> None:
        from gateway.models import AliasTable

        registry = make_registry()
        aliases = AliasTable.build({"pair": ["fast-a", "fast-b"]})
        router = Router(
            registry,
            RoutingPolicy(
                preferred_targets=("fast-a", "fast-b"),
                health={"fast-b": False},
            ),
            aliases=aliases,
        )
        with self.assertRaises(NoCapabilityMatchError):
            router.resolve(
                "pair", permissions=full_permissions(),
                required_features=(FEATURE_REASONING,),
            )

    def test_error_status_mapping_distinct(self) -> None:
        # The three failure types are distinct exception classes.
        self.assertNotIsInstance(NoCapabilityMatchError("x"), AllUnhealthyError)
        self.assertNotIsInstance(AllUnhealthyError("x"), NotPermittedError)
        self.assertNotIsInstance(NotPermittedError("x"), NoCapabilityMatchError)


class TestRoutingDecision(unittest.TestCase):
    def test_context_capacity_unknown_is_explicitly_recorded(self) -> None:
        registry = ModelRegistry([ModelSpec(
            model_id="unbounded", provider="alpha", account="prod",
            capabilities=ModelCapabilities(context_window=None),
            upstream_model_id="alpha/unbounded",
        )])
        decision = Router(
            registry, RoutingPolicy(preferred_targets=("unbounded",)),
        ).resolve("unbounded", permissions=full_permissions(), context_tokens=100)
        self.assertEqual(decision.context_capacity, "unknown")
        self.assertEqual(decision.as_dict()["context_capacity"], "unknown")

    # INVARIANT 9: the decision explains every rejected candidate.
    def test_decision_records_rejections_with_reasons(self) -> None:
        router = make_router(
            preferred_targets=("fast-a", "fast-b"),
            health={"fast-a": False},
        )
        decision = router.resolve(
            "default", permissions=full_permissions(), context_tokens=10_000,
        )
        self.assertEqual(decision.served_model, "fast-b")
        by_model = {r.model_id: r for r in decision.rejections()}
        self.assertEqual(by_model["fast-a"].reason, REJECT_HEALTH)
        self.assertEqual(by_model["fast-a"].provider, "alpha")
        self.assertEqual(by_model["fast-a"].account, "prod")

        # Capability rejections are recorded the same way: deep-a is the only
        # reasoning-capable candidate, so fast-a and fast-b are both rejected.
        capable_router = make_router(
            preferred_targets=("fast-a", "fast-b", "deep-a"),
        )
        capable = capable_router.resolve(
            "default", permissions=full_permissions(),
            required_features=(FEATURE_REASONING,),
        )
        self.assertEqual(capable.served_model, "deep-a")
        capable_by_model = {r.model_id: r for r in capable.rejections()}
        self.assertEqual(capable_by_model["fast-a"].reason, REJECT_CAPABILITY)
        self.assertEqual(
            capable_by_model["fast-a"].detail,
            "target lacks required features: ['reasoning']",
        )
        self.assertEqual(capable_by_model["fast-b"].reason, REJECT_CAPABILITY)
        self.assertEqual(capable_by_model["fast-b"].provider, "beta")
        self.assertEqual(capable_by_model["fast-b"].account, "lab")

    def test_decision_records_alias_and_requested_model(self) -> None:
        router = make_router()
        decision = router.resolve("code-deep", permissions=full_permissions())
        self.assertEqual(decision.via_alias, "code-deep")
        self.assertEqual(decision.requested_model, "code-deep")
        self.assertEqual(decision.served_model, "deep-a")
        self.assertEqual(decision.reason, "primary_candidate")

    def test_decision_concrete_model_has_no_alias(self) -> None:
        router = make_router()
        decision = router.resolve("fast-a", permissions=full_permissions())
        self.assertIsNone(decision.via_alias)
        self.assertEqual(decision.requested_model, "fast-a")


class TestConservativeFallback(unittest.TestCase):
    # m1 has no reasoning capability; m2 (equivalent, declared fallback) does.
    def _equivalent_registry(self) -> ModelRegistry:
        return ModelRegistry(
            [
                ModelSpec(model_id="m1", provider="p", account="a",
                          equivalent_group="cheap-chat"),
                ModelSpec(model_id="m2", provider="p", account="a",
                          capabilities=ModelCapabilities(
                              features=frozenset({FEATURE_REASONING})),
                          equivalent_group="cheap-chat"),
                ModelSpec(model_id="other", provider="p", account="a"),
            ]
        )
    def test_explicit_model_never_silently_substituted(self) -> None:
        # INVARIANT 1: an explicit model request never silently becomes a
        # different model — even one in the policy's preferred list.
        registry = self._equivalent_registry()
        router = make_router(
            registry, preferred_targets=("m1", "m2", "other"),
            permitted_fallbacks={"m1": ("other",)},
        )
        with self.assertRaises(FallbackDeniedError):
            router.resolve_with_fallback(
                "m1", permissions=full_permissions(),
                required_features=(FEATURE_REASONING,),
            )
        registry = self._equivalent_registry()
        # m2 is equivalent but NOT declared as a permitted fallback: no
        # fallback may occur.
        router = make_router(
            registry, preferred_targets=("m1", "m2", "other"),
            permitted_fallbacks={},
        )
        with self.assertRaises(NoCapabilityMatchError):
            router.resolve_with_fallback(
                "m1", permissions=full_permissions(),
                required_features=(FEATURE_REASONING,),
            )

    def test_equivalent_group_allows_substitution_when_declared(self) -> None:
        registry = self._equivalent_registry()
        router = make_router(
            registry, preferred_targets=("m1", "m2"),
            permitted_fallbacks={"m1": ("m2",)},
        )
        decision = router.resolve_with_fallback(
            "m1", permissions=full_permissions(),
            required_features=(FEATURE_REASONING,),
        )
        self.assertEqual(decision.served_model, "m2")
        self.assertIsNotNone(decision.fallback)
        self.assertTrue(decision.fallback.substituted)
        self.assertEqual(decision.fallback.requested_model, "m1")
        self.assertEqual(decision.fallback.basis, "declared_fallback")
        self.assertEqual(decision.requested_model, "m1")

    def test_alias_fallback_to_declared_different_model_allowed(self) -> None:
        # Aliases may fall back to a different model when explicitly declared:
        # the alias, not a specific model id, was requested.
        registry = ModelRegistry(
            [
                ModelSpec(model_id="m1", provider="p", account="a",
                          aliases=("default",)),
                ModelSpec(model_id="m2", provider="p", account="a"),
            ]
        )
        router = make_router(
            registry, preferred_targets=("m1", "m2"),
            permitted_fallbacks={"m1": ("m2",)},
            health={"m1": False},
        )
        decision = router.resolve_with_fallback(
            "default", permissions=full_permissions(),
        )
        self.assertEqual(decision.served_model, "m2")
        self.assertTrue(decision.fallback.substituted)

    def test_fallback_decision_records_substitution_flag(self) -> None:
        registry = ModelRegistry(
            [
                ModelSpec(model_id="m1", provider="p", account="a",
                          equivalent_group="g"),
                ModelSpec(model_id="m2", provider="p", account="a",
                          capabilities=ModelCapabilities(
                              features=frozenset({FEATURE_REASONING})),
                          equivalent_group="g"),
            ]
        )
        # m1 unhealthy -> fallback to equivalent declared m2.
        router = make_router(
            registry, preferred_targets=("m1", "m2"),
            permitted_fallbacks={"m1": ("m2",)},
            health={"m1": False},
        )
        decision = router.resolve_with_fallback("m1", permissions=full_permissions())
        self.assertEqual(decision.served_model, "m2")
        self.assertTrue(decision.fallback.substituted)
        # If we instead ask for m2 directly (healthy), no substitution happens.
        direct = router.resolve_with_fallback("m2", permissions=full_permissions())
        self.assertEqual(direct.served_model, "m2")
        self.assertIsNone(direct.fallback)

    def test_fallback_denied_when_no_equivalent_declared(self) -> None:
        registry = ModelRegistry(
            [
                ModelSpec(model_id="m1", provider="p", account="a"),
                ModelSpec(model_id="m2", provider="p", account="a",
                          capabilities=ModelCapabilities(
                              features=frozenset({FEATURE_REASONING}))),
            ]
        )
        router = make_router(
            registry, preferred_targets=("m1", "m2"),
            permitted_fallbacks={"m1": ("m2",)},
        )
        with self.assertRaises(FallbackDeniedError):
            router.resolve_with_fallback(
                "m1", permissions=full_permissions(),
                required_features=(FEATURE_REASONING,),
            )


class TestPolicyFromData(unittest.TestCase):
    def test_policy_from_plain_dict(self) -> None:
        policy = RoutingPolicy.from_dict(
            {
                "preferred_targets": ["fast-a"],
                "permitted_fallbacks": {"fast-a": ["fast-b"]},
                "required_features": [FEATURE_TOOLS],
                "context_tokens": 8_000,
                "max_cost_budget": 2.5,
                "health": {"fast-b": False},
            }
        )
        self.assertEqual(policy.preferred_targets, ("fast-a",))
        self.assertEqual(policy.fallbacks_for("fast-a"), ("fast-b",))
        self.assertEqual(policy.required_features, (FEATURE_TOOLS,))
        self.assertEqual(policy.context_tokens, 8_000)
        self.assertEqual(policy.max_cost_budget, 2.5)
        self.assertFalse(policy.is_healthy(RouteTarget(
            provider="p", account="a", model_id="x", registry_model="fast-b")))
        self.assertTrue(policy.is_healthy(RouteTarget(
            provider="p", account="a", model_id="x", registry_model="fast-a")))


class TestCapabilityTriState(unittest.TestCase):
    """Model-level metadata distinguishes supported/explicitly-unsupported/unknown."""

    def test_support_status_values(self) -> None:
        caps = ModelCapabilities(
            features=frozenset({FEATURE_TOOLS}),
            unsupported=frozenset({FEATURE_REASONING}),
        )
        self.assertEqual(caps.support_status(FEATURE_TOOLS), "supported")
        self.assertEqual(caps.support_status(FEATURE_REASONING), "unsupported")
        self.assertEqual(caps.support_status(FEATURE_STREAMING), "unknown")

    def test_from_dict_round_trip_preserves_distinction(self) -> None:
        caps = ModelCapabilities.from_dict({
            "features": [FEATURE_TOOLS],
            "unsupported_features": [FEATURE_REASONING],
            "context_window": 8_000,
        })
        self.assertEqual(caps.support_status(FEATURE_TOOLS), "supported")
        self.assertEqual(caps.support_status(FEATURE_REASONING), "unsupported")
        self.assertEqual(caps.support_status(FEATURE_STREAMING), "unknown")
        again = ModelCapabilities.from_dict(caps.as_dict())
        self.assertEqual(again.features, caps.features)
        self.assertEqual(again.unsupported, caps.unsupported)
        # An absent model-level declaration stays unknown, not unsupported.
        bare = ModelCapabilities.from_dict({})
        self.assertEqual(bare.support_status(FEATURE_TOOLS), "unknown")
        self.assertTrue(bare.supports_context(None))

    def test_from_dict_rejects_overlap_and_bad_types(self) -> None:
        with self.assertRaises(ValueError):
            ModelCapabilities.from_dict({
                "features": [FEATURE_TOOLS],
                "unsupported_features": [FEATURE_TOOLS],
            })
        with self.assertRaises(ValueError):
            ModelCapabilities.from_dict({"unsupported_features": "tools"})
        with self.assertRaises(ValueError):
            ModelCapabilities.from_dict({"unsupported_features": [""]})

    def test_supported_contract_unchanged(self) -> None:
        caps = ModelCapabilities(features=frozenset({FEATURE_TOOLS}))
        self.assertTrue(caps.has_feature(FEATURE_TOOLS))
        self.assertFalse(caps.has_feature(FEATURE_REASONING))
        self.assertTrue(caps.supports_all([FEATURE_TOOLS]))
        self.assertFalse(caps.supports_all([FEATURE_REASONING]))


class TestAdapterDeferral(unittest.TestCase):
    """Unknown claims defer to the provider adapter; explicit gaps reject."""

    def _evaluate(self, caps, adapter_features, required=(FEATURE_TOOLS,)):
        from gateway.router.candidate_evaluation import evaluate_candidate
        spec = ModelSpec(
            model_id="m", provider="alpha", account="prod",
            capabilities=caps,
        )
        target = RouteTarget(
            provider="alpha", account="prod", model_id="m",
            environment="prod", registry_model="m",
        )
        lookup = (None if adapter_features is None
                  else lambda _provider, _env="": adapter_features)
        return evaluate_candidate(
            spec=spec, target=target, policy=RoutingPolicy(),
            permissions=None,
            permissions_allow=lambda _p, _s: True,
            required_features=required, context_tokens=None,
            max_cost=None, adapter_features_for=lookup,
        )

    def test_strict_path_rejects_unknown(self) -> None:
        rejection = self._evaluate(
            ModelCapabilities(features=frozenset()), None)
        self.assertIsNotNone(rejection)
        assert rejection is not None
        self.assertEqual(rejection.reason, REJECT_CAPABILITY)

    def test_unknown_passes_when_adapter_preserves(self) -> None:
        self.assertIsNone(self._evaluate(
            ModelCapabilities(features=frozenset()),
            frozenset({FEATURE_TOOLS})))

    def test_unknown_rejects_when_adapter_lacks(self) -> None:
        rejection = self._evaluate(
            ModelCapabilities(features=frozenset()), frozenset())
        self.assertIsNotNone(rejection)
        assert rejection is not None
        self.assertEqual(rejection.reason, REJECT_CAPABILITY)

    def test_explicitly_unsupported_rejects_despite_adapter(self) -> None:
        caps = ModelCapabilities(
            features=frozenset(),
            unsupported=frozenset({FEATURE_TOOLS}),
        )
        rejection = self._evaluate(caps, frozenset({FEATURE_TOOLS}))
        self.assertIsNotNone(rejection)
        assert rejection is not None
        self.assertEqual(rejection.reason, REJECT_CAPABILITY)

    def test_declared_supported_needs_no_adapter(self) -> None:
        self.assertIsNone(self._evaluate(
            ModelCapabilities(features=frozenset({FEATURE_TOOLS})), None,
        ))


class TestRouterDirectMode(unittest.TestCase):
    def test_invalid_mode_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Router(make_registry(), RoutingPolicy(),
                   direct_model_mode="anything_goes")

    def test_mode_defaults_to_strict(self) -> None:
        self.assertEqual(make_router().direct_model_mode, "strict")

    def test_is_alias(self) -> None:
        router = make_router()
        self.assertTrue(router.is_alias("code-fast"))
        self.assertFalse(router.is_alias("fast-a"))
        self.assertFalse(router.is_alias("no-such-model"))

    def test_rejections_preserved_on_failure(self) -> None:
        router = make_router()
        with self.assertRaises(NoCapabilityMatchError) as raised:
            router.resolve(
                "fast-a", required_features=(FEATURE_MULTIMODAL,))
        exc = raised.exception
        self.assertTrue(getattr(exc, "rejections", ()))
        reasons = {r.reason for r in exc.rejections}
        self.assertIn(REJECT_CAPABILITY, reasons)
        self.assertIn("reasons:", str(exc))

    def test_unknown_model_carries_empty_rejections(self) -> None:
        from gateway.router import UnknownRequestModelError
        router = make_router()
        with self.assertRaises(UnknownRequestModelError) as raised:
            router.resolve("no-such-model")
        self.assertEqual(getattr(raised.exception, "rejections", None), ())


class TestSharedAdapterSelection(unittest.TestCase):
    """One selector serves routing validation and dispatch alike."""

    def test_provider_binding_wins_over_environment(self) -> None:
        from types import SimpleNamespace
        from gateway.router.adapter_selection import select_adapter_for_target
        provider_adapter = SimpleNamespace(name="provider")
        env_adapter = SimpleNamespace(name="env")
        generation = SimpleNamespace(
            provider_adapters={"alpha": provider_adapter},
            environment_adapters={"freeinference": env_adapter},
            provider_adapter=SimpleNamespace(name="global"),
        )
        self.assertIs(
            select_adapter_for_target(generation, "alpha", "freeinference"),
            provider_adapter)

    def test_same_provider_envs_keep_distinct_features(self) -> None:
        # The reported defect: two environments on one provider collapsed
        # into one provider-keyed lookup. The lookup must resolve per
        # (provider, environment) binding.
        from types import SimpleNamespace
        from gateway.router.adapter_selection import (
            adapter_features_lookup, select_adapter_for_target,
        )
        adapter_a = SimpleNamespace(
            name="a",
            capabilities=lambda: SimpleNamespace(features={"tools"}))
        adapter_b = SimpleNamespace(
            name="b",
            capabilities=lambda: SimpleNamespace(features=set()))
        generation = SimpleNamespace(
            provider_adapters={},
            environment_adapters={"env-a": adapter_a, "env-b": adapter_b},
            provider_adapter=None,
            config=SimpleNamespace(
                provider_id="openrouter",
                environment_providers={
                    "env-a": "openrouter", "env-b": "openrouter"}),
        )
        lookup = adapter_features_lookup(generation)
        self.assertEqual(
            lookup("openrouter", "env-a"), frozenset({"tools"}))
        self.assertEqual(lookup("openrouter", "env-b"), frozenset())
        # And the executing adapter for each binding matches.
        self.assertIs(
            select_adapter_for_target(
                generation, "openrouter", "env-a"), adapter_a)
        self.assertIs(
            select_adapter_for_target(
                generation, "openrouter", "env-b"), adapter_b)

    def test_distinct_environments_keep_distinct_adapters(self) -> None:
        from types import SimpleNamespace
        from gateway.router.adapter_selection import (
            adapter_features_lookup, select_adapter_for_target,
        )
        adapter_a = SimpleNamespace(
            name="a",
            capabilities=lambda: SimpleNamespace(features={"tools"}))
        adapter_b = SimpleNamespace(
            name="b",
            capabilities=lambda: SimpleNamespace(features=set()))
        generation = SimpleNamespace(
            provider_adapters={},
            environment_adapters={"env-a": adapter_a, "env-b": adapter_b},
            provider_adapter=None,
            config=SimpleNamespace(
                provider_id="alpha",
                environment_providers={
                    "env-a": "alpha", "env-b": "alpha"}),
        )
        self.assertIs(
            select_adapter_for_target(generation, "alpha", "env-a"),
            adapter_a)
        self.assertIs(
            select_adapter_for_target(generation, "alpha", "env-b"),
            adapter_b)
        # The feature lookup attributes each environment to its own
        # adapter, so capability validation cannot borrow the sibling's
        # contract.
        self.assertNotEqual(
            adapter_a.capabilities().features,
            adapter_b.capabilities().features)

    def test_same_provider_two_accounts_keep_distinct_adapters(self) -> None:
        # Same provider family, two accounts with distinct adapters and
        # credentials: capability validation follows each binding.
        from types import SimpleNamespace
        from gateway.router.adapter_selection import (
            adapter_features_lookup, select_adapter_for_target,
        )
        adapter_prod = SimpleNamespace(
            name="prod",
            capabilities=lambda: SimpleNamespace(features={"tools"}))
        adapter_batch = SimpleNamespace(
            name="batch",
            capabilities=lambda: SimpleNamespace(features=set()))
        generation = SimpleNamespace(
            provider_adapters={},
            environment_adapters={
                "openrouter-prod": adapter_prod,
                "openrouter-batch": adapter_batch},
            provider_adapter=None,
            config=SimpleNamespace(
                provider_id="openrouter", environment_providers={}),
        )
        lookup = adapter_features_lookup(generation)
        self.assertEqual(
            lookup("openrouter", "openrouter-prod"),
            frozenset({"tools"}))
        self.assertEqual(
            lookup("openrouter", "openrouter-batch"), frozenset())
        self.assertIs(
            select_adapter_for_target(
                generation, "openrouter", "openrouter-prod"), adapter_prod)
        self.assertIs(
            select_adapter_for_target(
                generation, "openrouter", "openrouter-batch"), adapter_batch)

    def test_reasoning_split_across_envs(self) -> None:
        # One environment's adapter preserves reasoning, the other's
        # does not: unknown reasoning claims follow the binding.
        from types import SimpleNamespace
        from gateway.router.adapter_selection import adapter_features_lookup
        adapter_reason = SimpleNamespace(
            name="reason",
            capabilities=lambda: SimpleNamespace(features={"reasoning"}))
        adapter_plain = SimpleNamespace(
            name="plain",
            capabilities=lambda: SimpleNamespace(features=set()))
        generation = SimpleNamespace(
            provider_adapters={},
            environment_adapters={
                "env-reason": adapter_reason, "env-plain": adapter_plain},
            provider_adapter=None,
            config=SimpleNamespace(
                provider_id="kimi", environment_providers={}),
        )
        lookup = adapter_features_lookup(generation)
        self.assertEqual(
            lookup("kimi", "env-reason"), frozenset({"reasoning"}))
        self.assertEqual(lookup("kimi", "env-plain"), frozenset())

    def test_unresolvable_provider_yields_empty_features(self) -> None:
        from types import SimpleNamespace
        from gateway.router.adapter_selection import (
            adapter_features_lookup, select_adapter_for_target,
        )
        generation = SimpleNamespace(
            provider_adapters={}, environment_adapters={},
            provider_adapter=None,
            config=SimpleNamespace(
                provider_id="alpha", environment_providers={}),
        )
        self.assertIsNone(
            select_adapter_for_target(generation, "alpha", "freeinference"))
        self.assertEqual(
            adapter_features_lookup(generation)("alpha"), frozenset())


class TestRoutingStatusMapping(unittest.TestCase):
    def test_capability_mismatch_is_422(self) -> None:
        from gateway.router.errors import (
            AllUnhealthyError, NoCapabilityMatchError,
            UnknownRequestModelError,
        )
        from gateway.router.execution import routing_http_status
        status, code = routing_http_status(
            NoCapabilityMatchError("no candidate satisfies the requirements"))
        self.assertEqual((status, code), (422, "model_requirements_unsatisfied"))
        # Temporary health failures stay 503; unknown stays 404.
        self.assertEqual(routing_http_status(AllUnhealthyError("x"))[0], 503)
        self.assertEqual(routing_http_status(UnknownRequestModelError("x"))[0], 404)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
