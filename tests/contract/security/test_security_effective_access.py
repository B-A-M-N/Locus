"""Effective access is the single intersection of principal and key scope."""

from types import SimpleNamespace

from gateway.security.authorization import (
    EffectiveAccessPolicy,
    PermissionSet,
    authorize_scope,
    decide_effective_access,
)


def test_neutral_ingress_requires_unprefixed_primary_path():
    from gateway.security.identity import RequestIdentity

    route = SimpleNamespace(environment="freeinference")
    config = SimpleNamespace(
        routing_mode="unified", provider_id="freeinference")
    handler = SimpleNamespace(
        path="/v1/chat/completions", active_route=route)

    assert RequestIdentity._is_neutral_unified_ingress(
        handler, route, config)
    for path in (
            "/freeinference/v1/chat/completions",
            "/freeinference%2Fv1/chat/completions"):
        handler.path = path
        assert not RequestIdentity._is_neutral_unified_ingress(
            handler, route, config)


def test_application_key_scope_intersects_with_principal_on_bound_target():
    policy = EffectiveAccessPolicy(
        principal_permissions=PermissionSet({
            "traffic:use", "provider:openrouter", "account:prod",
            "model:served-model",
        }),
        key_providers=("freeinference",),
        key_accounts=("prod",),
        key_models=("public-alias",),
        application_key=True,
        requested_models=("public-alias",),
    )

    decision = decide_effective_access(
        policy,
        provider="openrouter",
        account="prod",
        model="served-model",
    )

    # Each side of the intersection permits a different identity spelling,
    # but no single side can widen the other side's restriction.
    assert not decision.allowed
    assert decision.principal_allowed
    assert not decision.key_allowed
    assert not authorize_scope(
        policy, provider="openrouter", account="prod", model="served-model")


def test_application_key_alias_may_bind_only_to_a_granted_executable_target():
    policy = EffectiveAccessPolicy(
        principal_permissions=PermissionSet({
            "provider:openrouter", "account:prod", "model:served-model",
        }),
        key_providers=("openrouter",),
        key_accounts=("prod",),
        key_models=("public-alias",),
        application_key=True,
        requested_models=("public-alias",),
    )

    assert authorize_scope(
        policy, provider="openrouter", account="prod", model="served-model")
    denied = decide_effective_access(
        policy, provider="openrouter", account="prod", model="other-model")
    assert not denied.allowed


def test_application_key_environment_is_checked_separately_from_account():
    policy = EffectiveAccessPolicy(
        principal_permissions=PermissionSet({
            "provider:openrouter", "account:openrouter", "model:deep",
        }),
        key_environments=("openrouter",),
        application_key=True,
    )

    assert authorize_scope(
        policy, provider="openrouter", account="openrouter",
        environment="openrouter", model="deep")
    denied = decide_effective_access(
        policy, provider="openrouter", account="openrouter",
        environment="groq", model="deep")
    assert not denied.allowed
    assert denied.principal_allowed
    assert not denied.key_allowed


def test_missing_application_grant_family_denies_but_compatibility_remains_separate():
    app_key = EffectiveAccessPolicy(
        principal_permissions=PermissionSet({"traffic:use"}),
        application_key=True,
    )

    assert not authorize_scope(
        app_key, provider="openrouter", account="prod", model="model-a")
    assert authorize_scope(
        PermissionSet({"traffic:use"}),
        provider="openrouter", account="prod", model="model-a")


def test_environment_provider_alias_matches_only_its_configured_provider():
    policy = EffectiveAccessPolicy(
        principal_permissions=PermissionSet({
            "provider:openai", "provider:other", "account:production",
            "model:catalog-model",
        }),
        key_providers=("production",),
        key_accounts=("production",),
        key_models=("catalog-model",),
        application_key=True,
        provider_environment_aliases=(("production", "openai"),),
    )

    assert authorize_scope(
        policy, provider="openai", account="billing", model="catalog-model",
        account_aliases=("production",))
    assert not authorize_scope(
        policy, provider="other", account="billing", model="catalog-model",
        account_aliases=("production",))


def test_ordinary_scoped_principal_uses_current_route_provider_alias():
    policy = EffectiveAccessPolicy(
        principal_permissions=PermissionSet({
            "provider:production", "account:production", "model:catalog-model",
        }),
        provider_environment_aliases=(("production", "openai"),),
    )

    assert authorize_scope(
        policy, provider="openai", account="billing", model="catalog-model",
        account_aliases=("production",))
    assert not authorize_scope(
        policy, provider="other", account="billing", model="catalog-model",
        account_aliases=("production",))
