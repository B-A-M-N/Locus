"""WP-A (routing + credentials + security) audit regressions.

Evidence-first battery for the delegated audit areas:

1. P0 replay safety after ambiguous execution: a generic buffered/streamed
   HTTP 429 is UNKNOWN execution evidence; UNKNOWN outcomes terminate
   UNCERTAIN and are never replayed; adapter ``supports_retry`` is an
   explicit opt-in consulted by the coordinator, and credentials/security
   own no replay policy.
2. Credential isolation: one secret value may not serve two configured
   identities (env-env, env-managed, managed-managed) unless the exact
   unordered pair is allowed by LOCUS_SHARED_CREDENTIAL_POLICY; selection
   is exact on (provider, account) with no fallback.
3. Routing pinning: an explicit requested model is never silently
   substituted; fallback needs an operator declaration or declared
   equivalence; the executable target and credential are pinned across
   retries; a dangling alias raises a TYPED routing error (the
   failing-first defect fixed here).
4. Fail-closed authorization: 401 / 403 / 429 status mapping, no
   cooperative downgrade in authenticated mode, and non-loopback binds
   rejected by configuration validation (closing the loopback-only
   client_identity_mode override residual).

All fixtures are loopback-free and content-free; no live provider traffic.
"""
from __future__ import annotations

import contextlib
import io
import os
from types import SimpleNamespace

import pytest

from gateway.credentials.credential_isolation import (
    parse_shared_credential_policy,
    validate_candidate_credential_isolation,
    validate_credential_isolation,
)
from gateway.credentials.manager import CredentialManager
from gateway.credentials.resolution import ManagedCredentialUnavailable
from gateway.credentials.store import (
    CredentialIdentityCollision,
    MemoryCredentialStore,
    SecretValue,
)
from gateway.lifecycle_retry_policy import evaluate_retry_policy
from gateway.lifecycle_types import ExecutionOutcome, RetryDecision
from gateway.models.aliases import AliasResolutionError, AliasTable
from gateway.models.capabilities import ModelCapabilities
from gateway.models.registry import ModelRegistry, ModelSpec
from gateway.providers.base import ProviderError, ProviderErrorKind
from gateway.providers.execution import AttemptResult
from gateway.providers.response import _finish_buffered, _finish_stream
from gateway.router.errors import (
    CrossEnvironmentFallbackDenied,
    NotPermittedError,
    RoutingError,
    UnknownRequestModelError,
)
from gateway.router.fallback import FallbackDeniedError, conservative_fallback
from gateway.router.execution import resolve_executable_target
from gateway.router.policy import RoutingPolicy
from gateway.router.resolver import Router
from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator import RequestCoordinator
from gateway.security.auth import (
    AuthenticationFailed,
    AuthorizationDenied,
    PrincipalResolver,
    QuotaExceeded,
)
from gateway.security.identity import RequestIdentity
from gateway.transport import OutcomeEvidence


# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def _env(**values):
    """Temporarily set env vars (None removes); restore afterwards."""
    saved = {}
    canonical_aliases = {
        key.replace("FI_GW_", "LOCUS_", 1): None
        for key in values if key.startswith("FI_GW_")
    }
    values = {**canonical_aliases, **values}
    for key in values:
        saved[key] = os.environ.get(key)
    try:
        for key, value in values.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        yield
    finally:
        for key, old in saved.items():
            if old is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old


def _capabilities(*features):
    return ModelCapabilities(features=frozenset(features))


def _spec(model_id, provider="alpha", account="prod", **kwargs):
    return ModelSpec(
        model_id=model_id,
        provider=provider,
        account=account,
        upstream_model_id=kwargs.pop("upstream_model_id", "up/" + model_id),
        capabilities=kwargs.pop("capabilities", ModelCapabilities()),
        environment=kwargs.pop("environment", account),
        **kwargs,
    )


def _registry():
    reg = ModelRegistry()
    reg.register(_spec("fast-a"))
    reg.register(_spec("fast-b", provider="beta", account="lab"))
    return reg


def _router(policy=None, aliases=None):
    return Router(_registry(), policy or RoutingPolicy(), aliases=aliases)


class _StubAdapter:
    """Minimal adapter surface for the response finalizers."""

    name = "stub"

    def classify_error(self, response):
        status = int(getattr(response, "status", 0) or 0)
        if 200 <= status < 300:
            return None
        return ProviderError(
            kind=ProviderErrorKind.UPSTREAM_OUTAGE,
            message="upstream error status %d" % status,
            status=status,
        )

    def parse_usage(self, response, *, request=None, request_body=b""):
        from gateway.providers.base import ProviderUsage
        return ProviderUsage()

    def interpret_stream(self, chunks):
        return iter(())


def _buffered_response(status, body=b"{}"):
    from gateway.providers.base import ProviderResponse
    return ProviderResponse(
        status=status,
        headers={"content-type": "application/json",
                 "content-length": str(len(body))},
        body=body,
    )


def _plan():
    generation = SimpleNamespace(accounting_service=None, config=None)
    route = SimpleNamespace(environment="test-env")
    return RequestPlan(
        logical_request_id="lreq-wp-a",
        generation=generation,
        route=route,
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


def _coord():
    return RequestCoordinator(handler=SimpleNamespace())


def _run(plan, execute, **kwargs):
    resources = RequestResources()
    coord = _coord()
    kwargs.setdefault("adapter", SimpleNamespace(name="fake-adapter"))
    kwargs.setdefault("target", SimpleNamespace(provider="p1"))
    kwargs.setdefault("request", SimpleNamespace(kind="fake"))
    kwargs.setdefault("credential", SimpleNamespace(secret="s3cr3t"))
    with resources:
        return coord.execute_logical_request(plan, resources, execute=execute,
                                             **kwargs)


def _ok(status=200):
    return AttemptResult(adapter_name="fake-adapter",
                         target=SimpleNamespace(provider="p1"),
                         request=SimpleNamespace(kind="fake"),
                         status=status)


def _err(status, kind, evidence=OutcomeEvidence.EXECUTED):
    return AttemptResult(adapter_name="fake-adapter",
                         target=SimpleNamespace(provider="p1"),
                         request=SimpleNamespace(kind="fake"),
                         status=status,
                         error=ProviderError(kind=kind,
                                             message="%s boom" % (kind,)),
                         evidence=evidence)


# ---------------------------------------------------------------------------
# 1. P0 replay safety after ambiguous execution
# ---------------------------------------------------------------------------


class TestAmbiguous429Evidence:
    def test_buffered_generic_429_is_unknown_evidence(self):
        """A buffered 429 must not classify as NOT_EXECUTED."""
        result = _finish_buffered(
            _StubAdapter(), SimpleNamespace(provider="p1"),
            SimpleNamespace(kind="fake", body=b"{}"),
            SimpleNamespace(kind="fake"),
            SimpleNamespace(secret="s"), _buffered_response(429),
            execution=None, max_body_bytes=1024)
        assert result.status == 429
        assert result.error is not None
        assert result.evidence is OutcomeEvidence.UNKNOWN

    def test_streamed_generic_429_is_unknown_evidence(self):
        """A streamed 429 must not classify as NOT_EXECUTED."""
        response = SimpleNamespace(
            status=429,
            headers={"content-type": "application/json"},
            stream=io.BytesIO(b"{}"),
        )
        result = _finish_stream(
            _StubAdapter(), SimpleNamespace(provider="p1"),
            SimpleNamespace(kind="fake", stream=False, endpoint="chat"),
            response, execution=None, max_events=64, max_bytes=65536)
        assert result.status == 429
        assert result.evidence is OutcomeEvidence.UNKNOWN

    def test_streamed_truncation_stays_unknown_never_not_executed(self):
        """A mid-body read failure after headers arrived is UNKNOWN."""
        class _DyingStream:
            def read(self, n):
                raise OSError("socket died mid-body")

        response = SimpleNamespace(
            status=200,
            headers={"content-type": "text/event-stream"},
            stream=_DyingStream(),
        )
        result = _finish_stream(
            _StubAdapter(), SimpleNamespace(provider="p1"),
            SimpleNamespace(kind="fake", stream=True, endpoint="chat"),
            response, execution=None, max_events=64, max_bytes=65536)
        assert result.evidence is OutcomeEvidence.UNKNOWN
        assert result.terminal_incomplete is True


class TestLifecycleReplayRefusal:
    def test_unknown_outcome_is_never_replayed_by_default(self):
        decision = evaluate_retry_policy(
            attempt=SimpleNamespace(), status=429, category="rate_limited",
            outcome=ExecutionOutcome.UNKNOWN, state=SimpleNamespace(
                is_terminal=False, name="open"),
            output_committed=False, attempts_so_far=1, idempotent=True,
            provider_supports_retry=True, policy="default", max_attempts=3,
            retry_unknown=False,
        )
        assert decision.action == RetryDecision.UNCERTAIN_OUTCOME

    def test_executed_failure_without_adapter_support_is_refused(self):
        """Generic 429/5xx with EXECUTED/UNKNOWN evidence: no adapter retry
        declaration, no replay."""
        decision = evaluate_retry_policy(
            attempt=SimpleNamespace(), status=429, category="rate_limited",
            outcome=ExecutionOutcome.EXECUTED, state=SimpleNamespace(
                is_terminal=False, name="open"),
            output_committed=False, attempts_so_far=1, idempotent=True,
            provider_supports_retry=False, policy="default", max_attempts=3,
            retry_unknown=False,
        )
        assert decision.action == RetryDecision.RETRY_REFUSED
        assert "retry support" in decision.reason

    def test_proven_not_executed_is_retryable_without_adapter_support(self):
        decision = evaluate_retry_policy(
            attempt=SimpleNamespace(), status=0, category="connection",
            outcome=ExecutionOutcome.NOT_SENT, state=SimpleNamespace(
                is_terminal=False, name="open"),
            output_committed=False, attempts_so_far=1, idempotent=False,
            provider_supports_retry=False, policy="default", max_attempts=3,
            retry_unknown=False,
        )
        assert decision.action == RetryDecision.RETRY_ALLOWED

    def test_adapter_opt_in_is_bounded_by_attempt_budget(self):
        kwargs = dict(
            attempt=SimpleNamespace(), status=503,
            category="upstream_5xx", outcome=ExecutionOutcome.EXECUTED,
            state=SimpleNamespace(is_terminal=False, name="open"),
            output_committed=False, attempts_so_far=3, idempotent=True,
            provider_supports_retry=True, policy="default", max_attempts=3,
            retry_unknown=False,
        )
        decision = evaluate_retry_policy(**kwargs)
        assert decision.action == RetryDecision.RETRY_REFUSED
        assert "budget" in decision.reason

    def test_ambiguous_429_single_dispatch_via_coordinator(self):
        """End to end: an ambiguous 429 attempt terminates UNCERTAIN and
        dispatches exactly once -- the deployed defect's amplification."""
        calls = []

        def execute(**kw):
            calls.append(1)
            return _err(429, ProviderErrorKind.RATE_LIMITED,
                        evidence=OutcomeEvidence.UNKNOWN)

        outcome = _run(_plan(), execute, max_attempts=3,
                       provider_supports_retry=False)
        assert outcome.status == "uncertain"
        assert outcome.attempts == 1
        assert len(calls) == 1

    def test_freeinference_declares_no_retry_support(self):
        from gateway.providers.freeinference import FreeInferenceAdapter
        assert FreeInferenceAdapter.supports_retry is False


class TestReplayPolicyOwnership:
    def test_credentials_and_security_own_no_replay_policy(self):
        """Neither credentials nor security may consult or set replay
        evidence: the lifecycle retry policy is the single owner."""
        import pathlib
        root = pathlib.Path(__file__).resolve().parents[3] / "gateway"
        offenders = []
        for package in ("credentials", "security"):
            for path in (root / package).rglob("*.py"):
                text = path.read_text(encoding="utf-8")
                for needle in ("evaluate_retry", "RetryDecision",
                               "provider_supports_retry",
                               "ExecutionOutcome", "OutcomeEvidence."):
                    if needle in text:
                        offenders.append("%s:%s" % (path.name, needle))
        assert offenders == []


# ---------------------------------------------------------------------------
# 2. Credential isolation across provider/account/environment
# ---------------------------------------------------------------------------


class TestManagedIsolationEnforcement:
    def test_register_rejects_cross_identity_secret_reuse(self):
        manager = CredentialManager()
        manager.register("openrouter", "production", "sk-shared-value")
        with pytest.raises(CredentialIdentityCollision):
            manager.register("openrouter", "staging", "sk-shared-value")

    def test_register_rejects_cross_provider_secret_reuse(self):
        manager = CredentialManager()
        manager.register("openrouter", "production", "sk-shared-value")
        with pytest.raises(CredentialIdentityCollision):
            manager.register("nim", "production", "sk-shared-value")

    def test_stage_rejects_cross_identity_secret_reuse(self):
        manager = CredentialManager()
        manager.register("openrouter", "production", "sk-live-value")
        with pytest.raises(CredentialIdentityCollision):
            manager.stage_candidate("openrouter", "staging", "sk-live-value")

    def test_promotion_rejects_collision_with_other_identity(self):
        """A staged candidate that collides only AFTER a newer version
        superseded it (leaving its selection scope) must still be refused
        at promotion time: the persisted staged value stays in scope there."""
        manager = CredentialManager()
        manager.register("openrouter", "production", "sk-unrelated")
        # Stage two inactive candidates in one lineage; staging v1 then
        # leaves the latest-staged scope when v2 arrives...
        lineage = manager.stage_candidate("openrouter", "staging", "sk-X")
        manager.stage_candidate("openrouter", "staging", "sk-Y",
                                lineage_id=lineage.credential_id)
        # ...so the production identity may legally take that value now...
        manager.register("openrouter", "production", "sk-X")
        # ...but promoting the stale staged candidate must still refuse:
        # one secret value may not serve two managed identities.
        with pytest.raises(CredentialIdentityCollision):
            manager.activate(lineage.credential_id, 1)

    def test_same_identity_rotation_versions_remain_valid(self):
        manager = CredentialManager()
        first = manager.register("openrouter", "production", "sk-v1")
        rotated = manager.rotate("openrouter", "production", "sk-v2")
        assert rotated.success
        assert rotated.promoted.credential_id == first.credential_id

    def test_shared_policy_exact_unordered_pair_allows_reuse(self):
        manager = CredentialManager()
        manager.register("openrouter", "production", "sk-shared-value")
        with _env(**{"LOCUS_SHARED_CREDENTIAL_POLICY":
                     "managed:openrouter/production+managed:openrouter/staging"}):
            record = manager.register("openrouter", "staging",
                                      "sk-shared-value")
        assert record.provider == "openrouter"
        assert record.account == "staging"

    def test_shared_policy_reverse_order_pair_allows_reuse(self):
        manager = CredentialManager()
        manager.register("openrouter", "production", "sk-shared-value")
        with _env(**{"LOCUS_SHARED_CREDENTIAL_POLICY":
                     "managed:openrouter/staging+managed:openrouter/production"}):
            manager.register("openrouter", "staging", "sk-shared-value")

    def test_shared_policy_unrelated_pair_still_rejected(self):
        manager = CredentialManager()
        manager.register("openrouter", "production", "sk-shared-value")
        with _env(**{"LOCUS_SHARED_CREDENTIAL_POLICY":
                     "managed:nim/production+managed:nim/staging"}):
            with pytest.raises(CredentialIdentityCollision):
                manager.register("openrouter", "staging", "sk-shared-value")

    def test_shared_policy_inflight_sibling_in_scope(self):
        """An in-flight version of one identity blocks reusing its value
        on another identity even after it is superseded."""
        manager = CredentialManager()
        v1 = manager.register("openrouter", "production", "sk-shared-value")
        lease = manager.lease_for_target("openrouter", "production")
        assert lease is not None
        manager.rotate("openrouter", "production", "sk-v2")
        with pytest.raises(CredentialIdentityCollision):
            manager.register("openrouter", "staging", "sk-shared-value")
        lease.release()
        # After drain (and purge) the value is retired history: a fresh
        # registration of the same value is no longer a live collision.
        manager.purge(v1.credential_id)
        manager.register("openrouter", "staging", "sk-shared-value")

    def test_selection_is_exact_no_cross_account_fallback(self):
        manager = CredentialManager()
        manager.register("openrouter", "staging", "sk-stage-key")
        assert manager.select("openrouter", "production") is None
        assert manager.select("nim", "staging") is None
        assert manager.lease_for_target("openrouter", "production") is None
        record = manager.select("openrouter", "staging")
        assert record is not None and record.account == "staging"

    def test_lease_selection_never_substitutes_rotated_version(self):
        """A queued request charged to a logical credential id CONTINUES
        across same-lineage rotation (leasing the CURRENT version of that
        lineage); a DIFFERENT lineage for the same provider/account is
        never substituted and fails closed."""
        manager = CredentialManager()
        selected = manager.register("openrouter", "production", "sk-v1")
        manager.rotate("openrouter", "production", "sk-v2")
        lease = manager._lease_for_selection(selected)
        assert lease is not None
        assert lease.record.credential_id == selected.credential_id
        assert lease.record.version > selected.version
        assert lease.secret().reveal() == "sk-v2"
        lease.release()
        # A replacement with a DIFFERENT lineage is refused: admission
        # charged to the old identity is not transferable across lineages.
        manager.revoke(selected.credential_id, actor="test")
        manager.register("openrouter", "production", "sk-v3")
        assert manager._lease_for_selection(selected) is None


class TestEnvironmentIsolationEnforcement:
    _ENVS = ("test", "openrouter")

    def test_startup_rejects_env_identity_aliasing(self):
        with _env(**{"LOCUS_TEST_API_KEY": "sk-same",
                     "LOCUS_OPENROUTER_API_KEY": "sk-same"}):
            with pytest.raises(ManagedCredentialUnavailable):
                validate_candidate_credential_isolation(
                    self._ENVS, "test")

    def test_startup_allows_declared_shared_pair(self):
        with _env(**{"LOCUS_TEST_API_KEY": "sk-same",
                     "LOCUS_OPENROUTER_API_KEY": "sk-same",
                     "LOCUS_SHARED_CREDENTIAL_POLICY":
                     "env:FI_GW_TEST_API_KEY+env:FI_GW_OPENROUTER_API_KEY"}):
            validate_candidate_credential_isolation(self._ENVS, "test")

    def test_manager_rejects_env_managed_collision_at_startup(self):
        manager = CredentialManager()
        manager.register("openrouter", "production", "sk-same")
        with _env(**{"LOCUS_TEST_API_KEY": "sk-same"}):
            with pytest.raises(ManagedCredentialUnavailable):
                validate_candidate_credential_isolation(
                    self._ENVS, "test", manager=manager)

    def test_runtime_registration_rechecks_current_env_snapshot(self):
        """install-time registration validates against the CURRENT
        external identity snapshot, not only the startup snapshot: a
        credential installed after startup cannot alias an env key."""
        manager = CredentialManager()
        # Install a non-colliding snapshot first (startup equivalent)...
        manager._set_external_identity_credentials(
            {"env:FI_GW_TEST_API_KEY": "sk-env-only"})
        # ...then a runtime registration reusing that env value must be
        # refused by the registration-time external check.
        with pytest.raises(CredentialIdentityCollision):
            manager.register("openrouter", "staging", "sk-env-only")


# ---------------------------------------------------------------------------
# 3. Routing pinning and fallback eligibility
# ---------------------------------------------------------------------------


class TestFallbackEligibility:
    def test_unroutable_explicit_model_is_never_substituted(self):
        """No declared fallbacks: an explicit model fails with a typed
        routing error, never silently resolving to a different model."""
        policy = RoutingPolicy(required_features=("tools",))
        router = _router(policy)
        with pytest.raises(RoutingError):
            router.resolve_with_fallback(
                "fast-a", required_features=("structured_output",))

    def test_declared_non_equivalent_fallback_denied_for_explicit_model(self):
        reg = ModelRegistry()
        # The explicit primary lacks the requested feature (primary fails);
        # the declared fallback exists but is NOT in the primary's group.
        reg.register(_spec("fast-a"))
        reg.register(_spec("deep-z", provider="beta", account="lab"))
        policy = RoutingPolicy(
            permitted_fallbacks={"fast-a": ["deep-z"]},
            required_features=("tools",),
        )
        router = Router(reg, policy)
        with pytest.raises(FallbackDeniedError):
            router.resolve_with_fallback(
                "fast-a", required_features=("tools",))

    def test_declared_equivalent_fallback_allowed_for_explicit_model(self):
        reg = ModelRegistry()
        # The explicit primary fails on the feature; the declared fallback
        # is in the same equivalence group and can serve the request.
        reg.register(_spec("fast-a", equivalent_group="speed"))
        reg.register(_spec("fast-a2", equivalent_group="speed",
                           capabilities=_capabilities("tools")))
        policy = RoutingPolicy(
            permitted_fallbacks={"fast-a": ["fast-a2"]},
            required_features=("tools",),
        )
        router = Router(reg, policy)
        decision = router.resolve_with_fallback(
            "fast-a", required_features=("tools",))
        assert decision.served_model == "fast-a2"
        assert decision.fallback is not None
        assert decision.fallback.substituted is True
        assert decision.fallback.basis == "declared_fallback"

    def test_undeclared_fallback_never_fires_for_alias(self):
        policy = RoutingPolicy(required_features=("tools",))
        reg = _registry()
        router = Router(reg, policy)
        with pytest.raises(RoutingError):
            router.resolve_with_fallback(
                "fast-a", required_features=("structured_output",))

    def test_cross_environment_target_is_refused(self):
        reg = ModelRegistry()
        reg.register(_spec("fast-a"))
        reg.register(_spec("fast-b", provider="beta", account="lab",
                           environment="prod"))
        policy = RoutingPolicy(permitted_fallbacks={"fast-a": ["fast-b"]})
        router = Router(reg, policy)
        decision = router.resolve("fast-a")
        assert decision.target.environment == "prod"
        with pytest.raises(CrossEnvironmentFallbackDenied):
            resolve_executable_target(
                router=router,
                requested_model="fast-a",
                permissions=None,
                inbound_environment="lab",
            )

    def test_executable_target_is_reauthorized_against_scopes(self):
        from gateway.security.auth import AuthorizationDenied
        from gateway.security.authorization import (
            PermissionSet, PERMISSION_TRAFFIC,
        )
        reg = ModelRegistry()
        reg.register(_spec("fast-b", provider="beta", account="lab",
                           environment="lab"))
        router = Router(reg, RoutingPolicy())
        permissions = PermissionSet((PERMISSION_TRAFFIC, "provider:alpha"))
        with pytest.raises((AuthorizationDenied,
                            NotPermittedError)) as excinfo:
            resolve_executable_target(
                router=router,
                requested_model="fast-b",
                permissions=permissions,
                inbound_environment="lab",
            )
        # Both typed denials carry no target to dispatch.
        assert "permitted" in str(excinfo.value)


class TestDanglingAliasTypedError:
    """FAILING-FIRST defect: a dangling alias escaped the typed-error
    contract as AliasResolutionError (not a RoutingError), so the
    coordinator's typed status mapping (404 model_not_routed) never saw
    it and a generic gateway error would surface instead."""

    def test_resolve_dangling_alias_raises_typed_error(self):
        table = AliasTable(mappings=(("dangling", ("nope1", "nope2")),))
        router = _router(aliases=table)
        with pytest.raises(UnknownRequestModelError):
            router.resolve("dangling")

    def test_resolve_with_fallback_dangling_alias_stays_typed(self):
        table = AliasTable(mappings=(("dangling", ("nope1", "nope2")),))
        router = _router(aliases=table)
        with pytest.raises(UnknownRequestModelError):
            router.resolve_with_fallback("dangling")


class TestRetryTargetPinning:
    def test_retry_reuses_the_pinned_target_and_credential(self):
        """A retry is another physical attempt under the SAME logical
        request: the adapter/target/credential objects passed to the
        provider boundary must be identical across attempts."""
        seen = []

        def execute(**kw):
            seen.append((kw["adapter"], kw["target"], kw["credential"]))
            if len(seen) == 1:
                return _err(503, ProviderErrorKind.UPSTREAM_OUTAGE)
            return _ok()

        adapter = SimpleNamespace(name="fake-adapter")
        target = SimpleNamespace(provider="p1")
        credential = SimpleNamespace(secret="s3cr3t")
        outcome = _run(_plan(), execute, adapter=adapter, target=target,
                       credential=credential, max_attempts=3,
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=lambda n, d: 0)
        assert outcome.status == "completed"
        assert outcome.attempts == 2
        assert all(a is adapter and t is target and c is credential
                   for a, t, c in seen)


# ---------------------------------------------------------------------------
# 4. Fail-closed authorization
# ---------------------------------------------------------------------------


class TestAuthorizationStatusMapping:
    def test_missing_traffic_grant_is_403(self):
        from gateway.security.authorization import PermissionSet
        resolver = PrincipalResolver(
            default_permissions=PermissionSet(()))
        principal = resolver.resolve_cooperative("client-a")
        with pytest.raises(AuthorizationDenied) as excinfo:
            resolver.authorize(principal)
        assert excinfo.value.status == 403

    def test_rate_limit_is_429(self):
        resolver = PrincipalResolver(
            quotas_by_client={"client-a": {"max_requests_per_minute": 1}})
        principal = resolver.resolve_authenticated("client-a", "cred-1")
        resolver.resolve_authenticated("client-a", "cred-1")
        with pytest.raises(QuotaExceeded) as excinfo:
            resolver.check_rate_limit(principal)
        assert excinfo.value.status == 429

    def test_authentication_failure_is_401(self):
        assert AuthenticationFailed("x").status == 401


class TestAuthenticatedModeFailClosed:
    @staticmethod
    def _identity(headers, mode="authenticated"):
        identity = RequestIdentity.__new__(RequestIdentity)
        identity.headers = headers
        identity.route = SimpleNamespace(environment="prod")
        identity.principal_resolver = PrincipalResolver()
        identity._ctl = lambda: SimpleNamespace(config=SimpleNamespace(
            client_identity_mode=mode))
        return identity

    def test_missing_credential_is_401_never_cooperative(self):
        identity = self._identity({})
        with pytest.raises(AuthenticationFailed):
            identity._identify_client()

    def test_invalid_credential_is_401_never_cooperative(self):
        from gateway.config_clients import ClientCredential
        identity = self._identity({"X-FI-Gateway-Credential": "wrong"})
        effective = identity._ctl().config
        effective.client_credentials = (
            ClientCredential(name="alice", secret="right"),)
        identity._ctl = lambda: SimpleNamespace(config=effective)
        with pytest.raises(AuthenticationFailed):
            identity._identify_client()


class TestNonLoopbackBindResidual:
    def test_non_loopback_bind_is_rejected_by_validation(self):
        """The environment-level CLIENT_IDENTITY_MODE override residual is
        unreachable off-loopback: validation refuses any non-loopback
        bind outright, before a listener can open."""
        from gateway.config import GatewayConfig
        from gateway.config_validation import validate_gateway_config
        for bind in ("0.0.0.0", "::", "10.0.0.5"):
            config = GatewayConfig()
            object.__setattr__(config, "bind", bind)
            with pytest.raises(ValueError) as excinfo:
                validate_gateway_config(config)
            assert "non-loopback" in str(excinfo.value)


# ---------------------------------------------------------------------------
# Policy parser corner cases (supporting the isolation contract)
# ---------------------------------------------------------------------------


class TestSharedPolicyParser:
    def test_malformed_entry_rejected_not_widened(self):
        with pytest.raises(ManagedCredentialUnavailable):
            parse_shared_credential_policy("env:A_API_KEY")

    def test_empty_policy_allows_nothing(self):
        assert parse_shared_credential_policy("") == frozenset()

    def test_isolation_validator_checks_values_not_identities(self):
        """Two DIFFERENT identities with distinct values pass; identical
        values collide even though identity names differ completely."""
        validate_credential_isolation({
            "env:FI_GW_A_API_KEY": "sk-one",
            "env:FI_GW_B_API_KEY": "sk-two",
        })
        with pytest.raises(ManagedCredentialUnavailable):
            validate_credential_isolation({
                "env:FI_GW_A_API_KEY": "sk-one",
                "env:FI_GW_B_API_KEY": "sk-one",
            })
