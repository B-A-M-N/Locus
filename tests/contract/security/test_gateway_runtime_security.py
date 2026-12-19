"""R11 residual security corrections: runtime proof for six owner modules.

Covers (one class per correction):

1. ``gateway.credentials.manager`` — provider-side revocation network I/O
   runs OUTSIDE the manager lock (state transitions under lock, I/O
   lock-free, finalization re-acquires the lock).
2. ``gateway.security.auth`` — bounded failed-authentication throttling with
   time decay and a hard cardinality bound (evict oldest).
3. ``gateway.security.secrets`` + ``gateway.config`` — short-credential
   compatibility policy: credential validation rejects short REAL secrets,
   explicitly marked test/placeholder values pass.
4. ``gateway.providers.openrouter`` — explicit free-only enforcement from
   approved model/price information; freeness is never assumed.
5. ``gateway.providers.binding`` — strict-by-default adapter binding with an
   explicit legacy-passthrough opt-in.
6. ``gateway.guard`` — enabled-but-unavailable guard policy fails loudly.

Constraint preserved throughout: NO automatic credential switching to evade
provider rate limits (asserted against the manager's public surface).
"""

from __future__ import annotations

import threading
import time
import unittest
import io
import json

from gateway.config import (
    ClientCredential,
    GatewayConfig,
    validate_gateway_config,
)
from gateway.credentials.manager import CredentialManager
from gateway.credentials.providers import (
    ProviderCredentialAdapter,
    ProviderOperationOutcome,
    ProviderRegistry,
)
from gateway.credentials.store import (
    CredentialUnavailable,
    MemoryCredentialStore,
    STATUS_REVOKED,
)
from gateway.providers.base import (
    AdapterCapabilitiesError,
    CanonicalRequest,
    ProviderCredential,
    ProviderTarget,
    UnknownProviderError,
)
from gateway.providers.openrouter import OpenRouterAdapter, OpenRouterConfig
from gateway.security.auth import (
    AUTH_FAILURE_LIMIT,
    AUTH_FAILURE_WINDOW_SECONDS,
    AuthenticationFailed,
    AuthenticationThrottled,
    MAX_TRACKED_AUTH_FAILURES,
    PrincipalResolver,
)
from gateway.security.secrets import (
    MIN_CREDENTIAL_SECRET_LENGTH,
    MIN_REDACTABLE_SECRET_LENGTH,
    is_test_credential_secret,
    redact_text,
    validate_credential_secret,
)


# ===========================================================================
# 1. Revocation ordering without lock-held I/O
# ===========================================================================


class _ProbeAdapter(ProviderCredentialAdapter):
    """Credential adapter that observes the manager lock state during I/O."""

    provider_id = "probe-provider"

    def __init__(self, manager_holder, *, performed=True, delay=0.0):
        self._holder = manager_holder
        self._performed = performed
        self._delay = delay
        self.calls = []

    def supports_revoke(self):
        return True

    def revoke(self, record, secret):
        manager = self._holder["manager"]
        # THE assertion: provider-side I/O must never run under the lock.
        assert not manager._lock._is_owned(), (
            "provider-side revocation ran while the manager lock was held"
        )
        if self._delay:
            time.sleep(self._delay)
        # The local state transition must already be visible to readers.
        live = manager.get_record(record.credential_id, record.version)
        self.calls.append((record, secret, live.status))
        return ProviderOperationOutcome(
            performed=self._performed, detail="probe revocation"
        )


def _manager_with_probe(**probe_kwargs):
    holder = {}
    registry = ProviderRegistry()
    adapter = _ProbeAdapter(holder, **probe_kwargs)
    adapter.provider_id = "probe-provider"
    registry.register_adapter(adapter)
    manager = CredentialManager(MemoryCredentialStore(), registry)
    holder["manager"] = manager
    return manager, adapter


class RevocationLockDisciplineTests(unittest.TestCase):
    def test_provider_io_runs_without_lock_and_state_is_already_revoked(self):
        manager, adapter = _manager_with_probe()
        record = manager.register("probe-provider", "acct", "oltsuper-secret-1")
        manager.revoke(record.credential_id, actor="test")
        self.assertEqual(len(adapter.calls), 1)
        _, snapshot_secret, status_seen_by_provider = adapter.calls[0]
        # The provider saw the REVOKED state (transition happened first).
        self.assertEqual(status_seen_by_provider, STATUS_REVOKED)
        # The provider got the secret snapshot even though the local copy
        # was deleted before the I/O ran.
        self.assertIsNotNone(snapshot_secret)
        # Emergency revocation deleted the local secret.
        with self.assertRaises(CredentialUnavailable):
            manager.secret_for(record)
        # New assignments stop immediately.
        self.assertIsNone(manager.select("probe-provider", "acct"))
        # The honest provider-side outcome was audited on finalize.
        details = [e["detail"] for e in manager.audit_log()]
        self.assertTrue(
            any("provider-side revocation performed" in d for d in details),
            details,
        )

    def test_selection_is_not_blocked_by_slow_provider_io(self):
        manager, adapter = _manager_with_probe(delay=0.5)
        record = manager.register("probe-provider", "acct", "oltsuper-secret-2")
        # A second, unrelated credential keeps the manager usable.
        other = manager.register("probe-provider", "other", "oltsuper-secret-3")
        errors = []

        def do_revoke():
            try:
                manager.revoke(record.credential_id, actor="test")
            except Exception as exc:  # pragma: no cover - diagnostic
                errors.append(exc)

        worker = threading.Thread(target=do_revoke)
        started = time.monotonic()
        worker.start()
        try:
            # While the provider I/O is in flight, selection proceeds.
            time.sleep(0.1)
            selected = manager.select("probe-provider", "other")
            elapsed = time.monotonic() - started
            self.assertIsNotNone(selected)
            self.assertEqual(selected.credential_id, other.credential_id)
            self.assertLess(elapsed, 0.5)
        finally:
            worker.join(timeout=5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, [])

    def test_non_emergency_revocation_touches_no_provider(self):
        manager, adapter = _manager_with_probe()
        record = manager.register("probe-provider", "acct", "oltsuper-secret-4")
        manager.revoke(record.credential_id, actor="test", emergency=False)
        self.assertEqual(adapter.calls, [])
        # Drain mode keeps the secret for in-flight requests.
        self.assertIsNotNone(manager.secret_for(record))
        self.assertIsNone(manager.select("probe-provider", "acct"))

    def test_no_rate_limit_driven_credential_switching(self):
        # The R11 constraint: nothing on the manager rotates or switches a
        # credential because a rate limit was hit.
        forbidden = ("rate", "limit", "throttle", "cycle", "cooldown")
        for name in dir(CredentialManager):
            if name.startswith("__"):
                continue
            lowered = name.lower()
            self.assertFalse(
                any(hint in lowered for hint in forbidden),
                f"manager exposes rate-limit-driven surface: {name}",
            )


# ===========================================================================
# 2. Failed-authentication throttling
# ===========================================================================


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class AuthThrottleTests(unittest.TestCase):
    def test_failures_below_limit_pass(self):
        clock = _Clock()
        resolver = PrincipalResolver(now=clock)
        for _ in range(AUTH_FAILURE_LIMIT - 1):
            resolver.record_auth_failure("mallory")
        resolver.check_auth_throttle("mallory")  # must not raise

    def test_failures_past_limit_raise_typed_error(self):
        clock = _Clock()
        resolver = PrincipalResolver(now=clock)
        for _ in range(AUTH_FAILURE_LIMIT):
            resolver.record_auth_failure("mallory")
        with self.assertRaises(AuthenticationThrottled) as caught:
            resolver.check_auth_throttle("mallory")
        self.assertEqual(caught.exception.status, 429)
        self.assertEqual(
            caught.exception.code, "gateway_authentication_throttled"
        )
        # Still an AuthenticationFailed for existing handlers.
        self.assertIsInstance(caught.exception, AuthenticationFailed)

    def test_throttle_expires_with_time_decay(self):
        clock = _Clock()
        resolver = PrincipalResolver(now=clock)
        for _ in range(AUTH_FAILURE_LIMIT):
            resolver.record_auth_failure("mallory")
        with self.assertRaises(AuthenticationThrottled):
            resolver.check_auth_throttle("mallory")
        # Past the window the identity is usable again: never locked out
        # forever.
        clock.now += AUTH_FAILURE_WINDOW_SECONDS + 1.0
        resolver.check_auth_throttle("mallory")
        # And new failures start from a decayed count, not the old total.
        resolver.record_auth_failure("mallory")
        resolver.check_auth_throttle("mallory")

    def test_success_resets_failures(self):
        clock = _Clock()
        resolver = PrincipalResolver(now=clock)
        for _ in range(AUTH_FAILURE_LIMIT - 1):
            resolver.record_auth_failure("mallory")
        resolver.reset_auth_failures("mallory")
        resolver.check_auth_throttle("mallory")
        for _ in range(AUTH_FAILURE_LIMIT - 1):
            resolver.record_auth_failure("mallory")
        resolver.check_auth_throttle("mallory")

    def test_tracker_is_cardinality_bounded_evicting_oldest(self):
        import gateway.security.auth as auth_module

        clock = _Clock()
        resolver = PrincipalResolver(now=clock)
        old_bound = auth_module.MAX_TRACKED_AUTH_FAILURES
        auth_module.MAX_TRACKED_AUTH_FAILURES = 4
        try:
            for index in range(6):
                clock.now += 1.0
                resolver.record_auth_failure(f"identity-{index}")
            self.assertLessEqual(
                len(resolver._auth_failures),
                auth_module.MAX_TRACKED_AUTH_FAILURES,
            )
            # Oldest evicted first.
            self.assertNotIn("identity-0", resolver._auth_failures)
            self.assertNotIn("identity-1", resolver._auth_failures)
            self.assertIn("identity-5", resolver._auth_failures)
        finally:
            auth_module.MAX_TRACKED_AUTH_FAILURES = old_bound
        self.assertEqual(old_bound, MAX_TRACKED_AUTH_FAILURES)

    def test_throttle_is_per_identity(self):
        clock = _Clock()
        resolver = PrincipalResolver(now=clock)
        for _ in range(AUTH_FAILURE_LIMIT):
            resolver.record_auth_failure("mallory")
        resolver.check_auth_throttle("alice")  # unaffected identity passes


# ===========================================================================
# 3. Short-credential compatibility policy
# ===========================================================================


class ShortCredentialPolicyTests(unittest.TestCase):
    def test_policy_constants_documented_where_exception_lived(self):
        # The validation bound matches the redaction bound on purpose: a
        # shorter real credential could echo unredacted.
        self.assertEqual(
            MIN_CREDENTIAL_SECRET_LENGTH, MIN_REDACTABLE_SECRET_LENGTH
        )
        self.assertEqual(MIN_CREDENTIAL_SECRET_LENGTH, 8)

    def test_long_secret_validates(self):
        validate_credential_secret("s3cr3t-value-long-enough")

    def test_short_unmarked_secret_rejected(self):
        with self.assertRaises(ValueError):
            validate_credential_secret("abc")
        with self.assertRaises(ValueError):
            validate_credential_secret("x" * 7)

    def test_short_marked_test_secret_accepted(self):
        self.assertTrue(is_test_credential_secret("test-12"))
        self.assertTrue(is_test_credential_secret("placeholder-x"))
        validate_credential_secret("test-12")
        validate_credential_secret("placeholder-x")

    def test_marker_is_not_inferred(self):
        self.assertFalse(is_test_credential_secret("abc"))
        self.assertFalse(is_test_credential_secret("my-test-key"))

    def test_empty_secret_rejected(self):
        with self.assertRaises(ValueError):
            validate_credential_secret("")

    def test_short_redaction_exception_still_holds_and_is_covered(self):
        # Value redaction still drops short values (spuriously matching
        # fragments must not corrupt responses); the policy closes the hole
        # by refusing such values as real credentials instead.
        self.assertEqual(redact_text("keep me intact", ["abc"]), "keep me intact")

    def test_config_rejects_short_real_client_secret(self):
        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("ci", "short"),),
        )
        with self.assertRaises(ValueError):
            validate_gateway_config(config)

    def test_config_accepts_marked_short_test_secret(self):
        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("ci", "test-local-ci"),),
        )
        validate_gateway_config(config)

    def test_config_accepts_long_secret(self):
        config = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("ci", "s3cr3t-value-long"),),
        )
        validate_gateway_config(config)


# ===========================================================================
# 4. OpenRouter explicit free-only enforcement
# ===========================================================================


def _chat_request(model):
    return CanonicalRequest(
        endpoint="chat",
        model=model,
        payload={"model": model, "messages": [{"role": "user"}]},
    )


_OPENROUTER_TARGET = ProviderTarget(base_url="https://openrouter.ai/api/v1")
_OPENROUTER_CREDENTIAL = ProviderCredential(secret="or-test-secret")


class OpenRouterFreeOnlyTests(unittest.TestCase):
    def test_default_never_assumes_freeness_nor_refuses(self):
        adapter = OpenRouterAdapter(OpenRouterConfig())
        self.assertFalse(adapter.config.free_only)
        # A paid-looking model with no approval info builds fine: the
        # default policy assumes nothing and refuses nothing.
        request = adapter.build_request(
            _chat_request("anthropic/claude-opus-4-5"),
            _OPENROUTER_TARGET,
            _OPENROUTER_CREDENTIAL,
        )
        self.assertEqual(request.method, "POST")

    def test_free_only_allows_approved_model(self):
        adapter = OpenRouterAdapter(
            OpenRouterConfig(
                free_only=True,
                allowed_free_models=("openai/gpt-oss-120b:free",),
            )
        )
        request = adapter.build_request(
            _chat_request("openai/gpt-oss-120b:free"),
            _OPENROUTER_TARGET,
            _OPENROUTER_CREDENTIAL,
        )
        self.assertEqual(request.method, "POST")

    def test_free_only_refuses_unapproved_model(self):
        adapter = OpenRouterAdapter(
            OpenRouterConfig(
                free_only=True,
                allowed_free_models=("openai/gpt-oss-120b:free",),
            )
        )
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(
                _chat_request("anthropic/claude-opus-4-5"),
                _OPENROUTER_TARGET,
                _OPENROUTER_CREDENTIAL,
            )

    def test_free_suffix_alone_never_approves(self):
        # A :free suffix without approved model/price information is
        # refused: the suffix is a naming convention, not proof.
        adapter = OpenRouterAdapter(
            OpenRouterConfig(
                free_only=True,
                allowed_free_models=("openai/gpt-oss-120b:free",),
            )
        )
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.check_free_only_policy("some-model:free")

    def test_free_only_refuses_empty_model_fail_closed(self):
        adapter = OpenRouterAdapter(OpenRouterConfig(free_only=True))
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.check_free_only_policy("")

    def test_explicit_zero_price_approves(self):
        adapter = OpenRouterAdapter(OpenRouterConfig(free_only=True))
        adapter.check_free_only_policy(
            "openai/gpt-oss-120b:free",
            model_prices={"openai/gpt-oss-120b:free": 0},
        )
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.check_free_only_policy(
                "openai/gpt-oss-120b:free",
                model_prices={"openai/gpt-oss-120b:free": 0.5},
            )
        # Unpriced (no information) is refused, never assumed free.
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.check_free_only_policy(
                "openai/gpt-oss-120b:free", model_prices={}
            )

    def test_caller_supplied_catalog_approves(self):
        adapter = OpenRouterAdapter(OpenRouterConfig(free_only=True))
        adapter.check_free_only_policy(
            "x/y:free", approved_free_models=("x/y:free",)
        )


# ===========================================================================
# 5. Binding strict-by-default with opt-in passthrough
# ===========================================================================


class _StubHandler:
    def __init__(self, config):
        self.config = config
        self.provider_adapter = None
        self.adapter_terminal_detection = False
        self.environment_adapters = {}


class BindingStrictnessTests(unittest.TestCase):
    def _unbound_config(self):
        return GatewayConfig(
            upstream="https://freeinference.org",
            upstreams={
                "staging": "https://staging.example.com",
                "jev": "https://openrouter.example.com/api/v1",
            },
            environment_providers={
                "freeinference": "freeinference",
                "staging": "freeinference_staging",
                "jev": "openrouter_jev",
            },
        )

    def test_missing_adapter_raises_typed_error_by_default(self):
        import gateway.providers.binding as binding

        config = self._unbound_config()
        handler = _StubHandler(config)
        original = binding.provider_for_environment
        binding.provider_for_environment = (
            lambda cfg, name: "definitely-not-a-registered-provider"
        )
        try:
            binding.os.environ.pop(binding.LEGACY_PASSTHROUGH_ENV_VAR, None)
            with self.assertRaises(UnknownProviderError):
                binding.bind_provider_adapters(handler)
            self.assertEqual(handler.environment_adapters, {})
        finally:
            binding.provider_for_environment = original

    def test_explicit_opt_in_restores_legacy_passthrough(self):
        import gateway.providers.binding as binding

        config = self._unbound_config()
        handler = _StubHandler(config)
        original = binding.provider_for_environment
        binding.provider_for_environment = (
            lambda cfg, name: "definitely-not-a-registered-provider"
        )
        try:
            binding.os.environ[binding.LEGACY_PASSTHROUGH_ENV_VAR] = "1"
            binding.bind_provider_adapters(handler)  # must not raise
            self.assertEqual(handler.environment_adapters, {})
        finally:
            binding.provider_for_environment = original
            binding.os.environ.pop(binding.LEGACY_PASSTHROUGH_ENV_VAR, None)

    def test_opt_in_flag_is_off_by_default(self):
        import gateway.providers.binding as binding

        binding.os.environ.pop(binding.LEGACY_PASSTHROUGH_ENV_VAR, None)
        self.assertFalse(binding.legacy_passthrough_opted_in())
        binding.os.environ[binding.LEGACY_PASSTHROUGH_ENV_VAR] = "1"
        try:
            self.assertTrue(binding.legacy_passthrough_opted_in())
        finally:
            binding.os.environ.pop(binding.LEGACY_PASSTHROUGH_ENV_VAR, None)

    def test_registered_provider_still_binds(self):
        import gateway.providers.binding as binding

        binding.os.environ.pop(binding.LEGACY_PASSTHROUGH_ENV_VAR, None)
        config = self._unbound_config()
        handler = _StubHandler(config)
        binding.bind_provider_adapters(handler)
        self.assertIn("staging", handler.environment_adapters)
        self.assertEqual(
            handler.environment_adapters["freeinference"].name, "freeinference")
        self.assertEqual(
            handler.environment_adapters["staging"].name,
            "freeinference_staging")
        self.assertIsNot(
            handler.environment_adapters["freeinference"],
            handler.environment_adapters["staging"],
        )
        self.assertEqual(handler.environment_adapters["jev"].name, "openrouter_jev")
        self.assertIsNot(
            handler.environment_adapters["freeinference"],
            handler.environment_adapters["jev"],
        )


# ===========================================================================
# 6. Guard loud failure
# ===========================================================================


class GuardLoudFailureTests(unittest.TestCase):
    def test_typed_error_shape(self):
        import gateway.guard as guard

        self.assertTrue(issubclass(guard.GuardUnavailableError, Exception))
        self.assertEqual(guard.GuardUnavailableError.status, 500)
        self.assertEqual(guard.GuardUnavailableError.code, "guard_unavailable")

    def test_required_but_unavailable_raises_loudly(self):
        import gateway.guard as guard

        saved = guard.GUARD_ENABLED
        guard.GUARD_ENABLED = False
        try:
            with self.assertRaises(guard.GuardUnavailableError):
                guard.ensure_guard_available(required=True)
        finally:
            guard.GUARD_ENABLED = saved

    def test_optional_unavailable_returns_explicit_degraded_record(self):
        import gateway.guard as guard

        saved = guard.GUARD_ENABLED
        guard.GUARD_ENABLED = False
        try:
            status = guard.ensure_guard_available(required=False)
            self.assertFalse(status["enabled"])
            self.assertTrue(status["degraded"])
            self.assertIn("detail", status)
            self.assertTrue(status["detail"])
            # The degraded record is explicit, never an empty disappearance.
            for key in ("enabled", "required", "source", "degraded", "detail"):
                self.assertIn(key, status)
        finally:
            guard.GUARD_ENABLED = saved

    def test_status_names_its_source(self):
        import gateway.guard as guard

        status = guard.guard_status()
        self.assertIn("source", status)
        self.assertTrue(status["source"])

    def test_available_guard_passes_through(self):
        import gateway.guard as guard

        saved = guard.GUARD_ENABLED
        guard.GUARD_ENABLED = True
        try:
            status = guard.ensure_guard_available(required=True)
            self.assertTrue(status["enabled"])
            self.assertFalse(status["degraded"])
        finally:
            guard.GUARD_ENABLED = saved


class AuthThrottleWiringTests(unittest.TestCase):
    def _host(self, secret="", env="test-env"):
        from unittest import mock
        from gateway.config import GATEWAY_CREDENTIAL_HEADER
        from gateway.security.identity import RequestIdentity
        host = mock.Mock()
        host.headers = ({GATEWAY_CREDENTIAL_HEADER: secret} if secret else {})
        host.route = mock.Mock(environment=env)
        host.config = mock.Mock(
            client_credentials=(), client_key_store_path="",
            production_environments=(), client_permissions={},
            client_quotas={}, security_profile="compatibility",
            provider_id=env, environment_providers={}, upstreams={})
        ctl_config = host.config
        ctl_config.client_identity_mode = "authenticated"
        host._ctl.return_value.config = ctl_config
        host.principal_resolver = PrincipalResolver()
        host._resolve_authenticated_credential = (
            RequestIdentity._resolve_authenticated_credential.__get__(host))
        host._identify_client = (
            RequestIdentity._identify_client.__get__(host))
        return host

    def test_repeated_bad_secrets_throttle_through_identify(self):
        host = self._host(secret="wrong-secret")
        for _ in range(AUTH_FAILURE_LIMIT):
            with self.assertRaises(AuthenticationFailed):
                host._identify_client()
        with self.assertRaises(AuthenticationThrottled):
            host._identify_client()

    def test_cooperative_request_clears_prior_application_key_reference(self):
        from types import SimpleNamespace

        host = self._host()
        host._resolved_client_key = SimpleNamespace(key_id="a" * 32)
        host._ctl.return_value.config.client_identity_mode = "cooperative"
        host.headers = {"X-Locus-Local-Client": "muse"}

        principal = host._identify_client()

        self.assertEqual(principal.identity, "muse")
        self.assertIsNone(host._resolved_client_key)

    def test_valid_credential_resets_throttle(self):
        from gateway.config import GATEWAY_CREDENTIAL_HEADER
        host = self._host(secret="wrong-secret")
        for _ in range(AUTH_FAILURE_LIMIT - 1):
            with self.assertRaises(AuthenticationFailed):
                host._identify_client()
        host.headers = {GATEWAY_CREDENTIAL_HEADER: "valid-secret-12345"}
        host.config = unittest.mock.Mock(client_credentials=(
            unittest.mock.Mock(
                name="alice", secret="valid-secret-12345"),))
        # Resolve success path with a real credential list.
        from gateway.config import ClientCredential
        host.config = unittest.mock.Mock(client_credentials=(
            ClientCredential("alice", "valid-secret-12345"),))
        host._ctl.return_value.config = host.config
        host._ctl.return_value.config.client_identity_mode = "authenticated"
        principal = host._identify_client()
        self.assertEqual(principal.identity, "alice")

    def test_missing_header_attempts_share_environment_bucket(self):
        host = self._host(secret="")
        for _ in range(AUTH_FAILURE_LIMIT):
            with self.assertRaises(AuthenticationFailed):
                host._identify_client()
        with self.assertRaises(AuthenticationThrottled):
            host._identify_client()

    def test_throttle_isolated_between_environments(self):
        first = self._host(secret="wrong", env="staging")
        second = self._host(secret="wrong", env="production")
        second.principal_resolver = first.principal_resolver
        for _ in range(AUTH_FAILURE_LIMIT):
            with self.assertRaises(AuthenticationFailed):
                first._identify_client()
        with self.assertRaises(AuthenticationThrottled):
            first._identify_client()
        with self.assertRaises(AuthenticationFailed):
            second._identify_client()

    def test_locus_bearer_key_resolves_as_existing_authenticated_principal(self):
        from types import SimpleNamespace
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with TemporaryDirectory() as temp:
            _record, token = ClientAPIKeyStore(Path(temp) / "keys.json").create(
                "codex-production", ["production"], ["production"],
                principal_id="muse")
            host = self._host(env="production")
            host.headers = {"Authorization": f"Bearer {token}"}
            grants = (
                "traffic:use", "provider:freeinference",
                "account:production", "model:code-fast")
            host._ctl.return_value.config = SimpleNamespace(
                client_identity_mode="authenticated", client_credentials=(),
                client_key_store_path=str(Path(temp) / "keys.json"),
                production_environments=("production",),
                client_permissions={"muse": grants},
                client_quotas={"muse": {"max_concurrent_requests": 4}},
                security_profile="compatibility", provider_id="freeinference",
                upstream="https://freeinference.example",
                environment_providers={"production": "freeinference"},
                upstreams={"production": "https://freeinference.example"})

            principal = host._identify_client()

            self.assertEqual(principal.identity, "muse")
            self.assertEqual(host._resolved_client_key.name, "codex-production")
            self.assertEqual(host._resolved_client_key.principal_id, "muse")
            self.assertTrue(principal.authenticated)
            self.assertEqual(principal.identity_mode, "authenticated")

    def test_locus_bearer_key_denies_unlisted_environment(self):
        from types import SimpleNamespace
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        from gateway.security.auth import AuthorizationDenied

        with TemporaryDirectory() as temp:
            _record, token = ClientAPIKeyStore(Path(temp) / "keys.json").create(
                "muse", ["production"], ["production"])
            host = self._host(env="staging")
            host.headers = {"Authorization": f"Bearer {token}"}
            host._ctl.return_value.config = SimpleNamespace(
                client_identity_mode="authenticated", client_credentials=(),
                client_key_store_path=str(Path(temp) / "keys.json"),
                production_environments=("production",),
                client_permissions={}, client_quotas={},
                security_profile="compatibility", provider_id="freeinference",
                environment_providers={}, upstreams={})

            with self.assertRaises(AuthorizationDenied):
                host._identify_client()

    def test_explicit_gateway_and_upstream_bearer_credentials_are_separate(self):
        from unittest import mock
        from gateway.config import ClientCredential
        host = self._host(secret="static-secret")
        host.headers["Authorization"] = "Bearer different-secret"
        host.config = mock.Mock(client_credentials=(
            ClientCredential("muse", "static-secret"),))
        host._ctl.return_value.config = host.config
        host._ctl.return_value.config.client_identity_mode = "authenticated"

        principal = host._identify_client()
        self.assertEqual(principal.identity, "muse")

    def test_locus_bearer_and_different_explicit_credential_conflict(self):
        from types import SimpleNamespace
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from gateway.config import ClientCredential, GATEWAY_CREDENTIAL_HEADER
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with TemporaryDirectory() as temp:
            _record, token = ClientAPIKeyStore(Path(temp) / "keys.json").create(
                "other", ["production"], ["production"])
            host = self._host(secret="static-secret", env="production")
            host.headers = {GATEWAY_CREDENTIAL_HEADER: "static-secret",
                            "Authorization": f"Bearer {token}"}
            host._ctl.return_value.config = SimpleNamespace(
                client_identity_mode="authenticated",
                client_credentials=(ClientCredential("muse", "static-secret"),),
                client_key_store_path=str(Path(temp) / "keys.json"),
                production_environments=("production",),
                client_permissions={}, client_quotas={})
            with self.assertRaises(AuthenticationFailed):
                host._identify_client()

    def test_conflicting_explicit_locus_credentials_fail_401(self):
        from gateway.config import GATEWAY_CREDENTIAL_HEADER, LEGACY_GATEWAY_CREDENTIAL_HEADER
        host = self._host(secret="first-secret")
        host.headers[LEGACY_GATEWAY_CREDENTIAL_HEADER] = "second-secret"
        with self.assertRaises(AuthenticationFailed):
            host._identify_client()

    def test_repeated_authorization_headers_fail_400(self):
        from email.message import Message
        from gateway.security.auth import MalformedAuthenticationHeaders
        host = self._host(secret="static-secret")
        headers = Message()
        headers.add_header("X-Locus-Gateway-Credential", "static-secret")
        headers.add_header("Authorization", "Bearer provider-one")
        headers.add_header("Authorization", "Bearer provider-two")
        host.headers = headers
        with self.assertRaises(MalformedAuthenticationHeaders):
            host._identify_client()

    def test_malformed_bearer_separator_fails_400(self):
        from gateway.security.auth import MalformedAuthenticationHeaders
        host = self._host(secret="static-secret")
        host.headers["Authorization"] = "Bearer\tprovider-token"
        with self.assertRaises(MalformedAuthenticationHeaders):
            host._identify_client()

    def test_corrupt_key_store_is_reported_as_503_not_invalid_key(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        from gateway.security.auth import ClientKeyStoreUnavailable

        with TemporaryDirectory() as temp:
            store_path = Path(temp) / "keys.json"
            store_path.write_text("corrupt", encoding="utf-8")
            host = self._host(env="production")
            host.headers = {
                "Authorization": "Bearer locus_" + "0" * 32 + "_" + "A" * 43}
            host._ctl.return_value.config = SimpleNamespace(
                client_identity_mode="authenticated", client_credentials=(),
                client_key_store_path=str(store_path),
                production_environments=("production",),
                client_permissions={}, client_quotas={})
            with self.assertRaises(ClientKeyStoreUnavailable) as caught:
                host._identify_client()
            self.assertEqual(caught.exception.status, 503)
            self.assertNotIn(temp, str(caught.exception))

    def test_concurrent_bad_credentials_are_counted(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        host = self._host(secret="rotating-guess")
        barrier = Barrier(AUTH_FAILURE_LIMIT)

        def fail_together(_):
            barrier.wait(timeout=2.0)
            try:
                host._identify_client()
            except AuthenticationFailed as exc:
                return type(exc)
            self.fail("bad credential unexpectedly authenticated")

        with ThreadPoolExecutor(max_workers=AUTH_FAILURE_LIMIT) as pool:
            outcomes = list(pool.map(fail_together, range(AUTH_FAILURE_LIMIT)))
        self.assertEqual(outcomes, [AuthenticationFailed] * AUTH_FAILURE_LIMIT)
        with self.assertRaises(AuthenticationThrottled):
            host._identify_client()

    def test_success_resets_environment_bucket_after_concurrent_failures(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        from gateway.config import ClientCredential, GATEWAY_CREDENTIAL_HEADER

        host = self._host(secret="wrong")
        barrier = Barrier(AUTH_FAILURE_LIMIT - 1)

        def fail_together(_):
            barrier.wait(timeout=2.0)
            try:
                host._identify_client()
            except AuthenticationFailed:
                return
            self.fail("bad credential unexpectedly authenticated")

        with ThreadPoolExecutor(max_workers=AUTH_FAILURE_LIMIT - 1) as pool:
            list(pool.map(fail_together, range(AUTH_FAILURE_LIMIT - 1)))
        host.headers = {GATEWAY_CREDENTIAL_HEADER: "valid-secret-12345"}
        host.config = unittest.mock.Mock(client_credentials=(
            ClientCredential("alice", "valid-secret-12345"),))
        host._ctl.return_value.config = host.config
        host._ctl.return_value.config.client_identity_mode = "authenticated"
        self.assertEqual(host._identify_client().identity, "alice")
        host.headers = {GATEWAY_CREDENTIAL_HEADER: "wrong-again"}
        with self.assertRaises(AuthenticationFailed):
            host._identify_client()

    def test_foreground_priority_is_bound_to_authenticated_client_identity(self):
        import json
        from unittest import mock
        from gateway.config import ClientCredential, GATEWAY_CREDENTIAL_HEADER
        from gateway.security.identity import RequestIdentity

        secret = "muse-priority-secret-12345"
        host = mock.Mock()
        host.headers = {
            GATEWAY_CREDENTIAL_HEADER: secret,
            "X-FI-Request-Intent": "primary",
        }
        host.config = mock.Mock(client_credentials=(
            ClientCredential("muse", secret),
            ClientCredential("other", "other-client-secret-12345"),
        ))
        effective = mock.Mock(
            client_identity_mode="authenticated",
            priority_clients=("muse",),
            client_credentials=host.config.client_credentials,
            client_key_store_path="", production_environments=(),
            client_permissions={}, client_quotas={},
            security_profile="compatibility",
        )
        host._ctl.return_value.config = effective
        host.path = "/v1/chat/completions"
        host.command = "POST"
        host.principal_resolver = PrincipalResolver()
        host._resolve_authenticated_credential = (
            RequestIdentity._resolve_authenticated_credential.__get__(host))
        host._identify_client = (
            RequestIdentity._identify_client.__get__(host))
        host._request_priority = (
            RequestIdentity._request_priority.__get__(host))

        body = json.dumps({"model": "MiniMax-M3.1-Flash"}).encode()
        authenticated = host._identify_client()
        self.assertEqual(authenticated.identity, "muse")
        self.assertEqual(
            host._request_priority(body, authenticated.identity), 0)
        host._ctl.side_effect = AssertionError(
            "request priority consulted the handler controller mirror")
        self.assertEqual(host._request_priority(
            body, authenticated.identity, config=effective), 0)
        host._ctl.side_effect = None

        host.headers[GATEWAY_CREDENTIAL_HEADER] = "other-client-secret-12345"
        host.headers["X-FI-Request-Intent"] = "primary"
        other = host._identify_client()
        self.assertEqual(other.identity, "other")
        self.assertEqual(host._request_priority(body, other.identity), 1)


class DashboardCredentialControlTests(unittest.TestCase):
    class Harness:
        from gateway.runtime.handler_control import GatewayControlMixin
        _handle_credentials = GatewayControlMixin._handle_credentials
        _authorize_control_endpoint = lambda self: True

        def _active_config(self):
            return self.active_config

        def _send_control_json(self, status, payload):
            self.result = (status, payload)

        def _send_client_error(self, status, code, message):
            self.result = (status, {"code": code, "message": message})

    def test_provider_capabilities_project_the_bound_opencode_route_profile(self):
        from types import SimpleNamespace
        from gateway.credentials.providers import build_provider_credential_registry
        from gateway.providers.registry import create

        manager = CredentialManager(
            MemoryCredentialStore(), build_provider_credential_registry())
        config = SimpleNamespace(
            provider_id="opencode_go",
            environment_providers={"zen-legacy": "opencode_zen"},
            credential_rotation_policies={},
        )
        generation = SimpleNamespace(
            config=config,
            environments={
                "opencode_go": "https://opencode.ai/inference/go",
                "zen-legacy": "https://opencode.ai/zen/v1",
            },
            provider_adapters={
                "opencode_go": create("opencode_go"),
                "opencode_zen": create("opencode_zen"),
            },
            environment_adapters={}, provider_adapter=None,
            credential_manager=manager,
        )
        harness = self.Harness()
        harness.credential_manager = CredentialManager(MemoryCredentialStore())
        harness.runtime = SimpleNamespace(generation=generation)
        harness._handle_credentials()

        status, payload = harness.result
        self.assertEqual(status, 200)
        go = payload["provider_capabilities"]["opencode_go"]
        zen = payload["provider_capabilities"]["opencode_zen"]
        self.assertTrue(go["can_validate"])
        self.assertTrue(zen["can_validate"])
        self.assertIn("gemini_generate_content", go["protocols"])
        self.assertTrue(go["session_header_required"])
        self.assertEqual(go["session_header"], "x-opencode-session")
        self.assertNotIn("gemini_generate_content", zen["protocols"])
        self.assertEqual(zen["profile"], "legacy")
        self.assertFalse(zen["session_header_required"])

    def test_credential_capability_inventory_separates_account_and_authority(self):
        from types import SimpleNamespace
        from gateway.credentials.providers import build_provider_credential_registry

        secret_a = "inventory-secret-account-a"
        secret_b = "inventory-secret-account-b"
        manager = CredentialManager(
            MemoryCredentialStore(), build_provider_credential_registry())
        first = manager.register("test-provider", "account-a", secret_a)
        second = manager.register("test-provider", "account-b", secret_b)
        raw = manager.status()
        raw["operations"] = [{
            "provider": "test-provider", "account": "account-a",
            "status": "reconciliation_required",
        }]

        class InventoryManager:
            provider_adapter = manager.provider_adapter
            status = lambda self: raw
            reconcile_provider_revocation = lambda self, *_args, **_kwargs: None

        config = SimpleNamespace(
            provider_id="test-provider",
            environment_providers={"account-c": "test-provider"},
            declared_models=(),
        )
        generation = SimpleNamespace(
            config=config, environments={},
            credential_manager=InventoryManager(), provider_adapters={},
            environment_adapters={}, provider_adapter=None)
        harness = self.Harness()
        harness.credential_manager = manager
        harness.runtime = SimpleNamespace(generation=generation)
        harness._handle_credentials()

        status, payload = harness.result
        self.assertEqual(status, 200)
        inventory = {
            (row["provider"], row["account"]): row
            for row in payload["credential_capability_inventory"]
        }
        account_a = inventory[("test-provider", "account-a")]
        account_b = inventory[("test-provider", "account-b")]
        account_c = inventory[("test-provider", "account-c")]
        self.assertEqual(
            account_a["evidence"]["managed_versions"][0]["credential_id"],
            first.credential_id)
        self.assertEqual(
            account_b["evidence"]["managed_versions"][0]["credential_id"],
            second.credential_id)
        self.assertEqual(account_a["evidence"]["unresolved_operations"], 1)
        self.assertTrue(account_a["evidence"]["operator_reconciliation_required"])
        self.assertFalse(account_b["evidence"]["operator_reconciliation_required"])
        self.assertEqual(account_c["evidence"]["managed_versions"], [])
        caps = account_a["capabilities"]
        self.assertTrue(caps["activate"]["supported"])
        self.assertTrue(caps["activate"]["exact_version"])
        self.assertTrue(caps["drain"]["waits_for_leases"])
        self.assertTrue(caps["revoke_locally"]["prevents_new_selection"])
        self.assertEqual(caps["create"]["authority"], "manual")
        self.assertFalse(caps["revoke_upstream"]["supported"])
        self.assertTrue(caps["reconcile"]["supported"])
        serialized = json.dumps(payload)
        self.assertNotIn(secret_a, serialized)
        self.assertNotIn(secret_b, serialized)
        self.assertNotIn("secret_ref", serialized)

    def test_http_provider_credential_creation_and_rotation_are_refused(self):
        manager = CredentialManager(MemoryCredentialStore())
        original = manager.register(
            "test-provider", "test-account", "test-old-secret-123")
        from types import SimpleNamespace
        from gateway.runtime.handler_request import GatewayRequestMixin

        class RequestHarness(self.Harness):
            do_POST = GatewayRequestMixin.do_POST

            def _is_origin_form_target(self):
                return True

            def _is_proxy_path(self, path):
                return False

            def send_error(self, status, message):
                self.result = (status, {"message": message})

        secret = "test-new-secret-456"
        for path in ("/__locus_gateway_credentials/create",
                     "/__locus_gateway_credentials/rotate",
                     "/__fi_gateway_credentials/create",
                     "/__fi_gateway_credentials/rotate"):
            body = json.dumps({"provider": "test-provider",
                               "account": "test-account",
                               "secret": secret}).encode()
            harness = RequestHarness()
            harness.path = path
            harness.credential_manager = manager
            harness.active_config = SimpleNamespace(
                security_profile="compatibility",
                allow_unverified_credential_rotation=False,
            )
            harness.headers = {"Content-Length": str(len(body))}
            harness.rfile = io.BytesIO(body)
            harness.do_POST()
            self.assertEqual(harness.rfile.tell(), 0)
            status, response = harness.result
            self.assertEqual(status, 410)
            self.assertEqual(response.get("code"),
                             "provider_credential_ipc_required")
            self.assertNotIn(secret, json.dumps(response))
            self.assertEqual(manager.select("test-provider", "test-account").version, 1)
            self.assertEqual(manager.get_record(original.credential_id, 1).status,
                             "active")
            self.assertEqual(len(manager.status().get("credentials") or []), 1)

    def test_dashboard_provider_key_input_uses_native_handoff_not_http(self):
        from pathlib import Path
        html = Path("gateway/dashboard.html").read_text(encoding="utf-8")
        js = Path("gateway/dashboard_modules/credentials.js").read_text(encoding="utf-8")
        dashboard = Path("gateway/dashboard.js").read_text(encoding="utf-8")
        bridge = Path("ops/browser_credential_bridge/background.js").read_text(
            encoding="utf-8")
        self.assertIn('id="provider-key-form"', html)
        self.assertIn('name="credential" type="password"', html)
        self.assertNotIn("/api/credentials/create", js)
        self.assertNotIn("/api/credentials/rotate", js)
        self.assertIn("locus-credential-handoff", js)
        self.assertIn("sendNativeMessage", bridge)
        self.assertIn("submitProviderCredential", dashboard)

    def test_authenticated_reconciliation_records_external_check_without_retry(self):
        holder = {}

        class InterruptedAdapter(_ProbeAdapter):
            def revoke(self, record, secret):
                self.calls.append((record, secret, "attempted"))
                raise SystemExit("synthetic interruption")

        adapter = InterruptedAdapter(holder)
        adapter.provider_id = "probe-provider"
        registry = ProviderRegistry()
        registry.register_adapter(adapter)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        holder["manager"] = manager
        manager.register("probe-provider", "acct", "test-old-secret-123")
        with self.assertRaisesRegex(SystemExit, "interruption"):
            manager.rotate("probe-provider", "acct", "test-new-secret-456")
        # Reconstructing the manager converts a live-call marker left by the
        # interrupted process into an operator-reconciliation state.
        manager = CredentialManager(manager._store, registry)
        holder["manager"] = manager
        operation, = manager.status()["operations"]
        self.assertEqual(operation["status"], "reconciliation_required")
        self.assertEqual(len(adapter.calls), 1)

        harness = self.Harness()
        harness.credential_manager = manager
        body = json.dumps({
            "operation_id": operation["operation_id"],
            "outcome": "verified",
        }).encode()
        harness.headers = {"Content-Length": str(len(body))}
        harness.rfile = io.BytesIO(body)
        harness._handle_credentials(reconcile=True)
        status, response = harness.result
        self.assertEqual(status, 200)
        self.assertEqual(response["provider_revocation_status"], "verified")
        self.assertEqual(len(adapter.calls), 1)
        self.assertEqual(manager.status()["operations"][0]["status"], "verified")
        serialized = json.dumps(response)
        self.assertNotIn("test-old-secret-123", serialized)
        self.assertNotIn("test-new-secret-456", serialized)
        self.assertNotIn("secret_ref", serialized)

    def test_recipient_rotation_policy_tracks_active_config_generation(self):
        from types import SimpleNamespace
        from gateway.runtime.cli import _credential_rotation_requires_validation

        compatibility = SimpleNamespace(
            security_profile="compatibility",
            allow_unverified_credential_rotation=False,
        )
        hardened = SimpleNamespace(
            security_profile="hardened",
            allow_unverified_credential_rotation=False,
        )
        allowed = SimpleNamespace(
            security_profile="hardened",
            allow_unverified_credential_rotation=True,
        )
        handler = SimpleNamespace(
            config=compatibility,
            config_manager=SimpleNamespace(
                snapshot=SimpleNamespace(config=hardened)),
        )
        self.assertTrue(_credential_rotation_requires_validation(handler))

        # A published snapshot change is observed without restarting the
        # recipient socket or trusting a stale handler.config value.
        handler.config_manager.snapshot = SimpleNamespace(config=allowed)
        self.assertFalse(_credential_rotation_requires_validation(handler))


if __name__ == "__main__":
    unittest.main()
