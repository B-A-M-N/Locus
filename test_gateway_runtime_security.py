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
            upstreams={"staging": "https://staging.example.com"},
            environment_providers={
                "freeinference": "freeinference",
                "staging": "freeinference",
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


if __name__ == "__main__":
    unittest.main()
