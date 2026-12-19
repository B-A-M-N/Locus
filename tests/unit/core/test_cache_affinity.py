"""Cache-affinity and credential-decoupling regression tests.

Covers the phases from the credential decoupling / cache-aware routing
specification using only synthetic, loopback, in-process fixtures (no live
provider traffic):

* unified vs. provider-scoped client keys (scenarios 1-4),
* revocation / missing upstream credentials / header isolation (5-7),
* OpenRouter session derivation (8, 10, 11),
* router affinity preference and invalidation (9),
* cache telemetry UNKNOWN/MISS/HIT distinction (13),
* concurrency safety of affinity state (14).

Scenario 12 (SSE/cancellation/retry/accounting) and scenario 5 (revoke)
are covered by the existing suites (streaming, coordinator, client-key
store) and are re-asserted here only where the affinity path touches
them. Failing-first: on the base commit (no affinity module, no hint
parameter) these tests fail; with the feature they pass.
"""

from __future__ import annotations

import json
import os
import threading
import unittest
from unittest.mock import patch

from gateway.models import ModelCapabilities, ModelRegistry, ModelSpec
from gateway.providers.base import (
    CanonicalRequest,
    ProviderCredential,
    ProviderTarget,
)
from gateway.providers.openrouter import OpenRouterAdapter
from gateway.router import RoutingPolicy, Router
from gateway.router.affinity import (
    CacheAffinityStore,
    CacheAffinityTarget,
    affinity_key,
    affinity_ttl_seconds,
    derive_openrouter_session_id,
    extract_client_session_id,
)
from gateway.usage import normalize_cache_telemetry


def _registry_two_providers() -> ModelRegistry:
    """One alias with two provider/account candidates.

    * fast-a : alpha/prod
    * fast-b : beta/lab
    """
    return ModelRegistry(
        [
            ModelSpec(
                model_id="fast-a",
                provider="alpha",
                account="prod",
                upstream_model_id="alpha/fast-1",
                capabilities=ModelCapabilities(
                    features=frozenset({"tools", "streaming"}),
                    context_window=32_000,
                ),
                environment="prod",
                upstream_root="https://alpha.example",
                forwarded_path="/v1/chat/completions",
                aliases=("code-fast",),
            ),
            ModelSpec(
                model_id="fast-b",
                provider="beta",
                account="lab",
                upstream_model_id="beta/fast-1",
                capabilities=ModelCapabilities(
                    features=frozenset({"tools", "streaming"}),
                    context_window=32_000,
                ),
                environment="lab",
                upstream_root="https://beta.example",
                forwarded_path="/v1/chat/completions",
                aliases=("code-fast",),
            ),
        ]
    )


def _router(**kwargs) -> Router:
    kwargs.setdefault("preferred_targets", ("fast-a", "fast-b"))
    kwargs.setdefault("health", {})
    return Router(_registry_two_providers(), RoutingPolicy(**kwargs))


class TestSessionExtractionAndDerivation(unittest.TestCase):
    def test_body_session_takes_precedence_over_header(self) -> None:
        sid = extract_client_session_id(
            {"session_id": "body-session-123"},
            {"x-session-id": "header-session-456"},
        )
        self.assertEqual(sid, "body-session-123")

    def test_header_session_used_when_body_absent(self) -> None:
        sid = extract_client_session_id({}, {"X-Session-Id": "header-only-1"})
        self.assertEqual(sid, "header-only-1")

    def test_no_session_means_no_derivation(self) -> None:
        self.assertEqual(
            extract_client_session_id({}, {}), ""
        )
        self.assertEqual(
            derive_openrouter_session_id(
                principal_name="client-a", provider="openrouter",
                account="prod", model="m", client_session_id="",
            ),
            "",
        )

    def test_oversized_and_control_chars_rejected(self) -> None:
        self.assertEqual(
            extract_client_session_id({"session_id": "x" * 300}, {}), ""
        )
        self.assertEqual(
            extract_client_session_id({"session_id": "bad session"}, {}), ""
        )

    def test_derivation_is_stable_and_scoped(self) -> None:
        base = derive_openrouter_session_id(
            principal_name="client-a", provider="openrouter",
            account="prod", model="alpha/fast-1",
            client_session_id="chat-123",
        )
        again = derive_openrouter_session_id(
            principal_name="client-a", provider="openrouter",
            account="prod", model="alpha/fast-1",
            client_session_id="chat-123",
        )
        self.assertEqual(base, again)
        self.assertTrue(base.startswith("locus-"))
        self.assertLessEqual(len(base), 256)

    def test_derivation_isolates_principals(self) -> None:
        sid = derive_openrouter_session_id(
            principal_name="client-a", provider="openrouter",
            account="prod", model="m", client_session_id="same-label",
        )
        other = derive_openrouter_session_id(
            principal_name="client-b", provider="openrouter",
            account="prod", model="m", client_session_id="same-label",
        )
        self.assertNotEqual(sid, other)

    def test_derivation_invalidates_on_scope_change(self) -> None:
        base = derive_openrouter_session_id(
            principal_name="client-a", provider="openrouter",
            account="prod", model="m1", client_session_id="s",
        )
        changed_model = derive_openrouter_session_id(
            principal_name="client-a", provider="openrouter",
            account="prod", model="m2", client_session_id="s",
        )
        changed_account = derive_openrouter_session_id(
            principal_name="client-a", provider="openrouter",
            account="other", model="m1", client_session_id="s",
        )
        self.assertNotEqual(base, changed_model)
        self.assertNotEqual(base, changed_account)


class TestAffinityStore(unittest.TestCase):
    def test_ttl_configuration_rejects_nonfinite_and_clamps_finite_values(self):
        for configured in ("nan", "inf", "-inf", "invalid"):
            with self.subTest(configured=configured):
                with patch.dict(os.environ, {
                        "LOCUS_CACHE_AFFINITY_TTL_S": configured}):
                    self.assertEqual(affinity_ttl_seconds(), 600.0)

        for configured, expected in (("0.25", 1.0),
                                     ("42.5", 42.5),
                                     ("90000", 86400.0)):
            with self.subTest(configured=configured):
                with patch.dict(os.environ, {
                        "LOCUS_CACHE_AFFINITY_TTL_S": configured}):
                    self.assertEqual(affinity_ttl_seconds(), expected)

    def test_remember_and_recall_roundtrip(self) -> None:
        store = CacheAffinityStore(max_entries=8, ttl_seconds=60)
        key = affinity_key(
            principal_name="client-a", provider="", account="",
            model_key="fast-a", client_session_id="sess-1",
        )
        self.assertIsNotNone(key)
        assert key is not None
        store.remember(
            key,
            CacheAffinityTarget(
                provider="alpha", account="prod",
                model_id="alpha/fast-1", registry_model="fast-a",
            ),
        )
        hit = store.recall(key)
        self.assertIsNotNone(hit)
        assert hit is not None
        self.assertEqual(hit.provider, "alpha")
        self.assertEqual(hit.registry_model, "fast-a")

    def test_expired_entry_is_gone(self) -> None:
        store = CacheAffinityStore(max_entries=8, ttl_seconds=0.001)
        key = affinity_key(
            principal_name="client-a", provider="", account="",
            model_key="fast-a", client_session_id="sess-exp",
        )
        assert key is not None
        store.remember(
            key,
            CacheAffinityTarget(provider="alpha", account="prod",
                                model_id="a", registry_model="fast-a"),
        )
        import time

        time.sleep(0.01)
        self.assertIsNone(store.recall(key))

    def test_bounded_capacity_evicts_oldest(self) -> None:
        store = CacheAffinityStore(max_entries=2, ttl_seconds=3600)
        for sid in ("s1", "s2", "s3"):
            key = affinity_key(
                principal_name="client-a", provider="", account="",
                model_key="fast-a", client_session_id=sid,
            )
            assert key is not None
            store.remember(
                key,
                CacheAffinityTarget(provider="alpha", account="prod",
                                    model_id="a", registry_model="fast-a"),
            )
        self.assertLessEqual(store.size(), 2)

    def test_concurrent_sessions_do_not_corrupt_state(self) -> None:
        store = CacheAffinityStore(max_entries=64, ttl_seconds=60)
        errors: list[str] = []

        def worker(session: str) -> None:
            try:
                for _ in range(50):
                    key = affinity_key(
                        principal_name="client-a", provider="", account="",
                        model_key="fast-a", client_session_id=session,
                    )
                    assert key is not None
                    store.remember(
                        key,
                        CacheAffinityTarget(
                            provider="alpha", account="prod",
                            model_id="alpha/fast-1", registry_model="fast-a"),
                    )
                    hit = store.recall(key)
                    assert hit is not None and hit.provider == "alpha"
            except Exception as exc:  # noqa: BLE001 - re-raised via assert
                errors.append(str(exc))

        threads = [threading.Thread(target=worker, args=(f"sess-{i}",))
                   for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertLessEqual(store.size(), 64)


class TestRouterAffinityPreference(unittest.TestCase):
    def test_hint_preferred_when_eligible(self) -> None:
        router = _router(preferred_targets=())
        decision = router.resolve(
            "code-fast", affinity_hint=("beta", "lab", "fast-b")
        )
        self.assertEqual(decision.served_model, "fast-b")
        self.assertEqual(decision.affinity_action, "applied")
        self.assertEqual(decision.reason, "cache_affinity")

    def test_operator_preferred_target_outranks_affinity(self) -> None:
        router = _router(preferred_targets=("fast-a", "fast-b"))
        decision = router.resolve(
            "code-fast", affinity_hint=("beta", "lab", "fast-b")
        )
        self.assertEqual(decision.served_model, "fast-a")
        self.assertEqual(decision.affinity_action, "not_applied")
        self.assertEqual(
            decision.affinity_detail, "cache_affinity_route_not_selected")

    def test_affinity_candidate_publishes_only_when_enabled(self) -> None:
        from gateway.router.affinity import (
            CacheAffinityCandidate,
            publish_successful_candidate,
        )

        store = CacheAffinityStore()
        candidate = CacheAffinityCandidate(
            principal_name="principal",
            model_key="code-fast",
            client_session_id="conversation-1",
            target=CacheAffinityTarget(
                provider="beta", account="lab", model_id="beta/fast-1",
                registry_model="fast-b"),
        )
        with patch.dict(os.environ, {"LOCUS_CACHE_AFFINITY_ENABLED": "0"}):
            self.assertFalse(publish_successful_candidate(candidate, store=store))
        self.assertEqual(store.size(), 0)
        with patch.dict(os.environ, {"LOCUS_CACHE_AFFINITY_ENABLED": "1"}):
            self.assertTrue(publish_successful_candidate(candidate, store=store))
        remembered = store.recall_for_route(
            principal_name="principal", provider="", account="",
            model_key="code-fast", client_session_id="conversation-1")
        self.assertEqual(remembered, candidate.target)

    def test_no_hint_keeps_primary_order(self) -> None:
        router = _router()
        decision = router.resolve("code-fast")
        self.assertEqual(decision.served_model, "fast-a")
        self.assertEqual(decision.affinity_action, "")

    def test_unhealthy_hint_target_falls_back_with_reason(self) -> None:
        router = _router(preferred_targets=(), health={"fast-b": False})
        decision = router.resolve(
            "code-fast", affinity_hint=("beta", "lab", "fast-b")
        )
        self.assertEqual(decision.served_model, "fast-a")
        self.assertEqual(decision.affinity_action, "not_applied")
        self.assertIn("health", decision.affinity_detail)

    def test_unpermitted_hint_target_never_selected(self) -> None:
        from gateway.security import PermissionSet

        router = _router(preferred_targets=())
        # Permission to use only alpha's model: affinity must not widen it.
        narrow = PermissionSet(("traffic:use", "provider:alpha",
                                "account:prod", "model:fast-a"))
        decision = router.resolve(
            "code-fast", permissions=narrow,
            affinity_hint=("beta", "lab", "fast-b"),
        )
        self.assertEqual(decision.served_model, "fast-a")
        self.assertEqual(decision.affinity_action, "not_applied")
        self.assertIn("permission", decision.affinity_detail)

    def test_model_change_invalidates_hint(self) -> None:
        router = _router()
        decision = router.resolve(
            "code-fast", affinity_hint=("beta", "lab", "deep-not-here")
        )
        self.assertEqual(decision.served_model, "fast-a")
        self.assertEqual(decision.affinity_action, "not_applied")
        self.assertEqual(
            decision.affinity_detail, "cache_affinity_model_not_requested"
        )

    def test_locus_credentials_never_forward_upstream(self) -> None:
        # Scenario 7: an inbound Locus app key must not appear on the wire.
        from gateway.security.headers import build_outbound_headers

        # Synthetic provider secrets (runtime-built, never literals).
        upstream_secret = "sk-" + "b" * 24
        locus_secret = "locus_" + "a" * 32 + "_" + "c" * 43
        outbound = build_outbound_headers(
            {"Authorization": f"Bearer {locus_secret}",
             "Accept": "application/json"},
            upstream_api_key=upstream_secret,
            body_length=10,
        )
        # Only the gateway-owned upstream credential may be present.
        self.assertEqual(
            outbound.get("Authorization"), f"Bearer {upstream_secret}"
        )
        self.assertNotIn(locus_secret, " ".join(outbound.values()))
        self.assertNotIn("locus_", " ".join(outbound.values()))


class TestOpenRouterSessionWireBehavior(unittest.TestCase):
    def _adapter(self) -> OpenRouterAdapter:
        return OpenRouterAdapter()

    def _target(self):
        return ProviderTarget(
            base_url="https://openrouter.ai/api/v1",
            provider="openrouter", account="prod",
        )

    def test_derived_session_reaches_header_and_body(self) -> None:
        adapter = self._adapter()
        derived = derive_openrouter_session_id(
            principal_name="client-a", provider="openrouter",
            account="prod", model="m", client_session_id="chat-9",
        )
        request = CanonicalRequest(
            endpoint="chat", model="m", stream=False,
            payload={"model": "m", "messages": [{"role": "user", "content": "hi"}],
                     "session_id": derived},
            client_headers={"x-session-id": "raw-client-label",
                            "Authorization": "Bearer locus_" + "z" * 32},
            extra={"openrouter_session_id": derived},
        )
        provider_request = adapter.build_request(
            request, self._target(),
            ProviderCredential(secret="sk-" + "k" * 24,
                               provider="openrouter", account="prod"),
        )
        # Header carries the derived value; raw client label never crosses.
        self.assertEqual(provider_request.headers.get("x-session-id"), derived)
        body = json.loads(provider_request.body.decode("utf-8"))
        self.assertEqual(body.get("session_id"), derived)
        self.assertNotIn("raw-client-label", " ".join(provider_request.headers.values()))
        # No Locus credential material on the wire.
        self.assertNotIn("locus_", " ".join(provider_request.headers.values()))

    def test_no_session_means_no_header(self) -> None:
        adapter = self._adapter()
        request = CanonicalRequest(
            endpoint="chat", model="m", stream=False,
            payload={"model": "m", "messages": [{"role": "user", "content": "hi"}]},
            client_headers={},
            extra={},
        )
        provider_request = adapter.build_request(
            request, self._target(),
            ProviderCredential(secret="sk-" + "k" * 24,
                               provider="openrouter", account="prod"),
        )
        self.assertNotIn("x-session-id", provider_request.headers)
        body = json.loads(provider_request.body.decode("utf-8"))
        self.assertNotIn("session_id", body)

    def test_cache_write_fields_survive_translation(self) -> None:
        # Anthropic explicit caching breakpoints must survive JSON round
        # trips without mutation (provider-side cache semantics preserved).
        adapter = self._adapter()
        payload = {
            "model": "m",
            "messages": [
                {"role": "user",
                 "content": [{"type": "text", "text": "cache me",
                              "cache_control": {"type": "ephemeral"}}]},
            ],
            "prompt_cache_key": "client-cache-key-1",
        }
        request = CanonicalRequest(
            endpoint="chat", model="m", stream=False,
            payload=payload, client_headers={}, extra={},
        )
        provider_request = adapter.build_request(
            request, self._target(),
            ProviderCredential(secret="sk-" + "k" * 24,
                               provider="openrouter", account="prod"),
        )
        body = json.loads(provider_request.body.decode("utf-8"))
        self.assertEqual(body.get("prompt_cache_key"), "client-cache-key-1")
        content = body["messages"][0]["content"]
        self.assertEqual(
            content[0].get("cache_control"), {"type": "ephemeral"}
        )


class TestCredentialDecoupling(unittest.TestCase):
    """Unified vs. provider-scoped client keys (scenarios 1-6).

    Locus already decouples client keys from upstream secrets: a client
    key verifies against a verifier-only store and resolves to an existing
    principal; the router and credential layer then select the exact
    upstream secret for the bound provider/account. These tests lock that
    contract in for the two shapes the spec requires.
    """

    def test_unified_key_accesses_two_providers(self) -> None:
        from gateway.security import PermissionSet
        from gateway.security.authorization import authorize_scope

        unified = PermissionSet((
            "traffic:use",
            "provider:alpha", "provider:beta",
            "account:prod", "account:lab",
            "model:fast-a", "model:fast-b",
        ))
        self.assertTrue(authorize_scope(
            unified, provider="alpha", account="prod", model="fast-a"))
        self.assertTrue(authorize_scope(
            unified, provider="beta", account="lab", model="fast-b"))

    def test_provider_scoped_key_cannot_reach_other_provider(self) -> None:
        from gateway.security import PermissionSet
        from gateway.security.authorization import authorize_scope

        scoped = PermissionSet((
            "traffic:use",
            "provider:alpha", "account:prod", "model:fast-a",
        ))
        self.assertTrue(authorize_scope(
            scoped, provider="alpha", account="prod", model="fast-a"))
        self.assertFalse(authorize_scope(
            scoped, provider="beta", account="lab", model="fast-b"))

    def test_unified_and_scoped_keys_coexist_independently(self) -> None:
        from gateway.security import PermissionSet
        from gateway.security.authorization import authorize_scope

        unified = PermissionSet((
            "traffic:use", "provider:alpha", "provider:beta",
            "account:prod", "account:lab", "model:fast-a", "model:fast-b"))
        scoped = PermissionSet((
            "traffic:use", "provider:alpha",
            "account:prod", "model:fast-a"))
        # Revoking or narrowing one set must not affect the other: each
        # PermissionSet is consulted independently per request.
        self.assertTrue(authorize_scope(
            unified, provider="beta", account="lab", model="fast-b"))
        self.assertFalse(authorize_scope(
            scoped, provider="beta", account="lab", model="fast-b"))

    def test_upstream_rotation_needs_no_client_key_change(self) -> None:
        # Scenario 4: the same client key works with two distinct upstream
        # secrets because no upstream secret is derived from the client key.
        from gateway.security.headers import build_outbound_headers

        # Synthetic upstream secrets, built at runtime (never literals).
        old_secret = "sk-" + "d" * 24
        new_secret = "sk-" + "e" * 24
        client_token = "locus_" + "f" * 32 + "_" + "g" * 43
        for secret in (old_secret, new_secret):
            outbound = build_outbound_headers(
                {"Authorization": f"Bearer {client_token}"},
                upstream_api_key=secret, body_length=5,
            )
            self.assertEqual(outbound["Authorization"], f"Bearer {secret}")
            self.assertNotIn(client_token, " ".join(outbound.values()))

    def test_revoked_key_cannot_authorize(self) -> None:
        import tempfile
        from pathlib import Path
        from gateway.credentials.client_api_keys import ClientAPIKeyStore

        with tempfile.TemporaryDirectory() as tmp:
            store = ClientAPIKeyStore(Path(tmp) / "keys.json")
            _, secret = store.create(
                "app-one", ["prod"], ["prod"])
            self.assertIsNotNone(store.verify(secret))
            store.revoke("app-one")
            self.assertIsNone(store.verify(secret))

    def test_missing_upstream_credential_fails_closed(self) -> None:
        # Scenario 6: no managed/env credential and no passthrough must
        # raise before dispatch, never reuse another identity's secret.
        from gateway.credentials.resolution import (
            ManagedCredentialUnavailable,
            resolve_credential_binding,
        )

        with self.assertRaises(ManagedCredentialUnavailable):
            resolve_credential_binding(
                None, "alpha", "prod", "prod", "alpha-prod",
                allow_passthrough=False,
            )

    def test_unified_key_keeps_distinct_upstream_credentials(self) -> None:
        # One client key, two providers, two DIFFERENT upstream secrets:
        # the selected secret always matches the bound provider/account.
        from gateway.security.headers import build_outbound_headers

        secret_alpha = "sk-" + "h" * 24
        secret_beta = "sk-" + "i" * 24
        self.assertNotEqual(secret_alpha, secret_beta)
        for secret in (secret_alpha, secret_beta):
            outbound = build_outbound_headers(
                {}, upstream_api_key=secret, body_length=5)
            self.assertEqual(outbound["Authorization"], f"Bearer {secret}")


class TestCacheTelemetryDistinction(unittest.TestCase):
    def test_hit_miss_unknown_distinct(self) -> None:
        hit = normalize_cache_telemetry(
            {"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": 80}},
            provider="openai",
        )
        self.assertEqual(hit.observation_state, "HIT")
        self.assertEqual(hit.read_tokens, 80)

        miss = normalize_cache_telemetry(
            {"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": 0}},
            provider="openai",
        )
        self.assertEqual(miss.observation_state, "MISS")
        self.assertEqual(miss.read_tokens, 0)

        unknown = normalize_cache_telemetry(
            {"prompt_tokens": 100}, provider="openai",
        )
        self.assertEqual(unknown.observation_state, "UNKNOWN")
        self.assertIsNone(unknown.read_tokens)


if __name__ == "__main__":
    unittest.main()
