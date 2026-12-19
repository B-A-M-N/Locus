"""Per-environment provider routing on the live request path (workstream P2).

One gateway process serves SEVERAL inference providers: the environment a
request is routed to (path prefix) selects the provider adapter, the
credential identity and the provider scope — while a deployment with no
FI_GW_ENVIRONMENT_PROVIDERS table behaves exactly as the single-provider
gateway did.

Integration tests run the REAL GatewayHandler in-process through the shared
mock-upstream harness (verify/_harness.py); terminal-rule and accessor
edge cases are unit-tested with handler doubles.
"""
from __future__ import annotations

import json
import os
import unittest
from dataclasses import replace
from types import SimpleNamespace

from verify._harness import (
    GatewayHarness,
    http_request,
    pin_loopback_env,
    pinned_env,
    running_upstream,
)

from fi_gateway import (
    GatewayHandler,
    RouteProviderConfigError,
    _bind_provider_adapter_from_env,
    _classify_terminal,
    _route_provider,
)
from gateway.config import ClientCredential, GatewayConfig
from gateway.credentials.manager import CredentialManager
from gateway.credentials.store import MemoryCredentialStore
from gateway.observability.views import OperationalViews
from gateway.providers import registry
from gateway.streaming import _sse_terminal_result


def setUpModule():
    from gateway.credentials import route_state
    route_state.sync_known_environments(())

CLIENT_SECRET = "ci-secret-provider-routing"
REQUEST_BODY = b'{"model":"code-fast","messages":[]}'
CHAT_ENDPOINT = "/v1/chat/completions"

FI_KEY = "fi-managed-key-production"
OR_KEY = "or-managed-key-openrouter"
PRIMARY_ALIAS_SECRET = "primary-secret-sentinel-alias"

#: Class attributes a test must own and restore (superset of the harness's
#: own GATEWAY_ATTRS: the routing opt-ins are wired as class attributes too).
HANDLER_ATTRS = (
    "admission_controller",
    "admission_controllers",
    "config",
    "credential_manager",
    "environments",
    "environment_adapters",
    "health_service",
    "log_file_handle",
    "operational_views",
    "principal_resolver",
    "provider_adapter",
    "adapter_terminal_detection",
)


def _scrub_managed_credential_env():
    """Remove the FI_GW_API_KEY / FI_GW_<NAME>_API_KEY family for one test."""
    managed = {
        name for name in os.environ
        if name == "FI_GW_API_KEY"
        or (name.startswith("FI_GW_") and name.endswith("_API_KEY"))
    }
    saved = {name: os.environ[name] for name in managed}
    for name in managed:
        os.environ.pop(name, None)

    def restore():
        for name, value in saved.items():
            os.environ[name] = value

    return restore


def _routing_config(primary_env, primary_upstream, secondary_upstream,
                    binding, **overrides):
    """One gateway, two environments, each bound to its own provider."""
    config = GatewayConfig(
        provider_id=primary_env,
        upstream=primary_upstream,
        upstreams={"openrouter": secondary_upstream},
        environment_providers=dict(binding),
        client_identity_mode="authenticated",
        client_credentials=(ClientCredential("ci", CLIENT_SECRET),),
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
    )
    if overrides:
        config = replace(config, **overrides)
    return config


def _wire_gateway(config, **extra_class_attrs):
    """Start the real handler in-process and bind adapters from the env."""
    harness = GatewayHarness(config).start()
    for name, value in extra_class_attrs.items():
        setattr(GatewayHandler, name, value)
    # Mirror main(): bind the global adapter (FI_GW_PROVIDER_ADAPTER) and the
    # per-environment map from the ACTIVE config, which start() installed.
    _bind_provider_adapter_from_env()
    return harness


def _post(gateway, path, body=REQUEST_BODY, headers=None):
    merged = {
        "Content-Type": "application/json",
        "X-FI-Gateway-Credential": CLIENT_SECRET,
    }
    merged.update(headers or {})
    return http_request(
        gateway.url + path, method="POST", body=body, headers=merged,
    )


class ProviderRoutingTestCase(unittest.TestCase):
    """Base fixture: hermetic env, owned handler state, cleanup."""

    def setUp(self):
        self.addCleanup(_scrub_managed_credential_env())
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        env = pinned_env({
            "FI_GW_PROVIDER_ADAPTER": None,
            "FI_GW_ENVIRONMENT_PROVIDERS": None,
        })
        env.__enter__()
        self.addCleanup(lambda: env.__exit__(None, None, None))
        loopback = pin_loopback_env()
        loopback.__enter__()
        self.addCleanup(lambda: loopback.__exit__(None, None, None))
        # P1-04 item 3: these live tests drive real gateways against
        # loopback mock upstreams over cleartext HTTP, including through
        # strict HTTPS-only adapters. That is permitted here only by an
        # explicit per-test pin of the loopback-plaintext policy.
        explicit_loopback = pinned_env({"FI_GW_ALLOW_LOOPBACK_HTTP": "1"})
        explicit_loopback.__enter__()
        self.addCleanup(
            lambda: explicit_loopback.__exit__(None, None, None))
        self._saved_attrs = {
            name: getattr(GatewayHandler, name) for name in HANDLER_ATTRS
        }
        self.addCleanup(self._restore_attrs)
        self.gateways = []

    def _restore_attrs(self):
        for name, value in self._saved_attrs.items():
            setattr(GatewayHandler, name, value)
        for gateway in self.gateways:
            gateway.stop()
        self.gateways = []

    def _start(self, config, **extra):
        harness = _wire_gateway(config, **extra)
        self.gateways.append(harness)
        return harness

    def _managed_manager(self, *identities):
        manager = CredentialManager(store=MemoryCredentialStore())
        for provider, account, secret in identities:
            manager.register(provider, account, secret)
        return manager


class TestLegacyUnchanged(ProviderRoutingTestCase):
    """With FI_GW_ENVIRONMENT_PROVIDERS unset the behaviour is unchanged."""

    def test_unset_table_no_environment_map_entries(self):
        with running_upstream() as upstream:
            config = _routing_config(
                "freeinference", upstream.url, upstream.url, {})
            harness = self._start(config)
            self.assertEqual(GatewayHandler.environment_adapters, {})
            # Every route still resolves to the global (here: no) adapter.
            for path in ("/v1/chat/completions",):
                status, _h, _b = _post(harness, path)
                self.assertEqual(status, 200)
            self.assertIsNone(GatewayHandler._route_adapter(
                SimpleNamespace(
                    route=SimpleNamespace(environment="freeinference"),
                    environment_adapters=GatewayHandler.environment_adapters,
                    provider_adapter=GatewayHandler.provider_adapter,
                )))

    def test_global_adapter_drives_auth_scheme_end_to_end(self):
        with running_upstream() as upstream:
            config = _routing_config(
                "freeinference", upstream.url, upstream.url, {})
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("freeinference", "freeinference", FI_KEY)
            with pinned_env({"FI_GW_PROVIDER_ADAPTER": "anthropic"}):
                harness = self._start(config, credential_manager=manager)
                # No binding table -> the map stays empty; the GLOBAL adapter
                # still owns the outbound scheme for every route.
                self.assertEqual(GatewayHandler.environment_adapters, {})
                self.assertIs(
                    GatewayHandler.provider_adapter,
                    registry.get("anthropic"),
                )
                status, _h, _b = _post(harness, CHAT_ENDPOINT)
                self.assertEqual(status, 200)
                hits = upstream.hits.snapshot()
                self.assertEqual(len(hits), 1)
                self.assertEqual(
                    hits[0]["headers"].get("x-api-key"), FI_KEY)
                self.assertNotIn("authorization", hits[0]["headers"])

    def test_pinned_generation_owns_adapter_auth_and_terminal_policy(self):
        from gateway.runtime.context import RuntimeGeneration

        class Adapter:
            def __init__(self, scheme, terminal):
                self.scheme = scheme
                self.terminal = terminal

            def capabilities(self):
                return SimpleNamespace(auth_scheme=self.scheme)

            def terminal_result(self, chunk, endpoint):
                return self.terminal, {"endpoint": endpoint}

        pinned = Adapter("x-pinned-key", "pinned-terminal")
        stale = Adapter("bearer", "stale-terminal")
        generation = RuntimeGeneration(
            generation=9,
            config=SimpleNamespace(provider_id="primary"),
            provider_adapter=stale,
            environment_adapters={"openrouter": pinned},
            adapter_terminal_detection=True,
        )
        handler = SimpleNamespace(
            _request_generation=generation,
            route=SimpleNamespace(environment="openrouter"),
            environment_adapters={"openrouter": stale},
            provider_adapter=stale,
            adapter_terminal_detection=False,
        )

        self.assertIs(GatewayHandler._route_adapter(handler), pinned)
        self.assertEqual(GatewayHandler._outbound_auth_scheme(handler),
                         "x-pinned-key")
        self.assertEqual(
            _classify_terminal(handler, b"data: [DONE]\n\n",
                               "/v1/chat/completions"),
            ("pinned-terminal", {"endpoint": "/v1/chat/completions"}),
        )

        # Buffered response classification can receive the plan's explicit
        # binding without consulting the mutable handler generation mirror.
        handler._request_generation = SimpleNamespace(
            adapter_terminal_detection=False)
        self.assertEqual(
            _classify_terminal(
                handler, b"data: [DONE]\n\n", "/v1/chat/completions",
                adapter_terminal_detection=True, route_adapter=pinned),
            ("pinned-terminal", {"endpoint": "/v1/chat/completions"}),
        )

    def test_route_adapter_tolerant_of_bare_doubles(self):
        # Missing route / missing map / missing adapter: never raises.
        self.assertIsNone(GatewayHandler._route_adapter(SimpleNamespace()))
        sentinel = object()
        self.assertIs(
            GatewayHandler._route_adapter(
                SimpleNamespace(provider_adapter=sentinel)),
            sentinel,
        )
        route_adapter = object()
        self.assertIs(
            GatewayHandler._route_adapter(SimpleNamespace(
                route=SimpleNamespace(environment="openrouter"),
                environment_adapters={"openrouter": route_adapter},
                provider_adapter=sentinel,
            )),
            route_adapter,
        )
        # Map entry missing -> falls through to the global binding.
        self.assertIs(
            GatewayHandler._route_adapter(SimpleNamespace(
                route=SimpleNamespace(environment="openrouter"),
                environment_adapters={},
                provider_adapter=sentinel,
            )),
            sentinel,
        )


class TestManagedOnlyCredentialPolicy(ProviderRoutingTestCase):
    """C1-05: no silent client-credential substitution for a missing key."""

    BINDING = {"production": "freeinference"}

    def test_missing_managed_credential_makes_zero_upstream_calls(self):
        # A credential manager is configured but holds no key for the
        # executable target. The request must fail locally with zero
        # upstream contact -- never silently forward as passthrough.
        with running_upstream() as upstream:
            config = _routing_config(
                "production", upstream.url, upstream.url, self.BINDING)
            manager = CredentialManager(store=MemoryCredentialStore())
            harness = self._start(config, credential_manager=manager)
            status, _h, body = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 500)
            self.assertIn(b"credential_unavailable", body)
            self.assertEqual(upstream.hits.snapshot(), [])

    def test_wrong_account_credential_makes_zero_upstream_calls(self):
        # A key for another account is not a substitute for the missing
        # target key: same local failure, same zero upstream contact.
        with running_upstream() as upstream:
            config = _routing_config(
                "production", upstream.url, upstream.url, self.BINDING)
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register(
                "freeinference", "someone-else", "not-our-secret")
            harness = self._start(config, credential_manager=manager)
            status, _h, body = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 500)
            self.assertIn(b"credential_unavailable", body)
            self.assertEqual(upstream.hits.snapshot(), [])

    def test_explicit_legacy_passthrough_still_reaches_upstream(self):
        # Intentional legacy passthrough stays available, but only
        # through explicit validated configuration -- and the client
        # credential IS the upstream identity (P0-02: an empty
        # managed secret never satisfies a secret-requiring scheme
        # by itself).
        with running_upstream() as upstream:
            config = _routing_config(
                "production", upstream.url, upstream.url, self.BINDING,
                allow_legacy_credential_passthrough=True)
            manager = CredentialManager(store=MemoryCredentialStore())
            harness = self._start(config, credential_manager=manager)
            status, _h, _b = _post(
                harness, CHAT_ENDPOINT,
                headers={"Authorization": "Bearer client-passthrough-1"})
            self.assertEqual(status, 200)
            hits = upstream.hits.snapshot()
            self.assertEqual(len(hits), 1)
            self.assertEqual(
                hits[0]["headers"].get("authorization"),
                "Bearer client-passthrough-1")

    def test_explicit_passthrough_without_any_credential_is_refused(self):
        # Explicit passthrough with neither a managed secret nor a
        # client credential cannot authorize a secret-requiring
        # scheme: the gateway refuses pre-dispatch with zero upstream
        # calls instead of sending an anonymous request.
        with running_upstream() as upstream:
            config = _routing_config(
                "production", upstream.url, upstream.url, self.BINDING,
                allow_legacy_credential_passthrough=True)
            manager = CredentialManager(store=MemoryCredentialStore())
            harness = self._start(config, credential_manager=manager)
            status, _h, body = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 502)
            self.assertEqual(upstream.hits.snapshot(), [])


class TestTwoProvidersOneProcess(ProviderRoutingTestCase):
    """Two environments on ONE gateway, each with its own provider."""

    BINDING = {"production": "freeinference", "openrouter": "openrouter"}

    def test_opencode_go_entitlement_denial_never_falls_back_to_zen(self):
        def unentitled(_hit, _handler):
            return (403, {"Content-Type": "application/json"},
                    b'{"error":{"message":"model not entitled",'
                    b'"type":"invalid_request_error"}}')

        with running_upstream(responder=unentitled) as go, \
                running_upstream() as zen:
            config = _routing_config(
                "opencode_go", go.url, zen.url,
                {"opencode_go": "opencode_go", "opencode_zen": "opencode_zen"})
            config = replace(config, upstreams={"opencode_zen": zen.url})
            manager = self._managed_manager(
                ("opencode_go", "opencode_go", FI_KEY),
                ("opencode_zen", "opencode_zen", OR_KEY),
            )
            harness = self._start(config, credential_manager=manager)

            status, _headers, _body = _post(
                harness, CHAT_ENDPOINT,
                headers={"x-opencode-session": "conversation-entitlement"},
            )

            self.assertEqual(status, 403)
            self.assertEqual(go.hit_count(), 1)
            self.assertEqual(
                go.hits.snapshot()[0]["path"],
                "/openai/v1/chat/completions",
            )
            self.assertEqual(zen.hit_count(), 0)

    def test_each_environment_reaches_own_upstream_with_own_key(self):
        with running_upstream() as primary, running_upstream() as secondary:
            config = _routing_config(
                "production", primary.url, secondary.url, self.BINDING)
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("freeinference", "production", FI_KEY)
            manager.register("openrouter", "openrouter", OR_KEY)
            harness = self._start(config, credential_manager=manager)
            # The startup map carries one adapter per environment.
            self.assertEqual(
                sorted(GatewayHandler.environment_adapters),
                ["openrouter", "production"],
            )
            status, _h, _b = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 200)
            status, _h, _b = _post(harness, "/openrouter" + CHAT_ENDPOINT)
            self.assertEqual(status, 200)

            primary_hits = primary.hits.snapshot()
            secondary_hits = secondary.hits.snapshot()
            self.assertEqual(len(primary_hits), 1)
            self.assertEqual(len(secondary_hits), 1)
            # Each request reached ITS OWN upstream, on the forwarded path.
            self.assertEqual(primary_hits[0]["path"], CHAT_ENDPOINT)
            self.assertEqual(secondary_hits[0]["path"], CHAT_ENDPOINT)
            # Each request carried ITS OWN provider's key, never the other's.
            self.assertEqual(
                primary_hits[0]["headers"].get("authorization"),
                "Bearer " + FI_KEY,
            )
            self.assertEqual(
                secondary_hits[0]["headers"].get("authorization"),
                "Bearer " + OR_KEY,
            )
            self.assertNotIn(FI_KEY, str(secondary_hits[0]["headers"]))
            self.assertNotIn(OR_KEY, str(primary_hits[0]["headers"]))

    def test_arbitrary_environment_uses_canonical_policy_and_wrong_method_fails_before_dispatch(self):
        with running_upstream() as primary, running_upstream() as secondary:
            config = _routing_config(
                "production", primary.url, secondary.url,
                {"production": "freeinference", "qa-blue": "openrouter"},
            )
            config = replace(config, upstreams={"qa-blue": secondary.url})
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("freeinference", "production", FI_KEY)
            manager.register("openrouter", "qa-blue", OR_KEY)
            harness = self._start(config, credential_manager=manager)

            status, _headers, _body = _post(
                harness, "/qa-blue/v1/chat/completions")
            self.assertEqual(status, 200)
            self.assertEqual(len(secondary.hits.snapshot()), 1)
            self.assertEqual(secondary.hits.snapshot()[0]["path"], CHAT_ENDPOINT)

            status, _headers, _body = http_request(
                harness.url + "/qa-blue/v1/models", method="POST", body=b"{}",
                headers={"X-FI-Gateway-Credential": CLIENT_SECRET},
            )
            self.assertEqual(status, 405)
            self.assertEqual(_headers.get("allow"), "GET")
            self.assertEqual(len(secondary.hits.snapshot()), 1)

            status, _headers, _body = _post(
                harness, "/unknown-env/v1/chat/completions")
            self.assertEqual(status, 400)
            self.assertEqual(len(secondary.hits.snapshot()), 1)
            self.assertEqual(len(primary.hits.snapshot()), 0)

    def test_managed_selection_keys_on_route_provider_not_global(self):
        # The manager selects on the EXACT (provider, account); the provider
        # must be the ROUTE's, not the global provider id ("production").
        # With the pre-fix global id the openrouter environment would look
        # up (production, openrouter), find nothing and fall back to the
        # client's own pass-through credential instead of OR_KEY.
        with running_upstream() as primary, running_upstream() as secondary:
            config = _routing_config(
                "production", primary.url, secondary.url, self.BINDING)
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("freeinference", "production", FI_KEY)
            manager.register("openrouter", "openrouter", OR_KEY)
            harness = self._start(config, credential_manager=manager)
            client_key = "Bearer client-pass-through-key"
            _status, _h, _b = _post(
                harness, "/openrouter" + CHAT_ENDPOINT,
                headers={"Authorization": client_key},
            )
            _status, _h, _b = _post(harness, CHAT_ENDPOINT)
            secondary_hits = secondary.hits.snapshot()
            primary_hits = primary.hits.snapshot()
            self.assertTrue(secondary_hits)
            self.assertTrue(primary_hits)
            for hit in secondary_hits:
                self.assertEqual(
                    hit["headers"].get("authorization"), "Bearer " + OR_KEY)
            for hit in primary_hits:
                self.assertEqual(
                    hit["headers"].get("authorization"), "Bearer " + FI_KEY)
            # The client pass-through key never rode the managed request, and
            # neither managed key crossed the other environment's boundary.
            #
            # Each destination is checked against the OPPOSITE provider's
            # key only: the primary upstream must not carry the OpenRouter
            # key, and the OpenRouter upstream must not carry the
            # FreeInference key. Each upstream DOES carry its OWN key (the
            # assertEqual above), so asserting that a destination lacks its
            # own key as well would be self-contradictory and would prove
            # nothing about cross-provider isolation.
            for hit in primary_hits:
                self.assertNotEqual(
                    hit["headers"].get("authorization"), client_key)
                self.assertNotIn(OR_KEY, str(hit["headers"]))
            for hit in secondary_hits:
                self.assertNotEqual(
                    hit["headers"].get("authorization"), client_key)
                self.assertNotIn(FI_KEY, str(hit["headers"]))

    def test_jev_decisions_route_uses_openrouter_binding_and_managed_key(self):
        correlation_id = "jev-correlation-synthetic-001"
        response_shape = {
            "id": "jev-response-synthetic-001",
            "object": "decision",
            "model": "typesafe/jev-latest",
            "decisions": {"question-alpha": "choice-a"},
        }

        def respond(_hit, _handler):
            import json

            return (
                200,
                {
                    "Content-Type": "application/json",
                    "X-Request-ID": "openrouter-request-synthetic-001",
                },
                json.dumps(response_shape).encode("utf-8"),
            )

        with running_upstream() as primary, running_upstream(respond) as jev:
            config = _routing_config(
                "production", primary.url, jev.url,
                {"production": "freeinference", "jev": "openrouter"},
            )
            config = replace(config, upstreams={"jev": jev.url})
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("openrouter", "jev", OR_KEY)
            harness = self._start(config, credential_manager=manager)
            request_body = (
                b'{"model":"typesafe/jev-latest","state":{"ticket":"S-3"},'
                b'"questions":[{"id":"question-alpha","type":"choice",'
                b'"choices":["choice-a","choice-b"]}]}'
            )
            status, _headers, body = _post(
                harness,
                "/jev/api/alpha/decisions",
                body=request_body,
                headers={"X-Client-Request-ID": correlation_id},
            )

            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body), response_shape)
            self.assertEqual(primary.hits.snapshot(), [])
            hits = jev.hits.snapshot()
            self.assertEqual(len(hits), 1)
            hit = hits[0]
            self.assertEqual(hit["method"], "POST")
            self.assertEqual(hit["path"], "/api/alpha/decisions")
            self.assertEqual(
                hit["headers"].get("authorization"), "Bearer " + OR_KEY
            )
            self.assertEqual(
                hit["headers"].get("x-client-request-id"), correlation_id
            )
            self.assertNotIn("x-fi-gateway-credential", hit["headers"])
            forwarded = json.loads(hit["body"])
            self.assertEqual(forwarded["model"], "~typesafe/jev-latest")
            self.assertEqual(list(forwarded["questions"]), ["question-alpha"])
            self.assertEqual(
                forwarded["questions"]["question-alpha"]["type"], "choice"
            )

            entries = harness.wait_for_log_entries(1)
            self.assertEqual(len(entries), 1)
            entry = entries[0]
            self.assertEqual(
                entry["incoming_request_id"], correlation_id
            )
            self.assertEqual(
                entry["upstream_request_id"],
                "openrouter-request-synthetic-001",
            )
            self.assertTrue(entry["logical_request_id"])
            self.assertEqual(entry["request_id"], entry["logical_request_id"])


class TestProviderScopeAuthorization(ProviderRoutingTestCase):
    """Provider grants are enforced against the ROUTE's provider."""

    def test_global_provider_id_does_not_grant_other_environment(self):
        with running_upstream() as primary, running_upstream() as secondary:
            config = _routing_config(
                "freeinference", primary.url, secondary.url,
                {"freeinference": "freeinference", "openrouter": "openrouter"},
                client_permissions={
                    "ci": ("traffic:use", "provider:freeinference"),
                },
            )
            # Managed credentials for both environments: this test is
            # about provider-scope authorization (403), not about
            # anonymous access (P0-02 refuses credential-less native
            # dispatch before routing is even reached).
            manager = self._managed_manager(
                ("freeinference", "freeinference", FI_KEY),
                ("openrouter", "openrouter", OR_KEY),
            )
            harness = self._start(config, credential_manager=manager)
            status, _h, _b = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 200)
            # The client IS scoped to the global provider id
            # (provider:freeinference), but the openrouter environment's
            # provider is "openrouter": the global id must NOT grant it.
            # (Pre-fix this check used config.provider_id and returned 200.)
            status, headers, body = _post(
                harness, "/openrouter" + CHAT_ENDPOINT)
            self.assertEqual(status, 403)
            self.assertEqual(secondary.hit_count(), 0)
            self.assertIn(b"not permitted", body)

    def test_inverse_scope_denied_on_primary_environment(self):
        with running_upstream() as primary, running_upstream() as secondary:
            config = _routing_config(
                "freeinference", primary.url, secondary.url,
                {"freeinference": "freeinference", "openrouter": "openrouter"},
                client_permissions={
                    "ci": ("traffic:use", "provider:openrouter"),
                },
            )
            harness = self._start(config)
            status, _h, _b = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 403)
            self.assertEqual(primary.hit_count(), 0)


class TestRouteAuthScheme(ProviderRoutingTestCase):
    """The outbound scheme follows the ROUTE's adapter, per environment."""

    def test_x_api_key_environment_sends_x_api_key(self):
        with running_upstream() as primary, running_upstream() as secondary:
            config = _routing_config(
                "freeinference", primary.url, secondary.url,
                # The PRIMARY environment is bound to anthropic, whose
                # adapter owns the x-api-key scheme.
                {"freeinference": "anthropic", "openrouter": "openrouter"},
            )
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("anthropic", "freeinference", FI_KEY)
            manager.register("openrouter", "openrouter", OR_KEY)
            harness = self._start(config, credential_manager=manager)

            status, _h, _b = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 200)
            primary_hits = primary.hits.snapshot()
            self.assertEqual(len(primary_hits), 1)
            self.assertEqual(primary_hits[0]["headers"].get("x-api-key"),
                             FI_KEY)
            self.assertNotIn("authorization", primary_hits[0]["headers"])

            status, _h, _b = _post(harness, "/openrouter" + CHAT_ENDPOINT)
            self.assertEqual(status, 200)
            secondary_hits = secondary.hits.snapshot()
            self.assertEqual(len(secondary_hits), 1)
            self.assertEqual(
                secondary_hits[0]["headers"].get("authorization"),
                "Bearer " + OR_KEY,
            )
            self.assertNotIn("x-api-key", secondary_hits[0]["headers"])


class TestLegacyTerminalAndBearer(ProviderRoutingTestCase):
    """With no adapter configured anywhere the legacy rules survive."""

    LEGACY_CHUNK = b'data: [DONE]\n\n'

    def test_no_adapter_bearer_scheme_and_legacy_terminal(self):
        with running_upstream() as upstream:
            config = _routing_config(
                "freeinference", upstream.url, upstream.url, {})
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("freeinference", "freeinference", FI_KEY)
            harness = self._start(config, credential_manager=manager)
            self.assertIsNone(GatewayHandler.provider_adapter)
            self.assertEqual(GatewayHandler.environment_adapters, {})
            self.assertFalse(GatewayHandler.adapter_terminal_detection)
            status, _h, _b = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 200)
            hits = upstream.hits.snapshot()
            self.assertEqual(len(hits), 1)
            self.assertEqual(
                hits[0]["headers"].get("authorization"),
                "Bearer " + FI_KEY,
            )
            # The terminal decision IS the legacy rule, byte-for-byte.
            for endpoint in ("/v1/chat/completions", "/v1/responses"):
                self.assertEqual(
                    _classify_terminal(
                        SimpleNamespace(
                            adapter_terminal_detection=True,
                            environment_adapters={},
                            provider_adapter=None,
                            route=SimpleNamespace(environment="freeinference"),
                        ),
                        self.LEGACY_CHUNK, endpoint,
                    ),
                    _sse_terminal_result(self.LEGACY_CHUNK, endpoint),
                )


class TestOperationalViewsIdentity(ProviderRoutingTestCase):
    """Operational views record each environment under its OWN identity."""

    def test_two_environments_two_entries(self):
        with running_upstream() as primary, running_upstream() as secondary:
            config = _routing_config(
                "production", primary.url, secondary.url,
                {"production": "freeinference", "openrouter": "openrouter"},
            )
            views = OperationalViews()
            # Managed credentials for both environments (P0-02):
            # per-environment health identity is what is under
            # test, not anonymous access.
            manager = self._managed_manager(
                ("freeinference", "production", FI_KEY),
                ("openrouter", "openrouter", OR_KEY),
            )
            harness = self._start(
                config, operational_views=views,
                credential_manager=manager)
            status, _h, _b = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 200)
            status, _h, _b = _post(harness, "/openrouter" + CHAT_ENDPOINT)
            self.assertEqual(status, 200)
            providers = {
                entry["provider"]: entry
                for entry in views.provider_health_view()["providers"]
            }
            # TWO entries, keyed by the ENVIRONMENT (the primary
            # environment's name is "production", NOT the provider
            # "freeinference" — a provider-keyed record would collapse or
            # mislabel these).
            self.assertEqual(sorted(providers), ["openrouter", "production"])
            # The public provider-health view exposes the recorded attempt
            # counters, so a consumer can reconcile the per-environment
            # request totals. Each environment served exactly ONE request.
            self.assertGreaterEqual(providers["production"]["requests"], 1)
            self.assertGreaterEqual(providers["openrouter"]["requests"], 1)
            self.assertEqual(providers["production"]["state"], "healthy")
            self.assertEqual(providers["openrouter"]["state"], "healthy")

    def test_error_recorded_under_route_environment(self):
        def failing(hit, handler):
            return (500, {"Content-Type": "application/json"},
                    b'{"error":"boom"}')

        with running_upstream() as primary, running_upstream(failing) as secondary:
            config = _routing_config(
                "production", primary.url, secondary.url,
                {"production": "freeinference", "openrouter": "openrouter"},
            )
            views = OperationalViews()
            # Managed credential for the failing environment (P0-02):
            # the recorded route-environment error is what is under
            # test, not anonymous access.
            manager = self._managed_manager(
                ("openrouter", "openrouter", OR_KEY),
            )
            harness = self._start(
                config, operational_views=views,
                credential_manager=manager)
            status, _h, _b = _post(harness, "/openrouter" + CHAT_ENDPOINT)
            self.assertEqual(status, 500)
            errors = views.errors_view()["errors"]
            self.assertTrue(
                any(entry.get("provider") == "openrouter" for entry in errors),
                errors,
            )
            providers = {
                entry["provider"]: entry
                for entry in views.provider_health_view()["providers"]
            }
            self.assertIn("openrouter", providers)
            self.assertEqual(providers["openrouter"]["state"], "failing")


class TestCredentialAliasIsolation(ProviderRoutingTestCase):
    """A secondary environment never inherits the primary FI_GW_API_KEY."""

    def test_secondary_environment_never_carries_primary_alias_key(self):
        with running_upstream() as primary, running_upstream() as secondary:
            config = _routing_config(
                "production", primary.url, secondary.url,
                {"production": "freeinference", "openrouter": "openrouter"},
                allow_legacy_credential_passthrough=True,
            )
            # NO credential manager: the env-var path. The primary alias is
            # set; the secondary environment has NO per-environment key.
            with pinned_env({
                "LOCUS_API_KEY": None,
                "LOCUS_OPENROUTER_API_KEY": None,
                "FI_GW_API_KEY": PRIMARY_ALIAS_SECRET,
                "FI_GW_OPENROUTER_API_KEY": None,
            }):
                harness = self._start(config)
                client_key = "Bearer client-own-pass-through"
                # Secondary environment: no managed key exists for it, so the
                # request is forwarded in pass-through mode with the CLIENT's
                # credential — never the primary FreeInference secret. (If
                # the alias check used the route's provider instead of the
                # primary environment name, environment "openrouter" ==
                # provider "openrouter" would fire the alias and leak.)
                status, _h, body = _post(
                    harness, "/openrouter" + CHAT_ENDPOINT,
                    headers={"Authorization": client_key},
                )
                self.assertEqual(status, 200)
                secondary_hits = secondary.hits.snapshot()
                self.assertEqual(len(secondary_hits), 1)
                self.assertEqual(
                    secondary_hits[0]["headers"].get("authorization"),
                    client_key,
                )
                self.assertNotEqual(
                    secondary_hits[0]["headers"].get("authorization"),
                    "Bearer " + PRIMARY_ALIAS_SECRET,
                )
                self.assertNotIn(
                    PRIMARY_ALIAS_SECRET.encode(), body)
                # The primary environment keeps the compatibility alias.
                status, _h, _b = _post(harness, CHAT_ENDPOINT)
                self.assertEqual(status, 200)
                primary_hits = primary.hits.snapshot()
                self.assertEqual(len(primary_hits), 1)
                self.assertEqual(
                    primary_hits[0]["headers"].get("authorization"),
                    "Bearer " + PRIMARY_ALIAS_SECRET,
                )


class TestFailClosedBinding(ProviderRoutingTestCase):
    """An unmapped environment fails closed with a clear 500, no traceback."""

    def test_unmapped_environment_yields_configuration_error(self):
        with running_upstream() as primary, running_upstream() as secondary:
            # Constructed DIRECTLY (bypassing validate_gateway_config, which
            # fail-closes on an incomplete table): the primary environment
            # has NO binding. This is the defensive case on the live path.
            config = _routing_config(
                "freeinference", primary.url, secondary.url,
                {"openrouter": "openrouter"},
            )
            harness = self._start(config)
            status, _h, body = _post(harness, CHAT_ENDPOINT)
            self.assertEqual(status, 500)
            self.assertIn(b"gateway_configuration_error", body)
            self.assertIn(b"freeinference", body)
            self.assertIn(b"FI_GW_ENVIRONMENT_PROVIDERS", body)
            self.assertNotIn(b"Traceback", body)
            self.assertEqual(primary.hit_count(), 0)

    def test_route_provider_translates_keyerror(self):
        config = GatewayConfig(
            provider_id="freeinference",
            environment_providers={"openrouter": "openrouter"},
        )
        with self.assertRaises(RouteProviderConfigError) as caught:
            _route_provider(config, "freeinference")
        self.assertIn("freeinference", str(caught.exception))
        self.assertIn("openrouter", str(caught.exception))
        # No binding table: exactly the legacy identity.
        self.assertEqual(
            _route_provider(
                GatewayConfig(provider_id="freeinference"), "anything"),
            "freeinference",
        )


class TestStartupBinding(ProviderRoutingTestCase):
    """_bind_provider_adapter_from_env builds the per-environment map."""

    def test_unknown_environment_provider_does_not_crash_startup(self):
        config = _routing_config(
            "freeinference", "http://127.0.0.1:9", "http://127.0.0.1:9",
            {"freeinference": "not-registered", "openrouter": "openrouter"},
        )
        GatewayHandler.config = config
        try:
            with self.assertLogs("locus", level="WARNING"):
                _bind_provider_adapter_from_env()
            # Only the REGISTERED provider gets an adapter; the unregistered
            # one keeps legacy behaviour and is logged, not fatal.
            self.assertEqual(
                sorted(GatewayHandler.environment_adapters), ["openrouter"])
            self.assertIs(
                GatewayHandler.environment_adapters["openrouter"],
                registry.get("openrouter"),
            )
        finally:
            GatewayHandler.environment_adapters = self._saved_attrs[
                "environment_adapters"]

    def test_unknown_global_adapter_still_fails_loudly(self):
        GatewayHandler.config = GatewayConfig(provider_id="freeinference")
        try:
            with pinned_env({"FI_GW_PROVIDER_ADAPTER": "no-such-provider"}):
                with self.assertRaises(registry.UnknownProviderError):
                    _bind_provider_adapter_from_env()
        finally:
            GatewayHandler.provider_adapter = self._saved_attrs[
                "provider_adapter"]
            GatewayHandler.adapter_terminal_detection = self._saved_attrs[
                "adapter_terminal_detection"]
            GatewayHandler.environment_adapters = self._saved_attrs[
                "environment_adapters"]

    def test_binding_table_binds_one_shared_adapter_per_environment(self):
        config = _routing_config(
            "freeinference", "http://127.0.0.1:9", "http://127.0.0.1:9",
            {"freeinference": "freeinference", "openrouter": "openrouter"},
        )
        GatewayHandler.config = config
        try:
            _bind_provider_adapter_from_env()
            self.assertIs(
                GatewayHandler.environment_adapters["freeinference"],
                registry.get("freeinference"),
            )
            self.assertIs(
                GatewayHandler.environment_adapters["openrouter"],
                registry.get("openrouter"),
            )
            # The freeinference adapter owns its terminal vocabulary; the
            # OpenRouter adapter deliberately does not (legacy rule there).
            self.assertTrue(callable(
                getattr(GatewayHandler.environment_adapters[
                    "freeinference"], "terminal_result", None)))
            self.assertIsNone(getattr(
                GatewayHandler.environment_adapters["openrouter"],
                "terminal_result", None))
        finally:
            GatewayHandler.environment_adapters = self._saved_attrs[
                "environment_adapters"]


if __name__ == "__main__":
    unittest.main()
