"""Focused unit tests for gateway.security (Work Package A: Principal).

Covers: Principal identity/hashability, PermissionSet scope semantics,
permission parsing, quota coercion/validation, resolver behavior
(authenticated/cooperative, authorization, sliding-window rate limiting),
secret redaction, and the P0 outbound-header allowlist rules.
"""

from __future__ import annotations

import unittest
import subprocess
import sys
from pathlib import Path

from gateway.security import (
    AuthenticationFailed,
    AuthorizationDenied,
    PERMISSION_ALL,
    PERMISSION_TRAFFIC,
    QUOTA_KEYS,
    Principal,
    PrincipalAudit,
    PrincipalQuota,
    PrincipalResolver,
    PermissionSet,
    QuotaExceeded,
    build_outbound_headers,
    credential_fingerprint,
    is_known_permission,
    parse_permission_tokens,
    redact_headers,
    redact_secret,
)
from gateway.security import PrincipalError
from gateway.security.headers import (
    AUTH_SCHEME_BEARER,
    AUTH_SCHEME_NONE,
    AUTH_SCHEME_X_API_KEY,
    KNOWN_AUTH_SCHEMES,
)


class FakeClock:
    """Deterministic clock for rate-window tests."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TestPrincipal(unittest.TestCase):
    def test_config_validation_first_import_keeps_security_facade_acyclic(self):
        root = Path(__file__).resolve().parents[3]
        result = subprocess.run(
            [sys.executable, "-c", (
                "import gateway.config_validation; "
                "from gateway.security import RequestIdentity; "
                "assert RequestIdentity is not None"
            )],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_principal_carries_identity_and_metadata(self) -> None:
        permissions = PermissionSet((PERMISSION_TRAFFIC,))
        quotas = PrincipalQuota(max_requests_per_minute=10)
        audit = PrincipalAudit(credential_id="cred-1", request_count=3)
        principal = Principal(
            identity="alice",
            credential_id="cred-1",
            identity_mode="authenticated",
            authenticated=True,
            permissions=permissions,
            quotas=quotas,
            audit=audit,
        )
        self.assertEqual(principal.identity, "alice")
        self.assertEqual(principal.credential_id, "cred-1")
        self.assertEqual(principal.identity_mode, "authenticated")
        self.assertTrue(principal.authenticated)
        self.assertIs(principal.permissions, permissions)
        self.assertIs(principal.quotas, quotas)
        self.assertIs(principal.audit, audit)
        self.assertEqual(principal.name, principal.identity)

    def test_principal_is_hashable(self) -> None:
        principal = Principal(
            identity="bob",
            credential_id="",
            identity_mode="cooperative",
            authenticated=False,
            permissions=PermissionSet((PERMISSION_TRAFFIC,)),
            quotas=PrincipalQuota(),
            audit=PrincipalAudit(),
        )
        # PrincipalQuota/PrincipalAudit use eq=False precisely so the default
        # object hash survives through the frozen dataclass.
        self.assertIsInstance(hash(principal), int)
        self.assertEqual(hash(principal), hash(principal))
        mapping = {principal: "ok"}
        self.assertEqual(mapping[principal], "ok")

    def test_principal_is_frozen(self) -> None:
        principal = Principal(
            identity="c",
            credential_id="",
            identity_mode="cooperative",
            authenticated=False,
            permissions=PermissionSet(),
            quotas=PrincipalQuota(),
            audit=PrincipalAudit(),
        )
        with self.assertRaises(Exception):
            principal.identity = "other"  # type: ignore[misc]


class TestPermissionSet(unittest.TestCase):
    def test_has_exact_and_wildcard(self) -> None:
        self.assertTrue(PermissionSet(("traffic:use",)).has("traffic:use"))
        self.assertFalse(PermissionSet(("traffic:use",)).has("diagnostics:read"))
        self.assertTrue(PermissionSet((PERMISSION_ALL,)).has("diagnostics:read"))
        self.assertTrue(PermissionSet((PERMISSION_ALL,)).has(PERMISSION_ALL))

    def test_allows_provider_account_model(self) -> None:
        grants = PermissionSet(("provider:openai", "account:*", "model:gpt-4o"))
        self.assertTrue(grants.allows_provider("openai"))
        self.assertFalse(grants.allows_provider("anthropic"))
        self.assertTrue(grants.allows_account("anything"))
        self.assertTrue(grants.allows_model("gpt-4o"))
        self.assertFalse(grants.allows_model("claude-3"))

    def test_wildcard_grants_everything(self) -> None:
        grants = PermissionSet((PERMISSION_ALL,))
        self.assertTrue(grants.allows_provider("any"))
        self.assertTrue(grants.allows_account("any"))
        self.assertTrue(grants.allows_model("any"))
        self.assertTrue(grants.has("admin:reload"))

    def test_scoped_wildcard_is_scope_limited(self) -> None:
        grants = PermissionSet(("provider:*",))
        self.assertTrue(grants.allows_provider("anything"))
        self.assertFalse(grants.allows_account("anything"))
        self.assertFalse(grants.allows_model("anything"))

    def test_empty_scope_value_is_never_authorized(self) -> None:
        for grants in (
            PermissionSet((PERMISSION_ALL,)),
            PermissionSet(("provider:*", "account:*", "model:*")),
        ):
            self.assertFalse(grants.allows_provider(""))
            self.assertFalse(grants.allows_account(""))
            self.assertFalse(grants.allows_model(""))
            self.assertFalse(grants.scoped("provider:", ""))


class TestPermissionParsing(unittest.TestCase):
    def test_parse_string_tokens(self) -> None:
        parsed = parse_permission_tokens("traffic:use, diagnostics:read  admin:reload")
        self.assertEqual(
            parsed,
            PermissionSet({"traffic:use", "diagnostics:read", "admin:reload"}),
        )
        self.assertEqual(len(parsed), 3)

    def test_parse_iterable_and_dedup(self) -> None:
        parsed = parse_permission_tokens(["traffic:use", "traffic:use", " provider:* "])
        self.assertEqual(parsed.as_sorted_tuple(), ("provider:*", "traffic:use"))

    def test_parse_empty(self) -> None:
        self.assertEqual(len(parse_permission_tokens("")), 0)
        self.assertEqual(len(parse_permission_tokens([])), 0)

    def test_is_known_permission(self) -> None:
        self.assertTrue(is_known_permission(PERMISSION_ALL))
        self.assertTrue(is_known_permission("traffic:use"))
        self.assertTrue(is_known_permission("diagnostics:read"))
        self.assertTrue(is_known_permission("credentials:manage"))
        self.assertTrue(is_known_permission("admin:reload"))
        self.assertTrue(is_known_permission("provider:openai"))
        self.assertTrue(is_known_permission("account:acme"))
        self.assertTrue(is_known_permission("model:gpt-4o"))
        self.assertFalse(is_known_permission("provider:"))
        self.assertFalse(is_known_permission("model:"))
        self.assertFalse(is_known_permission("nonsense"))
        self.assertFalse(is_known_permission("traffic:write"))


class TestPrincipalQuota(unittest.TestCase):
    def test_quota_keys_are_canonical(self) -> None:
        self.assertEqual(
            QUOTA_KEYS,
            (
                "max_concurrent_requests",
                "max_requests_per_minute",
                "max_daily_spend_usd",
                "max_monthly_spend_usd",
                "max_input_tokens_per_day",
                "max_input_tokens_per_request",
            ),
        )

    def test_from_mapping_coercion(self) -> None:
        quota = PrincipalQuota.from_mapping({
            "max_concurrent_requests": 5.0,
            "max_requests_per_minute": "30",
            "max_daily_spend_usd": 10,
            "unknown_key": "ignored",
        })
        self.assertEqual(quota.max_concurrent_requests, 5)
        self.assertEqual(quota.max_requests_per_minute, 30)
        self.assertEqual(quota.max_daily_spend_usd, 10.0)
        self.assertIsInstance(quota.max_concurrent_requests, int)
        self.assertIsInstance(quota.max_daily_spend_usd, float)

    def test_from_mapping_rejects_negative(self) -> None:
        with self.assertRaises(ValueError):
            PrincipalQuota.from_mapping({"max_requests_per_minute": -1})
        with self.assertRaises(ValueError):
            PrincipalQuota.from_mapping({"max_daily_spend_usd": -0.5})

    def test_unlimited_and_as_dict_roundtrip(self) -> None:
        empty = PrincipalQuota()
        self.assertTrue(empty.unlimited())
        self.assertEqual(
            empty.as_dict(),
            {
                "max_concurrent_requests": 0,
                "max_requests_per_minute": 0,
                "max_daily_spend_usd": 0.0,
                "max_monthly_spend_usd": 0.0,
                "max_input_tokens_per_day": 0,
                "max_input_tokens_per_request": 0,
            },
        )
        limited = PrincipalQuota.from_mapping(empty.as_dict())
        self.assertEqual(limited.as_dict(), empty.as_dict())
        self.assertFalse(PrincipalQuota(max_requests_per_minute=1).unlimited())


class TestPrincipalResolver(unittest.TestCase):
    def test_resolve_authenticated(self) -> None:
        resolver = PrincipalResolver(
            permissions_by_client={"alice": ("traffic:use", "diagnostics:read")},
            quotas_by_client={"alice": {"max_requests_per_minute": 7}},
        )
        principal = resolver.resolve_authenticated("alice", "cred-9")
        self.assertEqual(principal.identity, "alice")
        self.assertEqual(principal.credential_id, "cred-9")
        self.assertEqual(principal.identity_mode, "authenticated")
        self.assertTrue(principal.authenticated)
        self.assertTrue(principal.permissions.has("diagnostics:read"))
        self.assertEqual(principal.quotas.max_requests_per_minute, 7)
        self.assertEqual(principal.audit.request_count, 1)
        self.assertGreater(principal.audit.first_seen, 0.0)
        self.assertEqual(principal.audit.first_seen, principal.audit.last_seen)

    def test_resolve_authenticated_falls_back_to_defaults(self) -> None:
        resolver = PrincipalResolver(
            default_permissions=("traffic:use",),
            default_quotas={"max_daily_spend_usd": 5.0},
        )
        principal = resolver.resolve_authenticated("unknown", "cred-0")
        self.assertEqual(principal.permissions.as_sorted_tuple(), ("traffic:use",))
        self.assertEqual(principal.quotas.max_daily_spend_usd, 5.0)
        self.assertEqual(principal.quotas.max_requests_per_minute, 0)

    def test_resolve_cooperative(self) -> None:
        resolver = PrincipalResolver(
            permissions_by_client={"alice": ("admin:reload",)},
        )
        principal = resolver.resolve_cooperative("alice", source="header")
        self.assertEqual(principal.identity_mode, "cooperative")
        self.assertFalse(principal.authenticated)
        self.assertEqual(principal.credential_id, "")
        # Cooperative labels get no per-client grant even if one is configured.
        self.assertFalse(principal.permissions.has("admin:reload"))
        self.assertTrue(principal.permissions.has(PERMISSION_TRAFFIC))
        self.assertEqual(principal.audit.source, "header")
        self.assertEqual(principal.audit.request_count, 1)

    def test_audit_counters_increment_and_first_seen_set_once(self) -> None:
        clock = FakeClock()
        resolver = PrincipalResolver(now=clock)
        first = resolver.resolve_authenticated("bob", "c1")
        clock.advance(5.0)
        second = resolver.resolve_authenticated("bob", "c1")
        self.assertEqual(first.audit, second.audit)
        self.assertEqual(second.audit.request_count, 2)
        self.assertEqual(second.audit.first_seen, 1000.0)
        self.assertEqual(second.audit.last_seen, 1005.0)
        self.assertEqual(first.audit.first_seen, 1000.0)

    def test_authorize_requires_traffic(self) -> None:
        resolver = PrincipalResolver(default_permissions=())
        principal = resolver.resolve_cooperative("x")
        with self.assertRaises(AuthorizationDenied) as ctx:
            resolver.authorize(principal)
        self.assertIn("traffic", str(ctx.exception))
        self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(ctx.exception.code, "gateway_forbidden")

    def test_authorize_scope_enforcement(self) -> None:
        resolver = PrincipalResolver(
            default_permissions=("traffic:use", "provider:openai", "account:acme"),
        )
        principal = resolver.resolve_cooperative("x")
        resolver.authorize(principal, provider_id="openai", account_id="acme")
        with self.assertRaises(AuthorizationDenied) as ctx:
            resolver.authorize(principal, provider_id="anthropic")
        self.assertIn("provider 'anthropic'", str(ctx.exception))
        with self.assertRaises(AuthorizationDenied):
            resolver.authorize(principal, account_id="other")
        # Empty scope values are skipped, never denied.
        resolver.authorize(principal, provider_id="", account_id="", model_alias="")

    def test_authorize_family_without_grants_is_unrestricted(self) -> None:
        resolver = PrincipalResolver(default_permissions=("traffic:use",))
        principal = resolver.resolve_cooperative("x")
        # Only traffic:use granted: every provider/account/model is allowed.
        resolver.authorize(principal, provider_id="staging")
        resolver.authorize(principal, provider_id="production")
        resolver.authorize(principal, account_id="acme", model_alias="gpt-4o")

    def test_authorize_provider_grant_restricts_provider_family(self) -> None:
        resolver = PrincipalResolver(
            default_permissions=("traffic:use", "provider:staging"),
        )
        principal = resolver.resolve_cooperative("x")
        resolver.authorize(principal, provider_id="staging")
        with self.assertRaises(AuthorizationDenied) as ctx:
            resolver.authorize(principal, provider_id="production")
        self.assertIn("provider 'production'", str(ctx.exception))
        # Account/model families have no grants -> unrestricted.
        resolver.authorize(principal, account_id="anything", model_alias="claude-3")

    def test_authorize_model_grant_restricts_model_family(self) -> None:
        resolver = PrincipalResolver(
            default_permissions=("traffic:use", "model:gpt-4o"),
        )
        principal = resolver.resolve_cooperative("x")
        resolver.authorize(principal, model_alias="gpt-4o")
        with self.assertRaises(AuthorizationDenied) as ctx:
            resolver.authorize(principal, model_alias="claude-3")
        self.assertIn("model 'claude-3'", str(ctx.exception))

    def test_authorize_denied_without_traffic_even_with_scopes(self) -> None:
        resolver = PrincipalResolver(
            default_permissions=("provider:openai", "model:gpt-4o"),
        )
        principal = resolver.resolve_cooperative("x")
        with self.assertRaises(AuthorizationDenied) as ctx:
            resolver.authorize(principal, provider_id="openai")
        self.assertIn("traffic", str(ctx.exception))

    def test_authorize_empty_values_with_wildcard_scopes(self) -> None:
        resolver = PrincipalResolver(
            default_permissions=("traffic:use", "provider:*", "model:*"),
        )
        principal = resolver.resolve_cooperative("x")
        resolver.authorize(principal, provider_id="any", model_alias="any")
        # Wildcard scopes authorize every non-empty value...
        resolver.authorize(principal, model_alias="claude")
        # ...but an empty identifier is never authorized at the PermissionSet
        # level — and at the authorize() level it is SKIPPED, never denied.
        self.assertFalse(principal.permissions.scoped("provider:", ""))
        self.assertFalse(principal.permissions.scoped("model:", ""))
        resolver.authorize(principal, provider_id="", account_id="", model_alias="")
        # A family with no grants at all is unrestricted: traffic-only client
        # may use ANY provider/account/model.
        traffic_only = PrincipalResolver(
            default_permissions=("traffic:use",)
        ).resolve_cooperative("y")
        traffic_only_resolver = PrincipalResolver(
            default_permissions=("traffic:use",)
        )
        traffic_only_resolver.authorize(
            traffic_only, provider_id="staging", account_id="acme",
            model_alias="gpt-4o",
        )
        # An enforced family with a specific grant still denies others.
        restricted = PrincipalResolver(
            default_permissions=("traffic:use", "provider:*", "model:gpt-4o"),
        ).resolve_cooperative("x")
        with self.assertRaises(AuthorizationDenied):
            restricted_resolver_check = restricted  # noqa: F841
            resolver.authorize(restricted, model_alias="claude")

    def test_exception_hierarchy(self) -> None:
        self.assertEqual(AuthenticationFailed("").status, 401)
        self.assertEqual(
            AuthenticationFailed("").code, "gateway_authentication_required"
        )
        self.assertEqual(AuthorizationDenied("").status, 403)
        self.assertEqual(QuotaExceeded("").status, 429)
        self.assertEqual(
            QuotaExceeded("").code, "gateway_client_quota_exceeded"
        )
        self.assertTrue(issubclass(AuthenticationFailed, PrincipalError))
        self.assertTrue(issubclass(AuthorizationDenied, PrincipalError))
        self.assertTrue(issubclass(QuotaExceeded, PrincipalError))


class TestRateLimiting(unittest.TestCase):
    def test_unlimited_by_default(self) -> None:
        resolver = PrincipalResolver()
        principal = resolver.resolve_cooperative("x")
        for _ in range(1000):
            resolver.check_rate_limit(principal)

    def test_raises_only_after_limit_reached(self) -> None:
        clock = FakeClock()
        resolver = PrincipalResolver(
            default_quotas={"max_requests_per_minute": 4}, now=clock
        )
        # REALISTIC flow: resolve a fresh principal for EVERY request, then
        # check. With limit=4, exactly 4 requests succeed and the 5th raises.
        allowed = 0
        for _ in range(4):
            principal = resolver.resolve_cooperative("x")
            resolver.check_rate_limit(principal)
            allowed += 1
        self.assertEqual(allowed, 4)
        with self.assertRaises(QuotaExceeded) as ctx:
            fifth = resolver.resolve_cooperative("x")
            resolver.check_rate_limit(fifth)
        self.assertEqual(ctx.exception.status, 429)

    def test_window_count_equals_request_count(self) -> None:
        clock = FakeClock()
        resolver = PrincipalResolver(
            default_quotas={"max_requests_per_minute": 10}, now=clock
        )
        for _ in range(5):
            principal = resolver.resolve_authenticated("u", "c")
            resolver.check_rate_limit(principal)
        window = resolver._rate_windows["u"]
        self.assertEqual(len(window), 5)
        self.assertEqual(resolver._audit["u"].request_count, 5)

    def test_limit_of_one_allows_first_request(self) -> None:
        resolver = PrincipalResolver(
            default_quotas={"max_requests_per_minute": 1}
        )
        principal = resolver.resolve_cooperative("x")
        resolver.check_rate_limit(principal)  # FIRST request succeeds
        with self.assertRaises(QuotaExceeded):
            second = resolver.resolve_cooperative("x")
            resolver.check_rate_limit(second)

    def test_window_slides(self) -> None:
        clock = FakeClock()
        resolver = PrincipalResolver(
            default_quotas={"max_requests_per_minute": 2}, now=clock
        )
        for _ in range(2):
            resolver.check_rate_limit(resolver.resolve_cooperative("x"))
        with self.assertRaises(QuotaExceeded):
            resolver.check_rate_limit(resolver.resolve_cooperative("x"))
        clock.advance(61.0)
        # The window slid: the same identity is permitted again.
        for _ in range(2):
            resolver.check_rate_limit(resolver.resolve_cooperative("x"))
        with self.assertRaises(QuotaExceeded):
            resolver.check_rate_limit(resolver.resolve_cooperative("x"))

    def test_windows_are_per_identity(self) -> None:
        resolver = PrincipalResolver(
            default_quotas={"max_requests_per_minute": 1}
        )
        resolver.check_rate_limit(resolver.resolve_cooperative("alice"))
        with self.assertRaises(QuotaExceeded):
            resolver.check_rate_limit(resolver.resolve_cooperative("alice"))
        resolver.check_rate_limit(resolver.resolve_cooperative("bob"))


class TestSecrets(unittest.TestCase):
    def test_redact_secret(self) -> None:
        self.assertEqual(redact_secret(None), "[redacted]")
        self.assertEqual(redact_secret(""), "[redacted]")
        self.assertEqual(redact_secret("sk-super-secret"), "[redacted]")

    def test_redact_headers_case_insensitive(self) -> None:
        headers = {
            "Authorization": "Bearer secret",
            "X-API-KEY": "key123",
            "Cookie": "session=abc",
            "SET-COOKIE": "a=b",
            "x-fi-gateway-status-key": "status-cred",
            "X-Fi-Gateway-Credential": "cred",
            "Content-Type": "application/json",
            "X-Request-ID": "req-1",
        }
        redacted = redact_headers(headers)
        self.assertEqual(redacted["Authorization"], "[redacted]")
        self.assertEqual(redacted["X-API-KEY"], "[redacted]")
        self.assertEqual(redacted["Cookie"], "[redacted]")
        self.assertEqual(redacted["SET-COOKIE"], "[redacted]")
        self.assertEqual(redacted["x-fi-gateway-status-key"], "[redacted]")
        self.assertEqual(redacted["X-Fi-Gateway-Credential"], "[redacted]")
        self.assertEqual(redacted["Content-Type"], "application/json")
        self.assertEqual(redacted["X-Request-ID"], "req-1")
        # input untouched
        self.assertEqual(headers["Authorization"], "Bearer secret")

    def test_credential_fingerprint(self) -> None:
        fp = credential_fingerprint("sk-abc123")
        self.assertEqual(len(fp), 12)
        self.assertTrue(all(c in "0123456789abcdef" for c in fp))
        self.assertEqual(fp, credential_fingerprint("sk-abc123"))
        self.assertNotEqual(fp, credential_fingerprint("sk-different"))


class TestBuildOutboundHeaders(unittest.TestCase):
    def test_locus_application_bearer_is_never_forwarded(self) -> None:
        outbound = build_outbound_headers({
            "Authorization": "Bearer locus_0123456789abcdef0123456789abcdef_"
                            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "Content-Type": "application/json",
        })
        self.assertNotIn("Authorization", outbound)

    def test_gateway_control_headers_never_leak(self) -> None:
        incoming = {
            "X-FI-Gateway-Status-Key": "status-cred",
            "X-FI-Gateway-Credential": "cred-1",
            "X-FI-Request-Intent": "completion",
            "X-FI-Local-Client": "cli",
            "X-FI-Local-Session": "s-1",
            "Content-Type": "application/json",
        }
        outbound = build_outbound_headers(incoming)
        for name in (
            "X-FI-Gateway-Status-Key",
            "X-FI-Gateway-Credential",
            "X-FI-Request-Intent",
            "X-FI-Local-Client",
            "X-FI-Local-Session",
        ):
            self.assertNotIn(name, outbound)
        # lowercase variants too
        for name in outbound:
            self.assertFalse(name.lower().startswith("x-fi-"))

    def test_hop_by_hop_dropped(self) -> None:
        incoming = {
            "Connection": "keep-alive",
            "Keep-Alive": "timeout=5",
            "Proxy-Authenticate": "Basic",
            "Proxy-Authorization": "Basic xyz",
            "TE": "trailers",
            "Trailer": "X-Checksum",
            "Transfer-Encoding": "chunked",
            "Upgrade": "websocket",
            "Proxy-Connection": "close",
        }
        outbound = build_outbound_headers(incoming)
        self.assertEqual(
            outbound,
            {
                "Content-Length": "0",
                "Accept-Encoding": "identity",
                "Connection": "close",
            },
        )

    def test_cookies_dropped(self) -> None:
        outbound = build_outbound_headers(
            {"Cookie": "a=b", "Cookie2": "$v", "Set-Cookie": "x=y"}
        )
        self.assertNotIn("Cookie", outbound)
        self.assertNotIn("Cookie2", outbound)
        self.assertNotIn("Set-Cookie", outbound)

    def test_provider_extras_cannot_reintroduce_a_cookie(self) -> None:
        """Provider metadata may not reintroduce a stripped header class.

        The client path deliberately drops cookies: a cookie is a session
        credential. The outbound policy is deny-by-default, so the same rule
        must hold for the provider-metadata path -- otherwise an extras
        mapping could put a cookie back on the wire that the client path
        refused to forward. The gateway control prefix and the
        authentication/transport headers are excluded for the same reason.
        """
        outbound = build_outbound_headers(
            {"Accept": "application/json"},
            extra_headers={
                "Cookie": "sess=secret",
                "Cookie2": "$v",
                "Set-Cookie": "x=y",
                "Authorization": "Bearer client-supplied",
                "X-Api-Key": "client-supplied",
                "Content-Length": "99999",
                "X-Locus-Gateway-Status-Key": "client-supplied",
                # Genuine provider metadata must still cross.
                "HTTP-Referer": "https://example.invalid",
                "X-OpenRouter-Title": "locus",
            },
        )
        for name in ("Cookie", "Cookie2", "Set-Cookie", "Authorization",
                     "X-Api-Key", "X-Locus-Gateway-Status-Key"):
            self.assertNotIn(name, outbound)
        # The gateway computes these itself; an extras value never wins.
        self.assertEqual(outbound["Content-Length"], "0")
        # Provider metadata is untouched by the exclusion.
        self.assertEqual(outbound["HTTP-Referer"], "https://example.invalid")
        self.assertEqual(outbound["X-OpenRouter-Title"], "locus")

    def test_managed_headers_recomputed(self) -> None:
        outbound = build_outbound_headers(
            {"Host": "evil.example.com", "Content-Length": "99999",
             "Accept-Encoding": "gzip, deflate", "Expect": "100-continue"},
            body_length=42,
        )
        self.assertEqual(outbound["Content-Length"], "42")
        self.assertEqual(outbound["Accept-Encoding"], "identity")
        self.assertEqual(outbound["Connection"], "close")
        self.assertNotIn("Host", outbound)
        self.assertNotIn("Expect", outbound)

    def test_managed_key_replaces_client_credentials(self) -> None:
        outbound = build_outbound_headers(
            {"Authorization": "Bearer client-secret", "X-Api-Key": "client-key"},
            upstream_api_key="managed-key",
        )
        self.assertEqual(outbound["Authorization"], "Bearer managed-key")
        self.assertNotIn("X-Api-Key", outbound)
        self.assertNotIn("x-api-key", outbound)
        auth_values = [v for k, v in outbound.items() if k.lower() == "authorization"]
        self.assertEqual(auth_values, ["Bearer managed-key"])

    def test_passthrough_preserves_client_credentials(self) -> None:
        incoming = {"Authorization": "Bearer client-secret", "X-Api-Key": "client-key"}
        outbound = build_outbound_headers(incoming)
        self.assertEqual(outbound["Authorization"], "Bearer client-secret")
        self.assertEqual(outbound["X-Api-Key"], "client-key")

    def test_allowed_headers_survive_with_original_casing(self) -> None:
        outgoing = build_outbound_headers({
            "Content-Type": "application/json",
            "X-Request-ID": "req-1",
            "Anthropic-Version": "2023-06-01",
            "User-Agent": "test-agent",
        })
        self.assertEqual(outgoing["Content-Type"], "application/json")
        self.assertEqual(outgoing["X-Request-ID"], "req-1")
        self.assertEqual(outgoing["Anthropic-Version"], "2023-06-01")
        self.assertEqual(outgoing["User-Agent"], "test-agent")

    def test_non_allowlisted_header_dropped(self) -> None:
        outbound = build_outbound_headers({"X-Custom-Thing": "value"})
        self.assertNotIn("X-Custom-Thing", outbound)

    def test_input_not_mutated(self) -> None:
        incoming = {
            "Authorization": "Bearer x",
            "X-FI-Gateway-Status-Key": "k",
            "Content-Type": "application/json",
        }
        snapshot = dict(incoming)
        build_outbound_headers(incoming, upstream_api_key="managed")
        self.assertEqual(incoming, snapshot)

    def test_extra_headers_cannot_override_protected_headers(self) -> None:
        # Provider extras carry metadata only. Authentication and
        # transport-owned headers are applied after extras and always
        # win; gateway-prefix and other protected extras are dropped.
        outbound = build_outbound_headers(
            {"Content-Type": "application/json", "X-Request-ID": "req-1"},
            upstream_api_key="managed-key",
            body_length=7,
            extra_headers={
                "X-Trace-Id": "trace-1",
                "Referer": "https://provider.example/client",
                "Authorization": "Bearer extra-caller-value",
                "X-Api-Key": "extra-key",
                "Content-Length": "100",
                "Connection": "keep-alive",
                "X-FI-Evil": "nope",
            },
        )
        self.assertEqual(outbound["X-Trace-Id"], "trace-1")
        self.assertEqual(
            outbound["Referer"], "https://provider.example/client")
        self.assertEqual(outbound["Authorization"], "Bearer managed-key")
        self.assertEqual(outbound["Content-Length"], "7")
        self.assertEqual(outbound["Connection"], "close")
        self.assertEqual(outbound["X-Request-ID"], "req-1")
        lowered = {name.lower() for name in outbound}
        self.assertNotIn("x-fi-evil", lowered)



class OutboundAuthSchemeTests(unittest.TestCase):
    # The outbound auth scheme belongs to the provider adapter, so the
    # header builder must support bearer, x-api-key and none.  The builder
    # stays a leaf module and therefore accepts the scheme as a plain
    # string rather than importing the provider enum.

    MANAGED = "managed-upstream-key"
    CLIENT = {
        "Authorization": "Bearer client-supplied",
        "X-Api-Key": "client-supplied-key",
        "User-Agent": "test-agent",
    }

    def test_default_scheme_matches_explicit_bearer(self):
        default = build_outbound_headers(
            dict(self.CLIENT), upstream_api_key=self.MANAGED
        )
        explicit = build_outbound_headers(
            dict(self.CLIENT),
            upstream_api_key=self.MANAGED,
            auth_scheme=AUTH_SCHEME_BEARER,
        )
        self.assertEqual(default, explicit)

    def test_bearer_injects_authorization_and_strips_client_credentials(self):
        outbound = build_outbound_headers(
            dict(self.CLIENT),
            upstream_api_key=self.MANAGED,
            auth_scheme=AUTH_SCHEME_BEARER,
        )
        self.assertEqual(outbound.get("Authorization"), "Bearer " + self.MANAGED)
        self.assertNotIn("X-Api-Key", outbound)

    def test_x_api_key_injects_api_key_header(self):
        outbound = build_outbound_headers(
            dict(self.CLIENT),
            upstream_api_key=self.MANAGED,
            auth_scheme=AUTH_SCHEME_X_API_KEY,
        )
        self.assertEqual(outbound.get("X-Api-Key"), self.MANAGED)
        self.assertNotIn("Authorization", outbound)

    def test_none_injects_no_credential(self):
        outbound = build_outbound_headers(
            dict(self.CLIENT),
            upstream_api_key=self.MANAGED,
            auth_scheme=AUTH_SCHEME_NONE,
        )
        self.assertNotIn("Authorization", outbound)
        self.assertNotIn("X-Api-Key", outbound)

    def test_none_strips_client_credentials_without_managed_key(self):
        outbound = build_outbound_headers(
            dict(self.CLIENT), auth_scheme=AUTH_SCHEME_NONE
        )
        self.assertNotIn("Authorization", outbound)
        self.assertNotIn("X-Api-Key", outbound)

    def test_bearer_pass_through_is_preserved(self):
        # With no managed key the client credential IS the upstream
        # credential and must still reach the upstream.
        outbound = build_outbound_headers(
            dict(self.CLIENT), auth_scheme=AUTH_SCHEME_BEARER
        )
        self.assertEqual(outbound.get("Authorization"), "Bearer client-supplied")
        self.assertEqual(outbound.get("X-Api-Key"), "client-supplied-key")

    def test_unknown_scheme_raises(self):
        with self.assertRaises(ValueError):
            build_outbound_headers(
                {}, upstream_api_key=self.MANAGED, auth_scheme="basic"
            )

    def test_scheme_is_normalised(self):
        outbound = build_outbound_headers(
            {}, upstream_api_key=self.MANAGED, auth_scheme="  X-API-KEY  "
        )
        self.assertEqual(outbound.get("X-Api-Key"), self.MANAGED)

    def test_scheme_object_with_value_attribute(self):
        class Scheme:
            value = AUTH_SCHEME_X_API_KEY

        outbound = build_outbound_headers(
            {}, upstream_api_key=self.MANAGED, auth_scheme=Scheme()
        )
        self.assertEqual(outbound.get("X-Api-Key"), self.MANAGED)

    def test_provider_auth_scheme_enum_is_accepted(self):
        from gateway.providers.base import AuthScheme

        bearer = build_outbound_headers(
            {}, upstream_api_key=self.MANAGED, auth_scheme=AuthScheme.BEARER
        )
        self.assertEqual(bearer.get("Authorization"), "Bearer " + self.MANAGED)

        api_key = build_outbound_headers(
            {}, upstream_api_key=self.MANAGED, auth_scheme=AuthScheme.X_API_KEY
        )
        self.assertEqual(api_key.get("X-Api-Key"), self.MANAGED)

        none = build_outbound_headers(
            {}, upstream_api_key=self.MANAGED, auth_scheme=AuthScheme.NONE
        )
        self.assertNotIn("Authorization", none)
        self.assertNotIn("X-Api-Key", none)

    def test_known_schemes_are_exactly_the_three_supported(self):
        self.assertEqual(set(KNOWN_AUTH_SCHEMES), {"bearer", "x-api-key", "none"})


class TestAdapterOutboundHeaderPolicy(unittest.TestCase):
    """The FINAL outbound headers of the real adapter request paths.

    The shared builder is only one hop of the policy. Each adapter assembles
    its own final header dict AFTER the builder runs, so a builder-level
    test cannot prove what actually reaches the wire. These tests drive the
    real ``_headers`` methods of the FreeInference and OpenRouter adapters
    with a malicious provider metadata mapping and assert on the dict that
    would be sent upstream.

    The security property is VALUE-shaped, not presence-shaped: the gateway
    legitimately computes ``Authorization``, ``Content-Length``,
    ``Accept-Encoding`` and ``Connection`` itself, so those headers ARE on
    the wire. What must never happen is an ATTACKER-supplied value reaching
    the wire, under any casing, and no header name outside the gateway's
    own allowlist being introduced.
    """

    #: Marker embedded in every attacker-supplied value. If this marker
    #: appears anywhere in the final header dict, a protected value was
    #: reintroduced upstream.
    MARKER = "ATTACKER-MARKER"

    def _malicious_extras(self):
        """A provider metadata mapping trying to claim every protected class."""
        return {
            # Authentication.
            "Authorization": "Bearer " + self.MARKER,
            "X-Api-Key": self.MARKER,
            # Gateway status/control credentials.
            "X-Locus-Gateway-Status-Key": self.MARKER,
            "X-FI-Gateway-Status-Key": self.MARKER,
            # Cookies.
            "Cookie": "sess=" + self.MARKER,
            "Cookie2": self.MARKER,
            "Set-Cookie": "x=" + self.MARKER,
            # Transport-owned.
            "Host": "evil.example.com",
            "Content-Length": "99999",
            "Connection": "keep-alive",
            "Accept-Encoding": "gzip",
            # Hop-by-hop.
            "Keep-Alive": "timeout=5",
            "TE": "trailers",
            "Trailer": "X-Foo",
            "Transfer-Encoding": "chunked",
            "Upgrade": "websocket",
            # Proxy authentication.
            "Proxy-Authenticate": "Basic " + self.MARKER,
            "Proxy-Authorization": "Basic " + self.MARKER,
            "Proxy-Connection": "keep-alive",
            # Gateway control prefixes.
            "X-Locus-Request-Intent": "completion",
            "X-FI-Request-Intent": "completion",
            # Differently-cased variants of protected names.
            "aUtHoRiZaTiOn": "Bearer " + self.MARKER,
            "SET-cookie": "x=" + self.MARKER,
            "X-LOCUS-Gateway-Status-Key": self.MARKER,
            # Legitimate provider metadata that MUST still cross.
            "HTTP-Referer": "https://example.invalid",
            "X-OpenRouter-Title": "locus",
            "X-Custom-Metadata": "kept",
        }

    def _assert_no_attacker_value(self, outbound):
        """No attacker-supplied value may appear as a name or a value."""
        for name, value in outbound.items():
            self.assertNotIn(
                self.MARKER, str(name),
                "attacker-controlled header NAME %r reached the wire" % (name,))
            self.assertNotIn(
                self.MARKER, str(value),
                "attacker-controlled header VALUE for %r reached the wire: %r"
                % (name, value))
        # The gateway's own credential header, if present, carries the
        # MANAGED secret and never a client/extras one.
        if "Authorization" in outbound:
            self.assertEqual(outbound["Authorization"], "Bearer managed-secret")
        if "X-Api-Key" in outbound:
            self.assertEqual(outbound["X-Api-Key"], "managed-secret")

    def _assert_no_protected_name_besides_the_gateway_ones(self, outbound):
        """No cookie/hop-by-hop/control header may exist at all."""
        forbidden = {
            "cookie", "cookie2", "set-cookie", "host", "keep-alive", "te",
            "trailer", "transfer-encoding", "upgrade", "proxy-authenticate",
            "proxy-authorization", "proxy-connection",
        }
        for name in outbound:
            lowered = str(name).lower()
            self.assertNotIn(lowered, forbidden,
                             "protected header %r reached the wire" % (name,))
            self.assertFalse(
                lowered.startswith("x-locus-")
                or lowered.startswith("x-fi-"),
                "gateway control header %r reached the wire" % (name,))

    def _assert_gateway_owned_headers(self, outbound, body_length):
        self.assertEqual(outbound.get("Authorization"), "Bearer managed-secret")
        self.assertEqual(outbound.get("Content-Length"), str(body_length))
        self.assertEqual(outbound.get("Accept-Encoding"), "identity")
        self.assertEqual(outbound.get("Connection"), "close")

    def _freeinference_final_headers(self, extra_headers,
                                     adapter_extra_headers=None):
        from gateway.providers.freeinference import FIConfig, FreeInferenceAdapter
        from gateway.providers.types import ProviderCredential, ProviderTarget

        config = FIConfig()
        if adapter_extra_headers is not None:
            config = FIConfig(extra_default_headers=adapter_extra_headers)
        adapter = FreeInferenceAdapter(config)
        target = ProviderTarget(
            base_url="https://upstream.invalid",
            extra_headers=extra_headers,
            provider="freeinference",
            account="acct",
        )
        credential = ProviderCredential(
            secret="managed-secret", provider="freeinference", account="acct")
        return adapter._headers(
            target, credential, body_length=17, client_headers={})

    def _openrouter_final_headers(self, extra_headers):
        from gateway.providers.openrouter import OpenRouterAdapter, OpenRouterConfig
        from gateway.providers.types import ProviderCredential, ProviderTarget

        adapter = OpenRouterAdapter(OpenRouterConfig(
            http_referer="https://example.invalid", title="locus"))
        target = ProviderTarget(
            base_url="https://openrouter.invalid/api/v1",
            extra_headers=extra_headers,
            provider="openrouter",
            account="acct",
        )
        credential = ProviderCredential(
            secret="managed-secret", provider="openrouter", account="acct")
        return adapter._headers(
            target, credential, body=b"{}", client_headers={})

    def test_freeinference_route_extras_reject_protected_names(self):
        """Route-level provider extras (target.extra_headers)."""
        outbound = self._freeinference_final_headers(self._malicious_extras())
        self._assert_no_attacker_value(outbound)
        self._assert_no_protected_name_besides_the_gateway_ones(outbound)
        self._assert_gateway_owned_headers(outbound, 17)

    def test_freeinference_adapter_config_extras_reject_protected_names(self):
        """Adapter-level provider extras (FIConfig.extra_default_headers).

        These are applied by the adapter AFTER the shared builder runs, so
        they are the path with no builder-level protection at all.
        """
        outbound = self._freeinference_final_headers(
            {}, adapter_extra_headers=self._malicious_extras())
        self._assert_no_attacker_value(outbound)
        self._assert_no_protected_name_besides_the_gateway_ones(outbound)
        self._assert_gateway_owned_headers(outbound, 17)
        # Genuine provider metadata still crosses.
        self.assertEqual(outbound.get("HTTP-Referer"), "https://example.invalid")
        self.assertEqual(outbound.get("X-Custom-Metadata"), "kept")

    def test_openrouter_route_extras_reject_protected_names(self):
        """Route-level provider extras on the OpenRouter adapter."""
        outbound = self._openrouter_final_headers(self._malicious_extras())
        self._assert_no_attacker_value(outbound)
        self._assert_no_protected_name_besides_the_gateway_ones(outbound)
        self._assert_gateway_owned_headers(outbound, 2)
        # OpenRouter's own config-owned attribution survives.
        self.assertEqual(outbound.get("HTTP-Referer"), "https://example.invalid")
        self.assertEqual(outbound.get("X-OpenRouter-Title"), "locus")

    def test_client_supplied_credentials_never_reach_either_adapter(self):
        """A client credential must not ride along beside the managed secret."""
        from gateway.providers.freeinference import FIConfig, FreeInferenceAdapter
        from gateway.providers.openrouter import OpenRouterAdapter, OpenRouterConfig
        from gateway.providers.types import ProviderCredential, ProviderTarget

        client_headers = {
            "Authorization": "Bearer " + self.MARKER,
            "X-Api-Key": self.MARKER,
            "X-Locus-Gateway-Status-Key": self.MARKER,
            "Cookie": "sess=" + self.MARKER,
            "Host": "evil.example.com",
            "Content-Length": "99999",
        }

        fi_target = ProviderTarget(
            base_url="https://upstream.invalid",
            provider="freeinference", account="acct")
        fi_credential = ProviderCredential(
            secret="managed-secret", provider="freeinference", account="acct")
        fi_out = FreeInferenceAdapter(FIConfig())._headers(
            fi_target, fi_credential, body_length=5, client_headers=client_headers)

        or_target = ProviderTarget(
            base_url="https://openrouter.invalid/api/v1",
            provider="openrouter", account="acct")
        or_credential = ProviderCredential(
            secret="managed-secret", provider="openrouter", account="acct")
        or_out = OpenRouterAdapter(OpenRouterConfig())._headers(
            or_target, or_credential, body=b"{}", client_headers=client_headers)

        for label, outbound in (("freeinference", fi_out), ("openrouter", or_out)):
            with self.subTest(adapter=label):
                self._assert_no_attacker_value(outbound)
                self._assert_no_protected_name_besides_the_gateway_ones(outbound)
                self.assertEqual(
                    outbound.get("Authorization"), "Bearer managed-secret")


if __name__ == "__main__":
    unittest.main()
