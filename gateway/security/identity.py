"""Resolves the caller and enforces the scope grants for one request.

Owner: ``gateway.security``. The ``PrincipalResolver`` and the
``PermissionSet`` already live here; what was still in the HTTP layer is
the part that binds them to a request: resolving the presented credential,
choosing the effective identity policy for THIS request's environment,
deriving the cooperative client label, and enforcing the provider/account/
model scope grants.

It is a MIXIN: the host supplies ``config``, ``headers``, ``path``,
``route``, ``principal_resolver`` and ``_ctl()``.

Behaviour is preserved byte-for-byte from the previous in-handler
implementation; this is a move, not a rewrite.
"""

from __future__ import annotations

import hmac
from collections.abc import Mapping
from dataclasses import dataclass
from email.message import Message
from typing import Any, Optional

from gateway.config import (
    GATEWAY_CREDENTIAL_HEADER, LEGACY_GATEWAY_CREDENTIAL_HEADER,
    ClientCredential,
    RouteContext,
)
from gateway.config import RouteProviderConfigError as ConfigRouteProviderError
from gateway.config import route_provider
from gateway.retries import classify_request_kind, kind_to_priority
from gateway.security.authorization import (
    EffectiveAccessPolicy,
    PERMISSION_MODEL_PREFIX,
    decide_effective_access,
    scope_family_present,
)
from gateway.security.auth import (
    AuthenticationFailed,
    ClientKeyStoreUnavailable,
    AuthorizationDenied,
    MalformedAuthenticationHeaders,
    Principal,
    PrincipalResolverUnavailable,
    RouteProviderUnconfigured,
)

_RESOLVER_UNSET = object()
from gateway.security.client_labels import (
    CLIENT_LABEL_PATTERN,
    MAX_CLIENT_LABEL_BYTES,
    ClientIdentityError,
    _validate_client_label,
)
from gateway.security.secrets import credential_fingerprint

__all__ = ["RequestIdentity"]


@dataclass(frozen=True)
class ParsedClientCredentialChannels:
    explicit_credential: str = ""
    locus_bearer_key: str = ""
    conflict: bool = False


def parse_client_credential_channels(headers) -> ParsedClientCredentialChannels:
    """Parse Locus auth channels without consuming upstream Bearer tokens.

    Repeated auth headers are ambiguous at the HTTP boundary and fail with a
    typed 400. A single ordinary Bearer token belongs to upstream auth and is
    not compared with either explicit Locus credential header.
    """
    def values_for(name):
        get_all = getattr(type(headers), "get_all", None)
        if isinstance(headers, Message) and callable(get_all):
            get_all = headers.get_all
            values = get_all(name, []) or []
        else:
            values = [value for key, value in getattr(headers, "items", lambda: ())()
                      if str(key).lower() == name.lower()]
        if len(values) > 1:
            raise MalformedAuthenticationHeaders(
                "repeated authentication headers are not allowed")
        if not values:
            return "", False
        value = values[0]
        if not isinstance(value, str) or any(ord(ch) < 32 and ch != "\t"
                                             for ch in value):
            raise MalformedAuthenticationHeaders(
                "authentication header is malformed")
        return value.strip(), True

    explicit = []
    for header_name in (GATEWAY_CREDENTIAL_HEADER,
                        LEGACY_GATEWAY_CREDENTIAL_HEADER):
        value, present = values_for(header_name)
        if present:
            if not value:
                raise MalformedAuthenticationHeaders(
                    "gateway credential header is empty")
            explicit.append(value)

    authorization, authorization_present = values_for("Authorization")
    locus_bearer = ""
    if authorization_present:
        if not authorization:
            raise MalformedAuthenticationHeaders(
                "authorization header is empty")
        if (authorization[:6].lower() == "bearer"
                and (len(authorization) == 6
                     or authorization[6] != " ")):
            raise MalformedAuthenticationHeaders(
                "bearer authorization header is malformed")
        scheme, separator, remainder = authorization.partition(" ")
        if scheme.lower() == "bearer":
            if not separator or not remainder.strip():
                raise MalformedAuthenticationHeaders(
                    "bearer authorization header is malformed")
            token = remainder.strip()
            if token.startswith("locus_"):
                locus_bearer = token

    explicit_value = explicit[0] if explicit else ""
    conflict = any(not hmac.compare_digest(explicit_value, item)
                   for item in explicit[1:])
    if explicit_value and locus_bearer and not hmac.compare_digest(
            explicit_value, locus_bearer):
        conflict = True
    return ParsedClientCredentialChannels(
        explicit_credential=explicit_value,
        locus_bearer_key=locus_bearer,
        conflict=conflict,
    )


def client_identity_snapshot(config, controllers=None):
    """Return secret-free, effective caller-authentication configuration.

    Only the configured mode and number of client credentials are exposed;
    credential names and values are intentionally omitted. Per-environment
    controller configs are authoritative when present because identity mode
    may be overridden by route.
    """
    def policy(source):
        if source is None:
            return {
                "mode": "unknown",
                "configured_credential_count": None,
                "client_key_store": {
                    "configured": False, "health": "not_configured",
                    "active_key_count": 0,
                },
                "independently_authenticated": False,
            }
        mode = str(getattr(source, "client_identity_mode", "unknown")
                   or "unknown")
        credentials = getattr(source, "client_credentials", None)
        try:
            count = len(credentials) if credentials is not None else None
        except (TypeError, ValueError):
            count = None
        raw_key_store_path = getattr(source, "client_key_store_path", "")
        key_store_path = (raw_key_store_path
                          if isinstance(raw_key_store_path, str) else "")
        key_store = {
            "configured": bool(key_store_path),
            "health": "not_configured" if not key_store_path else "unavailable",
            "active_key_count": 0 if not key_store_path else None,
        }
        active_keys = 0
        if key_store_path:
            try:
                from gateway.credentials.client_api_keys import client_api_key_store
                key_store_obj = client_api_key_store(key_store_path)
                active_keys = sum(key.revoked_at is None
                                  for key in key_store_obj.list_keys())
                key_store.update(health="healthy", active_key_count=active_keys)
            except Exception:
                # Status must distinguish a configured but unusable verifier
                # store from a healthy store with no active keys. No exception
                # text or filesystem path crosses the control boundary.
                key_store.update(health="unavailable", active_key_count=None)
        return {
            "mode": mode,
            # This count is the static configured credential list only. App
            # keys are reported separately by store health and active count.
            "configured_credential_count": count,
            "client_key_store": key_store,
            "independently_authenticated": (
                mode == "authenticated" and (
                    (count is not None and count > 0)
                    or (key_store["health"] == "healthy" and active_keys > 0))
            ),
        }

    try:
        items = (controllers or {}).items() if isinstance(controllers, Mapping) \
            else dict(controllers or {}).items()
        effective = {
            str(name): policy(getattr(controller, "config", None))
            for name, controller in items
        }
    except Exception:
        effective = {}
    return {
        "base_config": policy(config),
        "environments": effective,
        "all_environments_independently_authenticated": (
            all(item["independently_authenticated"]
                for item in effective.values()) if effective else None
        ),
    }


class RequestIdentity:
    """Resolves the caller and enforces the scope grants for one request.

    The host supplies ``config``, ``headers``, ``path``, ``route``,
    ``principal_resolver`` and ``_ctl()``. Production requests resolve the
    principal owner from their pinned generation; the handler field is a
    compatibility fallback for legacy fixtures.
    """

    def _principal_resolver_for_request(
            self, explicit_resolver=_RESOLVER_UNSET):
        if explicit_resolver is not _RESOLVER_UNSET:
            if explicit_resolver is None:
                raise PrincipalResolverUnavailable(
                    "the pinned runtime generation has no principal resolver")
            return explicit_resolver
        bindings = getattr(self, "__dict__", {})
        generation = bindings.get("_request_generation")
        if generation is None:
            return self.principal_resolver
        resolver = getattr(generation, "principal_resolver", None)
        if resolver is None:
            raise PrincipalResolverUnavailable(
                "the pinned runtime generation has no principal resolver")
        return resolver

    def _is_neutral_unified_ingress(self, route=None, config=None) -> bool:
        """Whether this request entered through the primary unified frontdoor.

        Secondary ``/<environment>/v1`` paths remain environment-scoped even
        when unified model routing is enabled. The primary ``/v1`` surface is
        neutral: destination grants are checked against the resolved target.
        """
        route = route or getattr(self, "active_route", None)
        if route is None:
            return False
        if config is None:
            config = self._ctl().config
        provider_id = str(getattr(config, "provider_id", "") or "")
        path = str(getattr(self, "path", "") or "").split("?", 1)[0]
        # resolve_route() uses the primary route for both unprefixed /v1 and
        # /<primary-environment>/v1. The former is the neutral frontdoor; the
        # latter is an explicit environment selection and must retain the
        # early ingress-scope check. Decode conservatively to match the
        # endpoint registry's treatment of escaped path separators.
        try:
            from urllib.parse import unquote
            path = unquote(path, errors="strict")
        except (UnicodeDecodeError, ValueError):
            return False
        if provider_id and (path == f"/{provider_id}"
                            or path.startswith(f"/{provider_id}/")):
            return False
        return bool(
            getattr(config, "routing_mode", "provider_routes") == "unified"
            and getattr(route, "environment", "")
            and getattr(route, "environment", "") == provider_id
        )

    def _resolve_authenticated_credential(self, config) -> Optional[ClientCredential]:
        """Return the configured credential matching the presented secret.

        Returns None when the credential header is absent or does not match
        any configured secret. Comparison is constant-time. The returned
        object carries both the client name and the secret, so the caller
        can derive a non-reversible credential id without re-reading the
        header.
        """
        channels = parse_client_credential_channels(self.headers)
        if channels.conflict:
            return None
        presented = channels.explicit_credential or channels.locus_bearer_key
        if not presented:
            return None
        self._resolved_client_key = None
        if presented.startswith("locus_"):
            try:
                from gateway.credentials.client_api_keys import (
                    ClientAPIKeyStoreUnavailable, client_api_key_store,
                )
                store = client_api_key_store(
                    config.client_key_store_path)
                key = store.verify(presented) if store is not None else None
            except ClientAPIKeyStoreUnavailable:
                raise ClientKeyStoreUnavailable() from None
            except Exception:
                raise ClientKeyStoreUnavailable() from None
            if key is not None:
                self._resolved_client_key = key
                return ClientCredential(name=key.principal_id, secret=presented)
        for credential in config.client_credentials:
            if hmac.compare_digest(presented, credential.secret):
                return credential
        return None


    def _identify_client(self, *, principal_resolver=_RESOLVER_UNSET,
                         config: Any = None) -> Principal:
        # Handler instances may process more than one keep-alive request and
        # a generation reload can change the identity mode between them.
        # Clear the verifier-backed key reference before resolving this call.
        self._resolved_client_key = None
        # Resolve the effective identity policy for THIS request's environment.
        # Environment overrides (including CLIENT_IDENTITY_MODE) are applied to
        # each environment's admission controller config, not to the shared base
        # handler config. Reading self.config.client_identity_mode here meant an
        # environment configured for authenticated identity was still handled
        # with the base policy -- an authentication bypass for that environment.
        # _ctl() resolves the active route's controller, whose config already
        # carries the merged overrides; fall back to the base config only when no
        # route is bound yet.
        effective = config if config is not None else self._ctl().config
        principal_resolver = RequestIdentity._principal_resolver_for_request(
            self, principal_resolver)
        if effective.client_identity_mode == "authenticated":
            # Throttle key is the authentication domain (environment), not
            # the guessed secret: keying by secret fingerprint would give
            # each distinct guess a fresh budget and never throttle a
            # rotating-secret attack. Per-env keying means an attacker can
            # briefly deny the env, but cannot guess unboundedly; the
            # window decays so the throttle cannot lock out forever.
            throttle_key = "auth-env:" + str(
                getattr(getattr(self, "route", None), "environment", ""))
            principal_resolver.check_auth_throttle(throttle_key)
            credential = self._resolve_authenticated_credential(effective)
            if credential is None:
                # Never fall back to cooperative mode: that would let a caller
                # opt out of authentication simply by omitting the credential.
                principal_resolver.record_auth_failure(throttle_key)
                raise AuthenticationFailed(
                    f"a valid gateway client credential is required when "
                    f"client_identity_mode is 'authenticated' for environment "
                    f"{self.route.environment!r}"
                )
            # The credential id is the truncated SHA-256 fingerprint, so
            # rotating the secret changes the id (a credential-version audit
            # trail) and the secret itself is never recorded.
            client_key = getattr(self, "_resolved_client_key", None)
            principal_resolver.reset_auth_failures(throttle_key)
            if client_key is not None:
                active_production = getattr(
                    effective, "production_environments", ())
                if not isinstance(active_production, (tuple, list, set, frozenset)):
                    active_production = ()
                neutral_ingress = self._is_neutral_unified_ingress(
                    self.route, effective)
                if (not neutral_ingress and (
                        self.route.environment not in client_key.environments
                        or self.route.environment not in active_production
                        or self.route.environment.lower() == "staging")):
                    raise AuthorizationDenied(
                        "this application key is not authorized for the requested environment")
            principal = principal_resolver.resolve_authenticated(
                credential.name, credential_fingerprint(credential.secret)
            )
            if client_key is not None:
                from gateway.security.client_key_policy import (
                    application_key_grant_error,
                )
                grant_error = application_key_grant_error(
                    effective, credential.name, client_key.environments,
                    client_key.applications,
                    models=client_key.models,
                    providers=client_key.providers,
                    accounts=client_key.accounts)
                if grant_error:
                    raise AuthorizationDenied(
                        "application key no longer has its required client grants")
            return principal
        explicit = (self.headers.get("X-Locus-Local-Client", "")
                    or self.headers.get("X-FI-Local-Client", "")).strip()
        if not explicit:
            raise ClientIdentityError(
                "X-Locus-Local-Client is required in cooperative identity mode; "
                "API paths identify protocols, not callers"
            )
        # Validated, never truncated: truncation collapsed two labels sharing
        # a prefix into one fairness bucket. An unusable label is a client
        # error, reported before admission.
        label = _validate_client_label(explicit)
        return principal_resolver.resolve_cooperative(
            label, source="client_label"
        )


    def _authorize_destination(self, principal: Principal,
                               route: RouteContext, *,
                               config: Any = None) -> None:
        """Enforce this principal's provider/account scope grants.

        A scope family with NO grants is unrestricted: a grant list describes
        RESTRICTIONS, not an allowlist of everything that must be listed, so a
        client granted only ``traffic:use`` may use any configured provider.
        A family IS enforced only when the principal holds at least one grant
        in it, and then only a non-empty identifier can match.

        The provider family names the upstream service implementation, but an
        operator also thinks of "which FreeInference deployment" as the
        provider, so the selected environment is accepted in either family.
        The account family names the environment: the environment owns the
        upstream credential and the rate-limit budget.
        """
        permissions = principal.permissions
        environment = route.environment
        # The ROUTE's provider, never the global provider id: with a binding
        # table the environment can name a different provider, and accepting
        # the global id as an alternative here would let a client scoped to
        # the primary provider ride another provider's environment — a
        # privilege leak. With FI_GW_ENVIRONMENT_PROVIDERS unset the route's
        # provider IS config.provider_id, so legacy behaviour is identical.
        try:
            effective = (config if config is not None
                         else self._ctl().config)
            provider = route_provider(effective, environment)
        except ConfigRouteProviderError as exc:
            # gateway.config cannot import gateway.security, so it raises its
            # own error. Translate it here, at the boundary, into the
            # security-layer error the HTTP layer catches (a PrincipalError
            # with a 500 status).
            raise RouteProviderUnconfigured(str(exc)) from None
        # The decision comes from the ONE shared scope policy
        # (gateway.security.authorization), the same policy the model router
        # applies. A scope family with NO grants is UNRESTRICTED; a family
        # the principal DID restrict is always enforced. The environment is an
        # accepted alternative spelling of the provider (an operator thinks of
        # "which deployment" as the provider) and of the account (the
        # environment owns the credential and the rate-limit budget).
        policy = self._effective_access_policy(
            principal, environment=environment, config=effective)
        decision = decide_effective_access(
            policy, provider=provider, account=environment,
            environment=environment,
            provider_aliases=(environment,), account_aliases=(environment,),
            check_model=False,
        )
        if not decision.allowed:
            if not decision.principal_allowed:
                raise AuthorizationDenied(
                    f"provider/account destination '{environment}' is not "
                    "permitted for this client")
            raise AuthorizationDenied(
                f"provider/account destination '{environment}' is not "
                "permitted for this client key")

    def _effective_access_policy(self, principal: Principal,
                                 environment: str = "", *,
                                 config: Any = None):
        """Return this request's one principal/key scope intersection."""
        if not environment:
            active_route = getattr(self, "active_route", None)
            environment = str(getattr(active_route, "environment", "") or "")
        # Some coordinator call sites authorize only the model and do not
        # carry a route/config object (for example legacy metadata checks).
        # The ordinary-principal compatibility policy still applies there;
        # environment aliases are added only when the active config can bind
        # that environment to its actual provider.
        if config is None:
            config = getattr(self._ctl(), "config", None)
        provider_environment_aliases = ()
        if environment and config is not None:
            provider_environment_aliases = (
                (environment, route_provider(config, environment)),)
        client_key = getattr(self, "_resolved_client_key", None)
        if client_key is None:
            # Ordinary credentials retain the compatibility grant semantics:
            # absent scope families are unrestricted.
            return EffectiveAccessPolicy(
                principal_permissions=principal.permissions,
                provider_environment_aliases=provider_environment_aliases,
            )
        return EffectiveAccessPolicy(
            principal_permissions=principal.permissions,
            key_providers=tuple(client_key.providers),
            key_accounts=tuple(client_key.accounts),
            key_environments=tuple(client_key.environments),
            key_models=tuple(client_key.models),
            application_key=True,
            provider_environment_aliases=provider_environment_aliases,
        )


    def _authorize_model(self, principal: Principal, raw_model: str,
                         route_model: str, method: str, *,
                         access_policy: Any = None,
                         config: Any = None) -> None:
        """Enforce this principal's model-scope grants.

        The model a client asks for lives in the request body, so this check
        runs AFTER the body is read -- but still BEFORE admission, so a denied
        request never occupies a queue slot or contacts the upstream. The
        body is read inside the already-authenticated budget, so this stays
        inside the authorized window.

        As with the provider and account families: a family with NO grants is
        unrestricted. A request that names NO model on a method that cannot
        carry a model (GET / HEAD / DELETE, for example GET /v1/models) is
        skipped -- an absent model is not a denied model there. But a
        BODY-BEARING method (POST, PUT, ...) that names no model would
        otherwise be forwarded unchanged and silently use the PROVIDER's
        default model, letting a scope-limited client omit the "model" field
        to escape its grants entirely. The decision therefore keys on the
        HTTP METHOD, not on body emptiness: an empty POST body is the same
        bypass.

        The canonical identifier is checked first and the raw one second, so
        an operator may grant either the id the client sends or the id the
        gateway routes under. This cannot widen the grant: a bypass would
        still require presenting a model id that IS granted. For every
        ordinary model name canonical_model_id is the identity, so raw and
        canonical coincide.
        """
        permissions = principal.permissions
        has_principal_model_grant = scope_family_present(permissions, PERMISSION_MODEL_PREFIX)
        policy = (access_policy if access_policy is not None else
                  self._effective_access_policy(
                      principal, config=config))
        is_application_key = (
            isinstance(policy, EffectiveAccessPolicy)
            and policy.application_key)
        has_key_model_restriction = (
            is_application_key and bool(policy.key_models))
        if not has_principal_model_grant and not has_key_model_restriction:
            return
        identifier = route_model or raw_model
        if not identifier:
            # Method-based rule: only metadata methods may omit the model.
            if method in {"GET", "HEAD", "DELETE"}:
                return
            raise AuthorizationDenied(
                "request carries no model; the provider default is not "
                "permitted for this client"
            )
        decision = decide_effective_access(
            policy, model=identifier, model_aliases=(raw_model,),
            check_provider=False, check_account=False,
            check_environment=False,
        )
        if not decision.allowed:
            if not decision.principal_allowed:
                raise AuthorizationDenied(
                    f"model '{identifier}' is not permitted for this client")
            raise AuthorizationDenied(
                f"model '{identifier}' is not permitted for this client key")


    def _request_priority(self, body: bytes, client: str, *,
                          config: Any = None) -> int:
        """Keep P0 behind auth while assigning background work to P2."""
        effective = config if config is not None else self._ctl().config
        trusted = (
            effective.client_identity_mode == "authenticated"
            and client in effective.priority_clients
        )
        intent = (self.headers.get("X-Locus-Request-Intent", "")
                  or self.headers.get("X-FI-Request-Intent", ""))
        if not trusted:
            intent = ""
        return kind_to_priority(classify_request_kind(
            body,
            intent,
            path=getattr(self, "path", ""),
            method=getattr(self, "command", ""),
            trusted_muse_foreground=trusted,
        ))
