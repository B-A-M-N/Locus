"""gateway.security — client identity, authorization, and outbound hygiene.

This leaf package centralizes the security primitives of the inference
gateway:

- `principal` — the immutable `Principal` identity object, quotas and audit
  metadata;
- `authorization` — `PermissionSet` and permission-token parsing;
- `auth` — `PrincipalResolver` plus typed errors (AuthenticationFailed,
  AuthorizationDenied, QuotaExceeded);
- `headers` — the deny-by-default outbound-header builder that keeps
  gateway-control headers (notably `X-Locus-Gateway-Status-Key`) away from
  upstreams;
- `secrets` — redaction helpers and non-reversible credential fingerprints.

This package is a leaf: it must not import the gateway config facade.
``RequestIdentity`` is loaded lazily because that request adapter depends on
the config contract while credential/config packages may be initializing.
"""

from gateway.security.auth import (
    AuthenticationFailed,
    AuthorizationDenied,
    ClientIdentityError,
    PrincipalError,
    PrincipalResolver,
    QuotaExceeded,
    RouteProviderUnconfigured,
)
from gateway.security.authorization import (
    EffectiveAccessDecision,
    EffectiveAccessPolicy,
    KNOWN_PERMISSIONS,
    KNOWN_PERMISSION_SCOPES,
    PERMISSION_ACCOUNT_PREFIX,
    PERMISSION_ADMIN,
    PERMISSION_ALL,
    PERMISSION_CREDENTIALS,
    PERMISSION_DIAGNOSTICS,
    PERMISSION_MODEL_PREFIX,
    PERMISSION_PROVIDER_PREFIX,
    PERMISSION_TRAFFIC,
    PermissionSet,
    allows_account_scope,
    allows_model_scope,
    allows_provider_scope,
    authorize_scope,
    decide_effective_access,
    is_known_permission,
    parse_permission_tokens,
    scope_family_present,
)
from gateway.security.headers import (
    ALLOWED_CLIENT_HEADERS,
    GATEWAY_HEADER_PREFIX, GATEWAY_HEADER_PREFIXES,
    HOP_BY_HOP_HEADERS,
    MANAGED_HEADERS,
    build_outbound_headers,
)
from gateway.security.principal import (
    INTEGER_QUOTA_KEYS,
    QUOTA_KEYS,
    Principal,
    PrincipalAudit,
    PrincipalQuota,
)
from gateway.security.secrets import (
    REDACTED,
    SENSITIVE_HEADER_NAMES,
    credential_fingerprint,
    redact_headers,
    redact_secret,
)

__all__ = [
    "ALLOWED_CLIENT_HEADERS",
    "AuthenticationFailed",
    "AuthorizationDenied",
    "EffectiveAccessDecision",
    "EffectiveAccessPolicy",
    "GATEWAY_HEADER_PREFIX",
    "GATEWAY_HEADER_PREFIXES",
    "HOP_BY_HOP_HEADERS",
    "INTEGER_QUOTA_KEYS",
    "KNOWN_PERMISSIONS",
    "KNOWN_PERMISSION_SCOPES",
    "MANAGED_HEADERS",
    "PERMISSION_ACCOUNT_PREFIX",
    "PERMISSION_ADMIN",
    "PERMISSION_ALL",
    "PERMISSION_CREDENTIALS",
    "PERMISSION_DIAGNOSTICS",
    "PERMISSION_MODEL_PREFIX",
    "PERMISSION_PROVIDER_PREFIX",
    "PERMISSION_TRAFFIC",
    "QUOTA_KEYS",
    "REDACTED",
    "SENSITIVE_HEADER_NAMES",
    "Principal",
    "PrincipalAudit",
    "ClientIdentityError",
    "PrincipalError",
    "PrincipalQuota",
    "PrincipalResolver",
    "PermissionSet",
    "RequestIdentity",
    "RouteProviderUnconfigured",
    "QuotaExceeded",
    "build_outbound_headers",
    "credential_fingerprint",
    "decide_effective_access",
    "is_known_permission",
    "parse_permission_tokens",
    "redact_headers",
    "redact_secret",
]


def __getattr__(name: str):
    """Load request identity on demand to keep package imports acyclic.

    ``RequestIdentity`` depends on the config facade. Importing it eagerly
    while credential/config packages are initializing closes a cycle through
    ``gateway.config_validation``. Keep the public package export while
    delaying that dependency until a caller actually requests it.
    """
    if name == "RequestIdentity":
        from gateway.security.identity import RequestIdentity

        globals()[name] = RequestIdentity
        return RequestIdentity
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
