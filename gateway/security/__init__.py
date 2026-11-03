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

This package is a leaf: it must not import other gateway modules.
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
    is_known_permission,
    parse_permission_tokens,
    scope_family_present,
)
from gateway.security.identity import RequestIdentity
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
    "is_known_permission",
    "parse_permission_tokens",
    "redact_headers",
    "redact_secret",
]
