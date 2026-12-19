"""Outbound provider authentication and client-header hygiene."""
from __future__ import annotations

import hashlib
from typing import Dict, Mapping, Optional

from gateway.security.headers import (
    ALLOWED_CLIENT_HEADERS, GATEWAY_HEADER_PREFIXES, HOP_BY_HOP_HEADERS,
)
from gateway.providers.types import AdapterCapabilitiesError
from gateway.security.endpoint_policy import CredentialPolicy


_COOKIE_HEADERS = frozenset({"cookie", "cookie2", "set-cookie"})


_CREDENTIAL_HEADERS = frozenset({"authorization", "x-api-key"})


_FORBIDDEN_PREFIXES = GATEWAY_HEADER_PREFIXES + ("proxy-",)


def _credential_connection_fingerprint(headers: Mapping[str, str]) -> str:
    """Return a non-reversible pool namespace for outbound credentials.

    The raw value is never retained in the pool key or emitted to logs. A
    separate keep-alive socket per key prevents one account's connection
    lifecycle from being shared with another account on the same origin.
    """
    pairs = sorted(
        (str(name).lower(), str(value))
        for name, value in (headers or {}).items()
        if str(name).lower() in _CREDENTIAL_HEADERS
    )
    if not pairs:
        return "anonymous"
    digest = hashlib.sha256()
    for name, value in pairs:
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(value.encode("utf-8"))
        digest.update(b"\0")
    return digest.hexdigest()


def sanitize_client_headers(headers: Mapping[str, str]) -> Dict[str, str]:
    """Keep only explicitly allowlisted client headers.

    Gateway control headers (``X-Locus-*`` and legacy ``X-FI-*``), hop-by-hop headers, cookies,
    proxy-authentication metadata and client credentials never cross the
    adapter boundary: adapters build their OWN auth header from the
    credential, and no header can relabel the request.
    """
    outbound: Dict[str, str] = {}
    for name, value in (headers or {}).items():
        lowered = str(name).lower()
        if lowered.startswith(_FORBIDDEN_PREFIXES):
            continue
        if lowered in HOP_BY_HOP_HEADERS or lowered in _COOKIE_HEADERS:
            continue
        if lowered in _CREDENTIAL_HEADERS or lowered in MANAGED_OUTBOUND_HEADERS:
            continue
        if lowered not in ALLOWED_CLIENT_HEADERS:
            continue
        outbound[str(name)] = str(value)
    return outbound


MANAGED_OUTBOUND_HEADERS = frozenset({
    "content-length", "host", "accept-encoding", "expect", "connection",
})


def resolve_outbound_credential_headers(
    *,
    scheme: str,
    client_headers: Optional[Mapping[str, str]],
    credential_secret: str,
    body_length: int,
    extra_headers: Optional[Mapping[str, str]] = None,
    adapter_name: str = "adapter",
    managed_route: bool = False,
    endpoint_credential_policy: Optional[CredentialPolicy] = None,
) -> Dict[str, str]:
    """Shared managed-vs-passthrough credential rule with endpoint policy.

    The endpoint policy's CredentialPolicy takes precedence:
    - CredentialPolicy.NONE: never inject managed credential, always strip
      client credentials, even if a managed secret exists.
    - CredentialPolicy.PROVIDER: normal managed/passthrough logic applies.

    This enforces that ONLY registered inference endpoints may carry a
    provider credential upstream.
    """
    # Endpoint policy's CredentialPolicy takes precedence over managed_route.
    if endpoint_credential_policy is not None:
        if not isinstance(endpoint_credential_policy, CredentialPolicy):
            raise AdapterCapabilitiesError(
                "%s: unknown endpoint credential policy" % adapter_name,
                feature="authentication",
            )
        if endpoint_credential_policy == CredentialPolicy.NONE:
            managed_route = True
            credential_secret = ""  # never inject, even if present

    scheme_name = str(
        getattr(scheme, "value", scheme) or "").strip().lower()
    if (scheme_name and scheme_name != "none"
            and not str(credential_secret or "").strip()):
        # P0-02 strict provider authentication contract: Bearer (and
        # x-api-key) require a secret. Refuse before serialization
        # when no managed secret exists and the caller supplied no
        # credential of its own. Explicit passthrough still works:
        # a client-supplied credential IS the upstream identity.
        # The failure carries no secret material.
        supplied = False
        # Caller credentials cannot satisfy a provider-auth requirement on a
        # managed route: the same boundary strips them before serialization.
        if not managed_route:
            try:
                for _name, _value in dict(client_headers or {}).items():
                    if (str(_name or "").strip().lower()
                            in ("authorization", "x-api-key")
                            and str(_value or "").strip()):
                        supplied = True
                        break
            except Exception:
                supplied = False
        if not supplied:
            raise AdapterCapabilitiesError(
                "%s: auth scheme %r requires a credential but none "
                "was supplied" % (adapter_name, scheme_name),
                feature="authentication",
            )
    from gateway.security.headers import build_outbound_headers

    incoming = dict(client_headers or {})
    return build_outbound_headers(
        incoming,
        upstream_api_key=credential_secret or "",
        body_length=body_length,
        auth_scheme=scheme,
        extra_headers=dict(extra_headers or {}) or None,
        managed_route=managed_route,
    )
